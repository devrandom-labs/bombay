//! Validated owned placement snapshots and admission fencing (`PLACE-02`, `PLACE-05`, `PLACE-06`).

use core::num::NonZeroU64;

use crate::domain::auth::AuthorityTime;
use crate::domain::placement::{
    AuthorityView, FenceRefusal, Holder, MigrationAttempt, MigrationId, Ownership, OwnershipEpoch,
    PlacementClaim, PlacementGrant, PlacementScope,
};
#[cfg(all(feature = "durable", not(bombay_layer_check)))]
use crate::domain::placement::{PeerHealth, PeerOwnershipObservation, SourceGate};

/// One coherent authority observation for an exact placement scope.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlacementRow {
    pub scope: PlacementScope,
    pub ownership: Ownership,
    pub now: AuthorityTime,
}

/// Why a [`SourceFreeze`] or [`PlacementRead`] could not be constructed.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum PlacementReadError {
    #[error("placement source or freeze belongs to a different scope")]
    WrongScope,
    #[error("migration freeze target cannot be the source holder")]
    SameHolder,
}

/// One migration freezing the exact source while a distinct target is prepared.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceFreeze(MigrationAttempt);

impl SourceFreeze {
    /// Construct a validated freeze over `source` for a distinct `target` holder.
    ///
    /// # Errors
    /// Returns [`PlacementReadError::SameHolder`] if `target` equals `source.holder`.
    pub fn new(
        id: NonZeroU64,
        source: PlacementClaim,
        target: Holder,
    ) -> Result<Self, PlacementReadError> {
        if source.holder == target {
            return Err(PlacementReadError::SameHolder);
        }
        Ok(Self(MigrationAttempt {
            id: MigrationId::new(id),
            source,
            target,
        }))
    }

    /// Unique identifier of the active migration freezing the source holder.
    #[must_use]
    pub const fn id(&self) -> MigrationId {
        self.0.id
    }

    /// Exact source claim frozen by this migration.
    #[must_use]
    pub const fn source(&self) -> &PlacementClaim {
        &self.0.source
    }

    /// Designated successor holder permitted to take over the frozen scope.
    #[must_use]
    pub const fn target(&self) -> &Holder {
        &self.0.target
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum Source {
    Open(PlacementClaim),
    Frozen(SourceFreeze),
    Unavailable,
}

#[expect(
    clippy::large_enum_variant,
    reason = "the current row stays owned without an allocation for each admission observation"
)]
#[derive(Clone, Debug, Eq, PartialEq)]
enum Read {
    Current { row: PlacementRow, source: Source },
    Unavailable,
}

/// Epoch fence evaluated against a live [`PlacementGrant`].
#[must_use]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum PlacementEpochFence {
    #[default]
    Any,
    Exact(OwnershipEpoch),
    AtLeast(OwnershipEpoch),
}

impl PlacementEpochFence {
    /// Whether `epoch` satisfies this fence predicate.
    #[must_use]
    pub const fn matches(self, epoch: OwnershipEpoch) -> bool {
        match self {
            Self::Any => true,
            Self::Exact(expected) => epoch.get().get() == expected.get().get(),
            Self::AtLeast(minimum) => epoch.get().get() >= minimum.get().get(),
        }
    }
}

/// Definitive wrong-host, stale-epoch, freeze, or grant-loss refusal
/// (`PLACE-02`, `PLACE-05`, `PLACE-06`).
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PlacementAdmissionRefusal {
    Unavailable,
    WrongScope,
    Vacant {
        last_issued: Option<OwnershipEpoch>,
    },
    WrongHost {
        expected: Box<Holder>,
        actual: Box<Holder>,
    },
    MissingEpoch,
    StaleEpoch {
        expected: PlacementEpochFence,
        offered: OwnershipEpoch,
    },
    Expired {
        at: AuthorityTime,
    },
    Frozen(MigrationId),
    WrongGate,
    GateUnavailable,
}

/// An owned, validated placement observation. It grants no authority by itself.
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlacementRead(Read);

impl PlacementRead {
    /// Construct a coherent read whose source gate is open for `source`.
    ///
    /// # Errors
    /// Returns [`PlacementReadError::WrongScope`] if `source.scope != row.scope`.
    pub fn open(row: PlacementRow, source: PlacementClaim) -> Result<Self, PlacementReadError> {
        if row.scope != source.scope {
            return Err(PlacementReadError::WrongScope);
        }
        Ok(Self(Read::Current {
            row,
            source: Source::Open(source),
        }))
    }

    /// Construct a coherent read whose source gate is frozen by `freeze`.
    ///
    /// # Errors
    /// Returns [`PlacementReadError::WrongScope`] if `freeze.source().scope != row.scope`.
    pub fn frozen(row: PlacementRow, freeze: SourceFreeze) -> Result<Self, PlacementReadError> {
        if row.scope != freeze.0.source.scope {
            return Err(PlacementReadError::WrongScope);
        }
        Ok(Self(Read::Current {
            row,
            source: Source::Frozen(freeze),
        }))
    }

    /// Construct a read whose row is current while its source gate is unavailable or vacant.
    pub const fn source_unavailable(row: PlacementRow) -> Self {
        Self(Read::Current {
            row,
            source: Source::Unavailable,
        })
    }

    /// Construct a read representing an unavailable placement authority.
    pub const fn unavailable() -> Self {
        Self(Read::Unavailable)
    }

    /// Borrow the underlying [`PlacementRow`] when authority was available.
    #[must_use]
    pub const fn row(&self) -> Option<&PlacementRow> {
        match &self.0 {
            Read::Current { row, .. } => Some(row),
            Read::Unavailable => None,
        }
    }

    /// Project this observation into a Layer 2a [`AuthorityView`].
    #[must_use]
    pub const fn view(&self) -> AuthorityView<'_> {
        match &self.0 {
            Read::Current { row, .. } => AuthorityView::Current {
                scope: &row.scope,
                ownership: &row.ownership,
                now: row.now,
            },
            Read::Unavailable => AuthorityView::Unavailable,
        }
    }

    /// Extract the live [`PlacementGrant`] from this observation.
    ///
    /// # Errors
    /// Returns the exact Layer 2a [`FenceRefusal`] if authority is unavailable,
    /// the slot is vacant, or the lease has expired.
    pub fn grant(&self) -> Result<PlacementGrant, FenceRefusal> {
        self.view().grant()
    }

    /// Check `claim` against this observation's [`AuthorityView`].
    ///
    /// # Errors
    /// Returns the exact Layer 2a [`FenceRefusal`] when the claim is not currently held.
    pub fn check_claim(&self, claim: &PlacementClaim) -> Result<(), FenceRefusal> {
        self.view().check(claim)
    }

    /// Borrow the active [`SourceFreeze`] if this observation carries one.
    #[must_use]
    pub const fn freeze(&self) -> Option<&SourceFreeze> {
        match &self.0 {
            Read::Current {
                source: Source::Frozen(freeze),
                ..
            } => Some(freeze),
            Read::Current {
                source: Source::Open(_) | Source::Unavailable,
                ..
            }
            | Read::Unavailable => None,
        }
    }

    /// Check this read against the writer's retained continuity at admission or submission.
    #[cfg(all(feature = "durable", not(bombay_layer_check)))]
    pub(crate) fn check(&self, health: PeerHealth) -> PeerOwnershipObservation {
        let Read::Current { row, source } = &self.0 else {
            return health.observe_ownership(&AuthorityView::Unavailable, SourceGate::Unavailable);
        };
        let authority = AuthorityView::Current {
            scope: &row.scope,
            ownership: &row.ownership,
            now: row.now,
        };
        let source = match source {
            Source::Open(claim) => SourceGate::Open(claim),
            Source::Frozen(freeze) => SourceGate::Frozen(&freeze.0),
            Source::Unavailable => SourceGate::Unavailable,
        };
        health.observe_ownership(&authority, source)
    }

    /// Authoritative admission check (`PLACE-02`, `PLACE-06`).
    ///
    /// Evaluates `row.ownership` (`Unassigned`/`Vacant` -> `Vacant`) before the
    /// `Source` gate (since `observe()` on vacant slots returns
    /// `PlacementRead::source_unavailable(row)`), verifies matching `scope`, live
    /// non-expired lease for `holder`, `Source::Open(claim)` matching the live
    /// lease's exact [`PlacementClaim`], and `epoch_fence`.
    ///
    /// # Errors
    /// Returns the exact [`PlacementAdmissionRefusal`] if admission is disallowed.
    pub fn check_admission(
        &self,
        scope: &PlacementScope,
        holder: &Holder,
        epoch_fence: PlacementEpochFence,
    ) -> Result<PlacementGrant, PlacementAdmissionRefusal> {
        let Read::Current { row, source } = &self.0 else {
            return Err(PlacementAdmissionRefusal::Unavailable);
        };
        if &row.scope != scope {
            return Err(PlacementAdmissionRefusal::WrongScope);
        }
        let lease = match &row.ownership {
            Ownership::Unassigned => {
                return Err(PlacementAdmissionRefusal::Vacant { last_issued: None });
            }
            Ownership::Vacant(last) => {
                return Err(PlacementAdmissionRefusal::Vacant {
                    last_issued: Some(*last),
                });
            }
            Ownership::Held(lease) => lease,
        };
        if lease.holder() != holder {
            return Err(PlacementAdmissionRefusal::WrongHost {
                expected: Box::new(lease.holder().clone()),
                actual: Box::new(holder.clone()),
            });
        }
        if row.now >= lease.expires_at() {
            return Err(PlacementAdmissionRefusal::Expired {
                at: lease.expires_at(),
            });
        }
        let grant = self.grant().map_err(|refusal| match refusal {
            FenceRefusal::Unavailable => PlacementAdmissionRefusal::Unavailable,
            FenceRefusal::WrongScope => PlacementAdmissionRefusal::WrongScope,
            FenceRefusal::Vacant { last_issued } => {
                PlacementAdmissionRefusal::Vacant { last_issued }
            }
            FenceRefusal::Expired { at } => PlacementAdmissionRefusal::Expired { at },
            FenceRefusal::WrongHolder => PlacementAdmissionRefusal::WrongHost {
                expected: Box::new(lease.holder().clone()),
                actual: Box::new(holder.clone()),
            },
            FenceRefusal::Epoch(_) => PlacementAdmissionRefusal::StaleEpoch {
                expected: epoch_fence,
                offered: lease.epoch(),
            },
        })?;
        match source {
            Source::Open(claim) if claim == grant.claim() => {}
            Source::Frozen(freeze) if freeze.source() == grant.claim() => {
                return Err(PlacementAdmissionRefusal::Frozen(freeze.id()));
            }
            Source::Open(_) | Source::Frozen(_) => {
                return Err(PlacementAdmissionRefusal::WrongGate);
            }
            Source::Unavailable => {
                return Err(PlacementAdmissionRefusal::GateUnavailable);
            }
        }
        if !epoch_fence.matches(grant.claim().epoch) {
            return Err(PlacementAdmissionRefusal::StaleEpoch {
                expected: epoch_fence,
                offered: grant.claim().epoch,
            });
        }
        Ok(grant)
    }
}
