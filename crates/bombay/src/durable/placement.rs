//! Checked reservations and observations supplied by the placement authority.

use core::convert::Infallible;
use core::error::Error;
use core::future::{Future, ready};
use core::num::NonZeroU64;

use crate::domain::placement::PeerOwnershipObservation;
use crate::domain::placement::{MigrationAttempt, PeerHealth, SourceGate};
use crate::ports::identity::ProtocolName;

use super::HostingEpoch;

pub use crate::domain::placement::{
    AdmissionRefusal, Affinity, AuthorityView, Candidacy, Candidate, Durability,
    EligibilityRefusal, FamilyPolicy, FenceRefusal, Holder, Lease, MigrationId, Ownership,
    PlacementClaim, PlacementGrant, PlacementMode, PlacementPolicy, PlacementRefusal,
    PlacementRequest, PlacementScope, ReplicationMode, Resources,
};
pub use crate::ports::identity::AuthorityTime;

#[cfg(test)]
#[path = "../../tests/durable_whitebox/placement.rs"]
mod tests;

/// The exact scope and authenticated holder requesting a writer reservation.
pub struct AssignmentRequest<'scope, Id> {
    pub id: &'scope Id,
    pub scope: &'scope PlacementScope,
    pub family: &'scope ProtocolName,
    pub holder: &'scope Holder,
}

/// The authority that reserves, observes and confirms an assigned writer.
pub trait Assignments<Id>: Send + Sync + 'static {
    type Error: Error + Send + Sync + 'static;

    /// Resolve the family's stable actor row name without consulting live placement.
    ///
    /// # Errors
    /// Returns the owner's error resolving its configured identity.
    fn placement(
        &self,
        _id: &Id,
    ) -> Result<Option<crate::ports::identity::ScopedActorId>, Self::Error> {
        Ok(None)
    }

    /// Reserve a successor for the authenticated scope selected by this identity.
    ///
    /// The reservation owner must establish availability, candidate eligibility
    /// and permission to take over this source before granting a reservation.
    /// A frozen source can be replaced by the successor authorized for that
    /// freeze. A reservation alone does not permit writing.
    fn reserve(
        &self,
        request: AssignmentRequest<'_, Id>,
    ) -> impl Future<Output = Result<Assignment, Self::Error>> + Send;
    fn observe(
        &self,
        claim: &PlacementClaim,
    ) -> impl Future<Output = Result<PlacementRead, Self::Error>> + Send;
    /// Publish the exact pending reservation after its store transfer is acknowledged.
    ///
    /// The authority checks its saved scope, predecessor and target session before
    /// publishing. Recovery of a lost acknowledgement resolves that same reservation.
    fn confirm(
        &self,
        assignment: Assignment,
        epoch: HostingEpoch,
    ) -> impl Future<Output = Result<PlacementClaim, Self::Error>> + Send;
}

impl<Id: Sync> Assignments<Id> for Infallible {
    type Error = Infallible;

    fn reserve(
        &self,
        _: AssignmentRequest<'_, Id>,
    ) -> impl Future<Output = Result<Assignment, Self::Error>> + Send {
        ready(Err(*self))
    }

    fn observe(
        &self,
        _: &PlacementClaim,
    ) -> impl Future<Output = Result<PlacementRead, Self::Error>> + Send {
        ready(Err(*self))
    }

    fn confirm(
        &self,
        _: Assignment,
        _: HostingEpoch,
    ) -> impl Future<Output = Result<PlacementClaim, Self::Error>> + Send {
        ready(Err(*self))
    }
}

/// A proposal checked against the existing authority row and its installed epoch.
#[derive(Clone, Debug)]
pub struct Assignment {
    prior: Option<HostingEpoch>,
    source: Option<Holder>,
    family: ProtocolName,
    target: PlacementGrant,
    proposed: Ownership,
    now: AuthorityTime,
}

#[derive(Debug)]
pub enum AssignmentError<'input> {
    Authority(PlacementRefusal<'input>),
    Fence(FenceRefusal),
    AssignmentRequired,
    DurableFamilyRequired,
    InboxEpoch {
        expected: Option<HostingEpoch>,
        observed: Option<HostingEpoch>,
    },
}

impl Assignment {
    /// Check candidacy and the exact predecessor before reserving a successor.
    ///
    /// # Errors
    /// Returns the authority refusal or the conflicting predecessor.
    pub fn new<'input>(
        view: &AuthorityView<'_>,
        request: PlacementRequest<'input>,
        observed: Option<HostingEpoch>,
    ) -> Result<Self, AssignmentError<'input>> {
        let (PlacementRequest::Acquire(candidacy)
        | PlacementRequest::Supersede {
            replacement: candidacy,
            ..
        }) = &request
        else {
            return Err(AssignmentError::AssignmentRequired);
        };
        if candidacy.policy.family.durability != Durability::Durable {
            return Err(AssignmentError::DurableFamilyRequired);
        }
        let family = candidacy.policy.family.protocol.clone();
        let AuthorityView::Current {
            scope,
            ownership,
            now,
        } = *view
        else {
            return Err(AssignmentError::Fence(FenceRefusal::Unavailable));
        };
        let proposed = view.decide(request).map_err(AssignmentError::Authority)?;
        let (prior, source) = match ownership {
            Ownership::Unassigned => (None, None),
            Ownership::Vacant(epoch) => (Some(*epoch), None),
            Ownership::Held(lease) => (Some(lease.epoch()), Some(lease.holder().clone())),
        };
        if prior != observed {
            return Err(AssignmentError::InboxEpoch {
                expected: prior,
                observed,
            });
        }
        let target = AuthorityView::Current {
            scope,
            ownership: &proposed,
            now,
        }
        .grant()
        .map_err(AssignmentError::Fence)?;
        Ok(Self {
            prior,
            source,
            family,
            target,
            proposed,
            now,
        })
    }

    #[must_use]
    pub const fn prior(&self) -> Option<HostingEpoch> {
        self.prior
    }

    #[must_use]
    pub const fn source(&self) -> Option<&Holder> {
        self.source.as_ref()
    }

    #[must_use]
    pub fn target(&self) -> &PlacementClaim {
        self.target.claim()
    }

    pub(super) const fn family(&self) -> &ProtocolName {
        &self.family
    }

    pub(super) fn continuity(&self, health: PeerHealth) -> PeerHealth {
        let target = self.target();
        health
            .observe_ownership(
                &AuthorityView::Current {
                    scope: &target.scope,
                    ownership: &self.proposed,
                    now: self.now,
                },
                SourceGate::Open(target),
            )
            .health
    }

    /// Consume the reservation after matching the inbox's acknowledged epoch.
    ///
    /// The authority supplies the acknowledgement of this reservation's stream and
    /// predecessor. The published claim always names the reserved scope and target.
    ///
    /// # Errors
    /// Returns the original reservation if the epoch belongs to another transfer.
    pub fn confirm(self, epoch: HostingEpoch) -> Result<ConfirmedAssignment, Box<Self>> {
        if self.target.claim().epoch == epoch {
            Ok(ConfirmedAssignment {
                claim: self.target.into_claim(),
                ownership: self.proposed,
            })
        } else {
            Err(Box::new(self))
        }
    }
}

/// The exact row and target the placement authority can publish after transfer.
pub struct ConfirmedAssignment {
    pub claim: PlacementClaim,
    pub ownership: Ownership,
}

/// One coherent authority observation for an exact placement scope.
pub struct PlacementRow {
    pub scope: PlacementScope,
    pub ownership: Ownership,
    pub now: AuthorityTime,
}

enum Source {
    Open(PlacementClaim),
    Frozen(SourceFreeze),
    Unavailable,
}

#[expect(
    clippy::large_enum_variant,
    reason = "the current row stays owned without an allocation for each admission observation"
)]
enum Read {
    Current { row: PlacementRow, source: Source },
    Unavailable,
}

/// An owned placement observation. It grants no authority.
pub struct PlacementRead(Read);

#[derive(Debug, Eq, PartialEq)]
pub enum PlacementReadError {
    WrongScope,
    SameHolder,
}

/// One migration freezing the exact source while a target is prepared.
pub struct SourceFreeze(MigrationAttempt);

impl SourceFreeze {
    /// # Errors
    /// Returns an error if the target is the source holder.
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
}

impl PlacementRead {
    /// # Errors
    /// Returns an error if the source belongs to another scope.
    pub fn open(row: PlacementRow, source: PlacementClaim) -> Result<Self, PlacementReadError> {
        if row.scope != source.scope {
            return Err(PlacementReadError::WrongScope);
        }
        Ok(Self(Read::Current {
            row,
            source: Source::Open(source),
        }))
    }

    /// # Errors
    /// Returns an error if the freeze belongs to another scope.
    pub fn frozen(row: PlacementRow, freeze: SourceFreeze) -> Result<Self, PlacementReadError> {
        if row.scope != freeze.0.source.scope {
            return Err(PlacementReadError::WrongScope);
        }
        Ok(Self(Read::Current {
            row,
            source: Source::Frozen(freeze),
        }))
    }

    #[must_use]
    pub const fn source_unavailable(row: PlacementRow) -> Self {
        Self(Read::Current {
            row,
            source: Source::Unavailable,
        })
    }

    #[must_use]
    pub const fn unavailable() -> Self {
        Self(Read::Unavailable)
    }

    /// Check this read against the writer's retained continuity at admission or submission.
    pub(super) fn check(&self, health: PeerHealth) -> PeerOwnershipObservation {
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
}
