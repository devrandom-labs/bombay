use std::num::NonZeroU64;

use crate::domain::auth::{
    AuthorityTime, DeploymentId, NodeAid, RuntimeSessionId, ScopedActorId, TenantId,
};
use crate::domain::durable::EpochMismatch;

use super::{Candidacy, EligibilityRefusal, OwnershipEpoch};

/// The storage key for one actor's writer slot.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct PlacementScope {
    pub deployment: DeploymentId,
    pub tenant: TenantId,
    pub actor: ScopedActorId,
}

/// A node and the exact runtime session that holds or requests its lease.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct Holder {
    pub node: NodeAid,
    pub runtime: RuntimeSessionId,
}

/// The complete writer fence to check against current authority.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlacementClaim {
    pub scope: PlacementScope,
    pub holder: Holder,
    pub epoch: OwnershipEpoch,
}

/// Receipt from a committed authority snapshot. Operations still check the current fence.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlacementGrant {
    claim: PlacementClaim,
    expires_at: AuthorityTime,
}

impl PlacementGrant {
    #[must_use]
    pub fn claim(&self) -> &PlacementClaim {
        &self.claim
    }

    #[must_use]
    pub fn into_claim(self) -> PlacementClaim {
        self.claim
    }

    #[must_use]
    pub fn expires_at(&self) -> AuthorityTime {
        self.expires_at
    }
}

/// A stored row or a proposed replacement awaiting authority commit.
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Ownership {
    /// Authority has proved that this slot has never issued an epoch.
    Unassigned,
    /// The slot is vacant and retains its last issued epoch.
    Vacant(OwnershipEpoch),
    Held(Lease),
}

/// The stored holder and generation with an exclusive expiry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Lease {
    holder: Holder,
    epoch: OwnershipEpoch,
    expires_at: AuthorityTime,
}

impl Lease {
    /// Reconstruct a row read from the trusted authority store.
    #[must_use]
    pub fn from_stored(holder: Holder, epoch: OwnershipEpoch, expires_at: NonZeroU64) -> Self {
        Self {
            holder,
            epoch,
            expires_at: AuthorityTime(expires_at.get()),
        }
    }

    #[must_use]
    pub fn holder(&self) -> &Holder {
        &self.holder
    }

    pub fn epoch(&self) -> OwnershipEpoch {
        self.epoch
    }

    #[must_use]
    pub fn expires_at(&self) -> AuthorityTime {
        self.expires_at
    }

    pub(super) fn retain_expiry(&mut self, observed: &Self) {
        self.expires_at = observed.expires_at;
    }

    pub(super) fn check_expiry(&self, now: AuthorityTime) -> Result<(), FenceRefusal> {
        if now < self.expires_at {
            Ok(())
        } else {
            Err(FenceRefusal::Expired {
                at: self.expires_at,
            })
        }
    }

    fn renew(
        &self,
        now: AuthorityTime,
        term: NonZeroU64,
    ) -> Result<Ownership, PlacementRefusal<'static>> {
        let expires_at = expiry(now, term).ok_or(PlacementRefusal::ExpiryOverflow)?;
        if expires_at <= self.expires_at {
            return Err(PlacementRefusal::ExpiryNotExtended {
                current: self.expires_at,
                proposed: expires_at,
            });
        }
        Ok(Ownership::Held(Self {
            holder: self.holder.clone(),
            epoch: self.epoch,
            expires_at,
        }))
    }
}

/// The authority interpreter supplies `Current` from one coherent observation.
/// State or clock continuity that cannot be established must yield `Unavailable`.
#[derive(Debug)]
pub enum AuthorityView<'row> {
    Unavailable,
    Current {
        scope: &'row PlacementScope,
        ownership: &'row Ownership,
        now: AuthorityTime,
    },
}

/// The interpreter authenticates and authorizes the scope and session before calling `decide`.
#[derive(Debug)]
pub enum PlacementRequest<'input> {
    Acquire(Candidacy<'input>),
    Supersede {
        expected: &'input PlacementClaim,
        replacement: Candidacy<'input>,
    },
    Renew {
        claim: &'input PlacementClaim,
        term: NonZeroU64,
    },
    Release(&'input PlacementClaim),
}

#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FenceRefusal {
    Unavailable,
    WrongScope,
    Vacant { last_issued: Option<OwnershipEpoch> },
    Epoch(EpochMismatch),
    WrongHolder,
    Expired { at: AuthorityTime },
}

#[must_use]
#[derive(Debug, Eq, PartialEq)]
pub enum PlacementRefusal<'input> {
    Fence(FenceRefusal),
    Held {
        epoch: OwnershipEpoch,
        expires_at: AuthorityTime,
    },
    SameHolder,
    Ineligible(EligibilityRefusal<'input>),
    EpochExhausted,
    ExpiryOverflow,
    ExpiryNotExtended {
        current: AuthorityTime,
        proposed: AuthorityTime,
    },
}

impl AuthorityView<'_> {
    /// Propose the next row. Only the authority interpreter can commit it.
    ///
    /// # Errors
    /// Returns a fence refusal if authority is unavailable or the offered claim
    /// fails its check. Acquisition can fail while a live lease exists, and
    /// supersession requires a different holder. Issuing a lease can fail on
    /// ineligible candidacy or epoch exhaustion. Lease expiry can overflow, and
    /// renewal must extend the current expiry.
    pub fn decide<'input>(
        &self,
        request: PlacementRequest<'input>,
    ) -> Result<Ownership, PlacementRefusal<'input>> {
        let Self::Current {
            scope,
            ownership,
            now,
        } = *self
        else {
            return Err(PlacementRefusal::Fence(FenceRefusal::Unavailable));
        };
        match request {
            PlacementRequest::Acquire(candidacy) => {
                let last_issued = match ownership {
                    Ownership::Unassigned => None,
                    Ownership::Vacant(epoch) => Some(*epoch),
                    Ownership::Held(lease) => {
                        if lease.check_expiry(now).is_ok() {
                            return Err(PlacementRefusal::Held {
                                epoch: lease.epoch,
                                expires_at: lease.expires_at,
                            });
                        }
                        Some(lease.epoch)
                    }
                };
                issue(scope, now, last_issued, &candidacy)
            }
            PlacementRequest::Supersede {
                expected,
                replacement,
            } => {
                let lease = ownership
                    .fenced_lease(scope, now, expected)
                    .map_err(PlacementRefusal::Fence)?;
                if replacement.candidate.holder == &lease.holder {
                    return Err(PlacementRefusal::SameHolder);
                }
                issue(scope, now, Some(lease.epoch), &replacement)
            }
            PlacementRequest::Renew { claim, term } => {
                let lease = ownership
                    .fenced_lease(scope, now, claim)
                    .map_err(PlacementRefusal::Fence)?;
                lease.renew(now, term)
            }
            PlacementRequest::Release(claim) => {
                let lease = ownership
                    .fenced_lease(scope, now, claim)
                    .map_err(PlacementRefusal::Fence)?;
                Ok(Ownership::Vacant(lease.epoch))
            }
        }
    }

    /// Read a live receipt from the committed observation.
    ///
    /// # Errors
    /// Returns a fence refusal if authority is unavailable, the slot has no
    /// holder, or the lease has expired.
    pub fn grant(&self) -> Result<PlacementGrant, FenceRefusal> {
        let Self::Current {
            scope,
            ownership,
            now,
        } = *self
        else {
            return Err(FenceRefusal::Unavailable);
        };
        let lease = ownership.lease()?;
        lease.check_expiry(now)?;
        Ok(PlacementGrant {
            claim: PlacementClaim {
                scope: scope.clone(),
                holder: lease.holder.clone(),
                epoch: lease.epoch,
            },
            expires_at: lease.expires_at,
        })
    }

    /// Verify the complete offered fence against the live committed row.
    ///
    /// # Errors
    /// Returns a fence refusal if authority is unavailable, the scope differs,
    /// the slot is vacant, the epoch or holder differs, or the lease has expired.
    pub fn check(&self, claim: &PlacementClaim) -> Result<(), FenceRefusal> {
        let Self::Current {
            scope,
            ownership,
            now,
        } = *self
        else {
            return Err(FenceRefusal::Unavailable);
        };
        ownership.fenced_lease(scope, now, claim).map(|_| ())
    }
}

impl Ownership {
    fn lease(&self) -> Result<&Lease, FenceRefusal> {
        match self {
            Self::Unassigned => Err(FenceRefusal::Vacant { last_issued: None }),
            Self::Vacant(epoch) => Err(FenceRefusal::Vacant {
                last_issued: Some(*epoch),
            }),
            Self::Held(lease) => Ok(lease),
        }
    }

    fn fenced_lease(
        &self,
        scope: &PlacementScope,
        now: AuthorityTime,
        claim: &PlacementClaim,
    ) -> Result<&Lease, FenceRefusal> {
        if scope != &claim.scope {
            return Err(FenceRefusal::WrongScope);
        }
        let lease = self.lease()?;
        claim
            .epoch
            .check(Some(lease.epoch))
            .map_err(FenceRefusal::Epoch)?;
        if claim.holder != lease.holder {
            return Err(FenceRefusal::WrongHolder);
        }
        lease.check_expiry(now)?;
        Ok(lease)
    }
}

fn issue<'input>(
    scope: &PlacementScope,
    now: AuthorityTime,
    last_issued: Option<OwnershipEpoch>,
    candidacy: &Candidacy<'input>,
) -> Result<Ownership, PlacementRefusal<'input>> {
    candidacy
        .eligible(&scope.actor)
        .map_err(PlacementRefusal::Ineligible)?;
    let epoch = match last_issued {
        None => OwnershipEpoch::new(NonZeroU64::MIN),
        Some(last) => last
            .checked_next()
            .ok_or(PlacementRefusal::EpochExhausted)?,
    };
    let expires_at =
        expiry(now, candidacy.policy.family.lease_term).ok_or(PlacementRefusal::ExpiryOverflow)?;
    Ok(Ownership::Held(Lease {
        holder: candidacy.candidate.holder.clone(),
        epoch,
        expires_at,
    }))
}

fn expiry(now: AuthorityTime, term: NonZeroU64) -> Option<AuthorityTime> {
    term.checked_add(now.0).map(|end| AuthorityTime(end.get()))
}
