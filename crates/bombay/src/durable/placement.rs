//! Checked reservations and observations supplied by the placement authority.

use core::convert::Infallible;
use core::error::Error;
use core::future::{Future, ready};

use crate::domain::placement::{PeerHealth, SourceGate};
use crate::local::placement_memory::InMemoryPlacementAuthority;
use crate::ports::identity::ProtocolName;
use crate::ports::placement::{MembershipPolicy, MembershipRefusal, OwnershipEpoch};

use super::HostingEpoch;

pub use crate::domain::placement::{
    AdmissionRefusal, Affinity, AuthorityView, Candidacy, Candidate, Durability,
    EligibilityRefusal, FamilyPolicy, FenceRefusal, Holder, Lease, MigrationId, Ownership,
    PlacementClaim, PlacementGrant, PlacementMode, PlacementPolicy, PlacementRefusal,
    PlacementRequest, PlacementScope, ReplicationMode, Resources,
};
pub use crate::ports::identity::AuthorityTime;
pub use crate::ports::placement::{
    PlacementRead, PlacementReadError, PlacementRow, PlannedHandoff, SourceFreeze,
};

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
    /// While a frozen source's lease is live, only the freeze's target may replace
    /// it, and only after the source's quiescence is recorded; that reservation is
    /// planned and is built with [`Assignment::planned`]. A reservation alone does
    /// not permit writing.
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
    /// The authority checks its saved scope, predecessor, target session and planned
    /// handoff before publishing; it saves a planned reservation's
    /// [`Assignment::handoff`] at reserve time and records that saved handoff as the
    /// cutover, never the offered one. Recovery of a lost acknowledgement resolves
    /// that same reservation.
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
    handoff: Option<PlannedHandoff>,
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
    /// A planned handoff names a source other than the live claim the request supersedes.
    HandoffSourceMismatch,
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
            handoff: None,
        })
    }

    /// Check a target reservation that binds `handoff` (`FAIL-07`): the request must supersede
    /// exactly `handoff.source`, so a lapse acquisition cannot carry a handoff.
    ///
    /// # Errors
    /// Returns [`AssignmentError::HandoffSourceMismatch`], or any refusal of [`Self::new`].
    pub fn planned<'input>(
        view: &AuthorityView<'_>,
        request: PlacementRequest<'input>,
        observed: Option<HostingEpoch>,
        handoff: PlannedHandoff,
    ) -> Result<Self, AssignmentError<'input>> {
        let PlacementRequest::Supersede { expected, .. } = &request else {
            return Err(AssignmentError::HandoffSourceMismatch);
        };
        if **expected != handoff.source {
            return Err(AssignmentError::HandoffSourceMismatch);
        }
        Self::new(view, request, observed).map(|assignment| Self {
            handoff: Some(handoff),
            ..assignment
        })
    }

    /// The planned handoff this reservation binds, if it is a planned target reservation.
    #[must_use]
    pub const fn handoff(&self) -> Option<&PlannedHandoff> {
        self.handoff.as_ref()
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

/// Typed error returned by [`InMemoryPlacementAuthority`] when serving
/// durable two-phase [`Assignments`] (`PLACE-07`).
#[must_use]
#[derive(Debug, thiserror::Error)]
pub enum InMemoryAssignmentError {
    #[error("node session refused by cluster membership policy: {0:?}")]
    Membership(MembershipRefusal),
    #[error("placement authority capacity exhausted")]
    CapacityExhausted,
    #[error("another durable placement transfer is already pending for this scope")]
    TransferPending,
    #[error("source holder is frozen for a different migration successor ({0:?})")]
    FrozenForOtherSuccessor(MigrationId),
    #[error("the frozen source has not recorded quiescence for migration {0:?}")]
    SourceNotQuiesced(MigrationId),
    #[error("migration {0:?} handed this holder's scope off and the successor lease is live")]
    HandedOff(MigrationId),
    #[error("the confirmed reservation's planned handoff differs from the pending one")]
    HandoffMismatch,
    #[error("placement candidacy refused: {0}")]
    CandidacyRefused(String),
    #[error(
        "confirmation did not match pending reservation (expected {expected:?}, offered {offered:?})"
    )]
    ConfirmationMismatch {
        expected: Option<OwnershipEpoch>,
        offered: OwnershipEpoch,
    },
    #[error("placement read construction failed")]
    ReadConstruction(#[source] PlacementReadError),
}

impl<Membership: MembershipPolicy> Assignments<String> for InMemoryPlacementAuthority<Membership> {
    type Error = InMemoryAssignmentError;

    fn reserve(
        &self,
        request: AssignmentRequest<'_, String>,
    ) -> impl Future<Output = Result<Assignment, Self::Error>> + Send {
        ready(self.reserve_durable(&request))
    }

    fn observe(
        &self,
        claim: &PlacementClaim,
    ) -> impl Future<Output = Result<PlacementRead, Self::Error>> + Send {
        ready(self.observe_durable(claim))
    }

    fn confirm(
        &self,
        assignment: Assignment,
        epoch: HostingEpoch,
    ) -> impl Future<Output = Result<PlacementClaim, Self::Error>> + Send {
        ready(self.confirm_durable(assignment, epoch))
    }
}
