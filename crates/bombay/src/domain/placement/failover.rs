use std::cmp::Ordering;
use std::num::NonZeroU64;
use std::sync::Arc;

use crate::domain::auth::{AuthorityTime, DeploymentId};

use super::{
    AuthorityView, FenceRefusal, Holder, Lease, Ownership, OwnershipEpoch, PlacementClaim,
    PlacementScope,
};

pub(super) mod migration;
pub(super) mod restore;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PeerContact {
    Reachable,
    Suspected,
    Unreachable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OwnershipLoss {
    LeaseExpired { at: AuthorityTime },
    Released,
    Superseded { newer: OwnershipEpoch },
}

#[must_use]
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum PeerHealthState {
    Contact(PeerContact),
    LeaseEnded(OwnershipLoss),
    ConfirmedRetired,
}

#[must_use]
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum PeerFollowUp {
    Monitor,
    ProbeAndCheckAuthority,
    RepairRouteAndCheckAuthority,
    ReconcilePriorWork,
    RetainRetirementAndCheckAuthority,
    ReconcileAuthority,
}

#[must_use]
pub(crate) struct PeerHealth {
    claim: Arc<PlacementClaim>,
    contact: PeerContact,
    loss: Option<OwnershipLoss>,
    conflict: Option<OwnershipEpoch>,
    highest: Option<OwnershipObservation>,
    retirement: PeerRetirement,
}

struct AuthorityObservation {
    fence: Result<(), FenceRefusal>,
    continuity: Result<(), AuthorityConflict>,
}

#[derive(Clone, Copy)]
struct AuthorityConflict;

struct OwnershipObservation {
    now: AuthorityTime,
    row: ObservedOwnership,
}

enum ObservedOwnership {
    Held(Lease),
    Vacant(OwnershipEpoch),
}

impl OwnershipObservation {
    fn epoch(&self) -> OwnershipEpoch {
        match &self.row {
            ObservedOwnership::Held(lease) => lease.epoch(),
            ObservedOwnership::Vacant(epoch) => *epoch,
        }
    }

    fn refresh(
        &mut self,
        lease: Option<&Lease>,
        now: AuthorityTime,
    ) -> Result<(), AuthorityConflict> {
        match (&mut self.row, lease) {
            (ObservedOwnership::Held(retained), Some(lease))
                if retained.holder() == lease.holder()
                    && retained.expires_at() <= lease.expires_at()
                    && (retained.check_expiry(self.now).is_ok()
                        || retained.expires_at() == lease.expires_at()) =>
            {
                retained.retain_expiry(lease);
            }
            (_, None) => self.row = ObservedOwnership::Vacant(self.epoch()),
            _ => return Err(AuthorityConflict),
        }
        self.now = now;
        Ok(())
    }

    fn permits(&self, replacement: &PlacementClaim) -> bool {
        match replacement.epoch.cmp(&self.epoch()) {
            Ordering::Less => false,
            Ordering::Equal => matches!(
                &self.row,
                ObservedOwnership::Held(lease)
                    if lease.holder() == &replacement.holder && lease.check_expiry(self.now).is_ok()
            ),
            Ordering::Greater => true,
        }
    }
}

enum PeerRetirement {
    Unknown,
    Confirmed,
}

#[derive(Clone, Copy)]
pub(crate) enum RetirementEvidence {
    Incomplete,
    Joined,
}

#[derive(Clone, Copy)]
pub(crate) enum PeerObservation {
    Contact(PeerContact),
    Retirement(RetirementEvidence),
}

#[derive(Clone, Copy)]
pub(crate) struct PeerReport<'report> {
    pub deployment: &'report DeploymentId,
    pub holder: &'report Holder,
    pub observation: PeerObservation,
}

#[must_use]
pub(crate) struct PeerObservationResult {
    pub health: PeerHealth,
    pub result: Result<(), PeerReportRefusal>,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum PeerReportRefusal {
    WrongDeployment,
    WrongHolder,
    IncompleteRetirement,
}

#[must_use]
pub(crate) struct PeerOwnershipObservation {
    pub health: PeerHealth,
    pub restriction: LeaseLossRestriction,
}

#[must_use]
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum LeaseLossRestriction {
    Admit,
    Blocked {
        reason: AdmissionRefusal,
        authority: Result<(), FenceRefusal>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdmissionRefusal {
    AuthorityRegression,
    LeaseEnded,
    Retired,
    Authority,
    Frozen(MigrationId),
    GateUnavailable,
    WrongGate,
}

impl PeerHealth {
    pub(crate) fn new(claim: impl Into<Arc<PlacementClaim>>) -> Self {
        Self {
            claim: claim.into(),
            contact: PeerContact::Suspected,
            loss: None,
            conflict: None,
            highest: None,
            retirement: PeerRetirement::Unknown,
        }
    }

    pub(crate) fn observe(mut self, report: PeerReport<'_>) -> PeerObservationResult {
        let result = if report.deployment != &self.claim.scope.deployment {
            Err(PeerReportRefusal::WrongDeployment)
        } else if report.holder != &self.claim.holder {
            Err(PeerReportRefusal::WrongHolder)
        } else {
            match report.observation {
                PeerObservation::Contact(contact) => {
                    self.contact = contact;
                    Ok(())
                }
                PeerObservation::Retirement(RetirementEvidence::Joined) => {
                    self.retirement = PeerRetirement::Confirmed;
                    Ok(())
                }
                PeerObservation::Retirement(RetirementEvidence::Incomplete) => {
                    Err(PeerReportRefusal::IncompleteRetirement)
                }
            }
        };
        PeerObservationResult {
            health: self,
            result,
        }
    }

    pub(crate) fn observe_ownership(
        mut self,
        authority: &AuthorityView<'_>,
        gate: SourceGate<'_>,
    ) -> PeerOwnershipObservation {
        let AuthorityObservation { fence, .. } = self.record_authority(authority);
        let reason = if self.conflict.is_some() {
            AdmissionRefusal::AuthorityRegression
        } else if self.loss.is_some() {
            AdmissionRefusal::LeaseEnded
        } else if matches!(self.retirement, PeerRetirement::Confirmed) {
            AdmissionRefusal::Retired
        } else if fence.is_err() {
            AdmissionRefusal::Authority
        } else {
            match gate {
                SourceGate::Open(claim) if claim == self.claim.as_ref() => {
                    return PeerOwnershipObservation {
                        health: self,
                        restriction: LeaseLossRestriction::Admit,
                    };
                }
                SourceGate::Frozen(attempt) if attempt.source == *self.claim => {
                    AdmissionRefusal::Frozen(attempt.id)
                }
                SourceGate::Open(_) | SourceGate::Frozen(_) => AdmissionRefusal::WrongGate,
                SourceGate::Unavailable => AdmissionRefusal::GateUnavailable,
            }
        };
        PeerOwnershipObservation {
            health: self,
            restriction: LeaseLossRestriction::Blocked {
                reason,
                authority: fence,
            },
        }
    }

    pub(crate) fn contact(&self) -> PeerContact {
        self.contact
    }

    pub(crate) fn loss(&self) -> Option<OwnershipLoss> {
        self.loss
    }

    pub(crate) fn state(&self) -> PeerHealthState {
        if matches!(self.retirement, PeerRetirement::Confirmed) {
            PeerHealthState::ConfirmedRetired
        } else if let Some(loss) = self.loss {
            PeerHealthState::LeaseEnded(loss)
        } else {
            PeerHealthState::Contact(self.contact)
        }
    }

    pub(crate) fn follow_up(&self) -> PeerFollowUp {
        if self.conflict.is_some() {
            return PeerFollowUp::ReconcileAuthority;
        }
        match self.state() {
            PeerHealthState::Contact(contact) => match contact {
                PeerContact::Reachable => PeerFollowUp::Monitor,
                PeerContact::Suspected => PeerFollowUp::ProbeAndCheckAuthority,
                PeerContact::Unreachable => PeerFollowUp::RepairRouteAndCheckAuthority,
            },
            PeerHealthState::LeaseEnded(_) => PeerFollowUp::ReconcilePriorWork,
            PeerHealthState::ConfirmedRetired => PeerFollowUp::RetainRetirementAndCheckAuthority,
        }
    }

    fn record_authority(&mut self, view: &AuthorityView<'_>) -> AuthorityObservation {
        let fence = view.check(&self.claim);
        let continuity = match *view {
            AuthorityView::Current {
                scope,
                ownership,
                now,
            } if scope == &self.claim.scope => self.record_ownership(ownership, now, &fence),
            _ => Ok(()),
        };
        if continuity.is_err() {
            self.conflict = Some(
                self.highest
                    .as_ref()
                    .map_or(self.claim.epoch, OwnershipObservation::epoch),
            );
        }
        AuthorityObservation { fence, continuity }
    }

    fn record_ownership(
        &mut self,
        ownership: &Ownership,
        now: AuthorityTime,
        fence: &Result<(), FenceRefusal>,
    ) -> Result<(), AuthorityConflict> {
        let (epoch, lease) = match ownership {
            Ownership::Unassigned => return Err(AuthorityConflict),
            Ownership::Vacant(epoch) => (*epoch, None),
            Ownership::Held(lease) => (lease.epoch(), Some(lease)),
        };
        if epoch < self.claim.epoch || matches!(fence, Err(FenceRefusal::WrongHolder)) {
            return Err(AuthorityConflict);
        }
        match &mut self.highest {
            Some(seen) if now < seen.now || epoch < seen.epoch() => return Err(AuthorityConflict),
            Some(seen) if epoch == seen.epoch() => seen.refresh(lease, now)?,
            _ => {
                let row = lease.map_or(ObservedOwnership::Vacant(epoch), |lease| {
                    ObservedOwnership::Held(lease.clone())
                });
                self.highest = Some(OwnershipObservation { now, row });
            }
        }
        self.loss = self.loss.or(match fence {
            _ if epoch > self.claim.epoch => Some(OwnershipLoss::Superseded { newer: epoch }),
            Err(FenceRefusal::Expired { at }) => Some(OwnershipLoss::LeaseExpired { at: *at }),
            Err(FenceRefusal::Vacant { .. }) => Some(OwnershipLoss::Released),
            _ => None,
        });
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, PartialOrd, Ord)]
pub struct MigrationId(NonZeroU64);

impl MigrationId {
    #[must_use]
    pub const fn new(id: NonZeroU64) -> Self {
        Self(id)
    }

    #[must_use]
    pub fn get(self) -> NonZeroU64 {
        self.0
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct MigrationAttempt {
    pub id: MigrationId,
    pub source: PlacementClaim,
    pub target: Holder,
}

#[derive(Clone, Copy)]
pub(crate) enum SourceGate<'source> {
    Open(&'source PlacementClaim),
    Frozen(&'source MigrationAttempt),
    Unavailable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VolatileState {
    Abandoned,
    Lost,
}

#[derive(Clone, Copy)]
pub(crate) enum VolatileLossEvidence<'claim> {
    Unproven,
    Destroyed(&'claim PlacementClaim),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum VolatileLossPolicy {
    Reinitialize,
    ApplicationRecovery,
    Unrecoverable,
}

#[must_use]
pub(crate) struct VolatileDecision<'claim> {
    pub watch: PeerHealth,
    pub prior_fence: Result<(), FenceRefusal>,
    pub result: Result<VolatileRecovery<'claim>, VolatileRefusal>,
}

#[must_use]
#[derive(Debug)]
pub(crate) struct VolatileRecovery<'claim> {
    replacement: &'claim PlacementClaim,
    policy: VolatileLossPolicy,
    prior: VolatileState,
}

#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VolatileRefusal {
    WrongScope,
    SameHolder,
    AuthorityConflict,
    PriorLeaseUnresolved,
    ReplacementEpoch,
    ReplacementFence(FenceRefusal),
    WrongLossEvidence,
}

#[derive(Clone, Copy)]
pub(crate) enum AcquireIntent<'input> {
    Acquire,
    Supersede(&'input PlacementClaim),
}

/// What the pre-acquire read says about the prior incarnation (`FAIL-04`).
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum VolatilePrior {
    /// No incarnation can still hold state: the row is `Unassigned` or `Vacant` (released).
    Fresh { last_issued: Option<OwnershipEpoch> },
    /// A lease on the row, held by any holder including this host, has expired, or is being
    /// superseded by an exact `Supersede`.
    Failover { prior: PlacementClaim },
}

/// The prior incarnation as bound to the issued grant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PriorIdentity {
    Known(PlacementClaim),
    /// The issued epoch skipped the predicted successor, so an unknown holder intervened.
    Unidentified {
        expected: Option<OwnershipEpoch>,
        granted: OwnershipEpoch,
    },
}

#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum BoundPrior {
    Fresh,
    Failover(PriorIdentity),
}

#[must_use]
#[derive(Debug, Eq, PartialEq)]
pub enum PriorRefusal {
    Unavailable,
    WrongScope,
    /// A live lease, held by any holder including this host. No `acquire` is attempted, so a
    /// release inside the observe-to-acquire window can never be bound as a failover; the next
    /// attempt reads `Vacant` or a lapse.
    Occupied {
        lease: Box<PlacementClaim>,
        expires_at: AuthorityTime,
    },
}

impl VolatilePrior {
    /// Classify the row read before `acquire`; a live lease is refused before any epoch is spent.
    pub(crate) fn classify(
        authority: &AuthorityView<'_>,
        scope: &PlacementScope,
        intent: AcquireIntent<'_>,
    ) -> Result<Self, PriorRefusal> {
        let AuthorityView::Current {
            scope: row_scope,
            ownership,
            now,
        } = *authority
        else {
            return Err(PriorRefusal::Unavailable);
        };
        if row_scope != scope
            || matches!(intent, AcquireIntent::Supersede(expected) if &expected.scope != scope)
        {
            return Err(PriorRefusal::WrongScope);
        }
        let lease = match ownership {
            Ownership::Unassigned => return Ok(Self::Fresh { last_issued: None }),
            Ownership::Vacant(epoch) => {
                return Ok(Self::Fresh {
                    last_issued: Some(*epoch),
                });
            }
            Ownership::Held(lease) => lease,
        };
        let prior = PlacementClaim {
            scope: scope.clone(),
            holder: lease.holder().clone(),
            epoch: lease.epoch(),
        };
        match intent {
            AcquireIntent::Supersede(expected) if expected == &prior => {
                Ok(Self::Failover { prior })
            }
            AcquireIntent::Acquire | AcquireIntent::Supersede(_)
                if lease.check_expiry(now).is_err() =>
            {
                Ok(Self::Failover { prior })
            }
            AcquireIntent::Acquire | AcquireIntent::Supersede(_) => Err(PriorRefusal::Occupied {
                lease: Box::new(prior),
                expires_at: lease.expires_at(),
            }),
        }
    }

    /// Bind to the grant actually issued, which is `last_issued.checked_next()` or `1`.
    pub(crate) fn bind(self, replacement: &PlacementClaim) -> BoundPrior {
        let granted = replacement.epoch;
        match self {
            Self::Fresh { last_issued } => {
                let expected = last_issued
                    .map_or(Some(OwnershipEpoch::new(NonZeroU64::MIN)), |last| {
                        last.checked_next()
                    });
                if expected == Some(granted) {
                    BoundPrior::Fresh
                } else {
                    BoundPrior::Failover(PriorIdentity::Unidentified { expected, granted })
                }
            }
            Self::Failover { prior } => {
                let expected = prior.epoch.checked_next();
                BoundPrior::Failover(if expected == Some(granted) {
                    PriorIdentity::Known(prior)
                } else {
                    PriorIdentity::Unidentified { expected, granted }
                })
            }
        }
    }
}

impl VolatileLossPolicy {
    /// One decision for every bound prior; the replacement's holder is the local host.
    ///
    /// A same-holder `Known` prior is this host's own lapsed lease, which no live incarnation of
    /// this process holds, so it is the one deliberate exception to `recover`'s `SameHolder`
    /// refusal. Every accepted prior is `Abandoned`.
    pub(crate) fn decide_prior<'claim>(
        self,
        prior: &PriorIdentity,
        replacement: &'claim PlacementClaim,
        authority: &AuthorityView<'_>,
    ) -> Result<VolatileRecovery<'claim>, VolatileRefusal> {
        match prior {
            PriorIdentity::Known(prior) if prior.holder != replacement.holder => {
                return self
                    .decide(
                        PeerHealth::new(prior.clone()),
                        replacement,
                        authority,
                        VolatileLossEvidence::Unproven,
                    )
                    .result;
            }
            PriorIdentity::Known(prior) => {
                if prior.scope != replacement.scope {
                    return Err(VolatileRefusal::WrongScope);
                }
                authority
                    .check(replacement)
                    .map_err(VolatileRefusal::ReplacementFence)?;
                if replacement.epoch <= prior.epoch {
                    return Err(VolatileRefusal::ReplacementEpoch);
                }
            }
            PriorIdentity::Unidentified { expected, granted } => {
                if replacement.epoch != *granted
                    || !expected.is_some_and(|predicted| *granted > predicted)
                {
                    return Err(VolatileRefusal::ReplacementEpoch);
                }
                authority
                    .check(replacement)
                    .map_err(VolatileRefusal::ReplacementFence)?;
            }
        }
        Ok(VolatileRecovery {
            replacement,
            policy: self,
            prior: VolatileState::Abandoned,
        })
    }

    pub(crate) fn decide<'claim>(
        self,
        mut prior: PeerHealth,
        replacement: &'claim PlacementClaim,
        authority: &AuthorityView<'_>,
        evidence: VolatileLossEvidence<'_>,
    ) -> VolatileDecision<'claim> {
        let observation = prior.record_authority(authority);
        let result = self.recover(
            &prior,
            replacement,
            authority,
            evidence,
            observation.continuity,
        );
        VolatileDecision {
            watch: prior,
            prior_fence: observation.fence,
            result,
        }
    }

    fn recover<'claim>(
        self,
        watch: &PeerHealth,
        replacement: &'claim PlacementClaim,
        authority: &AuthorityView<'_>,
        evidence: VolatileLossEvidence<'_>,
        continuity: Result<(), AuthorityConflict>,
    ) -> Result<VolatileRecovery<'claim>, VolatileRefusal> {
        if replacement.scope != watch.claim.scope {
            return Err(VolatileRefusal::WrongScope);
        }
        if replacement.holder == watch.claim.holder {
            return Err(VolatileRefusal::SameHolder);
        }
        if continuity.is_err()
            || watch
                .conflict
                .is_some_and(|through| replacement.epoch <= through)
        {
            return Err(VolatileRefusal::AuthorityConflict);
        }
        let (Some(_), Some(seen)) = (watch.loss, &watch.highest) else {
            return Err(VolatileRefusal::PriorLeaseUnresolved);
        };
        // The retained row is either closed at the source epoch or newer.
        if !seen.permits(replacement) {
            return Err(VolatileRefusal::ReplacementEpoch);
        }
        authority
            .check(replacement)
            .map_err(VolatileRefusal::ReplacementFence)?;
        let prior = match evidence {
            VolatileLossEvidence::Unproven => VolatileState::Abandoned,
            VolatileLossEvidence::Destroyed(claim) if claim == watch.claim.as_ref() => {
                VolatileState::Lost
            }
            VolatileLossEvidence::Destroyed(_) => return Err(VolatileRefusal::WrongLossEvidence),
        };
        Ok(VolatileRecovery {
            replacement,
            policy: self,
            prior,
        })
    }
}

impl<'claim> VolatileRecovery<'claim> {
    pub(crate) fn replacement(&self) -> &'claim PlacementClaim {
        self.replacement
    }

    pub(crate) fn policy(&self) -> VolatileLossPolicy {
        self.policy
    }

    pub(crate) fn prior(&self) -> VolatileState {
        self.prior
    }
}
