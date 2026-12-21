//! Reservation guards and pure outbox machine decision evaluators for [`OutboxRelay`](super::OutboxRelay).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

use parking_lot::Mutex;

use super::OutboxRetryPolicy;
use super::config::build_publication_observation;
use crate::ports::outbox::{
    HostingEpoch, OutboxAuthority, OutboxClaimWrite, OutboxDecision, OutboxEvent, OutboxProgress,
    OutboxProgressWrite, OutboxRecord, OutboxRefusal, OutboxRelayMachine, OutboxTime,
    OwnedDeliveryToken, OwnedOutboxHead, OwnedStreamScope, PriorPublication, PublicationOutcome,
    ReconciliationObservation, ReconciliationOutcome,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AttemptSettlement {
    Pending,
    SettledEarly,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ActiveAttempt {
    InFlight {
        epoch: HostingEpoch,
        revision: u64,
        settlement: AttemptSettlement,
    },
    AwaitingAck {
        epoch: HostingEpoch,
        revision: u64,
        deadline: OutboxTime,
        inserted_seq: u64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum GuardDropPolicy {
    Remove,
    RestoreAwaiting {
        deadline: OutboxTime,
        inserted_seq: u64,
    },
    Disarmed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ScanWindow {
    FullOrigin { snapshot_seq: u64 },
    PartialPage,
}

pub(super) struct ActiveGuard {
    active: Arc<Mutex<BTreeMap<OwnedDeliveryToken, ActiveAttempt>>>,
    active_seq: Arc<AtomicU64>,
    token: OwnedDeliveryToken,
    epoch: HostingEpoch,
    drop_policy: GuardDropPolicy,
}

impl ActiveGuard {
    pub(super) fn new(
        active: Arc<Mutex<BTreeMap<OwnedDeliveryToken, ActiveAttempt>>>,
        active_seq: Arc<AtomicU64>,
        token: OwnedDeliveryToken,
        epoch: HostingEpoch,
        drop_policy: GuardDropPolicy,
    ) -> Self {
        Self {
            active,
            active_seq,
            token,
            epoch,
            drop_policy,
        }
    }

    pub(super) fn set_revision(&self, new_revision: u64) {
        let mut map = self.active.lock();
        if let Some(ActiveAttempt::InFlight {
            epoch, revision, ..
        }) = map.get_mut(&self.token)
            && *epoch == self.epoch
        {
            *revision = new_revision;
        }
    }

    pub(super) fn disarm_and_remove(mut self) {
        self.drop_policy = GuardDropPolicy::Disarmed;
        let mut map = self.active.lock();
        if matches!(
            map.get(&self.token),
            Some(ActiveAttempt::InFlight { epoch, .. }) if *epoch == self.epoch
        ) {
            map.remove(&self.token);
        }
    }

    pub(super) fn finish_awaiting(mut self, deadline: OutboxTime) {
        self.drop_policy = GuardDropPolicy::Disarmed;
        let inserted_seq = next_active_seq(&self.active_seq);
        let mut map = self.active.lock();
        if let Some(ActiveAttempt::InFlight {
            epoch,
            revision,
            settlement,
        }) = map.get(&self.token).copied()
            && epoch == self.epoch
        {
            match settlement {
                AttemptSettlement::SettledEarly => {
                    map.remove(&self.token);
                }
                AttemptSettlement::Pending => {
                    map.insert(
                        self.token.clone(),
                        ActiveAttempt::AwaitingAck {
                            epoch,
                            revision,
                            deadline,
                            inserted_seq,
                        },
                    );
                }
            }
        }
    }
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        let policy = self.drop_policy;
        if policy == GuardDropPolicy::Disarmed {
            return;
        }
        let mut map = self.active.lock();
        let Some(ActiveAttempt::InFlight {
            epoch,
            revision,
            settlement,
        }) = map.get(&self.token).copied()
        else {
            return;
        };
        if epoch != self.epoch {
            return;
        }
        match (policy, settlement) {
            (GuardDropPolicy::Remove | GuardDropPolicy::Disarmed, _)
            | (GuardDropPolicy::RestoreAwaiting { .. }, AttemptSettlement::SettledEarly) => {
                map.remove(&self.token);
            }
            (
                GuardDropPolicy::RestoreAwaiting {
                    deadline,
                    inserted_seq,
                },
                AttemptSettlement::Pending,
            ) => {
                map.insert(
                    self.token.clone(),
                    ActiveAttempt::AwaitingAck {
                        epoch,
                        revision,
                        deadline,
                        inserted_seq,
                    },
                );
            }
        }
    }
}

pub(super) fn next_active_seq(counter: &AtomicU64) -> u64 {
    match counter.try_update(AtomicOrdering::AcqRel, AtomicOrdering::Acquire, |current| {
        Some(current.saturating_add(1))
    }) {
        Ok(previous) => previous.saturating_add(1),
        Err(observed) => observed,
    }
}

pub(super) enum ReserveDecision {
    SkipInFlight,
    StillAwaitingAck,
    Reserved(ActiveGuard),
}

pub(super) enum ConfirmReservation {
    OwnedAwaiting(ActiveGuard),
    Unowned,
}

#[derive(Clone, Copy)]
pub(super) struct RelayContext<'a> {
    pub(super) origin: &'a OwnedStreamScope,
    pub(super) epoch: HostingEpoch,
    pub(super) now: OutboxTime,
    pub(super) retry: OutboxRetryPolicy,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct OriginCursor {
    pub(super) epoch: HostingEpoch,
    pub(super) token: OwnedDeliveryToken,
}

pub(super) fn is_stale_on_fence(
    entry_epoch: HostingEpoch,
    fenced_epoch: HostingEpoch,
    observed: Option<HostingEpoch>,
) -> bool {
    match observed {
        Some(current) => entry_epoch == fenced_epoch || entry_epoch < current,
        None => entry_epoch <= fenced_epoch,
    }
}

pub(super) fn evaluate_claim(
    ctx: RelayContext<'_>,
    record: &OutboxRecord,
) -> Result<ClaimOutcome, OutboxRefusal> {
    let intent_view = record.intent().as_intent();
    let head_view = record.head().as_head();
    let authority = OutboxAuthority::new(ctx.origin.as_scope(), Some(ctx.epoch));
    let machine = OutboxRelayMachine::new(&intent_view, ctx.epoch);
    match machine.decide(authority, &head_view, OutboxEvent::Claim { now: ctx.now }) {
        Ok(OutboxDecision::Claim(claim)) => Ok(ClaimOutcome::Claim(OutboxClaimWrite::from_claim(
            claim,
            record.attempts(),
        ))),
        Ok(OutboxDecision::Write(update)) => Ok(ClaimOutcome::Write(
            OutboxProgressWrite::from_update(update, record.attempts()),
        )),
        Ok(OutboxDecision::RetryAt(_)) => Ok(ClaimOutcome::NotDue),
        Ok(_) => Err(OutboxRefusal::WrongPhase {
            progress: record.head().progress(),
        }),
        Err(refusal) => Err(refusal),
    }
}

pub(super) fn evaluate_publication(
    ctx: RelayContext<'_>,
    record: &OutboxRecord,
    claim_write: &OutboxClaimWrite,
    outcome: PublicationOutcome,
) -> Result<PublicationDecision, OutboxRefusal> {
    let claimed_attempts = claim_write.next_attempts();
    let claimed_head = claim_write.next_head();
    let prior = match claim_write.next_progress() {
        OutboxProgress::Publishing(prior) => prior,
        _ => PriorPublication::NoUnresolvedAttempt,
    };
    let observation = build_publication_observation(
        record.intent().route(),
        prior,
        outcome,
        claimed_attempts,
        ctx.now,
        ctx.retry,
    );
    let intent_view = record.intent().as_intent();
    let head_view = claimed_head.as_head();
    let authority = OutboxAuthority::new(ctx.origin.as_scope(), Some(ctx.epoch));
    let machine = OutboxRelayMachine::new(&intent_view, ctx.epoch);
    match machine.decide(
        authority,
        &head_view,
        OutboxEvent::Publication {
            attempt: claimed_head.stamp().as_stamp(),
            observation,
        },
    ) {
        Ok(OutboxDecision::Write(update)) => Ok(PublicationDecision::Write(
            OutboxProgressWrite::from_update(update, claimed_attempts),
        )),
        Ok(OutboxDecision::AwaitAcknowledgement) => Ok(PublicationDecision::AwaitAck),
        Ok(_) => Err(OutboxRefusal::WrongPhase {
            progress: claimed_head.progress(),
        }),
        Err(refusal) => Err(refusal),
    }
}

pub(super) fn evaluate_take_reconciliation(
    ctx: RelayContext<'_>,
    record: &OutboxRecord,
) -> Result<TakeReconciliationDecision, OutboxRefusal> {
    let intent_view = record.intent().as_intent();
    let head_view = record.head().as_head();
    let authority = OutboxAuthority::new(ctx.origin.as_scope(), Some(ctx.epoch));
    let machine = OutboxRelayMachine::new(&intent_view, ctx.epoch);
    match machine.decide(authority, &head_view, OutboxEvent::TakeReconciliation) {
        Ok(OutboxDecision::Write(update)) => Ok(TakeReconciliationDecision::Take(
            OutboxProgressWrite::from_update(update, record.attempts()),
        )),
        Ok(OutboxDecision::QueryReconciliation) => Ok(TakeReconciliationDecision::Query),
        Ok(_) => Err(OutboxRefusal::WrongPhase {
            progress: record.head().progress(),
        }),
        Err(refusal) => Err(refusal),
    }
}

pub(super) fn evaluate_reconciliation(
    ctx: RelayContext<'_>,
    record: &OutboxRecord,
    active_head: &OwnedOutboxHead,
    outcome: ReconciliationOutcome,
) -> Result<ReconcileDecision, OutboxRefusal> {
    let observation = match outcome {
        ReconciliationOutcome::ConfirmedApplied => ReconciliationObservation::ConfirmedApplied,
        ReconciliationOutcome::ProvenNeverApplied => {
            if record.attempts() < ctx.retry.max_attempts().get() {
                ReconciliationObservation::ProvenNeverApplied {
                    retry_at: ctx.retry.deadline_after(ctx.now, record.attempts()),
                }
            } else {
                ReconciliationObservation::Quarantine
            }
        }
        ReconciliationOutcome::Unknown => ReconciliationObservation::Unknown,
        ReconciliationOutcome::Quarantine => ReconciliationObservation::Quarantine,
    };
    let intent_view = record.intent().as_intent();
    let head_view = active_head.as_head();
    let authority = OutboxAuthority::new(ctx.origin.as_scope(), Some(ctx.epoch));
    let machine = OutboxRelayMachine::new(&intent_view, ctx.epoch);
    match machine.decide(
        authority,
        &head_view,
        OutboxEvent::Reconciliation {
            attempt: active_head.stamp().as_stamp(),
            observation,
        },
    ) {
        Ok(OutboxDecision::Write(update)) => Ok(ReconcileDecision::Write(
            OutboxProgressWrite::from_update(update, record.attempts()),
        )),
        Ok(OutboxDecision::AwaitReconciliation) => Ok(ReconcileDecision::Await),
        Ok(_) => Err(OutboxRefusal::WrongPhase {
            progress: active_head.progress(),
        }),
        Err(refusal) => Err(refusal),
    }
}

pub(super) enum ClaimOutcome {
    Claim(OutboxClaimWrite),
    Write(OutboxProgressWrite),
    NotDue,
}

pub(super) enum PublicationDecision {
    Write(OutboxProgressWrite),
    AwaitAck,
}

pub(super) enum TakeReconciliationDecision {
    Take(OutboxProgressWrite),
    Query,
}

pub(super) enum ReconcileDecision {
    Write(OutboxProgressWrite),
    Await,
}
