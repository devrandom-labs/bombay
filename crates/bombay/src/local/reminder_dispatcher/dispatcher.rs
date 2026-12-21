//! Bounded `Semaphore`-controlled ownership-fenced reminder dispatcher (`REM-03`, `REM-05`, `REM-06`).

#[cfg(test)]
#[path = "dispatcher_tests.rs"]
mod dispatcher_tests;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::{Notify, Semaphore, watch};
use tokio::task::{JoinSet, yield_now};

use crate::domain::durable::DeduplicationLookup;

use super::config::ShutdownSignal;
use super::{
    PaginationStatus, ReminderCycleReport, ReminderDispatcherConfig, ReminderDispatcherError,
    ReminderDispatcherHandle, ReminderItemFailure, ReminderShutdownReason, ReminderShutdownReport,
};
use crate::ports::reminder::{
    DeduplicationWindow, HostingEpoch, OwnedReminderClaimWrite, OwnedReminderDelivery,
    OwnedReminderHead, OwnedReminderHorizon, OwnedReminderKey, OwnedReminderProgress,
    OwnedStreamScope, PersistentClockPort, PersistentTimestamp, ReminderAuthority,
    ReminderClaimProposal, ReminderCommit, ReminderConsumptionProposal, ReminderCursor,
    ReminderDecision, ReminderDelivery, ReminderDeliveryOutcome, ReminderDeliveryPort,
    ReminderDispatch, ReminderLookup, ReminderPort, ReminderRecord, ReminderRefusal,
    ReminderScheduleMachine,
};

struct ActiveGuard {
    active: Arc<Mutex<BTreeMap<OwnedReminderKey, HostingEpoch>>>,
    key: OwnedReminderKey,
    epoch: HostingEpoch,
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        let mut map = self.active.lock();
        if map.get(&self.key) == Some(&self.epoch) {
            map.remove(&self.key);
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ScopeCursor {
    epoch: HostingEpoch,
    key: OwnedReminderKey,
}

#[derive(Clone)]
struct DriveContext {
    scope: OwnedStreamScope,
    epoch: HostingEpoch,
    now: PersistentTimestamp,
    horizon: Option<OwnedReminderHorizon>,
}

struct PlannedDispatch {
    dispatch: ReminderDispatch,
    consumption: ReminderConsumptionProposal,
    next_waiting_due: Option<PersistentTimestamp>,
}

struct DispatchInputs<'a> {
    machine: &'a ReminderScheduleMachine<'a>,
    authority: ReminderAuthority<'a>,
    window: &'a DeduplicationWindow<'a>,
    now: PersistentTimestamp,
}

enum PollPlan {
    WaitUntil(PersistentTimestamp),
    Complete,
    AwaitIssuance,
    IssuanceExhausted,
    Claim(Box<ReminderClaimProposal>),
    Dispatch(Box<PlannedDispatch>),
    Refused(ReminderRefusal),
}

enum ReloadedPlan {
    Dispatch(Box<PlannedDispatch>),
    WaitUntil(PersistentTimestamp),
    Complete,
    Superseded,
    AwaitIssuance,
    IssuanceExhausted,
    Refused(ReminderRefusal),
}

fn is_stale_on_fence(
    entry_epoch: HostingEpoch,
    fenced_epoch: HostingEpoch,
    observed: Option<HostingEpoch>,
) -> bool {
    match observed {
        Some(current) => entry_epoch == fenced_epoch || entry_epoch < current,
        None => entry_epoch <= fenced_epoch,
    }
}

fn plan_poll(
    context: &DriveContext,
    expected_key: &OwnedReminderKey,
    record: &ReminderRecord,
    horizon: &OwnedReminderHorizon,
) -> PollPlan {
    let head_view = record.head().as_head();
    let authority = ReminderAuthority::new(context.scope.as_scope(), Some(context.epoch));
    let window = horizon.as_window();
    let machine = ReminderScheduleMachine::new(expected_key.as_key(), context.epoch);

    match machine.poll(authority, &head_view, context.now, &window) {
        Ok(ReminderDecision::WaitUntil(due)) => PollPlan::WaitUntil(due),
        Ok(ReminderDecision::Complete) => PollPlan::Complete,
        Ok(ReminderDecision::AwaitIssuance { .. }) => PollPlan::AwaitIssuance,
        Ok(ReminderDecision::IssuanceExhausted) => PollPlan::IssuanceExhausted,
        Ok(ReminderDecision::Write(update)) => PollPlan::Claim(Box::new(
            ReminderClaimProposal::from_update(update, record.payload()),
        )),
        Ok(ReminderDecision::Dispatch { delivery, original }) => {
            let inputs = DispatchInputs {
                machine: &machine,
                authority,
                window: &window,
                now: context.now,
            };
            match build_planned_dispatch(&inputs, record, &delivery, original) {
                Ok(planned) => PollPlan::Dispatch(Box::new(planned)),
                Err(refusal) => PollPlan::Refused(refusal),
            }
        }
        Err(refusal) => PollPlan::Refused(refusal),
    }
}

fn plan_reloaded_poll(
    context: &DriveContext,
    expected_key: &OwnedReminderKey,
    reloaded: &ReminderRecord,
    horizon: &OwnedReminderHorizon,
) -> ReloadedPlan {
    match plan_poll(context, expected_key, reloaded, horizon) {
        PollPlan::Dispatch(planned) => ReloadedPlan::Dispatch(planned),
        PollPlan::WaitUntil(due) => ReloadedPlan::WaitUntil(due),
        PollPlan::Complete => ReloadedPlan::Complete,
        PollPlan::Claim(_) => ReloadedPlan::Superseded,
        PollPlan::AwaitIssuance => ReloadedPlan::AwaitIssuance,
        PollPlan::IssuanceExhausted => ReloadedPlan::IssuanceExhausted,
        PollPlan::Refused(refusal) => ReloadedPlan::Refused(refusal),
    }
}

fn build_planned_dispatch(
    inputs: &DispatchInputs<'_>,
    record: &ReminderRecord,
    delivery: &ReminderDelivery<'_>,
    original: &[u8],
) -> Result<PlannedDispatch, ReminderRefusal> {
    let head_view = record.head().as_head();
    let dedup_key = delivery.token().deduplication_key();
    let Ok(fence) = inputs.window.classify_scoped::<()>(
        &dedup_key,
        original,
        DeduplicationLookup::Missing(dedup_key),
    ) else {
        return Err(ReminderRefusal::StaleDelivery);
    };
    let consumption = inputs.machine.consume(
        inputs.authority,
        ReminderLookup::Loaded(head_view),
        delivery,
        &fence,
    )?;
    let proposal = ReminderConsumptionProposal::from_consumption(consumption);
    let next_waiting_due = OwnedReminderHead::restore(
        record.head().key().clone(),
        record.head().generation(),
        record.head().schedule(),
        OwnedReminderProgress::Cursor(proposal.next()),
    )
    .ok()
    .and_then(|next_head| next_head.next_due_after(inputs.now));
    let original_arc = match record.head().progress() {
        OwnedReminderProgress::Claimed(claim) => claim.original_arc(),
        OwnedReminderProgress::Cursor(_) => Arc::from(original),
    };
    let dispatch = ReminderDispatch::new(
        OwnedReminderDelivery::from(*delivery),
        record.payload_arc(),
        original_arc,
    );
    Ok(PlannedDispatch {
        dispatch,
        consumption: proposal,
        next_waiting_due,
    })
}

fn compute_sleep_duration(
    next_due: Option<PersistentTimestamp>,
    now: PersistentTimestamp,
    poll_interval: Duration,
) -> Duration {
    let Some(due) = next_due else {
        return poll_interval;
    };
    match due.unix_millis().checked_sub(now.unix_millis()) {
        Some(remaining_ms) if remaining_ms > 0 => {
            poll_interval.min(Duration::from_millis(remaining_ms))
        }
        _ => poll_interval,
    }
}

/// Bounded `Semaphore`-controlled reminder dispatcher driving Layer 2a [`ReminderScheduleMachine`].
pub struct ReminderDispatcher<Store, Delivery> {
    store: Arc<Store>,
    delivery: Arc<Delivery>,
    permits: Arc<Semaphore>,
    active: Arc<Mutex<BTreeMap<OwnedReminderKey, HostingEpoch>>>,
    cursors: Arc<Mutex<BTreeMap<OwnedStreamScope, ScopeCursor>>>,
    config: ReminderDispatcherConfig,
}

impl<Store, Delivery> Clone for ReminderDispatcher<Store, Delivery> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            delivery: Arc::clone(&self.delivery),
            permits: Arc::clone(&self.permits),
            active: Arc::clone(&self.active),
            cursors: Arc::clone(&self.cursors),
            config: self.config,
        }
    }
}

impl<Store: ReminderPort, Delivery: ReminderDeliveryPort> ReminderDispatcher<Store, Delivery> {
    /// Construct a [`ReminderDispatcher`] with an explicit validated [`ReminderDispatcherConfig`].
    #[must_use]
    pub fn new(
        store: Arc<Store>,
        delivery: Arc<Delivery>,
        config: ReminderDispatcherConfig,
    ) -> Self {
        Self {
            store,
            delivery,
            permits: Arc::new(Semaphore::new(config.max_in_flight().get())),
            active: Arc::new(Mutex::new(BTreeMap::new())),
            cursors: Arc::new(Mutex::new(BTreeMap::new())),
            config,
        }
    }

    /// Construct a [`ReminderDispatcher`] using [`ReminderDispatcherConfig::standard`].
    #[must_use]
    pub fn standard(store: Arc<Store>, delivery: Arc<Delivery>) -> Self {
        Self::new(store, delivery, ReminderDispatcherConfig::standard())
    }

    /// Return the active dispatcher configuration.
    pub const fn config(&self) -> ReminderDispatcherConfig {
        self.config
    }

    /// Deterministically drain up to `config.batch_limit()` actionable reminder rows for `scope`
    /// under `epoch` at timestamp `now`, bounding concurrent in-flight tasks via `self.permits`,
    /// rotating the epoch-scoped pagination cursor, and yielding cooperatively between items (`REM-06`).
    ///
    /// # Errors
    ///
    /// Returns [`ReminderDispatcherError::StoreRead`] when loading actionable reminders fails.
    pub async fn drain_scope(
        &self,
        scope: &OwnedStreamScope,
        epoch: HostingEpoch,
        now: PersistentTimestamp,
    ) -> Result<
        ReminderCycleReport<Store::Error, Delivery::Error>,
        ReminderDispatcherError<Store::Error>,
    > {
        let cursor = {
            let cursors = self.cursors.lock();
            cursors
                .get(scope)
                .filter(|entry| entry.epoch == epoch)
                .map(|entry| entry.key.clone())
        };
        let actionable = self
            .store
            .load_actionable(scope, now, cursor.as_ref(), self.config.batch_limit())
            .await
            .map_err(ReminderDispatcherError::StoreRead)?;

        let authority_epoch = actionable.authority_epoch();
        if authority_epoch.is_none()
            && cursor.is_none()
            && actionable.records().is_empty()
            && actionable.horizon().is_none()
            && actionable.next_due().is_none()
            && actionable.next_cursor().is_none()
        {
            return Ok(ReminderCycleReport::default());
        }
        if authority_epoch != Some(epoch) {
            self.clear_scope_on_fence(scope, epoch, authority_epoch);
            return Ok(ReminderCycleReport {
                fenced: 1,
                fenced_by: Some(authority_epoch),
                ..ReminderCycleReport::default()
            });
        }

        let horizon = actionable.horizon().cloned();
        let next_due = actionable.next_due();
        let next_cursor = actionable.next_cursor().cloned();
        let records = actionable.into_records();
        self.rotate_cursor(scope, epoch, next_cursor.as_ref());

        let mut report = ReminderCycleReport {
            inspected: records.len(),
            next_due,
            pagination: if next_cursor.is_some() {
                PaginationStatus::HasMore
            } else {
                PaginationStatus::Exhausted
            },
            ..ReminderCycleReport::default()
        };

        let context = DriveContext {
            scope: scope.clone(),
            epoch,
            now,
            horizon,
        };
        let mut tasks: JoinSet<ReminderCycleReport<Store::Error, Delivery::Error>> = JoinSet::new();

        for record in records {
            let Some(guard) = self.try_reserve(record.head().key(), epoch) else {
                continue;
            };
            let Ok(permit) = Arc::clone(&self.permits).acquire_owned().await else {
                break;
            };
            let dispatcher = self.clone();
            let item_context = context.clone();
            tasks.spawn(async move {
                let _permit = permit;
                let _guard = guard;
                dispatcher.drive_record(item_context, record).await
            });
            yield_now().await;
        }

        while let Some(joined) = tasks.join_next().await {
            match joined {
                Ok(item_report) => report.merge(item_report),
                Err(cause) => report
                    .failures
                    .push(ReminderItemFailure::TaskPanicked { cause }),
            }
        }

        if let Some(observed) = report.fenced_by {
            self.clear_scope_on_fence(scope, epoch, observed);
        }

        Ok(report)
    }

    /// Spawn a background worker draining `scope` at `epoch` on `wake()`, `next_due`, or `poll_interval`.
    ///
    /// Checks shutdown only while idle so an in-flight `drain_scope` batch settles cleanly.
    /// Stops immediately with [`ReminderShutdownReason::EpochFenced`] whenever `report.fenced_by`
    /// is `Some`. Loops immediately (after [`yield_now`]) only when more pages or `BoundedReplay`
    /// ticks remain **and** the previous cycle made progress; otherwise sleeps without busy-spinning.
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime context (identical to [`tokio::spawn`]).
    pub fn spawn_scope(
        &self,
        scope: OwnedStreamScope,
        epoch: HostingEpoch,
        clock: impl PersistentClockPort,
    ) -> ReminderDispatcherHandle {
        let wake = Arc::new(Notify::new());
        let (shutdown_tx, mut shutdown_rx) = watch::channel(ShutdownSignal::Running);
        let dispatcher = self.clone();
        let worker_wake = Arc::clone(&wake);
        let poll_interval = self.config.poll_interval();

        let task = tokio::spawn(async move {
            let mut cycles: u64 = 0;
            let mut consumed: u64 = 0;
            let mut rejected: u64 = 0;
            let mut deduplicated: u64 = 0;
            let mut store_read_errors: u64 = 0;

            loop {
                if *shutdown_rx.borrow() == ShutdownSignal::Stop {
                    return ReminderShutdownReport {
                        reason: ReminderShutdownReason::Closed,
                        cycles,
                        consumed,
                        rejected,
                        deduplicated,
                        store_read_errors,
                    };
                }

                let now = clock.now();
                let sleep_duration = match dispatcher.drain_scope(&scope, epoch, now).await {
                    Ok(report) => {
                        cycles = cycles.saturating_add(1);
                        consumed = consumed
                            .saturating_add(u64::try_from(report.consumed).unwrap_or(u64::MAX));
                        rejected = rejected
                            .saturating_add(u64::try_from(report.rejected).unwrap_or(u64::MAX));
                        deduplicated = deduplicated
                            .saturating_add(u64::try_from(report.deduplicated).unwrap_or(u64::MAX));
                        if let Some(observed) = report.fenced_by {
                            return ReminderShutdownReport {
                                reason: ReminderShutdownReason::EpochFenced { observed },
                                cycles,
                                consumed,
                                rejected,
                                deduplicated,
                                store_read_errors,
                            };
                        }
                        if *shutdown_rx.borrow() == ShutdownSignal::Stop {
                            return ReminderShutdownReport {
                                reason: ReminderShutdownReason::Closed,
                                cycles,
                                consumed,
                                rejected,
                                deduplicated,
                                store_read_errors,
                            };
                        }
                        if (report.pagination == PaginationStatus::HasMore
                            || report.replay_pending > 0)
                            && report.made_progress()
                        {
                            yield_now().await;
                            continue;
                        }
                        compute_sleep_duration(report.next_due, clock.now(), poll_interval)
                    }
                    Err(ReminderDispatcherError::StoreRead(_)) => {
                        cycles = cycles.saturating_add(1);
                        store_read_errors = store_read_errors.saturating_add(1);
                        if *shutdown_rx.borrow() == ShutdownSignal::Stop {
                            return ReminderShutdownReport {
                                reason: ReminderShutdownReason::Closed,
                                cycles,
                                consumed,
                                rejected,
                                deduplicated,
                                store_read_errors,
                            };
                        }
                        poll_interval
                    }
                };

                tokio::select! {
                    () = worker_wake.notified() => {}
                    _ = shutdown_rx.changed() => {}
                    () = tokio::time::sleep(sleep_duration) => {}
                }
            }
        });

        ReminderDispatcherHandle::new(wake, shutdown_tx, task)
    }

    fn try_reserve(&self, key: &OwnedReminderKey, epoch: HostingEpoch) -> Option<ActiveGuard> {
        let mut active = self.active.lock();
        if let Some(&existing_epoch) = active.get(key)
            && existing_epoch >= epoch
        {
            return None;
        }
        active.insert(key.clone(), epoch);
        Some(ActiveGuard {
            active: Arc::clone(&self.active),
            key: key.clone(),
            epoch,
        })
    }

    fn clear_scope_on_fence(
        &self,
        scope: &OwnedStreamScope,
        fenced_epoch: HostingEpoch,
        observed: Option<HostingEpoch>,
    ) {
        let mut cursors = self.cursors.lock();
        let should_remove = cursors
            .get(scope)
            .is_some_and(|entry| is_stale_on_fence(entry.epoch, fenced_epoch, observed));
        if should_remove {
            cursors.remove(scope);
        }
    }

    fn rotate_cursor(
        &self,
        scope: &OwnedStreamScope,
        epoch: HostingEpoch,
        next_cursor: Option<&OwnedReminderKey>,
    ) {
        let mut cursors = self.cursors.lock();
        if cursors.get(scope).is_some_and(|entry| entry.epoch > epoch) {
            return;
        }
        match next_cursor {
            Some(key) => {
                cursors.insert(
                    scope.clone(),
                    ScopeCursor {
                        epoch,
                        key: key.clone(),
                    },
                );
            }
            None => {
                cursors.remove(scope);
            }
        }
    }

    async fn drive_record(
        &self,
        context: DriveContext,
        record: ReminderRecord,
    ) -> ReminderCycleReport<Store::Error, Delivery::Error> {
        let mut report = ReminderCycleReport::default();
        let key = record.head().key().clone();
        let Some(horizon) = context.horizon.as_ref() else {
            report
                .failures
                .push(ReminderItemFailure::MissingHorizon { key });
            return report;
        };

        match plan_poll(&context, &key, &record, horizon) {
            PollPlan::WaitUntil(due) => {
                report.waiting = 1;
                report.fold_next_due(due);
            }
            PollPlan::Complete => {}
            PollPlan::AwaitIssuance => {
                report.awaiting_issuance = 1;
            }
            PollPlan::IssuanceExhausted => {
                report
                    .failures
                    .push(ReminderItemFailure::IssuanceExhausted { key });
            }
            PollPlan::Refused(refusal) => {
                report.record_refusal(key, refusal);
            }
            PollPlan::Claim(proposal) => {
                self.commit_claim_and_dispatch(&context, *proposal, &mut report)
                    .await;
            }
            PollPlan::Dispatch(planned) => {
                self.deliver_and_consume(&planned, &mut report).await;
            }
        }

        report
    }

    async fn commit_claim_and_dispatch(
        &self,
        context: &DriveContext,
        proposal: ReminderClaimProposal,
        report: &mut ReminderCycleReport<Store::Error, Delivery::Error>,
    ) {
        let key = proposal.key().clone();
        match self.store.commit_claim(&proposal).await {
            Ok(ReminderCommit::Applied) => match proposal.next() {
                OwnedReminderClaimWrite::First { .. } => {
                    report.claimed = report.claimed.saturating_add(1);
                }
                OwnedReminderClaimWrite::Adopt(_) => {
                    report.adopted = report.adopted.saturating_add(1);
                }
            },
            Ok(ReminderCommit::Refused(refusal)) => {
                report.record_refusal(key, refusal);
                return;
            }
            Ok(ReminderCommit::Contended) => {
                report.contended = report.contended.saturating_add(1);
                return;
            }
            Err(cause) => {
                report.uncertain = report.uncertain.saturating_add(1);
                report
                    .failures
                    .push(ReminderItemFailure::StoreWrite { key, cause });
                return;
            }
        }

        // Layer 2a invariant: dispatch requires a fresh read of a committed claim.
        let snapshot = match self.store.load_record(&key).await {
            Ok(snapshot) => snapshot,
            Err(cause) => {
                report.uncertain = report.uncertain.saturating_add(1);
                report
                    .failures
                    .push(ReminderItemFailure::StoreRead { key, cause });
                return;
            }
        };

        if snapshot.authority_epoch() != Some(context.epoch) {
            report.fenced = report.fenced.saturating_add(1);
            if report.fenced_by.is_none() {
                report.fenced_by = Some(snapshot.authority_epoch());
            }
            return;
        }

        let Some(reloaded) = snapshot.record() else {
            report.superseded = report.superseded.saturating_add(1);
            return;
        };
        if reloaded.head().key() != &key {
            report.record_refusal(key, ReminderRefusal::WrongReminder);
            return;
        }
        if reloaded.head().generation() != proposal.generation() {
            report.superseded = report.superseded.saturating_add(1);
            return;
        }
        let Some(reloaded_horizon) = snapshot.horizon() else {
            report
                .failures
                .push(ReminderItemFailure::MissingHorizon { key });
            return;
        };

        match plan_reloaded_poll(context, &key, reloaded, reloaded_horizon) {
            ReloadedPlan::Dispatch(planned) => {
                self.deliver_and_consume(&planned, report).await;
            }
            ReloadedPlan::WaitUntil(due) => {
                report.waiting = report.waiting.saturating_add(1);
                report.fold_next_due(due);
            }
            ReloadedPlan::Complete => {}
            ReloadedPlan::Superseded => {
                report.superseded = report.superseded.saturating_add(1);
            }
            ReloadedPlan::AwaitIssuance => {
                report.awaiting_issuance = report.awaiting_issuance.saturating_add(1);
            }
            ReloadedPlan::IssuanceExhausted => {
                report
                    .failures
                    .push(ReminderItemFailure::IssuanceExhausted { key });
            }
            ReloadedPlan::Refused(refusal) => {
                report.record_refusal(key, refusal);
            }
        }
    }

    async fn deliver_and_consume(
        &self,
        planned: &PlannedDispatch,
        report: &mut ReminderCycleReport<Store::Error, Delivery::Error>,
    ) {
        let key = planned.dispatch.key().clone();
        match self.delivery.deliver(&planned.dispatch).await {
            Ok(
                outcome @ (ReminderDeliveryOutcome::Consumed
                | ReminderDeliveryOutcome::Rejected
                | ReminderDeliveryOutcome::AlreadyConsumed),
            ) => {
                self.commit_consumption_outcome(planned, outcome, report)
                    .await;
            }
            Ok(ReminderDeliveryOutcome::Stale) => {
                report.superseded = report.superseded.saturating_add(1);
            }
            Ok(ReminderDeliveryOutcome::Deferred) => {
                report.deferred = report.deferred.saturating_add(1);
            }
            Ok(ReminderDeliveryOutcome::EpochFenced { observed }) => {
                report.fenced = report.fenced.saturating_add(1);
                if report.fenced_by.is_none() {
                    report.fenced_by = Some(observed);
                }
            }
            Ok(ReminderDeliveryOutcome::Uncertain) => {
                report.uncertain = report.uncertain.saturating_add(1);
            }
            Err(cause) => {
                report.uncertain = report.uncertain.saturating_add(1);
                report
                    .failures
                    .push(ReminderItemFailure::DeliveryFailed { key, cause });
            }
        }
    }

    async fn commit_consumption_outcome(
        &self,
        planned: &PlannedDispatch,
        outcome: ReminderDeliveryOutcome,
        report: &mut ReminderCycleReport<Store::Error, Delivery::Error>,
    ) {
        let key = planned.dispatch.key().clone();
        match self.store.commit_consumption(&planned.consumption).await {
            Ok(ReminderCommit::Applied) => {
                match outcome {
                    ReminderDeliveryOutcome::Consumed => {
                        report.consumed = report.consumed.saturating_add(1);
                    }
                    ReminderDeliveryOutcome::Rejected => {
                        report.rejected = report.rejected.saturating_add(1);
                    }
                    ReminderDeliveryOutcome::AlreadyConsumed => {
                        report.deduplicated = report.deduplicated.saturating_add(1);
                    }
                    ReminderDeliveryOutcome::Stale
                    | ReminderDeliveryOutcome::Deferred
                    | ReminderDeliveryOutcome::EpochFenced { .. }
                    | ReminderDeliveryOutcome::Uncertain => {}
                }
                if matches!(planned.consumption.next(), ReminderCursor::Replay { .. }) {
                    report.replay_pending = report.replay_pending.saturating_add(1);
                }
                if let Some(due) = planned.next_waiting_due {
                    report.fold_next_due(due);
                }
            }
            Ok(ReminderCommit::Refused(
                ReminderRefusal::SupersededWrite | ReminderRefusal::Absent,
            )) => {
                if outcome == ReminderDeliveryOutcome::AlreadyConsumed {
                    report.deduplicated = report.deduplicated.saturating_add(1);
                } else {
                    report.superseded = report.superseded.saturating_add(1);
                }
            }
            Ok(ReminderCommit::Refused(ReminderRefusal::EpochFenced(mismatch))) => {
                report.fenced = report.fenced.saturating_add(1);
                if report.fenced_by.is_none() {
                    report.fenced_by = Some(mismatch.current());
                }
            }
            Ok(ReminderCommit::Refused(other)) => {
                report.failures.push(ReminderItemFailure::Refused {
                    key,
                    refusal: other,
                });
            }
            Ok(ReminderCommit::Contended) => {
                report.contended = report.contended.saturating_add(1);
            }
            Err(cause) => {
                report.uncertain = report.uncertain.saturating_add(1);
                report
                    .failures
                    .push(ReminderItemFailure::StoreWrite { key, cause });
            }
        }
    }
}
