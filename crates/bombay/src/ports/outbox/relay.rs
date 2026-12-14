//! Bounded `Semaphore`-controlled outbox relay worker (`OUT-02`, `OUT-04`, `OUT-06`, `OUT-07`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

use parking_lot::Mutex;
use tokio::sync::{Notify, Semaphore, watch};
use tokio::task::{JoinSet, yield_now};

use super::config::{ShutdownSignal, build_publication_observation, deadline_with};
use super::{
    HostingEpoch, OutboxAuthority, OutboxClaimWrite, OutboxClock, OutboxCommit, OutboxCycleReport,
    OutboxDecision, OutboxDispatch, OutboxEvent, OutboxItemFailure, OutboxPort, OutboxProgress,
    OutboxProgressWrite, OutboxRecord, OutboxRefusal, OutboxRelayConfig, OutboxRelayError,
    OutboxRelayHandle, OutboxRelayMachine, OutboxRetryPolicy, OutboxShutdownReason,
    OutboxShutdownReport, OutboxTime, OutboxTransportPort, OwnedDeliveryToken, OwnedOutboxHead,
    OwnedOutboxStamp, OwnedStreamScope, PriorPublication, PublicationOutcome,
    ReconciliationObservation, ReconciliationOutcome, UncertainPublication,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AttemptSettlement {
    Pending,
    SettledEarly,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ActiveAttempt {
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
enum GuardDropPolicy {
    Remove,
    RestoreAwaiting {
        deadline: OutboxTime,
        inserted_seq: u64,
    },
    Disarmed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ScanWindow {
    FullOrigin { snapshot_seq: u64 },
    PartialPage,
}

struct ActiveGuard {
    active: Arc<Mutex<BTreeMap<OwnedDeliveryToken, ActiveAttempt>>>,
    active_seq: Arc<AtomicU64>,
    token: OwnedDeliveryToken,
    epoch: HostingEpoch,
    drop_policy: GuardDropPolicy,
}

impl ActiveGuard {
    fn new(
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

    fn set_revision(&self, new_revision: u64) {
        let mut map = self.active.lock();
        if let Some(ActiveAttempt::InFlight {
            epoch, revision, ..
        }) = map.get_mut(&self.token)
            && *epoch == self.epoch
        {
            *revision = new_revision;
        }
    }

    fn disarm_and_remove(mut self) {
        self.drop_policy = GuardDropPolicy::Disarmed;
        let mut map = self.active.lock();
        if matches!(
            map.get(&self.token),
            Some(ActiveAttempt::InFlight { epoch, .. }) if *epoch == self.epoch
        ) {
            map.remove(&self.token);
        }
    }

    fn finish_awaiting(mut self, deadline: OutboxTime) {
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

fn next_active_seq(counter: &AtomicU64) -> u64 {
    match counter.try_update(AtomicOrdering::AcqRel, AtomicOrdering::Acquire, |current| {
        Some(current.saturating_add(1))
    }) {
        Ok(previous) => previous.saturating_add(1),
        Err(observed) => observed,
    }
}

enum ReserveDecision {
    SkipInFlight,
    StillAwaitingAck,
    Reserved(ActiveGuard),
}

enum ConfirmReservation {
    OwnedAwaiting(ActiveGuard),
    Unowned,
}

#[derive(Clone, Copy)]
struct RelayContext<'a> {
    origin: &'a OwnedStreamScope,
    epoch: HostingEpoch,
    now: OutboxTime,
    retry: OutboxRetryPolicy,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct OriginCursor {
    epoch: HostingEpoch,
    token: OwnedDeliveryToken,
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

/// Bounded `Semaphore`-controlled outbox relay worker driving Layer 2a [`OutboxRelayMachine`].
pub struct OutboxRelay<Store, Transport> {
    store: Arc<Store>,
    transport: Arc<Transport>,
    permits: Arc<Semaphore>,
    active: Arc<Mutex<BTreeMap<OwnedDeliveryToken, ActiveAttempt>>>,
    active_seq: Arc<AtomicU64>,
    cursors: Arc<Mutex<BTreeMap<OwnedStreamScope, OriginCursor>>>,
    config: OutboxRelayConfig,
}

impl<Store, Transport> Clone for OutboxRelay<Store, Transport> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            transport: Arc::clone(&self.transport),
            permits: Arc::clone(&self.permits),
            active: Arc::clone(&self.active),
            active_seq: Arc::clone(&self.active_seq),
            cursors: Arc::clone(&self.cursors),
            config: self.config,
        }
    }
}

impl<Store: OutboxPort, Transport: OutboxTransportPort> OutboxRelay<Store, Transport> {
    /// Construct an [`OutboxRelay`] with an explicit validated [`OutboxRelayConfig`].
    #[must_use]
    pub fn new(store: Arc<Store>, transport: Arc<Transport>, config: OutboxRelayConfig) -> Self {
        Self {
            store,
            transport,
            permits: Arc::new(Semaphore::new(config.max_in_flight().get())),
            active: Arc::new(Mutex::new(BTreeMap::new())),
            active_seq: Arc::new(AtomicU64::new(0)),
            cursors: Arc::new(Mutex::new(BTreeMap::new())),
            config,
        }
    }

    /// Construct an [`OutboxRelay`] using [`OutboxRelayConfig::standard`].
    #[must_use]
    pub fn standard(store: Arc<Store>, transport: Arc<Transport>) -> Self {
        Self::new(store, transport, OutboxRelayConfig::standard())
    }

    /// Borrow the active relay configuration.
    pub const fn config(&self) -> OutboxRelayConfig {
        self.config
    }

    /// Deterministically drain up to `config.batch_limit()` actionable rows for `origin`
    /// under `epoch` at timestamp `now`, bounding concurrent in-flight publications through
    /// `self.permits`, rotating the pagination cursor to prevent head-of-line starvation,
    /// and yielding cooperatively between items.
    ///
    /// # Errors
    ///
    /// Returns [`OutboxRelayError::StoreRead`] when loading actionable rows from `store` fails.
    pub async fn drain_origin(
        &self,
        origin: &OwnedStreamScope,
        epoch: HostingEpoch,
        now: OutboxTime,
    ) -> Result<OutboxCycleReport<Store::Error, Transport::Error>, OutboxRelayError<Store::Error>>
    {
        let cursor = {
            let cursors = self.cursors.lock();
            cursors
                .get(origin)
                .filter(|entry| entry.epoch == epoch)
                .map(|entry| entry.token.clone())
        };
        let snapshot_seq = self.active_seq.load(AtomicOrdering::Acquire);
        let actionable = self
            .store
            .load_actionable(origin, now, cursor.as_ref(), self.config.batch_limit())
            .await
            .map_err(OutboxRelayError::StoreRead)?;

        let authority_epoch = actionable.authority_epoch();
        if authority_epoch.is_none() && cursor.is_none() && actionable.records().is_empty() {
            return Ok(OutboxCycleReport::default());
        }
        if authority_epoch != Some(epoch) {
            self.clear_origin_on_fence(origin, epoch, authority_epoch);
            return Ok(OutboxCycleReport {
                fenced: 1,
                fenced_by: Some(authority_epoch),
                ..OutboxCycleReport::default()
            });
        }

        let next_cursor = actionable.next_cursor().cloned();
        let records = actionable.into_records();
        self.rotate_cursor(origin, epoch, next_cursor.as_ref());
        let scan_window = if cursor.is_none() && next_cursor.is_none() {
            ScanWindow::FullOrigin { snapshot_seq }
        } else {
            ScanWindow::PartialPage
        };
        self.prune_awaiting_for_origin(origin, epoch, scan_window, &records);

        let mut report = OutboxCycleReport {
            inspected: records.len(),
            ..OutboxCycleReport::default()
        };
        let mut tasks: JoinSet<OutboxCycleReport<Store::Error, Transport::Error>> = JoinSet::new();

        for record in records {
            match self.try_reserve_record(&record, epoch, now) {
                ReserveDecision::SkipInFlight => {}
                ReserveDecision::StillAwaitingAck => {
                    report.awaiting = report.awaiting.saturating_add(1);
                }
                ReserveDecision::Reserved(guard) => {
                    let Ok(permit) = Arc::clone(&self.permits).acquire_owned().await else {
                        break;
                    };
                    let relay = self.clone();
                    let task_origin = origin.clone();
                    tasks.spawn(async move {
                        let _permit = permit;
                        relay
                            .drive_record(task_origin, record, epoch, now, guard)
                            .await
                    });
                    yield_now().await;
                }
            }
        }

        while let Some(joined) = tasks.join_next().await {
            match joined {
                Ok(item_report) => report.merge(item_report),
                Err(cause) => report
                    .failures
                    .push(OutboxItemFailure::TaskPanicked { cause }),
            }
        }

        if let Some(observed) = report.fenced_by {
            self.clear_origin_on_fence(origin, epoch, observed);
        }

        Ok(report)
    }

    /// Deliver a late or early asynchronous acknowledgement (for example, `RecipientCommitted`)
    /// for a row currently in `Publishing` (`AwaitAcknowledgement`), committing its progress
    /// under `epoch`.
    ///
    /// # Errors
    ///
    /// Returns [`OutboxRelayError::StoreRead`] when reading the target record fails.
    pub async fn confirm_publication(
        &self,
        attempt: &OwnedOutboxStamp,
        outcome: PublicationOutcome,
        epoch: HostingEpoch,
        now: OutboxTime,
    ) -> Result<OutboxCycleReport<Store::Error, Transport::Error>, OutboxRelayError<Store::Error>>
    {
        let token = attempt.token();
        let reservation = self.reserve_for_confirm(attempt, epoch);

        let snapshot = self
            .store
            .load_record(token)
            .await
            .map_err(OutboxRelayError::StoreRead)?;
        let mut report = OutboxCycleReport::default();

        if snapshot.authority_epoch() != Some(epoch) {
            if snapshot.authority_epoch() != Some(attempt.epoch()) {
                self.disarm_confirm_reservation(attempt, reservation);
            }
            report.fenced = 1;
            report.fenced_by = Some(snapshot.authority_epoch());
            return Ok(report);
        }

        report.inspected = 1;
        let Some(record) = snapshot.into_record() else {
            self.disarm_confirm_reservation(attempt, reservation);
            report.superseded = 1;
            return Ok(report);
        };
        if record.head().stamp() != attempt {
            self.disarm_confirm_reservation(attempt, reservation);
            report.superseded = 1;
            return Ok(report);
        }

        let prior = match record.head().progress() {
            OutboxProgress::Publishing(prior) => prior,
            _ => PriorPublication::NoUnresolvedAttempt,
        };
        let observation = build_publication_observation(
            record.intent().route(),
            prior,
            outcome,
            record.attempts(),
            now,
            self.config.retry(),
        );
        let intent_view = record.intent().as_intent();
        let head_view = record.head().as_head();
        let authority = OutboxAuthority::new(token.origin_scope().as_scope(), Some(epoch));
        let machine = OutboxRelayMachine::new(&intent_view, epoch);

        match machine.decide(
            authority,
            &head_view,
            OutboxEvent::Publication {
                attempt: attempt.as_stamp(),
                observation,
            },
        ) {
            Ok(OutboxDecision::AwaitAcknowledgement) => {
                let deadline = deadline_with(now, self.config.ack_timeout());
                self.retain_awaiting(attempt, reservation, deadline);
                report.awaiting = 1;
            }
            Ok(OutboxDecision::Write(update)) => {
                let write = OutboxProgressWrite::from_update(update, record.attempts());
                let result = self.store.commit_progress(&write).await;
                self.reconcile_confirm_active(attempt, reservation, &result);
                report.record_progress_commit(token.clone(), write.next_progress(), result);
            }
            Ok(_) => {
                self.disarm_confirm_reservation(attempt, reservation);
                report.record_refusal(
                    token.clone(),
                    OutboxRefusal::WrongPhase {
                        progress: record.head().progress(),
                    },
                );
            }
            Err(refusal) => {
                if !matches!(refusal, OutboxRefusal::UnexpectedConfirmation(_)) {
                    self.disarm_confirm_reservation(attempt, reservation);
                }
                report.record_refusal(token.clone(), refusal);
            }
        }

        Ok(report)
    }

    /// Spawn a background worker draining `origin` at `epoch` on `wake()` or `poll_interval`.
    ///
    /// Checks shutdown only while idle so an in-flight `drain_origin` batch settles cleanly.
    /// Stops with [`OutboxShutdownReason::EpochFenced`] whenever `report.fenced_by` is `Some`,
    /// while staying alive when the origin is pristine (`authority_epoch == None && records.is_empty()`).
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime context (identical to [`tokio::spawn`]).
    pub fn spawn_origin(
        &self,
        origin: OwnedStreamScope,
        epoch: HostingEpoch,
        clock: impl OutboxClock,
    ) -> OutboxRelayHandle {
        let wake = Arc::new(Notify::new());
        let (shutdown_tx, mut shutdown_rx) = watch::channel(ShutdownSignal::Running);
        let relay = self.clone();
        let worker_wake = Arc::clone(&wake);
        let poll_interval = self.config.poll_interval();

        let task = tokio::spawn(async move {
            let mut cycles: u64 = 0;
            let mut published: u64 = 0;
            let mut quarantined: u64 = 0;
            let mut dead_lettered: u64 = 0;
            let mut store_read_errors: u64 = 0;

            loop {
                if *shutdown_rx.borrow() == ShutdownSignal::Stop {
                    return OutboxShutdownReport {
                        reason: OutboxShutdownReason::Closed,
                        cycles,
                        published,
                        quarantined,
                        dead_lettered,
                        store_read_errors,
                    };
                }

                let now = clock.now();
                match relay.drain_origin(&origin, epoch, now).await {
                    Ok(report) => {
                        cycles = cycles.saturating_add(1);
                        published = published
                            .saturating_add(u64::try_from(report.published).unwrap_or(u64::MAX));
                        quarantined = quarantined
                            .saturating_add(u64::try_from(report.quarantined).unwrap_or(u64::MAX));
                        dead_lettered = dead_lettered.saturating_add(
                            u64::try_from(report.dead_lettered).unwrap_or(u64::MAX),
                        );
                        if let Some(observed) = report.fenced_by {
                            return OutboxShutdownReport {
                                reason: OutboxShutdownReason::EpochFenced { observed },
                                cycles,
                                published,
                                quarantined,
                                dead_lettered,
                                store_read_errors,
                            };
                        }
                    }
                    Err(OutboxRelayError::StoreRead(_)) => {
                        cycles = cycles.saturating_add(1);
                        store_read_errors = store_read_errors.saturating_add(1);
                    }
                }

                if *shutdown_rx.borrow() == ShutdownSignal::Stop {
                    return OutboxShutdownReport {
                        reason: OutboxShutdownReason::Closed,
                        cycles,
                        published,
                        quarantined,
                        dead_lettered,
                        store_read_errors,
                    };
                }

                tokio::select! {
                    () = worker_wake.notified() => {}
                    _ = shutdown_rx.changed() => {}
                    () = tokio::time::sleep(poll_interval) => {}
                }
            }
        });

        OutboxRelayHandle::new(wake, shutdown_tx, task)
    }

    fn clear_origin_on_fence(
        &self,
        origin: &OwnedStreamScope,
        fenced_epoch: HostingEpoch,
        observed: Option<HostingEpoch>,
    ) {
        {
            let mut active = self.active.lock();
            active.retain(|token, attempt| {
                if token.origin_scope() != origin {
                    return true;
                }
                match attempt {
                    ActiveAttempt::AwaitingAck {
                        epoch: awaiting_epoch,
                        ..
                    } => !is_stale_on_fence(*awaiting_epoch, fenced_epoch, observed),
                    ActiveAttempt::InFlight { .. } => true,
                }
            });
        }
        {
            let mut cursors = self.cursors.lock();
            let should_remove = cursors
                .get(origin)
                .is_some_and(|entry| is_stale_on_fence(entry.epoch, fenced_epoch, observed));
            if should_remove {
                cursors.remove(origin);
            }
        }
    }

    fn rotate_cursor(
        &self,
        origin: &OwnedStreamScope,
        epoch: HostingEpoch,
        next_cursor: Option<&OwnedDeliveryToken>,
    ) {
        let mut cursors = self.cursors.lock();
        let allow_update = cursors.get(origin).is_none_or(|entry| entry.epoch <= epoch);
        if !allow_update {
            return;
        }
        match next_cursor {
            Some(next) => {
                cursors.insert(
                    origin.clone(),
                    OriginCursor {
                        epoch,
                        token: next.clone(),
                    },
                );
            }
            None => {
                cursors.remove(origin);
            }
        }
    }

    fn prune_awaiting_for_origin(
        &self,
        origin: &OwnedStreamScope,
        epoch: HostingEpoch,
        scan_window: ScanWindow,
        records: &[OutboxRecord],
    ) {
        let present: BTreeSet<&OwnedDeliveryToken> = match scan_window {
            ScanWindow::FullOrigin { .. } => records
                .iter()
                .map(|record| record.intent().token())
                .collect(),
            ScanWindow::PartialPage => BTreeSet::new(),
        };
        let mut active = self.active.lock();
        active.retain(|token, attempt| {
            if token.origin_scope() != origin {
                return true;
            }
            match attempt {
                ActiveAttempt::InFlight { .. } => true,
                ActiveAttempt::AwaitingAck {
                    epoch: awaiting_epoch,
                    inserted_seq,
                    ..
                } => {
                    if *awaiting_epoch < epoch {
                        return false;
                    }
                    if *awaiting_epoch > epoch {
                        return true;
                    }
                    match scan_window {
                        ScanWindow::PartialPage => true,
                        ScanWindow::FullOrigin { snapshot_seq } => {
                            *inserted_seq > snapshot_seq || present.contains(token)
                        }
                    }
                }
            }
        });
    }

    fn try_reserve_record(
        &self,
        record: &OutboxRecord,
        epoch: HostingEpoch,
        now: OutboxTime,
    ) -> ReserveDecision {
        let token = record.intent().token();
        let head = record.head();
        let mut active = self.active.lock();
        if let Some(existing) = active.get(token).copied() {
            match existing {
                ActiveAttempt::InFlight { .. } => return ReserveDecision::SkipInFlight,
                ActiveAttempt::AwaitingAck {
                    epoch: awaiting_epoch,
                    revision,
                    deadline,
                    ..
                } if matches!(head.progress(), OutboxProgress::Publishing(_))
                    && head.stamp().epoch() == epoch
                    && awaiting_epoch == epoch
                    && revision == head.stamp().revision() =>
                {
                    if now < deadline {
                        return ReserveDecision::StillAwaitingAck;
                    }
                }
                ActiveAttempt::AwaitingAck { .. } => {}
            }
        }
        active.insert(
            token.clone(),
            ActiveAttempt::InFlight {
                epoch,
                revision: head.stamp().revision(),
                settlement: AttemptSettlement::Pending,
            },
        );
        ReserveDecision::Reserved(ActiveGuard::new(
            Arc::clone(&self.active),
            Arc::clone(&self.active_seq),
            token.clone(),
            epoch,
            GuardDropPolicy::Remove,
        ))
    }

    fn reserve_for_confirm(
        &self,
        attempt: &OwnedOutboxStamp,
        epoch: HostingEpoch,
    ) -> ConfirmReservation {
        if attempt.epoch() != epoch {
            return ConfirmReservation::Unowned;
        }
        let token = attempt.token();
        let mut active = self.active.lock();
        if let Some(ActiveAttempt::AwaitingAck {
            epoch: awaiting_epoch,
            revision,
            deadline,
            inserted_seq,
        }) = active.get(token).copied()
            && awaiting_epoch == epoch
            && revision == attempt.revision()
        {
            active.insert(
                token.clone(),
                ActiveAttempt::InFlight {
                    epoch: awaiting_epoch,
                    revision,
                    settlement: AttemptSettlement::Pending,
                },
            );
            return ConfirmReservation::OwnedAwaiting(ActiveGuard::new(
                Arc::clone(&self.active),
                Arc::clone(&self.active_seq),
                token.clone(),
                awaiting_epoch,
                GuardDropPolicy::RestoreAwaiting {
                    deadline,
                    inserted_seq,
                },
            ));
        }
        ConfirmReservation::Unowned
    }

    fn disarm_confirm_reservation(
        &self,
        attempt: &OwnedOutboxStamp,
        reservation: ConfirmReservation,
    ) {
        match reservation {
            ConfirmReservation::OwnedAwaiting(guard) => guard.disarm_and_remove(),
            ConfirmReservation::Unowned => self.clear_matching_awaiting(attempt),
        }
    }

    fn clear_matching_awaiting(&self, attempt: &OwnedOutboxStamp) {
        let mut active = self.active.lock();
        if matches!(
            active.get(attempt.token()),
            Some(ActiveAttempt::AwaitingAck { epoch, revision, .. })
                if *epoch == attempt.epoch() && *revision == attempt.revision()
        ) {
            active.remove(attempt.token());
        }
    }

    fn retain_awaiting(
        &self,
        attempt: &OwnedOutboxStamp,
        reservation: ConfirmReservation,
        deadline: OutboxTime,
    ) {
        match reservation {
            ConfirmReservation::OwnedAwaiting(guard) => guard.finish_awaiting(deadline),
            ConfirmReservation::Unowned => {
                let inserted_seq = next_active_seq(&self.active_seq);
                let mut active = self.active.lock();
                if !matches!(
                    active.get(attempt.token()),
                    Some(ActiveAttempt::InFlight { .. })
                ) {
                    active.insert(
                        attempt.token().clone(),
                        ActiveAttempt::AwaitingAck {
                            epoch: attempt.epoch(),
                            revision: attempt.revision(),
                            deadline,
                            inserted_seq,
                        },
                    );
                }
            }
        }
    }

    fn reconcile_confirm_active(
        &self,
        attempt: &OwnedOutboxStamp,
        reservation: ConfirmReservation,
        result: &Result<OutboxCommit, Store::Error>,
    ) {
        let settled = matches!(
            result,
            Ok(OutboxCommit::Applied
                | OutboxCommit::Refused(
                    OutboxRefusal::EpochFenced(_) | OutboxRefusal::SupersededWrite
                ))
        );
        match reservation {
            ConfirmReservation::OwnedAwaiting(guard) => {
                if settled {
                    guard.disarm_and_remove();
                }
                // Otherwise Drop automatically restores the original AwaitingAck deadline.
            }
            ConfirmReservation::Unowned => {
                if !settled {
                    return;
                }
                let mut active = self.active.lock();
                match active.get_mut(attempt.token()) {
                    Some(ActiveAttempt::InFlight {
                        epoch,
                        revision,
                        settlement,
                    }) if *epoch == attempt.epoch() && *revision <= attempt.revision() => {
                        *settlement = AttemptSettlement::SettledEarly;
                    }
                    Some(ActiveAttempt::AwaitingAck {
                        epoch, revision, ..
                    }) if *epoch == attempt.epoch() && *revision == attempt.revision() => {
                        active.remove(attempt.token());
                    }
                    _ => {}
                }
            }
        }
    }

    async fn drive_record(
        &self,
        origin: OwnedStreamScope,
        record: OutboxRecord,
        epoch: HostingEpoch,
        now: OutboxTime,
        guard: ActiveGuard,
    ) -> OutboxCycleReport<Store::Error, Transport::Error> {
        let ctx = RelayContext {
            origin: &origin,
            epoch,
            now,
            retry: self.config.retry(),
        };
        match record.head().progress() {
            OutboxProgress::Ready | OutboxProgress::RetryAt { .. } => {
                self.drive_claim_and_publish(ctx, record, guard).await
            }
            OutboxProgress::Publishing(_) => self.drive_recover(ctx, record).await,
            OutboxProgress::Reconciling => self.drive_reconcile(ctx, record, guard).await,
            progress @ (OutboxProgress::Published(_)
            | OutboxProgress::Quarantined(_)
            | OutboxProgress::DeadLettered) => {
                let mut report = OutboxCycleReport::default();
                report.record_refusal(
                    record.intent().token().clone(),
                    OutboxRefusal::WrongPhase { progress },
                );
                report
            }
        }
    }

    async fn drive_claim_and_publish(
        &self,
        ctx: RelayContext<'_>,
        record: OutboxRecord,
        guard: ActiveGuard,
    ) -> OutboxCycleReport<Store::Error, Transport::Error> {
        let mut report = OutboxCycleReport::default();
        let token = record.intent().token().clone();

        if matches!(
            record.head().progress(),
            OutboxProgress::RetryAt {
                prior: PriorPublication::Unresolved,
                ..
            }
        ) && record.attempts() >= ctx.retry.max_attempts().get()
        {
            return self.drive_quarantine_retry(ctx, &record).await;
        }

        let claim_write = match evaluate_claim(ctx, &record) {
            Ok(ClaimOutcome::NotDue) => {
                report.awaiting = 1;
                return report;
            }
            Ok(ClaimOutcome::Write(write)) => {
                let result = self.store.commit_progress(&write).await;
                report.record_progress_commit(token, write.next_progress(), result);
                return report;
            }
            Ok(ClaimOutcome::Claim(claim_write)) => claim_write,
            Err(refusal) => {
                report.record_refusal(token, refusal);
                return report;
            }
        };

        match self.store.commit_claim(&claim_write).await {
            Ok(OutboxCommit::Applied) => {}
            Ok(OutboxCommit::Refused(refusal)) => {
                report.record_refusal(token, refusal);
                return report;
            }
            Ok(OutboxCommit::Contended) => {
                report.contended = 1;
                return report;
            }
            Err(cause) => {
                report.uncertain = 1;
                report
                    .failures
                    .push(OutboxItemFailure::StoreWrite { token, cause });
                return report;
            }
        }

        self.publish_claimed(ctx, record, claim_write, guard).await
    }

    async fn publish_claimed(
        &self,
        ctx: RelayContext<'_>,
        record: OutboxRecord,
        claim_write: OutboxClaimWrite,
        guard: ActiveGuard,
    ) -> OutboxCycleReport<Store::Error, Transport::Error> {
        let mut report = OutboxCycleReport::default();
        let token = record.intent().token().clone();

        guard.set_revision(claim_write.next_revision());
        let dispatch = OutboxDispatch::new(
            record.intent().clone(),
            claim_write.next_epoch(),
            claim_write.next_revision(),
        );
        let outcome = match self.transport.publish(&dispatch).await {
            Ok(outcome) => outcome,
            Err(cause) => {
                report.failures.push(OutboxItemFailure::Transport {
                    token: token.clone(),
                    cause,
                });
                PublicationOutcome::Uncertain
            }
        };

        match evaluate_publication(ctx, &record, &claim_write, outcome) {
            Ok(PublicationDecision::Write(write)) => {
                let result = self.store.commit_progress(&write).await;
                report.record_progress_commit(token, write.next_progress(), result);
            }
            Ok(PublicationDecision::AwaitAck) => {
                guard.finish_awaiting(deadline_with(ctx.now, self.config.ack_timeout()));
                report.awaiting = 1;
            }
            Err(refusal) => {
                report.record_refusal(token, refusal);
            }
        }

        report
    }

    async fn drive_quarantine_retry(
        &self,
        ctx: RelayContext<'_>,
        record: &OutboxRecord,
    ) -> OutboxCycleReport<Store::Error, Transport::Error> {
        let mut report = OutboxCycleReport::default();
        let token = record.intent().token().clone();
        let write_decision = {
            let intent_view = record.intent().as_intent();
            let head_view = record.head().as_head();
            let authority = OutboxAuthority::new(ctx.origin.as_scope(), Some(ctx.epoch));
            let machine = OutboxRelayMachine::new(&intent_view, ctx.epoch);
            match machine.decide(authority, &head_view, OutboxEvent::QuarantineRetry) {
                Ok(OutboxDecision::Write(update)) => {
                    Ok(OutboxProgressWrite::from_update(update, record.attempts()))
                }
                Ok(_) => Err(OutboxRefusal::WrongPhase {
                    progress: record.head().progress(),
                }),
                Err(refusal) => Err(refusal),
            }
        };

        match write_decision {
            Ok(write) => {
                let result = self.store.commit_progress(&write).await;
                report.record_progress_commit(token, write.next_progress(), result);
            }
            Err(refusal) => report.record_refusal(token, refusal),
        }

        report
    }

    async fn drive_recover(
        &self,
        ctx: RelayContext<'_>,
        record: OutboxRecord,
    ) -> OutboxCycleReport<Store::Error, Transport::Error> {
        let mut report = OutboxCycleReport::default();
        let token = record.intent().token().clone();
        let disposition = if record.intent().route().reconciles() {
            UncertainPublication::Reconcile
        } else if record.attempts() < ctx.retry.max_attempts().get() {
            UncertainPublication::RetryAt(ctx.now)
        } else {
            UncertainPublication::Quarantine
        };

        let write_decision = {
            let intent_view = record.intent().as_intent();
            let head_view = record.head().as_head();
            let authority = OutboxAuthority::new(ctx.origin.as_scope(), Some(ctx.epoch));
            let machine = OutboxRelayMachine::new(&intent_view, ctx.epoch);
            match machine.decide(
                authority,
                &head_view,
                OutboxEvent::Recover {
                    attempt: *head_view.stamp(),
                    disposition,
                },
            ) {
                Ok(OutboxDecision::Write(update)) => {
                    Ok(OutboxProgressWrite::from_update(update, record.attempts()))
                }
                Ok(_) => Err(OutboxRefusal::WrongPhase {
                    progress: record.head().progress(),
                }),
                Err(refusal) => Err(refusal),
            }
        };

        match write_decision {
            Ok(write) => {
                let result = self.store.commit_progress(&write).await;
                report.record_progress_commit(token, write.next_progress(), result);
            }
            Err(refusal) => report.record_refusal(token, refusal),
        }

        report
    }

    async fn drive_reconcile(
        &self,
        ctx: RelayContext<'_>,
        record: OutboxRecord,
        guard: ActiveGuard,
    ) -> OutboxCycleReport<Store::Error, Transport::Error> {
        let mut report = OutboxCycleReport::default();
        let token = record.intent().token().clone();

        let active_head: OwnedOutboxHead = match evaluate_take_reconciliation(ctx, &record) {
            Ok(TakeReconciliationDecision::Query) => record.head().clone(),
            Ok(TakeReconciliationDecision::Take(write)) => {
                match self.store.commit_progress(&write).await {
                    Ok(OutboxCommit::Applied) => {
                        if write.next_progress() != OutboxProgress::Reconciling {
                            report.record_applied_progress(write.next_progress());
                            return report;
                        }
                        let next_head = write.next_head();
                        guard.set_revision(next_head.stamp().revision());
                        next_head
                    }
                    Ok(OutboxCommit::Refused(refusal)) => {
                        report.record_refusal(token, refusal);
                        return report;
                    }
                    Ok(OutboxCommit::Contended) => {
                        report.contended = 1;
                        return report;
                    }
                    Err(cause) => {
                        report.uncertain = 1;
                        report
                            .failures
                            .push(OutboxItemFailure::StoreWrite { token, cause });
                        return report;
                    }
                }
            }
            Err(refusal) => {
                report.record_refusal(token, refusal);
                return report;
            }
        };

        let dispatch = OutboxDispatch::new(
            record.intent().clone(),
            active_head.stamp().epoch(),
            active_head.stamp().revision(),
        );
        let outcome = match self.transport.reconcile(&dispatch).await {
            Ok(outcome) => outcome,
            Err(cause) => {
                report.failures.push(OutboxItemFailure::Transport {
                    token: token.clone(),
                    cause,
                });
                ReconciliationOutcome::Unknown
            }
        };

        match evaluate_reconciliation(ctx, &record, &active_head, outcome) {
            Ok(ReconcileDecision::Write(write)) => {
                let result = self.store.commit_progress(&write).await;
                report.record_progress_commit(token, write.next_progress(), result);
            }
            Ok(ReconcileDecision::Await) => {
                report.awaiting = 1;
            }
            Err(refusal) => report.record_refusal(token, refusal),
        }

        report
    }
}

fn evaluate_claim(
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

fn evaluate_publication(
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

fn evaluate_take_reconciliation(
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

fn evaluate_reconciliation(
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

enum ClaimOutcome {
    Claim(OutboxClaimWrite),
    Write(OutboxProgressWrite),
    NotDue,
}

enum PublicationDecision {
    Write(OutboxProgressWrite),
    AwaitAck,
}

enum TakeReconciliationDecision {
    Take(OutboxProgressWrite),
    Query,
}

enum ReconcileDecision {
    Write(OutboxProgressWrite),
    Await,
}

#[cfg(test)]
mod tests {
    use std::future::{Future, ready};
    use std::io;
    use std::num::{NonZeroU64, NonZeroU128, NonZeroUsize};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
    use std::time::Duration;

    use super::{ActiveAttempt, OriginCursor, OutboxRelay};
    use crate::ports::outbox::{
        ActionableOutbox, CommandGeneration, CommandId, HostingEpoch, OutboxClaimWrite,
        OutboxCommit, OutboxDispatch, OutboxPort, OutboxProgressWrite, OutboxRecord, OutboxRefusal,
        OutboxRelayConfig, OutboxSnapshot, OutboxTime, OutboxTransportPort, OwnedDeliveryToken,
        OwnedOutboxHead, OwnedOutboxIntent, OwnedOutboxRoute, OwnedStreamScope, PublicationAck,
        PublicationConfirmation, PublicationOutcome,
    };

    fn test_epoch(value: u64) -> HostingEpoch {
        HostingEpoch::new(NonZeroU64::new(value).expect("non-zero epoch"))
    }

    fn test_token(origin: &OwnedStreamScope, ordinal: u32) -> OwnedDeliveryToken {
        OwnedDeliveryToken::new(
            origin.clone(),
            CommandId::new(
                CommandGeneration::new(NonZeroU64::new(1).expect("non-zero gen")),
                NonZeroU128::new(7).expect("non-zero disc"),
            ),
            ordinal,
        )
    }

    struct MidBatchFenceStore {
        origin: OwnedStreamScope,
        fenced_on_claim: AtomicBool,
    }

    impl OutboxPort for MidBatchFenceStore {
        type Error = io::Error;

        fn load_actionable(
            &self,
            origin: &OwnedStreamScope,
            _now: OutboxTime,
            _after: Option<&OwnedDeliveryToken>,
            _limit: NonZeroUsize,
        ) -> impl Future<Output = Result<ActionableOutbox, Self::Error>> + Send {
            let token = test_token(origin, 1);
            let intent = OwnedOutboxIntent::new(
                token.clone(),
                OwnedOutboxRoute::Durable {
                    recipient: OwnedStreamScope::new("prod", "ledger", b"r1".as_slice()),
                    acknowledgement: PublicationAck::RecipientCommitted,
                },
                b"p".as_slice(),
            );
            let record = OutboxRecord::new(
                intent,
                OwnedOutboxHead::ready(token.clone(), test_epoch(1)),
                0,
            )
            .expect("valid ready");
            ready(Ok(ActionableOutbox::new(
                Some(test_epoch(1)),
                vec![record],
                Some(token),
            )))
        }

        fn load_record(
            &self,
            _token: &OwnedDeliveryToken,
        ) -> impl Future<Output = Result<OutboxSnapshot, Self::Error>> + Send {
            ready(Ok(OutboxSnapshot::new(Some(test_epoch(2)), None)))
        }

        fn commit_claim(
            &self,
            write: &OutboxClaimWrite,
        ) -> impl Future<Output = Result<OutboxCommit, Self::Error>> + Send {
            self.fenced_on_claim.store(true, AtomicOrdering::Release);
            let Err(mismatch) = write.next_epoch().check(Some(test_epoch(2))) else {
                return ready(Ok(OutboxCommit::Applied));
            };
            ready(Ok(OutboxCommit::Refused(OutboxRefusal::EpochFenced(
                mismatch,
            ))))
        }

        fn commit_progress(
            &self,
            _write: &OutboxProgressWrite,
        ) -> impl Future<Output = Result<OutboxCommit, Self::Error>> + Send {
            ready(Ok(OutboxCommit::Applied))
        }
    }

    struct ReadyTransport;

    impl OutboxTransportPort for ReadyTransport {
        type Error = io::Error;

        fn publish(
            &self,
            _dispatch: &OutboxDispatch,
        ) -> impl Future<Output = Result<PublicationOutcome, Self::Error>> + Send {
            ready(Ok(PublicationOutcome::Confirmed(
                PublicationConfirmation::RecipientCommitted,
            )))
        }
    }

    #[tokio::test]
    async fn mid_batch_fence_immediately_prunes_stale_epoch_state_and_keeps_newer_epoch() {
        let origin = OwnedStreamScope::new("prod", "orders", b"whitebox-fence".as_slice());
        let store = Arc::new(MidBatchFenceStore {
            origin: origin.clone(),
            fenced_on_claim: AtomicBool::new(false),
        });
        let config = OutboxRelayConfig::standard()
            .with_ack_timeout(Duration::from_secs(60))
            .expect("non-zero ack timeout");
        let relay = OutboxRelay::new(Arc::clone(&store), Arc::new(ReadyTransport), config);

        let stale_token = test_token(&origin, 0);
        let live_token = test_token(&origin, 2);
        {
            let mut active = relay.active.lock();
            active.insert(
                stale_token.clone(),
                ActiveAttempt::AwaitingAck {
                    epoch: test_epoch(1),
                    revision: 1,
                    deadline: OutboxTime::from_unix_millis(60_000),
                    inserted_seq: 1,
                },
            );
            active.insert(
                live_token.clone(),
                ActiveAttempt::AwaitingAck {
                    epoch: test_epoch(2),
                    revision: 1,
                    deadline: OutboxTime::from_unix_millis(60_000),
                    inserted_seq: 2,
                },
            );
        }

        let report = relay
            .drain_origin(
                &store.origin,
                test_epoch(1),
                OutboxTime::from_unix_millis(100),
            )
            .await
            .expect("mid-batch fence returns report");
        assert!(store.fenced_on_claim.load(AtomicOrdering::Acquire));
        assert_eq!(report.fenced, 1);
        assert_eq!(report.fenced_by, Some(Some(test_epoch(2))));

        // Immediately after mid-batch fence returns: stale epoch 1 entry & cursor are pruned,
        // while live epoch 2 AwaitingAck is preserved!
        {
            let active = relay.active.lock();
            assert!(!active.contains_key(&stale_token));
            assert!(active.contains_key(&live_token));
        }
        {
            let cursors = relay.cursors.lock();
            assert_eq!(cursors.get(&origin), None);
        }

        // Pre-batch fence of epoch 1 also preserves an epoch 2 cursor.
        {
            let mut cursors = relay.cursors.lock();
            cursors.insert(
                origin.clone(),
                OriginCursor {
                    epoch: test_epoch(2),
                    token: live_token.clone(),
                },
            );
        }
        relay.clear_origin_on_fence(&origin, test_epoch(1), Some(test_epoch(2)));
        {
            let cursors = relay.cursors.lock();
            assert_eq!(
                cursors.get(&origin),
                Some(&OriginCursor {
                    epoch: test_epoch(2),
                    token: live_token,
                })
            );
        }
    }
}
