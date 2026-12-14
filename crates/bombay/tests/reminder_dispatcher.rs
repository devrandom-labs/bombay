//! Deterministic Layer 2b reminder port, bounded `ReminderDispatcher`, Layer 2b `EntityRuntime`/
//! `App` passivation & fairness, `proptest` codec round-trip/injectivity, and defect-inversion
//! suites (`REM-02`, `REM-03`, `REM-05`, `REM-06`).

use std::collections::{BTreeMap, VecDeque};
use std::convert::Infallible;
use std::fmt;
use std::future::{Future, ready};
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use behavior::{Actions, BehaviorActed, InterpreterRequests};
use behavior_actors::StopOnShutdown;
use bombay::actors::ActorExt;
use bombay::entity::{
    Activated, ActivationId, DirectoryConfig, EntityId, EntityRuntime, FenceFailure,
    LocalEntityRuntime, Passivation, RetirementMode,
};
use bombay::ports::reminder::{
    ActionableReminders, CatchUpPolicy, CommandGeneration, DecodedReminderCommand,
    FixedPersistentClock, HostingEpoch, OwnedReminderClaim, OwnedReminderHead,
    OwnedReminderHorizon, OwnedReminderKey, OwnedReminderProgress, OwnedReminderToken,
    OwnedStreamScope, PaginationStatus, PersistentClockPort, PersistentTimestamp,
    ReminderClaimProposal, ReminderCommandDecodeError, ReminderCommit, ReminderConfigError,
    ReminderConsumptionProposal, ReminderCursor, ReminderDeliveryOutcome, ReminderDeliveryPort,
    ReminderDispatch, ReminderDispatcher, ReminderDispatcherConfig, ReminderDispatcherError,
    ReminderDraft, ReminderGeneration, ReminderItemFailure, ReminderMutation, ReminderPending,
    ReminderPort, ReminderRecord, ReminderRefusal, ReminderSchedule, ReminderShutdownReason,
    ReminderSnapshot, SystemPersistentClock, canonical_reminder_command_bytes,
    decode_reminder_command_bytes,
};
use bombay::{App, MailAddr, Reply, ReplyToCaller};
use parking_lot::Mutex;
use proptest::prelude::{Strategy, any, proptest};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;

fn epoch(value: u64) -> HostingEpoch {
    HostingEpoch::new(NonZeroU64::new(value).expect("non-zero test epoch"))
}

fn cmd_gen(value: u64) -> CommandGeneration {
    CommandGeneration::new(NonZeroU64::new(value).expect("non-zero test command generation"))
}

fn rem_gen(value: u64) -> ReminderGeneration {
    ReminderGeneration::new(NonZeroU64::new(value).expect("non-zero test reminder generation"))
        .expect("within 63-bit reminder generation namespace")
}

fn scope(entity: &[u8]) -> OwnedStreamScope {
    OwnedStreamScope::new("prod", "billing", entity)
}

fn key(stream: &OwnedStreamScope, id: &[u8]) -> OwnedReminderKey {
    OwnedReminderKey::new(stream.clone(), id)
}

fn ts(ms: u64) -> PersistentTimestamp {
    PersistentTimestamp::from_unix_millis(ms)
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SimStoreError(&'static str);

impl fmt::Display for SimStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for SimStoreError {}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SimDeliveryError(&'static str);

impl fmt::Display for SimDeliveryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for SimDeliveryError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StoreFault {
    None,
    FailNextLoadActionable,
    FailNextLoadRecord,
    FailNextClaim,
    ContendNextClaim,
    FailNextConsume,
    ContendNextConsume,
}

#[derive(Clone, Debug)]
enum ReloadOverride {
    None,
    Fenced(Option<HostingEpoch>),
    Absent,
    Rescheduled(ReminderGeneration),
    WaitUntil(PersistentTimestamp),
    MissingHorizon,
    SupersededToWaiting,
    AwaitIssuance,
    IssuanceExhausted,
    WrongKey {
        wrong_key: OwnedReminderKey,
        generation: ReminderGeneration,
    },
}

#[derive(Default)]
struct ScopeEntry {
    authority_epoch: Option<HostingEpoch>,
    horizon: Option<OwnedReminderHorizon>,
    rows: BTreeMap<OwnedReminderKey, ReminderRecord>,
}

struct SimReminderStoreState {
    scopes: BTreeMap<OwnedStreamScope, ScopeEntry>,
    fault: StoreFault,
    reload_override: ReloadOverride,
    load_actionable_calls: usize,
    claim_commits: usize,
    consume_commits: usize,
    inject_wrong_scope_record: Option<ReminderRecord>,
    skip_epoch_fence_defect: bool,
}

#[derive(Clone)]
struct SimReminderStore {
    state: Arc<Mutex<SimReminderStoreState>>,
    load_calls_tx: Arc<watch::Sender<usize>>,
}

impl SimReminderStore {
    fn new() -> Self {
        let (load_calls_tx, _rx) = watch::channel(0_usize);
        Self {
            state: Arc::new(Mutex::new(SimReminderStoreState {
                scopes: BTreeMap::new(),
                fault: StoreFault::None,
                reload_override: ReloadOverride::None,
                load_actionable_calls: 0,
                claim_commits: 0,
                consume_commits: 0,
                inject_wrong_scope_record: None,
                skip_epoch_fence_defect: false,
            })),
            load_calls_tx: Arc::new(load_calls_tx),
        }
    }

    fn init_scope(
        &self,
        stream: &OwnedStreamScope,
        authority: Option<HostingEpoch>,
        horizon: Option<OwnedReminderHorizon>,
    ) {
        let mut state = self.state.lock();
        let entry = state.scopes.entry(stream.clone()).or_default();
        entry.authority_epoch = authority;
        entry.horizon = horizon;
    }

    fn set_authority(&self, stream: &OwnedStreamScope, authority: Option<HostingEpoch>) -> usize {
        let mut state = self.state.lock();
        let entry = state.scopes.entry(stream.clone()).or_default();
        entry.authority_epoch = authority;
        state.load_actionable_calls
    }

    fn set_horizon(&self, stream: &OwnedStreamScope, horizon: Option<OwnedReminderHorizon>) {
        let mut state = self.state.lock();
        let entry = state.scopes.entry(stream.clone()).or_default();
        entry.horizon = horizon;
    }

    fn put_record(&self, record: ReminderRecord) {
        let mut state = self.state.lock();
        let stream = record.head().key().scope().clone();
        let entry = state.scopes.entry(stream).or_default();
        entry.rows.insert(record.head().key().clone(), record);
    }

    fn remove_record(&self, target: &OwnedReminderKey) {
        let mut state = self.state.lock();
        if let Some(entry) = state.scopes.get_mut(target.scope()) {
            entry.rows.remove(target);
        }
    }

    fn get_record(&self, target: &OwnedReminderKey) -> Option<ReminderRecord> {
        let state = self.state.lock();
        state
            .scopes
            .get(target.scope())
            .and_then(|entry| entry.rows.get(target))
            .cloned()
    }

    fn set_fault(&self, fault: StoreFault) {
        self.state.lock().fault = fault;
    }

    fn set_reload_override(&self, mode: ReloadOverride) {
        self.state.lock().reload_override = mode;
    }

    fn set_wrong_scope_record(&self, record: ReminderRecord) {
        self.state.lock().inject_wrong_scope_record = Some(record);
    }

    fn enable_skip_epoch_fence_defect(&self) {
        self.state.lock().skip_epoch_fence_defect = true;
    }

    fn load_actionable_calls(&self) -> usize {
        self.state.lock().load_actionable_calls
    }

    fn load_calls_rx(&self) -> watch::Receiver<usize> {
        self.load_calls_tx.subscribe()
    }
}

fn apply_reload_override(
    override_mode: ReloadOverride,
    target: &OwnedReminderKey,
    authority_epoch: Option<HostingEpoch>,
    horizon: Option<OwnedReminderHorizon>,
    record: Option<ReminderRecord>,
) -> ReminderSnapshot {
    let reset_waiting = |existing: ReminderRecord,
                         generation: ReminderGeneration,
                         sched: ReminderSchedule| {
        let head = OwnedReminderHead::scheduled(existing.head().key().clone(), generation, sched)
            .expect("valid reset head");
        ReminderRecord::new(head, existing.payload())
    };
    match override_mode {
        ReloadOverride::None => ReminderSnapshot::new(authority_epoch, horizon, record),
        ReloadOverride::Fenced(observed) => ReminderSnapshot::new(observed, horizon, record),
        ReloadOverride::Absent => ReminderSnapshot::new(authority_epoch, horizon, None),
        ReloadOverride::Rescheduled(new_gen) => {
            let bumped = record.map(|r| {
                let sched = r.head().schedule();
                reset_waiting(r, new_gen, sched)
            });
            ReminderSnapshot::new(authority_epoch, horizon, bumped)
        }
        ReloadOverride::WaitUntil(future_due) => {
            let waiting = record.map(|r| {
                let generation = r.head().generation();
                reset_waiting(r, generation, ReminderSchedule::Once { due: future_due })
            });
            ReminderSnapshot::new(authority_epoch, horizon, waiting)
        }
        ReloadOverride::MissingHorizon => ReminderSnapshot::new(authority_epoch, None, record),
        ReloadOverride::SupersededToWaiting => {
            let waiting = record.map(|r| {
                let (generation, sched) = (r.head().generation(), r.head().schedule());
                reset_waiting(r, generation, sched)
            });
            ReminderSnapshot::new(authority_epoch, horizon, waiting)
        }
        ReloadOverride::AwaitIssuance => {
            let waiting = record.map(|r| {
                let (generation, sched) = (r.head().generation(), r.head().schedule());
                reset_waiting(r, generation, sched)
            });
            let exhausted =
                OwnedReminderHorizon::new(target.scope().clone(), cmd_gen(2), Some(cmd_gen(2)))
                    .expect("valid expired-at-issued horizon");
            ReminderSnapshot::new(authority_epoch, Some(exhausted), waiting)
        }
        ReloadOverride::IssuanceExhausted => {
            let waiting = record.map(|r| {
                let (generation, sched) = (r.head().generation(), r.head().schedule());
                reset_waiting(r, generation, sched)
            });
            let max_gen = cmd_gen(u64::MAX);
            let exhausted =
                OwnedReminderHorizon::new(target.scope().clone(), max_gen, Some(max_gen))
                    .expect("valid u64::MAX exhausted horizon");
            ReminderSnapshot::new(authority_epoch, Some(exhausted), waiting)
        }
        ReloadOverride::WrongKey {
            wrong_key,
            generation,
        } => {
            let miskeyed = record.map(|existing| {
                let head = OwnedReminderHead::restore(
                    wrong_key,
                    generation,
                    existing.head().schedule(),
                    existing.head().progress().clone(),
                )
                .expect("valid miskeyed head");
                ReminderRecord::new(head, existing.payload())
            });
            ReminderSnapshot::new(authority_epoch, horizon, miskeyed)
        }
    }
}

impl ReminderPort for SimReminderStore {
    type Error = SimStoreError;

    fn load_actionable(
        &self,
        stream: &OwnedStreamScope,
        now: PersistentTimestamp,
        after: Option<&OwnedReminderKey>,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<ActionableReminders, Self::Error>> + Send {
        let mut state = self.state.lock();
        state.load_actionable_calls = state.load_actionable_calls.saturating_add(1);
        self.load_calls_tx.send_replace(state.load_actionable_calls);
        if state.fault == StoreFault::FailNextLoadActionable {
            state.fault = StoreFault::None;
            return ready(Err(SimStoreError("injected load_actionable error")));
        }

        let Some(entry) = state.scopes.get(stream) else {
            return ready(Ok(ActionableReminders::new(
                None,
                None,
                Vec::new(),
                None,
                None,
            )));
        };

        let authority_epoch = entry.authority_epoch;
        let horizon = entry.horizon.clone();

        // Compute global minimum future deadline across ALL Waiting rows in scope (not only > after).
        let mut next_due: Option<PersistentTimestamp> = None;
        let mut actionable: Vec<ReminderRecord> = Vec::new();
        for (row_key, record) in &entry.rows {
            if let Some(future_due) = record.head().next_due_after(now) {
                next_due = Some(match next_due {
                    Some(existing) => existing.min(future_due),
                    None => future_due,
                });
                continue;
            }
            if matches!(
                record.head().progress(),
                OwnedReminderProgress::Cursor(ReminderCursor::Complete { .. })
            ) {
                continue;
            }
            if after.is_some_and(|cursor| row_key <= cursor) {
                continue;
            }
            actionable.push(record.clone());
        }

        if let Some(wrong) = state.inject_wrong_scope_record.take() {
            actionable.push(wrong);
        }

        let has_more = actionable.len() > limit.get();
        actionable.truncate(limit.get());
        let next_cursor = if has_more {
            actionable.last().map(|r| r.head().key().clone())
        } else {
            None
        };

        ready(Ok(ActionableReminders::new(
            authority_epoch,
            horizon,
            actionable,
            next_due,
            next_cursor,
        )))
    }

    fn load_record(
        &self,
        target: &OwnedReminderKey,
    ) -> impl Future<Output = Result<ReminderSnapshot, Self::Error>> + Send {
        let mut state = self.state.lock();
        if state.fault == StoreFault::FailNextLoadRecord {
            state.fault = StoreFault::None;
            return ready(Err(SimStoreError("injected load_record error")));
        }

        let override_mode = std::mem::replace(&mut state.reload_override, ReloadOverride::None);
        let Some(entry) = state.scopes.get(target.scope()) else {
            return ready(Ok(ReminderSnapshot::new(None, None, None)));
        };
        let snapshot = apply_reload_override(
            override_mode,
            target,
            entry.authority_epoch,
            entry.horizon.clone(),
            entry.rows.get(target).cloned(),
        );
        ready(Ok(snapshot))
    }

    fn commit_claim(
        &self,
        proposal: &ReminderClaimProposal,
    ) -> impl Future<Output = Result<ReminderCommit, Self::Error>> + Send {
        let mut state = self.state.lock();
        match state.fault {
            StoreFault::FailNextClaim => {
                state.fault = StoreFault::None;
                return ready(Err(SimStoreError("injected claim write error")));
            }
            StoreFault::ContendNextClaim => {
                state.fault = StoreFault::None;
                return ready(Ok(ReminderCommit::Contended));
            }
            _ => {}
        }

        let skip_fence = state.skip_epoch_fence_defect;
        let Some(entry) = state.scopes.get_mut(proposal.key().scope()) else {
            return ready(Ok(ReminderCommit::Refused(ReminderRefusal::Absent)));
        };
        let Some(horizon) = entry.horizon.as_ref() else {
            return ready(Ok(ReminderCommit::Refused(ReminderRefusal::Absent)));
        };
        let authority_epoch = if skip_fence {
            Some(proposal.epoch())
        } else {
            entry.authority_epoch
        };
        let current = entry.rows.get(proposal.key()).map(ReminderRecord::head);
        if let Err(refusal) =
            proposal.check(proposal.key().scope(), authority_epoch, current, horizon)
        {
            return ready(Ok(ReminderCommit::Refused(refusal)));
        }
        let Some(existing) = entry.rows.get(proposal.key()).cloned() else {
            return ready(Ok(ReminderCommit::Refused(ReminderRefusal::Absent)));
        };
        let claimed = OwnedReminderHead::restore(
            existing.head().key().clone(),
            existing.head().generation(),
            existing.head().schedule(),
            OwnedReminderProgress::Claimed(OwnedReminderClaim::new(
                proposal.pending(),
                proposal.next().original(),
            )),
        )
        .expect("valid claimed head");
        entry.rows.insert(
            proposal.key().clone(),
            ReminderRecord::new(claimed, existing.payload()),
        );
        state.claim_commits = state.claim_commits.saturating_add(1);
        ready(Ok(ReminderCommit::Applied))
    }

    fn commit_consumption(
        &self,
        proposal: &ReminderConsumptionProposal,
    ) -> impl Future<Output = Result<ReminderCommit, Self::Error>> + Send {
        let mut state = self.state.lock();
        match state.fault {
            StoreFault::FailNextConsume => {
                state.fault = StoreFault::None;
                return ready(Err(SimStoreError("injected consume write error")));
            }
            StoreFault::ContendNextConsume => {
                state.fault = StoreFault::None;
                return ready(Ok(ReminderCommit::Contended));
            }
            _ => {}
        }

        let skip_fence = state.skip_epoch_fence_defect;
        let Some(entry) = state.scopes.get_mut(proposal.key().scope()) else {
            return ready(Ok(ReminderCommit::Refused(ReminderRefusal::Absent)));
        };
        let authority_epoch = if skip_fence {
            Some(proposal.epoch())
        } else {
            entry.authority_epoch
        };
        let current = entry.rows.get(proposal.key()).map(ReminderRecord::head);
        if let Err(refusal) = proposal.check(proposal.key().scope(), authority_epoch, current) {
            return ready(Ok(ReminderCommit::Refused(refusal)));
        }
        let Some(existing) = entry.rows.get(proposal.key()).cloned() else {
            return ready(Ok(ReminderCommit::Refused(ReminderRefusal::Absent)));
        };
        let next_head = OwnedReminderHead::restore(
            existing.head().key().clone(),
            existing.head().generation(),
            existing.head().schedule(),
            OwnedReminderProgress::Cursor(proposal.next()),
        )
        .expect("valid cursor head");
        entry.rows.insert(
            proposal.key().clone(),
            ReminderRecord::new(next_head, existing.payload()),
        );
        state.consume_commits = state.consume_commits.saturating_add(1);
        ready(Ok(ReminderCommit::Applied))
    }
}

struct DeliveredRecord {
    token: OwnedReminderToken,
    epoch: HostingEpoch,
    due: PersistentTimestamp,
    payload: Vec<u8>,
    original: Vec<u8>,
}

enum DeliveryScript {
    Outcome(ReminderDeliveryOutcome),
    Error(&'static str),
    CancelRowThenOutcome {
        store: SimReminderStore,
        outcome: ReminderDeliveryOutcome,
    },
    WaitGateThenConsume {
        gate_rx: watch::Receiver<bool>,
    },
    YieldOnceThenConsume,
    Panic(&'static str),
}

struct InFlightGuard(Arc<AtomicUsize>);

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

struct SimReminderDeliveryState {
    default_outcome: ReminderDeliveryOutcome,
    scripts: VecDeque<DeliveryScript>,
    delivered: Vec<DeliveredRecord>,
}

#[derive(Clone)]
struct SimReminderDelivery {
    state: Arc<Mutex<SimReminderDeliveryState>>,
    in_flight: Arc<AtomicUsize>,
    peak_in_flight: Arc<AtomicUsize>,
    entered_tx: Arc<watch::Sender<usize>>,
}

impl SimReminderDelivery {
    fn new(default_outcome: ReminderDeliveryOutcome) -> Self {
        let (entered_tx, _rx) = watch::channel(0_usize);
        Self {
            state: Arc::new(Mutex::new(SimReminderDeliveryState {
                default_outcome,
                scripts: VecDeque::new(),
                delivered: Vec::new(),
            })),
            in_flight: Arc::new(AtomicUsize::new(0)),
            peak_in_flight: Arc::new(AtomicUsize::new(0)),
            entered_tx: Arc::new(entered_tx),
        }
    }

    fn push_script(&self, script: DeliveryScript) {
        self.state.lock().scripts.push_back(script);
    }

    fn delivered(&self) -> Vec<OwnedReminderToken> {
        self.state
            .lock()
            .delivered
            .iter()
            .map(|entry| entry.token.clone())
            .collect()
    }

    fn delivered_records(&self) -> Vec<DeliveredRecord> {
        self.state
            .lock()
            .delivered
            .iter()
            .map(|entry| DeliveredRecord {
                token: entry.token.clone(),
                epoch: entry.epoch,
                due: entry.due,
                payload: entry.payload.clone(),
                original: entry.original.clone(),
            })
            .collect()
    }

    fn peak_in_flight(&self) -> usize {
        self.peak_in_flight.load(Ordering::Acquire)
    }

    fn entered_rx(&self) -> watch::Receiver<usize> {
        self.entered_tx.subscribe()
    }
}

impl ReminderDeliveryPort for SimReminderDelivery {
    type Error = SimDeliveryError;

    async fn deliver(
        &self,
        dispatch: &ReminderDispatch,
    ) -> Result<ReminderDeliveryOutcome, Self::Error> {
        let active = self.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
        let _in_flight_guard = InFlightGuard(Arc::clone(&self.in_flight));
        self.peak_in_flight.fetch_max(active, Ordering::AcqRel);
        self.entered_tx.send_modify(|count| {
            *count = count.saturating_add(1);
        });

        let script = {
            let mut state = self.state.lock();
            state.delivered.push(DeliveredRecord {
                token: dispatch.token().clone(),
                epoch: dispatch.epoch(),
                due: dispatch.due(),
                payload: dispatch.payload().to_vec(),
                original: dispatch.original().to_vec(),
            });
            state
                .scripts
                .pop_front()
                .unwrap_or(DeliveryScript::Outcome(state.default_outcome))
        };

        match script {
            DeliveryScript::Outcome(outcome) => Ok(outcome),
            DeliveryScript::Error(msg) => Err(SimDeliveryError(msg)),
            DeliveryScript::CancelRowThenOutcome { store, outcome } => {
                store.remove_record(dispatch.key());
                Ok(outcome)
            }
            DeliveryScript::WaitGateThenConsume { mut gate_rx } => {
                let _ignored = gate_rx.wait_for(|open| *open).await;
                Ok(ReminderDeliveryOutcome::Consumed)
            }
            DeliveryScript::YieldOnceThenConsume => {
                tokio::task::yield_now().await;
                Ok(ReminderDeliveryOutcome::Consumed)
            }
            DeliveryScript::Panic(msg) => panic!("{msg}"),
        }
    }
}

#[tokio::test]
async fn once_reminder_claims_reloads_delivers_and_completes() {
    let stream = scope(b"order-1");
    let rem_key = key(&stream, b"expire");
    let due = ts(5_000);
    let store = SimReminderStore::new();
    store.init_scope(
        &stream,
        Some(epoch(1)),
        Some(OwnedReminderHorizon::new(stream.clone(), cmd_gen(4), None).expect("valid horizon")),
    );
    let head =
        OwnedReminderHead::scheduled(rem_key.clone(), rem_gen(1), ReminderSchedule::Once { due })
            .expect("valid once head");
    store.put_record(ReminderRecord::new(head, b"cancel-order".as_slice()));

    let delivery = SimReminderDelivery::new(ReminderDeliveryOutcome::Consumed);
    let dispatcher =
        ReminderDispatcher::standard(Arc::new(store.clone()), Arc::new(delivery.clone()));

    // Before due time: not due, next_due reported, zero claims/deliveries.
    let early = dispatcher
        .drain_scope(&stream, epoch(1), ts(4_999))
        .await
        .expect("early drain succeeds");
    assert_eq!(early.inspected, 0);
    assert_eq!(early.claimed, 0);
    assert_eq!(early.next_due, Some(due));
    assert_eq!(delivery.delivered().len(), 0);

    // At due time: claim -> fresh reload -> deliver -> consume -> Complete.
    let fired = dispatcher
        .drain_scope(&stream, epoch(1), due)
        .await
        .expect("due drain succeeds");
    assert_eq!(fired.inspected, 1);
    assert_eq!(fired.claimed, 1);
    assert_eq!(fired.consumed, 1);
    assert_eq!(fired.pagination, PaginationStatus::Exhausted);
    assert!(fired.failures.is_empty());

    let records = delivery.delivered_records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].token.key(), &rem_key);
    assert_eq!(records[0].token.generation(), rem_gen(1));
    assert_eq!(records[0].token.sequence(), 0);
    assert_eq!(records[0].token.command_generation(), cmd_gen(4));
    assert_eq!(records[0].epoch, epoch(1));
    assert_eq!(records[0].due, due);
    assert_eq!(records[0].payload, b"cancel-order");

    let decoded = decode_reminder_command_bytes(&records[0].original)
        .expect("canonical bytes decode cleanly");
    assert_eq!(decoded.key, rem_key);
    assert_eq!(decoded.generation, rem_gen(1));
    assert_eq!(decoded.sequence, 0);
    assert_eq!(decoded.due, due);
    assert_eq!(decoded.payload.as_ref(), b"cancel-order");

    let stored = store.get_record(&rem_key).expect("row remains at Complete");
    assert_eq!(
        stored.head().progress(),
        &OwnedReminderProgress::Cursor(ReminderCursor::Complete { last: 0 })
    );

    // Subsequent drain is an idempotent no-op.
    let after = dispatcher
        .drain_scope(&stream, epoch(1), ts(9_000))
        .await
        .expect("post-complete drain succeeds");
    assert_eq!(after.inspected, 0);
    assert_eq!(delivery.delivered().len(), 1);
}

#[tokio::test]
async fn periodic_catch_up_policies_and_bounded_replay_immediate_spawn_catchup() {
    let stream = scope(b"sub-1");
    let store = SimReminderStore::new();
    store.init_scope(
        &stream,
        Some(epoch(1)),
        Some(OwnedReminderHorizon::new(stream.clone(), cmd_gen(1), None).expect("valid horizon")),
    );

    let interval = NonZeroU64::new(1_000).expect("non-zero interval");
    let skip_key = key(&stream, b"a-skip");
    let coalesce_key = key(&stream, b"b-coalesce");
    let replay_key = key(&stream, b"c-replay");

    store.put_record(ReminderRecord::new(
        OwnedReminderHead::scheduled(
            skip_key.clone(),
            rem_gen(1),
            ReminderSchedule::Periodic {
                first: ts(1_000),
                interval_ms: interval,
                catch_up: CatchUpPolicy::SkipMissed,
            },
        )
        .expect("skip head"),
        b"skip".as_slice(),
    ));
    store.put_record(ReminderRecord::new(
        OwnedReminderHead::scheduled(
            coalesce_key.clone(),
            rem_gen(2),
            ReminderSchedule::Periodic {
                first: ts(1_000),
                interval_ms: interval,
                catch_up: CatchUpPolicy::CoalesceLatest,
            },
        )
        .expect("coalesce head"),
        b"coalesce".as_slice(),
    ));
    store.put_record(ReminderRecord::new(
        OwnedReminderHead::scheduled(
            replay_key.clone(),
            rem_gen(3),
            ReminderSchedule::Periodic {
                first: ts(1_000),
                interval_ms: interval,
                catch_up: CatchUpPolicy::BoundedReplay {
                    max_ticks: NonZeroUsize::new(3).expect("non-zero max ticks"),
                },
            },
        )
        .expect("replay head"),
        b"replay".as_slice(),
    ));

    let delivery = SimReminderDelivery::new(ReminderDeliveryOutcome::Consumed);
    // Long poll_interval proves BoundedReplay loops immediately on replay_pending > 0 without sleeping 60s.
    let config = ReminderDispatcherConfig::standard()
        .with_poll_interval(Duration::from_secs(60))
        .expect("non-zero poll interval");
    let dispatcher =
        ReminderDispatcher::new(Arc::new(store.clone()), Arc::new(delivery.clone()), config);

    // At t = 5_000: ticks 0, 1, 2, 3, 4 are due (through = 4).
    // SkipMissed fires seq 0 -> Waiting(5).
    // CoalesceLatest fires seq 4 -> Waiting(5).
    // BoundedReplay(3) fires seq 2 -> Replay(3..=4) -> seq 3 -> Replay(4..=4) -> seq 4 -> Waiting(5).
    let clock = FixedPersistentClock::new(ts(5_000));
    let mut entered = delivery.entered_rx();
    let handle = dispatcher.spawn_scope(stream.clone(), epoch(1), clock);

    tokio::time::timeout(
        Duration::from_secs(2),
        entered.wait_for(|count| *count >= 5),
    )
    .await
    .expect("all 5 ticks (1 skip + 1 coalesce + 3 bounded replay) drain immediately without 60s poll wait")
    .expect("entered watch open");

    let shutdown = handle.close().await.expect("graceful close");
    assert_eq!(shutdown.reason, ReminderShutdownReason::Closed);
    assert_eq!(shutdown.consumed, 5);

    let seqs_for = |target: &OwnedReminderKey| -> Vec<u64> {
        delivery
            .delivered()
            .into_iter()
            .filter(|tok| tok.key() == target)
            .map(|tok| tok.sequence())
            .collect()
    };
    assert_eq!(seqs_for(&skip_key), vec![0]);
    assert_eq!(seqs_for(&coalesce_key), vec![4]);
    assert_eq!(seqs_for(&replay_key), vec![2, 3, 4]);

    for k in [&skip_key, &coalesce_key, &replay_key] {
        assert_eq!(
            store
                .get_record(k)
                .expect("record exists")
                .head()
                .progress(),
            &OwnedReminderProgress::Cursor(ReminderCursor::Waiting { next: 5 })
        );
    }
}

#[tokio::test]
async fn spawn_scope_does_not_busy_spin_on_deferred_or_fixed_clock_and_stops_on_fence() {
    let stream = scope(b"spin-check");
    let rem_key = key(&stream, b"deferred-one");
    let store = SimReminderStore::new();
    store.init_scope(
        &stream,
        Some(epoch(1)),
        Some(OwnedReminderHorizon::new(stream.clone(), cmd_gen(1), None).expect("valid horizon")),
    );
    store.put_record(ReminderRecord::new(
        OwnedReminderHead::scheduled(
            rem_key,
            rem_gen(1),
            ReminderSchedule::Once { due: ts(1_000) },
        )
        .expect("valid head"),
        b"retry-me".as_slice(),
    ));

    let delivery = SimReminderDelivery::new(ReminderDeliveryOutcome::Deferred);
    let config = ReminderDispatcherConfig::standard()
        .with_poll_interval(Duration::from_millis(40))
        .expect("non-zero poll interval");
    let dispatcher =
        ReminderDispatcher::new(Arc::new(store.clone()), Arc::new(delivery.clone()), config);
    let clock = FixedPersistentClock::new(ts(1_000));
    let handle = dispatcher.spawn_scope(stream.clone(), epoch(1), clock.clone());

    tokio::time::sleep(Duration::from_millis(110)).await;
    let calls = store.load_actionable_calls();
    assert!(
        (1..=6).contains(&calls),
        "expected bounded polling (~3 cycles in 110ms at 40ms interval), got {calls}"
    );

    // Advance authority to epoch 2 atomically under store lock so every later load_actionable
    // call is guaranteed to observe Some(epoch(2)) (zero TOCTOU race with handle.close()).
    let mut load_calls = store.load_calls_rx();
    let calls_at_fence = store.set_authority(&stream, Some(epoch(2)));
    handle.wake();
    tokio::time::timeout(
        Duration::from_secs(2),
        load_calls.wait_for(|count| *count > calls_at_fence),
    )
    .await
    .expect("worker observes wake and polls fenced epoch")
    .expect("load_calls watch open");
    let report = tokio::time::timeout(Duration::from_secs(2), handle.close())
        .await
        .expect("worker stops promptly on fence")
        .expect("worker task joined cleanly");
    assert_eq!(
        report.reason,
        ReminderShutdownReason::EpochFenced {
            observed: Some(epoch(2)),
        }
    );

    // Verify FixedPersistentClock::set/advance and SystemPersistentClock smoke check.
    clock.set(ts(2_000));
    clock.advance(Duration::from_millis(250));
    assert_eq!(clock.now(), ts(2_250));
    assert!(SystemPersistentClock.now().unix_millis() > 0);
}

#[tokio::test]
async fn spawn_scope_wakes_on_periodic_next_due() {
    // Periodic tick consumption folds successor Waiting next_due into report.next_due,
    // so spawn_scope wakes in ~25ms instead of sleeping the 60s poll_interval.
    let stream = scope(b"periodic-wakeup");
    let rem_key = key(&stream, b"heartbeat");
    let now = SystemPersistentClock.now();
    let store = SimReminderStore::new();
    store.init_scope(
        &stream,
        Some(epoch(1)),
        Some(OwnedReminderHorizon::new(stream.clone(), cmd_gen(1), None).expect("valid horizon")),
    );
    let interval = NonZeroU64::new(25).expect("non-zero 25ms interval");
    store.put_record(ReminderRecord::new(
        OwnedReminderHead::scheduled(
            rem_key.clone(),
            rem_gen(1),
            ReminderSchedule::Periodic {
                first: now,
                interval_ms: interval,
                catch_up: CatchUpPolicy::SkipMissed,
            },
        )
        .expect("valid periodic head"),
        b"ping".as_slice(),
    ));

    let delivery = SimReminderDelivery::new(ReminderDeliveryOutcome::Consumed);
    let config = ReminderDispatcherConfig::standard()
        .with_poll_interval(Duration::from_secs(60))
        .expect("non-zero poll interval");
    let dispatcher =
        ReminderDispatcher::new(Arc::new(store.clone()), Arc::new(delivery.clone()), config);

    // Single drain_scope proves report.next_due folds successor Waiting deadline directly.
    let first_report = dispatcher
        .drain_scope(&stream, epoch(1), now)
        .await
        .expect("first periodic drain succeeds");
    assert_eq!(first_report.consumed, 1);
    assert_eq!(
        first_report.next_due,
        Some(ts(now.unix_millis().saturating_add(25)))
    );

    // Spawn worker with 60s poll_interval: next tick (seq 1) must fire within 2s via next_due sleep!
    let mut entered = delivery.entered_rx();
    let handle = dispatcher.spawn_scope(stream.clone(), epoch(1), SystemPersistentClock);
    tokio::time::timeout(
        Duration::from_secs(2),
        entered.wait_for(|count| *count >= 3),
    )
    .await
    .expect("spawn_scope wakes on periodic next_due (< 60s poll_interval) for subsequent ticks")
    .expect("entered watch open");
    let shutdown = handle.close().await.expect("graceful close");
    assert_eq!(shutdown.reason, ReminderShutdownReason::Closed);
    assert!(shutdown.consumed >= 2);
}

#[tokio::test]
async fn spawn_scope_does_not_busy_spin_on_await_issuance() {
    // AwaitIssuance (expired_through == Some(issued_through)) must NOT busy-spin.
    let await_stream = scope(b"await-issuance-spin");
    let await_store = SimReminderStore::new();
    await_store.init_scope(
        &await_stream,
        Some(epoch(1)),
        Some(
            OwnedReminderHorizon::new(await_stream.clone(), cmd_gen(2), Some(cmd_gen(2)))
                .expect("valid expired-at-issued horizon"),
        ),
    );
    await_store.put_record(ReminderRecord::new(
        OwnedReminderHead::scheduled(
            key(&await_stream, b"blocked"),
            rem_gen(1),
            ReminderSchedule::Once { due: ts(1_000) },
        )
        .expect("valid head"),
        b"x".as_slice(),
    ));
    let await_delivery = SimReminderDelivery::new(ReminderDeliveryOutcome::Consumed);
    let await_dispatcher = ReminderDispatcher::new(
        Arc::new(await_store.clone()),
        Arc::new(await_delivery),
        ReminderDispatcherConfig::standard()
            .with_poll_interval(Duration::from_millis(40))
            .expect("non-zero poll interval"),
    );
    let await_handle =
        await_dispatcher.spawn_scope(await_stream, epoch(1), FixedPersistentClock::new(ts(1_000)));
    tokio::time::sleep(Duration::from_millis(110)).await;
    let await_calls = await_store.load_actionable_calls();
    assert!(
        (1..=6).contains(&await_calls),
        "AwaitIssuance must not busy-spin (~3 cycles in 110ms at 40ms interval), got {await_calls}"
    );
    let await_shutdown = await_handle.close().await.expect("graceful close");
    assert_eq!(await_shutdown.reason, ReminderShutdownReason::Closed);
}

#[tokio::test]
async fn post_claim_reload_miskeyed_and_revoked_authority_fence() {
    // 1. Post-claim reload returning a different key (both same-gen and diff-gen) -> WrongReminder.
    let stream = scope(b"miskeyed-reload");
    let store = SimReminderStore::new();
    let delivery = SimReminderDelivery::new(ReminderDeliveryOutcome::Consumed);
    let dispatcher =
        ReminderDispatcher::standard(Arc::new(store.clone()), Arc::new(delivery.clone()));
    store.init_scope(
        &stream,
        Some(epoch(1)),
        Some(OwnedReminderHorizon::new(stream.clone(), cmd_gen(1), None).expect("valid horizon")),
    );
    let rem_key = key(&stream, b"expected");
    let wrong_key = key(&stream, b"unrelated");
    for wrong_gen in [rem_gen(1), rem_gen(9)] {
        store.put_record(ReminderRecord::new(
            OwnedReminderHead::scheduled(
                rem_key.clone(),
                rem_gen(1),
                ReminderSchedule::Once { due: ts(100) },
            )
            .expect("valid head"),
            b"p".as_slice(),
        ));
        store.set_reload_override(ReloadOverride::WrongKey {
            wrong_key: wrong_key.clone(),
            generation: wrong_gen,
        });
        let report = dispatcher
            .drain_scope(&stream, epoch(1), ts(100))
            .await
            .expect("miskeyed reload returns report");
        assert_eq!(report.superseded, 0);
        assert_eq!(delivery.delivered().len(), 0);
        assert!(matches!(
            report.failures.as_slice(),
            [ReminderItemFailure::Refused {
                key: failed_key,
                refusal: ReminderRefusal::WrongReminder,
            }] if failed_key == &rem_key
        ));
    }

    // 2. Non-pristine initialized scope with future reminder fences when authority becomes None.
    let revoked_stream = scope(b"revoked-authority");
    let revoked_store = SimReminderStore::new();
    revoked_store.init_scope(
        &revoked_stream,
        None,
        Some(
            OwnedReminderHorizon::new(revoked_stream.clone(), cmd_gen(1), None)
                .expect("valid horizon"),
        ),
    );
    revoked_store.put_record(ReminderRecord::new(
        OwnedReminderHead::scheduled(
            key(&revoked_stream, b"future"),
            rem_gen(1),
            ReminderSchedule::Once { due: ts(9_000) },
        )
        .expect("future head"),
        b"later".as_slice(),
    ));
    let revoked_dispatcher = ReminderDispatcher::standard(
        Arc::new(revoked_store),
        Arc::new(SimReminderDelivery::new(ReminderDeliveryOutcome::Consumed)),
    );
    let revoked_report = revoked_dispatcher
        .drain_scope(&revoked_stream, epoch(1), ts(100))
        .await
        .expect("revoked authority fences cleanly");
    assert_eq!(revoked_report.fenced, 1);
    assert_eq!(revoked_report.fenced_by, Some(None));
}

#[tokio::test]
async fn panicking_delivery_task_conserves_failure_and_releases_guard_and_permit() {
    let panic_stream = scope(b"panic-resilience");
    let panic_store = SimReminderStore::new();
    panic_store.init_scope(
        &panic_stream,
        Some(epoch(1)),
        Some(
            OwnedReminderHorizon::new(panic_stream.clone(), cmd_gen(1), None)
                .expect("valid horizon"),
        ),
    );
    let key_a = key(&panic_stream, b"a-panic");
    let key_b = key(&panic_stream, b"b-sibling");
    panic_store.put_record(ReminderRecord::new(
        OwnedReminderHead::scheduled(
            key_a.clone(),
            rem_gen(1),
            ReminderSchedule::Once { due: ts(100) },
        )
        .expect("head a"),
        b"a".as_slice(),
    ));
    panic_store.put_record(ReminderRecord::new(
        OwnedReminderHead::scheduled(
            key_b.clone(),
            rem_gen(2),
            ReminderSchedule::Once { due: ts(100) },
        )
        .expect("head b"),
        b"b".as_slice(),
    ));
    let panic_delivery = SimReminderDelivery::new(ReminderDeliveryOutcome::Consumed);
    panic_delivery.push_script(DeliveryScript::Panic("simulated delivery panic"));
    panic_delivery.push_script(DeliveryScript::Outcome(ReminderDeliveryOutcome::Consumed));
    let panic_dispatcher = ReminderDispatcher::new(
        Arc::new(panic_store.clone()),
        Arc::new(panic_delivery),
        ReminderDispatcherConfig::standard()
            .with_max_in_flight(NonZeroUsize::new(1).expect("single permit proves release"))
            .expect("valid max_in_flight"),
    );
    let first = panic_dispatcher
        .drain_scope(&panic_stream, epoch(1), ts(100))
        .await
        .expect("panic captured in failures");
    assert_eq!(first.consumed, 1);
    assert!(matches!(
        first.failures.as_slice(),
        [ReminderItemFailure::TaskPanicked { .. }]
    ));
    // Re-draining proves both ActiveGuard and the sole Semaphore permit were released on unwind!
    let recovery = panic_dispatcher
        .drain_scope(&panic_stream, epoch(1), ts(100))
        .await
        .expect("panicked row recovers on next drain");
    assert_eq!(recovery.consumed, 1);
    assert!(recovery.failures.is_empty());
    assert_eq!(
        panic_store.get_record(&key_a).expect("a").head().progress(),
        &OwnedReminderProgress::Cursor(ReminderCursor::Complete { last: 0 })
    );
    assert_eq!(
        panic_store.get_record(&key_b).expect("b").head().progress(),
        &OwnedReminderProgress::Cursor(ReminderCursor::Complete { last: 0 })
    );
}

#[tokio::test]
async fn crash_after_claim_adoption_preserves_original_bytes_and_command_generation() {
    let stream = scope(b"restart-adoption");
    let rem_key = key(&stream, b"charge");
    let due = ts(3_000);
    let original_bytes =
        canonical_reminder_command_bytes(&rem_key, rem_gen(1), 0, due, b"invoice-99");
    let prior_claim = OwnedReminderClaim::new(
        ReminderPending::new(0, 0, cmd_gen(2), epoch(1)),
        original_bytes.clone(),
    );
    let claimed_head = OwnedReminderHead::restore(
        rem_key.clone(),
        rem_gen(1),
        ReminderSchedule::Once { due },
        OwnedReminderProgress::Claimed(prior_claim),
    )
    .expect("valid prior-epoch claimed head");

    let store = SimReminderStore::new();
    // Restart moved authority to epoch 2 and advanced issued_through to generation 5 (still retaining gen 2).
    store.init_scope(
        &stream,
        Some(epoch(2)),
        Some(
            OwnedReminderHorizon::new(stream.clone(), cmd_gen(5), Some(cmd_gen(1)))
                .expect("valid horizon"),
        ),
    );
    store.put_record(ReminderRecord::new(claimed_head, b"invoice-99".as_slice()));

    let delivery = SimReminderDelivery::new(ReminderDeliveryOutcome::Consumed);
    let dispatcher =
        ReminderDispatcher::standard(Arc::new(store.clone()), Arc::new(delivery.clone()));

    let report = dispatcher
        .drain_scope(&stream, epoch(2), ts(3_500))
        .await
        .expect("adoption drain succeeds");
    assert_eq!(report.adopted, 1);
    assert_eq!(report.claimed, 0);
    assert_eq!(report.consumed, 1);
    assert!(report.failures.is_empty());

    let records = delivery.delivered_records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].epoch, epoch(2));
    assert_eq!(records[0].token.command_generation(), cmd_gen(2));
    assert_eq!(records[0].original, original_bytes);
    assert_eq!(
        store
            .get_record(&rem_key)
            .expect("record exists")
            .head()
            .progress(),
        &OwnedReminderProgress::Cursor(ReminderCursor::Complete { last: 0 })
    );
}

#[tokio::test]
async fn post_claim_reload_branches_and_pristine_and_fence_behaviour() {
    let stream = scope(b"reload-branches");
    let store = SimReminderStore::new();
    let delivery = SimReminderDelivery::new(ReminderDeliveryOutcome::Consumed);
    let dispatcher =
        ReminderDispatcher::standard(Arc::new(store.clone()), Arc::new(delivery.clone()));

    // 1. Pristine empty scope does not fence.
    let pristine = dispatcher
        .drain_scope(&stream, epoch(1), ts(100))
        .await
        .expect("pristine drain succeeds");
    assert_eq!(pristine.fenced, 0);
    assert_eq!(pristine.fenced_by, None);

    // 2. Stale epoch fenced pre-batch with zero deliveries.
    store.init_scope(
        &stream,
        Some(epoch(2)),
        Some(OwnedReminderHorizon::new(stream.clone(), cmd_gen(1), None).expect("valid horizon")),
    );
    let rem_key = key(&stream, b"r");
    let reset_due = |s: &SimReminderStore| {
        s.put_record(ReminderRecord::new(
            OwnedReminderHead::scheduled(
                rem_key.clone(),
                rem_gen(1),
                ReminderSchedule::Once { due: ts(100) },
            )
            .expect("valid head"),
            b"p".as_slice(),
        ));
    };
    reset_due(&store);
    let stale = dispatcher
        .drain_scope(&stream, epoch(1), ts(100))
        .await
        .expect("stale drain returns fenced report");
    assert_eq!(stale.fenced, 1);
    assert_eq!(stale.fenced_by, Some(Some(epoch(2))));
    assert_eq!(delivery.delivered().len(), 0);

    // 3. Reload returns StoreRead error -> uncertain + StoreRead failure, zero delivery.
    store.set_fault(StoreFault::FailNextLoadRecord);
    let r_err = dispatcher
        .drain_scope(&stream, epoch(2), ts(100))
        .await
        .expect("reload error captured per-item");
    assert_eq!(r_err.claimed, 1);
    assert_eq!(r_err.uncertain, 1);
    assert!(matches!(
        r_err.failures.as_slice(),
        [ReminderItemFailure::StoreRead { .. }]
    ));
    assert_eq!(delivery.delivered().len(), 0);

    // 4. Reload returns fenced epoch -> fenced + fenced_by, zero delivery.
    reset_due(&store);
    store.set_reload_override(ReloadOverride::Fenced(Some(epoch(3))));
    let r_fenced = dispatcher
        .drain_scope(&stream, epoch(2), ts(100))
        .await
        .expect("reload fence report");
    assert_eq!(r_fenced.fenced, 1);
    assert_eq!(r_fenced.fenced_by, Some(Some(epoch(3))));
    assert_eq!(delivery.delivered().len(), 0);

    // 5. Reload returns Absent (cancel race between claim & reload) -> superseded, zero delivery.
    reset_due(&store);
    store.set_reload_override(ReloadOverride::Absent);
    let r_absent = dispatcher
        .drain_scope(&stream, epoch(2), ts(100))
        .await
        .expect("reload absent report");
    assert_eq!(r_absent.superseded, 1);
    assert!(r_absent.failures.is_empty());
    assert_eq!(delivery.delivered().len(), 0);

    // 6. Reload returns bumped generation (reschedule race between claim & reload) -> superseded.
    reset_due(&store);
    store.set_reload_override(ReloadOverride::Rescheduled(rem_gen(2)));
    let r_gen = dispatcher
        .drain_scope(&stream, epoch(2), ts(100))
        .await
        .expect("reload generation bump report");
    assert_eq!(r_gen.superseded, 1);
    assert_eq!(delivery.delivered().len(), 0);

    // 7. Reload returns WaitUntil -> waiting + next_due folded.
    reset_due(&store);
    store.set_reload_override(ReloadOverride::WaitUntil(ts(9_999)));
    let r_wait = dispatcher
        .drain_scope(&stream, epoch(2), ts(100))
        .await
        .expect("reload wait report");
    assert_eq!(r_wait.waiting, 1);
    assert_eq!(r_wait.next_due, Some(ts(9_999)));
    assert_eq!(delivery.delivered().len(), 0);
}

#[tokio::test]
async fn post_claim_reload_horizon_issuance_and_claim_write_faults() {
    let stream = scope(b"reload-faults");
    let store = SimReminderStore::new();
    let delivery = SimReminderDelivery::new(ReminderDeliveryOutcome::Consumed);
    let dispatcher =
        ReminderDispatcher::standard(Arc::new(store.clone()), Arc::new(delivery.clone()));
    store.init_scope(
        &stream,
        Some(epoch(2)),
        Some(OwnedReminderHorizon::new(stream.clone(), cmd_gen(1), None).expect("valid horizon")),
    );
    let rem_key = key(&stream, b"r");
    let reset_due = |s: &SimReminderStore| {
        s.put_record(ReminderRecord::new(
            OwnedReminderHead::scheduled(
                rem_key.clone(),
                rem_gen(1),
                ReminderSchedule::Once { due: ts(100) },
            )
            .expect("valid head"),
            b"p".as_slice(),
        ));
    };

    // Claim write contention and uncertain StoreWrite failure.
    reset_due(&store);
    store.set_fault(StoreFault::ContendNextClaim);
    let r_claim_cont = dispatcher
        .drain_scope(&stream, epoch(2), ts(100))
        .await
        .expect("claim contended report");
    assert_eq!(r_claim_cont.contended, 1);
    assert_eq!(delivery.delivered().len(), 0);

    store.set_fault(StoreFault::FailNextClaim);
    let r_claim_err = dispatcher
        .drain_scope(&stream, epoch(2), ts(100))
        .await
        .expect("claim write error report");
    assert_eq!(r_claim_err.uncertain, 1);
    assert!(matches!(
        r_claim_err.failures.as_slice(),
        [ReminderItemFailure::StoreWrite { .. }]
    ));
    assert_eq!(delivery.delivered().len(), 0);

    // Reload returns MissingHorizon -> MissingHorizon failure.
    reset_due(&store);
    store.set_reload_override(ReloadOverride::MissingHorizon);
    let r_no_horizon = dispatcher
        .drain_scope(&stream, epoch(2), ts(100))
        .await
        .expect("reload missing horizon report");
    assert!(matches!(
        r_no_horizon.failures.as_slice(),
        [ReminderItemFailure::MissingHorizon { .. }]
    ));

    // Reload returns Write (superseded back to Waiting) -> superseded.
    reset_due(&store);
    store.set_reload_override(ReloadOverride::SupersededToWaiting);
    let r_sup = dispatcher
        .drain_scope(&stream, epoch(2), ts(100))
        .await
        .expect("reload write->superseded report");
    assert_eq!(r_sup.superseded, 1);

    // Reload returns AwaitIssuance and IssuanceExhausted.
    reset_due(&store);
    store.set_reload_override(ReloadOverride::AwaitIssuance);
    let awaiting_report = dispatcher
        .drain_scope(&stream, epoch(2), ts(100))
        .await
        .expect("reload await issuance report");
    assert_eq!(awaiting_report.awaiting_issuance, 1);

    reset_due(&store);
    store.set_reload_override(ReloadOverride::IssuanceExhausted);
    let r_exhausted = dispatcher
        .drain_scope(&stream, epoch(2), ts(100))
        .await
        .expect("reload issuance exhausted report");
    assert!(matches!(
        r_exhausted.failures.as_slice(),
        [ReminderItemFailure::IssuanceExhausted { .. }]
    ));

    // Cycle-level load_actionable failure surfaces StoreRead error.
    store.set_fault(StoreFault::FailNextLoadActionable);
    let err = dispatcher
        .drain_scope(&stream, epoch(2), ts(100))
        .await
        .expect_err("load_actionable failure surfaces error");
    assert!(matches!(err, ReminderDispatcherError::StoreRead(_)));
}

#[tokio::test]
async fn delivery_outcome_matrix_concurrent_cancel_and_wrong_scope_refusal() {
    let stream = scope(b"outcomes");
    let store = SimReminderStore::new();
    store.init_scope(
        &stream,
        Some(epoch(1)),
        Some(OwnedReminderHorizon::new(stream.clone(), cmd_gen(2), None).expect("valid horizon")),
    );
    let rem_key = key(&stream, b"item");
    let delivery = SimReminderDelivery::new(ReminderDeliveryOutcome::Consumed);
    let dispatcher =
        ReminderDispatcher::standard(Arc::new(store.clone()), Arc::new(delivery.clone()));

    let seed = |s: &SimReminderStore| {
        s.put_record(ReminderRecord::new(
            OwnedReminderHead::scheduled(
                rem_key.clone(),
                rem_gen(1),
                ReminderSchedule::Once { due: ts(100) },
            )
            .expect("valid head"),
            b"p".as_slice(),
        ));
    };

    // Rejected settles and advances cursor.
    seed(&store);
    delivery.push_script(DeliveryScript::Outcome(ReminderDeliveryOutcome::Rejected));
    let r_rej = dispatcher
        .drain_scope(&stream, epoch(1), ts(100))
        .await
        .expect("rejected");
    assert_eq!(r_rej.rejected, 1);
    assert_eq!(
        store.get_record(&rem_key).expect("row").head().progress(),
        &OwnedReminderProgress::Cursor(ReminderCursor::Complete { last: 0 })
    );

    // AlreadyConsumed + concurrent cancel (Absent) -> deduplicated = 1, zero failures.
    seed(&store);
    delivery.push_script(DeliveryScript::CancelRowThenOutcome {
        store: store.clone(),
        outcome: ReminderDeliveryOutcome::AlreadyConsumed,
    });
    let r_dedup = dispatcher
        .drain_scope(&stream, epoch(1), ts(100))
        .await
        .expect("dedup");
    assert_eq!(r_dedup.deduplicated, 1);
    assert_eq!(r_dedup.superseded, 0);
    assert!(r_dedup.failures.is_empty());

    // Consumed + concurrent cancel (Absent) -> superseded = 1, zero failures.
    seed(&store);
    delivery.push_script(DeliveryScript::CancelRowThenOutcome {
        store: store.clone(),
        outcome: ReminderDeliveryOutcome::Consumed,
    });
    let r_sup = dispatcher
        .drain_scope(&stream, epoch(1), ts(100))
        .await
        .expect("superseded");
    assert_eq!(r_sup.superseded, 1);
    assert_eq!(r_sup.consumed, 0);
    assert!(r_sup.failures.is_empty());
}

#[tokio::test]
async fn delivery_outcome_matrix_stale_fence_and_uncertain_recovery() {
    let stream = scope(b"outcomes-recovery");
    let store = SimReminderStore::new();
    store.init_scope(
        &stream,
        Some(epoch(1)),
        Some(OwnedReminderHorizon::new(stream.clone(), cmd_gen(2), None).expect("valid horizon")),
    );
    let rem_key = key(&stream, b"item");
    let delivery = SimReminderDelivery::new(ReminderDeliveryOutcome::Consumed);
    let dispatcher =
        ReminderDispatcher::standard(Arc::new(store.clone()), Arc::new(delivery.clone()));
    store.put_record(ReminderRecord::new(
        OwnedReminderHead::scheduled(
            rem_key.clone(),
            rem_gen(1),
            ReminderSchedule::Once { due: ts(100) },
        )
        .expect("valid head"),
        b"p".as_slice(),
    ));

    // Stale leaves cursor untouched (still Claimed) and increments superseded.
    delivery.push_script(DeliveryScript::Outcome(ReminderDeliveryOutcome::Stale));
    let r_stale = dispatcher
        .drain_scope(&stream, epoch(1), ts(100))
        .await
        .expect("stale");
    assert_eq!(r_stale.superseded, 1);
    assert!(matches!(
        store.get_record(&rem_key).expect("row").head().progress(),
        OwnedReminderProgress::Claimed(_)
    ));

    // EpochFenced from delivery sets fenced + fenced_by.
    delivery.push_script(DeliveryScript::Outcome(
        ReminderDeliveryOutcome::EpochFenced {
            observed: Some(epoch(4)),
        },
    ));
    let r_fence = dispatcher
        .drain_scope(&stream, epoch(1), ts(100))
        .await
        .expect("fenced");
    assert_eq!(r_fence.fenced, 1);
    assert_eq!(r_fence.fenced_by, Some(Some(epoch(4))));

    // Uncertain outcome and Delivery Err conserve uncertainty and leave claim intact for retry.
    delivery.push_script(DeliveryScript::Outcome(ReminderDeliveryOutcome::Uncertain));
    let r_unc = dispatcher
        .drain_scope(&stream, epoch(1), ts(100))
        .await
        .expect("uncertain");
    assert_eq!(r_unc.uncertain, 1);
    assert!(r_unc.failures.is_empty());

    delivery.push_script(DeliveryScript::Error("target timeout"));
    let r_err = dispatcher
        .drain_scope(&stream, epoch(1), ts(100))
        .await
        .expect("delivery err");
    assert_eq!(r_err.uncertain, 1);
    assert!(matches!(
        r_err.failures.as_slice(),
        [ReminderItemFailure::Delivery { .. }]
    ));

    // StoreWrite error and Contended on commit_consumption.
    store.set_fault(StoreFault::ContendNextConsume);
    let r_cont = dispatcher
        .drain_scope(&stream, epoch(1), ts(100))
        .await
        .expect("contended");
    assert_eq!(r_cont.contended, 1);

    store.set_fault(StoreFault::FailNextConsume);
    let r_sw = dispatcher
        .drain_scope(&stream, epoch(1), ts(100))
        .await
        .expect("store write err");
    assert_eq!(r_sw.uncertain, 1);
    assert!(matches!(
        r_sw.failures.as_slice(),
        [ReminderItemFailure::StoreWrite { .. }]
    ));

    // Retry succeeds cleanly via AlreadyConsumed reconciliation.
    delivery.push_script(DeliveryScript::Outcome(
        ReminderDeliveryOutcome::AlreadyConsumed,
    ));
    let r_ok = dispatcher
        .drain_scope(&stream, epoch(1), ts(100))
        .await
        .expect("reconciled");
    assert_eq!(r_ok.deduplicated, 1);
    assert_eq!(
        store.get_record(&rem_key).expect("row").head().progress(),
        &OwnedReminderProgress::Cursor(ReminderCursor::Complete { last: 0 })
    );
}

#[tokio::test]
async fn wrong_scope_record_and_missing_horizon_are_conserved_as_failures() {
    let stream = scope(b"scope-horizon-failures");
    let store = SimReminderStore::new();
    store.init_scope(
        &stream,
        Some(epoch(1)),
        Some(OwnedReminderHorizon::new(stream.clone(), cmd_gen(2), None).expect("valid horizon")),
    );
    let delivery = SimReminderDelivery::new(ReminderDeliveryOutcome::Consumed);
    let dispatcher = ReminderDispatcher::standard(Arc::new(store.clone()), Arc::new(delivery));

    // Wrong-scope record injected by buggy store is refused with WrongAuthorityScope.
    let foreign_scope = scope(b"foreign-entity");
    let foreign_key = key(&foreign_scope, b"rogue");
    store.set_wrong_scope_record(ReminderRecord::new(
        OwnedReminderHead::scheduled(
            foreign_key,
            rem_gen(1),
            ReminderSchedule::Once { due: ts(100) },
        )
        .expect("foreign head"),
        b"rogue".as_slice(),
    ));
    let r_wrong = dispatcher
        .drain_scope(&stream, epoch(1), ts(100))
        .await
        .expect("wrong scope");
    assert!(matches!(
        r_wrong.failures.as_slice(),
        [ReminderItemFailure::Refused {
            refusal: ReminderRefusal::WrongAuthorityScope,
            ..
        }]
    ));

    // Missing horizon on a non-pristine stream with rows reports MissingHorizon.
    store.put_record(ReminderRecord::new(
        OwnedReminderHead::scheduled(
            key(&stream, b"item"),
            rem_gen(1),
            ReminderSchedule::Once { due: ts(100) },
        )
        .expect("valid head"),
        b"p".as_slice(),
    ));
    store.set_horizon(&stream, None);
    let r_mh = dispatcher
        .drain_scope(&stream, epoch(1), ts(100))
        .await
        .expect("missing horizon");
    assert!(matches!(
        r_mh.failures.as_slice(),
        [ReminderItemFailure::MissingHorizon { .. }]
    ));
}

#[tokio::test]
async fn config_validation_semaphore_concurrency_bound_and_pagination_global_next_due() {
    // 1. Config & ReminderDraft validation.
    assert_eq!(
        ReminderDispatcherConfig::standard().with_poll_interval(Duration::ZERO),
        Err(ReminderConfigError::ZeroPollInterval)
    );
    let above_limit = NonZeroUsize::new(Semaphore::MAX_PERMITS + 1).expect("non-zero");
    assert_eq!(
        ReminderDispatcherConfig::standard().with_max_in_flight(above_limit),
        Err(ReminderConfigError::MaxInFlightAboveLimit { value: above_limit })
    );
    let draft_ok = ReminderDraft::upsert(
        b"d1".as_slice(),
        ReminderSchedule::Once { due: ts(10) },
        b"body".as_slice(),
    )
    .expect("valid upsert draft");
    assert_eq!(draft_ok.id(), b"d1");
    assert!(matches!(
        draft_ok.as_mutation(),
        ReminderMutation::Upsert {
            key: b"d1",
            payload: b"body",
            ..
        }
    ));
    let draft_cancel = ReminderDraft::cancel(b"d1".as_slice());
    assert_eq!(
        draft_cancel.as_mutation(),
        ReminderMutation::Cancel {
            key: b"d1".as_slice(),
        }
    );
    if usize::BITS > 32 {
        let too_large = NonZeroUsize::new((u32::MAX as usize) + 1).expect("non-zero");
        assert!(
            ReminderDraft::upsert(
                b"bad".as_slice(),
                ReminderSchedule::Periodic {
                    first: ts(10),
                    interval_ms: NonZeroU64::new(10).expect("non-zero"),
                    catch_up: CatchUpPolicy::BoundedReplay {
                        max_ticks: too_large,
                    },
                },
                b"".as_slice(),
            )
            .is_err()
        );
    }

    // 2. Semaphore concurrency bound: 6 due reminders with max_in_flight = 2 -> peak == 2.
    let stream = scope(b"bounded-sem");
    let store = SimReminderStore::new();
    store.init_scope(
        &stream,
        Some(epoch(1)),
        Some(OwnedReminderHorizon::new(stream.clone(), cmd_gen(1), None).expect("valid horizon")),
    );
    let (gate_tx, gate_rx) = watch::channel(false);
    let delivery = SimReminderDelivery::new(ReminderDeliveryOutcome::Consumed);
    for idx in 0_u8..6 {
        let k = key(&stream, format!("rem-{idx:02}").as_bytes());
        store.put_record(ReminderRecord::new(
            OwnedReminderHead::scheduled(
                k,
                rem_gen(u64::from(idx) + 1),
                ReminderSchedule::Once { due: ts(100) },
            )
            .expect("valid head"),
            vec![idx],
        ));
        delivery.push_script(DeliveryScript::WaitGateThenConsume {
            gate_rx: gate_rx.clone(),
        });
    }

    let config = ReminderDispatcherConfig::standard()
        .with_max_in_flight(NonZeroUsize::new(2).expect("non-zero"))
        .expect("within MAX_PERMITS");
    let dispatcher =
        ReminderDispatcher::new(Arc::new(store.clone()), Arc::new(delivery.clone()), config);

    let mut entered = delivery.entered_rx();
    let drain_task = {
        let d = dispatcher.clone();
        let s = stream.clone();
        tokio::spawn(async move { d.drain_scope(&s, epoch(1), ts(100)).await })
    };

    tokio::time::timeout(
        Duration::from_secs(2),
        entered.wait_for(|count| *count == 2),
    )
    .await
    .expect("two tasks enter delivery")
    .expect("watch open");
    tokio::task::yield_now().await;
    assert_eq!(delivery.peak_in_flight(), 2);

    gate_tx.send_replace(true);
    let report = drain_task
        .await
        .expect("drain task joins")
        .expect("drain succeeds");
    assert_eq!(report.consumed, 6);
    assert_eq!(delivery.peak_in_flight(), 2);
}

#[tokio::test]
async fn pagination_rotates_fairly_and_preserves_global_next_due() {
    let page_stream = scope(b"paginated");
    let page_store = SimReminderStore::new();
    page_store.init_scope(
        &page_stream,
        Some(epoch(1)),
        Some(
            OwnedReminderHorizon::new(page_stream.clone(), cmd_gen(1), None)
                .expect("valid horizon"),
        ),
    );
    // Earlier key "a-future" is NOT due yet (due = 200), while "b-1".."b-5" are due at 100.
    page_store.put_record(ReminderRecord::new(
        OwnedReminderHead::scheduled(
            key(&page_stream, b"a-future"),
            rem_gen(1),
            ReminderSchedule::Once { due: ts(200) },
        )
        .expect("future head"),
        b"soon".as_slice(),
    ));
    for idx in 1_u8..=5 {
        page_store.put_record(ReminderRecord::new(
            OwnedReminderHead::scheduled(
                key(&page_stream, format!("b-{idx}").as_bytes()),
                rem_gen(u64::from(idx) + 1),
                ReminderSchedule::Once { due: ts(100) },
            )
            .expect("due head"),
            vec![idx],
        ));
    }

    let page_delivery = SimReminderDelivery::new(ReminderDeliveryOutcome::Consumed);
    let page_config = ReminderDispatcherConfig::standard()
        .with_batch_limit(NonZeroUsize::new(2).expect("non-zero"));
    let page_dispatcher =
        ReminderDispatcher::new(Arc::new(page_store), Arc::new(page_delivery), page_config);

    let p1 = page_dispatcher
        .drain_scope(&page_stream, epoch(1), ts(100))
        .await
        .expect("page 1");
    assert_eq!(p1.consumed, 2);
    assert_eq!(p1.pagination, PaginationStatus::HasMore);
    assert_eq!(p1.next_due, Some(ts(200)));

    let p2 = page_dispatcher
        .drain_scope(&page_stream, epoch(1), ts(100))
        .await
        .expect("page 2");
    assert_eq!(p2.consumed, 2);
    assert_eq!(p2.pagination, PaginationStatus::HasMore);
    // Global next_due from "a-future" (< after cursor) is still conserved on page 2!
    assert_eq!(p2.next_due, Some(ts(200)));

    let p3 = page_dispatcher
        .drain_scope(&page_stream, epoch(1), ts(100))
        .await
        .expect("page 3");
    assert_eq!(p3.consumed, 1);
    assert_eq!(p3.pagination, PaginationStatus::Exhausted);
    assert_eq!(p3.next_due, Some(ts(200)));
}

#[derive(Clone, Default)]
struct PassivatingEntityRuntime {
    state: Arc<PassivatingEntityState>,
}

#[derive(Default)]
struct PassivatingEntityState {
    activations: AtomicUsize,
    delivered_tokens: Mutex<Vec<OwnedReminderToken>>,
    retirements: AtomicUsize,
}

impl LocalEntityRuntime<String, OwnedReminderToken> for PassivatingEntityRuntime {
    type Origin = ();
    type Endpoint = u64;
    type Lease = u64;
    type ActivationError = Infallible;
    type Task = JoinHandle<()>;
    type TaskFailure = tokio::task::JoinError;
    type RetirementFailure = Infallible;

    fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) -> Self::Task {
        tokio::spawn(task)
    }

    async fn join(task: &mut Self::Task) -> Result<(), Self::TaskFailure> {
        task.await
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "LocalEntityRuntime activation is async at the port boundary"
    )]
    async fn activate(
        &self,
        _entity_id: EntityId<String>,
        activation_id: ActivationId,
    ) -> Result<Activated<Self::Endpoint, Self::Lease>, Self::ActivationError> {
        self.state.activations.fetch_add(1, Ordering::AcqRel);
        let id = activation_id.get().get();
        Ok(Activated {
            endpoint: id,
            lease: id,
        })
    }

    fn activation_failed(
        &self,
        _entity_id: EntityId<String>,
        _activation_id: ActivationId,
        error: Self::ActivationError,
    ) {
        match error {}
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "LocalEntityRuntime delivery is async at the port boundary"
    )]
    async fn deliver(
        &self,
        _endpoint: Self::Endpoint,
        (): Self::Origin,
        command: OwnedReminderToken,
    ) -> Result<(), OwnedReminderToken> {
        self.state.delivered_tokens.lock().push(command);
        Ok(())
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "LocalEntityRuntime fence is async at the port boundary"
    )]
    async fn fence(&self, _endpoint: Self::Endpoint) -> Result<(), FenceFailure> {
        Ok(())
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "LocalEntityRuntime retire is async at the port boundary"
    )]
    async fn retire(
        &self,
        _entity_id: &EntityId<String>,
        _activation_id: ActivationId,
        _lease: Self::Lease,
        _mode: RetirementMode,
    ) -> Result<(), Self::RetirementFailure> {
        self.state.retirements.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }
}

struct EntityRuntimeDelivery {
    runtime: Arc<EntityRuntime<String, OwnedReminderToken, PassivatingEntityRuntime>>,
}

impl ReminderDeliveryPort for EntityRuntimeDelivery {
    type Error = SimDeliveryError;

    async fn deliver(
        &self,
        dispatch: &ReminderDispatch,
    ) -> Result<ReminderDeliveryOutcome, Self::Error> {
        let Ok(entity_id) = String::from_utf8(dispatch.scope().entity_id().to_vec()) else {
            return Err(SimDeliveryError("non-utf8 entity id"));
        };
        if self
            .runtime
            .admit((), EntityId::new(entity_id), dispatch.token().clone())
            .await
            .is_err()
        {
            return Err(SimDeliveryError("entity runtime admit failed"));
        }
        Ok(ReminderDeliveryOutcome::Consumed)
    }
}

struct EchoActor;

struct Ping {
    value: u32,
    reply: Reply<u32>,
}

#[bombay::actor(sends = InterpreterRequests<ReplyToCaller<u32>>)]
impl EchoActor {
    fn receive(&mut self, _from: MailAddr, ping: Ping) -> BehaviorActed<Self> {
        Ok(Actions::cont().with_send(ping.reply.respond(ping.value + 1)))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn layer_2b_entity_runtime_passivation_rehydrates_on_due_reminder() {
    let backend = PassivatingEntityRuntime::default();
    let probe = backend.clone();
    let entity_runtime = Arc::new(EntityRuntime::new(DirectoryConfig::default(), backend));

    let stream = scope(b"cart-7");
    let warm_token = OwnedReminderToken::new(key(&stream, b"warm"), rem_gen(1), 0, cmd_gen(1));
    entity_runtime
        .admit((), EntityId::new(String::from("cart-7")), warm_token)
        .await
        .expect("initial entity activation succeeds");
    assert_eq!(probe.state.activations.load(Ordering::Acquire), 1);

    assert_eq!(
        entity_runtime.passivate(&EntityId::new(String::from("cart-7"))),
        Passivation::Begun
    );
    // Spin cooperatively until retirement finishes.
    for _ in 0..64 {
        if probe.state.retirements.load(Ordering::Acquire) >= 1 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(probe.state.retirements.load(Ordering::Acquire), 1);

    let store = SimReminderStore::new();
    store.init_scope(
        &stream,
        Some(epoch(1)),
        Some(OwnedReminderHorizon::new(stream.clone(), cmd_gen(2), None).expect("valid horizon")),
    );
    let due_key = key(&stream, b"abandon-cart");
    store.put_record(ReminderRecord::new(
        OwnedReminderHead::scheduled(
            due_key.clone(),
            rem_gen(2),
            ReminderSchedule::Once { due: ts(500) },
        )
        .expect("valid head"),
        b"abandoned".as_slice(),
    ));
    let dispatcher = ReminderDispatcher::standard(
        Arc::new(store.clone()),
        Arc::new(EntityRuntimeDelivery {
            runtime: Arc::clone(&entity_runtime),
        }),
    );
    let report = dispatcher
        .drain_scope(&stream, epoch(1), ts(500))
        .await
        .expect("drain activates passivated entity");
    assert_eq!(report.consumed, 1);
    assert_eq!(probe.state.activations.load(Ordering::Acquire), 2);
    assert_eq!(
        probe
            .state
            .delivered_tokens
            .lock()
            .last()
            .map(OwnedReminderToken::key),
        Some(&due_key)
    );
    let _shutdown = entity_runtime.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn reminder_burst_yields_cooperatively_to_live_app_actor() {
    let app = App::new()
        .actor(EchoActor.stop_on_shutdown())
        .start()
        .await
        .expect("app starts");
    let echo = app.actor::<StopOnShutdown<EchoActor>, _>();

    let burst_stream = scope(b"burst-entity");
    let burst_store = SimReminderStore::new();
    burst_store.init_scope(
        &burst_stream,
        Some(epoch(1)),
        Some(
            OwnedReminderHorizon::new(burst_stream.clone(), cmd_gen(1), None)
                .expect("valid horizon"),
        ),
    );
    for idx in 0_u8..32 {
        burst_store.put_record(ReminderRecord::new(
            OwnedReminderHead::scheduled(
                key(&burst_stream, format!("b-{idx:02}").as_bytes()),
                rem_gen(u64::from(idx) + 1),
                ReminderSchedule::Once { due: ts(100) },
            )
            .expect("valid burst head"),
            vec![idx],
        ));
    }
    let burst_delivery = SimReminderDelivery::new(ReminderDeliveryOutcome::Consumed);
    for _ in 0..32 {
        burst_delivery.push_script(DeliveryScript::YieldOnceThenConsume);
    }
    let burst_dispatcher = ReminderDispatcher::new(
        Arc::new(burst_store),
        Arc::new(burst_delivery.clone()),
        ReminderDispatcherConfig::standard()
            .with_max_in_flight(NonZeroUsize::new(4).expect("non-zero"))
            .expect("valid max_in_flight"),
    );

    let mut entered = burst_delivery.entered_rx();
    let burst_task = {
        let d = burst_dispatcher.clone();
        let s = burst_stream.clone();
        tokio::spawn(async move { d.drain_scope(&s, epoch(1), ts(100)).await })
    };

    // Wait until the reminder burst has actively begun on this single-threaded executor.
    tokio::time::timeout(
        Duration::from_secs(2),
        entered.wait_for(|count| *count >= 1),
    )
    .await
    .expect("reminder burst starts executing")
    .expect("entered watch open");
    assert!(!burst_task.is_finished());

    // Prove EchoActor receives and replies INTERLEAVED mid-burst (before all 32 reminders finish).
    let first_reply = echo
        .call(|reply| Ping { value: 0, reply })
        .await
        .expect("normal actor call completes mid-burst without starvation");
    assert_eq!(first_reply, 1);
    let delivered_at_reply = burst_delivery.delivered().len();
    assert!(
        (1..32).contains(&delivered_at_reply),
        "expected EchoActor to reply mid-burst (1..32 delivered), got {delivered_at_reply}"
    );
    assert!(!burst_task.is_finished());

    for n in 1_u32..8 {
        let reply = echo
            .call(|reply| Ping { value: n, reply })
            .await
            .expect("subsequent actor calls complete cleanly during burst");
        assert_eq!(reply, n + 1);
    }

    let burst_report = burst_task
        .await
        .expect("burst task joins")
        .expect("burst drain succeeds");
    assert_eq!(burst_report.consumed, 32);

    let app_shutdown = app.shutdown().await;
    assert!(app_shutdown.is_ok());
}

#[tokio::test]
async fn defect_inversions_prove_epoch_fence_and_semaphore_guards_can_fail() {
    // Defect inversion 1: disabling epoch fencing on the store lets a stale epoch commit & deliver.
    let stream = scope(b"defect-fence");
    let store = SimReminderStore::new();
    store.init_scope(
        &stream,
        Some(epoch(2)),
        Some(OwnedReminderHorizon::new(stream.clone(), cmd_gen(1), None).expect("valid horizon")),
    );
    let rem_key = key(&stream, b"fenced");
    store.put_record(ReminderRecord::new(
        OwnedReminderHead::scheduled(
            rem_key.clone(),
            rem_gen(1),
            ReminderSchedule::Once { due: ts(100) },
        )
        .expect("valid head"),
        b"guarded".as_slice(),
    ));
    let head = store.get_record(&rem_key).expect("row");
    let horizon = OwnedReminderHorizon::new(stream.clone(), cmd_gen(1), None).expect("horizon");
    let head_view = head.head().as_head();
    let window = horizon.as_window();
    let stale_machine =
        bombay::ports::reminder::ReminderScheduleMachine::new(rem_key.as_key(), epoch(1));
    let decision = stale_machine
        .poll(
            bombay::ports::reminder::ReminderAuthority::new(stream.as_scope(), Some(epoch(1))),
            &head_view,
            ts(100),
            &window,
        )
        .expect("stale machine produces proposal against stale view");
    let bombay::ports::reminder::ReminderDecision::Write(update) = decision else {
        panic!("expected Write decision");
    };
    let stale_proposal = ReminderClaimProposal::from_update(update, b"guarded");

    // With fencing active: store MUST refuse stale epoch 1 against authoritative epoch 2.
    let fenced_commit = store
        .commit_claim(&stale_proposal)
        .await
        .expect("commit_claim returns authoritative refusal");
    assert!(matches!(
        fenced_commit,
        ReminderCommit::Refused(ReminderRefusal::EpochFenced(_))
    ));

    // Defect simulated (fencing disabled): same stale proposal succeeds, proving the assertion above fails!
    store.enable_skip_epoch_fence_defect();
    let defective_commit = store
        .commit_claim(&stale_proposal)
        .await
        .expect("defective commit_claim");
    assert_eq!(defective_commit, ReminderCommit::Applied);

    // Defect inversion 2: lifting Semaphore max_in_flight from 2 to 6 pushes peak_in_flight > 2.
    let cap_stream = scope(b"defect-cap");
    let cap_store = SimReminderStore::new();
    cap_store.init_scope(
        &cap_stream,
        Some(epoch(1)),
        Some(
            OwnedReminderHorizon::new(cap_stream.clone(), cmd_gen(1), None).expect("valid horizon"),
        ),
    );
    let (gate_tx, gate_rx) = watch::channel(false);
    let cap_delivery = SimReminderDelivery::new(ReminderDeliveryOutcome::Consumed);
    for idx in 0_u8..6 {
        cap_store.put_record(ReminderRecord::new(
            OwnedReminderHead::scheduled(
                key(&cap_stream, format!("c-{idx}").as_bytes()),
                rem_gen(u64::from(idx) + 1),
                ReminderSchedule::Once { due: ts(100) },
            )
            .expect("valid head"),
            vec![idx],
        ));
        cap_delivery.push_script(DeliveryScript::WaitGateThenConsume {
            gate_rx: gate_rx.clone(),
        });
    }
    let uncapped = ReminderDispatcher::new(
        Arc::new(cap_store),
        Arc::new(cap_delivery.clone()),
        ReminderDispatcherConfig::standard()
            .with_max_in_flight(NonZeroUsize::new(6).expect("non-zero"))
            .expect("valid max_in_flight"),
    );
    let mut entered = cap_delivery.entered_rx();
    let task = {
        let d = uncapped.clone();
        let s = cap_stream.clone();
        tokio::spawn(async move { d.drain_scope(&s, epoch(1), ts(100)).await })
    };
    tokio::time::timeout(
        Duration::from_secs(2),
        entered.wait_for(|count| *count == 6),
    )
    .await
    .expect("all 6 enter concurrently when cap is lifted to 6")
    .expect("watch open");
    assert!(cap_delivery.peak_in_flight() > 2);
    gate_tx.send_replace(true);
    let _done = task.await.expect("joins").expect("drains");
}

#[test]
fn canonical_reminder_command_codec_rejects_every_corruption_class() {
    let stream = scope(b"codec");
    let k = key(&stream, b"rem");
    let encoded = canonical_reminder_command_bytes(&k, rem_gen(7), 3, ts(9_000), b"payload");

    // 1. Bad prefix.
    let mut bad_prefix = encoded.clone();
    bad_prefix[0] ^= 0xff;
    assert_eq!(
        decode_reminder_command_bytes(&bad_prefix),
        Err(ReminderCommandDecodeError::Prefix)
    );

    // 2. Truncated at every valid interior point past prefix.
    let prefix_len = b"bombay/durable/reminder-command/v1\0".len();
    for cut in prefix_len..encoded.len() {
        assert_eq!(
            decode_reminder_command_bytes(&encoded[..cut]),
            Err(ReminderCommandDecodeError::Truncated),
            "expected Truncated at byte offset {cut}"
        );
    }

    // 3. Invalid UTF-8 in deployment and family.
    let mut bad_dep = encoded.clone();
    bad_dep[prefix_len + 8] = 0xff;
    assert_eq!(
        decode_reminder_command_bytes(&bad_dep),
        Err(ReminderCommandDecodeError::InvalidUtf8)
    );
    let family_body_offset = prefix_len + 8 + stream.deployment().len() + 8;
    let mut bad_fam = encoded.clone();
    bad_fam[family_body_offset] = 0xff;
    assert_eq!(
        decode_reminder_command_bytes(&bad_fam),
        Err(ReminderCommandDecodeError::InvalidUtf8)
    );

    // 4. Generation = 0 and Generation = (MAX_VALUE + 1) both fail InvalidGeneration.
    let gen_offset = prefix_len
        + (8 + stream.deployment().len())
        + (8 + stream.family().len())
        + (8 + stream.entity_id().len())
        + (8 + k.id().len());
    let mut zero_gen = encoded.clone();
    zero_gen[gen_offset..gen_offset + 8].copy_from_slice(&0_u64.to_be_bytes());
    assert_eq!(
        decode_reminder_command_bytes(&zero_gen),
        Err(ReminderCommandDecodeError::InvalidGeneration)
    );
    let mut high_bit_gen = encoded.clone();
    high_bit_gen[gen_offset..gen_offset + 8]
        .copy_from_slice(&(ReminderGeneration::MAX_VALUE + 1).to_be_bytes());
    assert_eq!(
        decode_reminder_command_bytes(&high_bit_gen),
        Err(ReminderCommandDecodeError::InvalidGeneration)
    );

    // 5. Trailing bytes rejected.
    let mut trailing = encoded.clone();
    trailing.push(0x00);
    assert_eq!(
        decode_reminder_command_bytes(&trailing),
        Err(ReminderCommandDecodeError::TrailingBytes)
    );

    // 6. Length-prefix injectivity prevents ("a", "bc") == ("ab", "c") collisions.
    let left = canonical_reminder_command_bytes(
        &OwnedReminderKey::new(
            OwnedStreamScope::new("a", "bc", b"d".as_slice()),
            b"ef".as_slice(),
        ),
        rem_gen(1),
        0,
        ts(0),
        b"",
    );
    let right = canonical_reminder_command_bytes(
        &OwnedReminderKey::new(
            OwnedStreamScope::new("ab", "c", b"de".as_slice()),
            b"f".as_slice(),
        ),
        rem_gen(1),
        0,
        ts(0),
        b"",
    );
    assert_ne!(left, right);
}

fn valid_generation_strategy() -> impl Strategy<Value = ReminderGeneration> {
    (1_u64..=ReminderGeneration::MAX_VALUE).prop_map(rem_gen)
}

proptest! {
    #[test]
    fn canonical_reminder_command_bytes_roundtrip_and_injective(
        dep1 in ".*",
        fam1 in ".*",
        ent1 in proptest::collection::vec(any::<u8>(), 0..32),
        rid1 in proptest::collection::vec(any::<u8>(), 0..32),
        gen1 in valid_generation_strategy(),
        seq1 in any::<u64>(),
        due1 in any::<u64>(),
        pay1 in proptest::collection::vec(any::<u8>(), 0..64),
        dep2 in ".*",
        fam2 in ".*",
        ent2 in proptest::collection::vec(any::<u8>(), 0..32),
        rid2 in proptest::collection::vec(any::<u8>(), 0..32),
        gen2 in valid_generation_strategy(),
        seq2 in any::<u64>(),
        due2 in any::<u64>(),
        pay2 in proptest::collection::vec(any::<u8>(), 0..64),
    ) {
        let k1 = OwnedReminderKey::new(OwnedStreamScope::new(dep1.as_str(), fam1.as_str(), ent1.as_slice()), rid1.as_slice());
        let k2 = OwnedReminderKey::new(OwnedStreamScope::new(dep2.as_str(), fam2.as_str(), ent2.as_slice()), rid2.as_slice());

        let bytes1 = canonical_reminder_command_bytes(&k1, gen1, seq1, ts(due1), &pay1);
        let decoded1 = decode_reminder_command_bytes(&bytes1).expect("round-trip decode succeeds");
        assert_eq!(
            decoded1,
            DecodedReminderCommand {
                key: k1.clone(),
                generation: gen1,
                sequence: seq1,
                due: ts(due1),
                payload: Arc::from(pay1.as_slice()),
            }
        );

        let bytes2 = canonical_reminder_command_bytes(&k2, gen2, seq2, ts(due2), &pay2);
        let inputs_equal = (k1, gen1, seq1, due1, pay1) == (k2, gen2, seq2, due2, pay2);
        assert_eq!(bytes1 == bytes2, inputs_equal);
    }
}
