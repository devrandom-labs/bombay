//! Integration and defect-inversion suite for Wave 1C:
//! - `B5`: `StoreFaultEscalation::FailClosedShutdown` (and defect inversion on domain rejections & conflicts)
//! - `B8`: Supervised event-driven job queue (`WakeSource` intake, due timers, resume on reopen)
//! - `B14`: Declarative `.snapshot_every(NonZeroU64)` (0-event cold rehydration after 1,000 events)
//!   and `.idle_passivate_after(Duration)` (with active-traffic defect inversion).
//! - `B19`: `ReadOnlyEntities`, cold `version()` without replay and atomic `read()`.
#![cfg(feature = "durable")]

mod application_support;
#[cfg(feature = "remote")]
mod network_support;
#[macro_use]
#[path = "durable_whitebox/delegated_backend.rs"]
mod delegated_backend;

use core::num::{NonZeroU64, NonZeroUsize};
use core::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use application_support::within;
use bombay::durable::{
    AuthorityError, Decision, Entities, EntityError, Hosted, Resolution, StoreConfig,
    StoreFaultEscalation,
};
use bombay::entity::{EntityCapacity, ResidentRetention};
use bombay::prelude::*;
use bombay_durable_drivers::fjall::FjallStore;
use bombay_durable_drivers::memory::{
    InMemoryAllPos, InMemorySnapshotStore, InMemoryStore, InMemoryStoreError,
};
use bombay_durable_drivers::tempdir;
use delegated_backend::OverMemory;
use mnesis::{AggregateState, DomainEvent, ErrorId, Events, Handle, Version};
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandWrite,
    GuardedCommit, GuardedWrite, InboxError, PolicyChange, PolicyInbox, PolicyRead, PolicyRevision,
    PolicyValue,
};
use mnesis_store::{AppendError, PendingBatch, RawEventStore, Store, StreamKey};
use serde::{Deserialize, Serialize};
use tokio::sync::{Barrier, Notify, RwLock};

// =============================================================================
// Shared Test Aggregate
// =============================================================================

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
enum CounterEvent {
    Added(u64),
    ReminderFired(String),
    /// The counter grew, and `payload` is to be published once.
    PublicationAsked {
        delta: u64,
        payload: String,
    },
    /// The counter grew, and is to be reminded of `tag` at `due_ms`.
    ReminderSet {
        delta: u64,
        tag: String,
        due_ms: u64,
    },
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct CounterState {
    total: u64,
    events_applied: u64,
    reminders: Vec<String>,
}

impl AggregateState for CounterState {
    type Event = CounterEvent;

    fn initial() -> Self {
        Self::default()
    }

    fn apply(mut self, event: &CounterEvent) -> Self {
        match event {
            CounterEvent::Added(delta)
            | CounterEvent::PublicationAsked { delta, .. }
            | CounterEvent::ReminderSet { delta, .. } => {
                self.total = self.total.saturating_add(*delta);
                self.events_applied = self.events_applied.saturating_add(1);
            }
            CounterEvent::ReminderFired(tag) => {
                self.reminders.push(tag.clone());
                self.events_applied = self.events_applied.saturating_add(1);
            }
        }
        self
    }
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("rejected zero or negative increment")]
struct InvalidIncrement;

#[mnesis::aggregate(state = CounterState, error = InvalidIncrement, id = String)]
struct DurableCounter;

struct Add(u64);
struct FireReminder(String);
struct AddAndPublish {
    delta: u64,
    payload: &'static str,
}
struct AddAndRemind {
    delta: u64,
    tag: &'static str,
    due: PersistentTimestamp,
}

impl Handle<Add> for DurableCounter {
    fn handle(
        _: &CounterState,
        Add(delta): Add,
    ) -> Result<Option<Events<CounterEvent>>, InvalidIncrement> {
        if delta == 0 {
            return Err(InvalidIncrement);
        }
        Ok(Some(Events::new(CounterEvent::Added(delta))))
    }
}

impl Handle<FireReminder> for DurableCounter {
    fn handle(
        _: &CounterState,
        FireReminder(tag): FireReminder,
    ) -> Result<Option<Events<CounterEvent>>, InvalidIncrement> {
        Ok(Some(Events::new(CounterEvent::ReminderFired(tag))))
    }
}

impl Handle<AddAndPublish> for DurableCounter {
    fn handle(
        _: &CounterState,
        AddAndPublish { delta, payload }: AddAndPublish,
    ) -> Result<Option<Events<CounterEvent>>, InvalidIncrement> {
        Ok(Some(Events::new(CounterEvent::PublicationAsked {
            delta,
            payload: payload.to_owned(),
        })))
    }
}

impl Handle<AddAndRemind> for DurableCounter {
    fn handle(
        _: &CounterState,
        AddAndRemind { delta, tag, due }: AddAndRemind,
    ) -> Result<Option<Events<CounterEvent>>, InvalidIncrement> {
        Ok(Some(Events::new(CounterEvent::ReminderSet {
            delta,
            tag: tag.to_owned(),
            due_ms: due.unix_millis(),
        })))
    }
}

// =============================================================================
// B5 + B14 Counting & Fault-Injecting Store Wrapper
// =============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InjectedStoreMode {
    OneOptimisticConflict,
    FatalStorageFault,
}

struct InstrumentedStore {
    inner: Store<InMemoryStore>,
    read_stream_calls: Arc<AtomicUsize>,
    last_read_from: Arc<AtomicU64>,
    /// `read_stream` waits for a shared permit, so an exclusive guard holds replays.
    replay_gate: RwLock<()>,
    commit_delay_ms: AtomicU64,
    inject_conflict_once: AtomicBool,
    fatal_fault: AtomicBool,
}

impl InstrumentedStore {
    fn new() -> (Self, Arc<AtomicUsize>, Arc<AtomicU64>) {
        let reads = Arc::new(AtomicUsize::new(0));
        let last_from = Arc::new(AtomicU64::new(0));
        (
            Self {
                inner: Store::new(InMemoryStore::new()),
                read_stream_calls: Arc::clone(&reads),
                last_read_from: Arc::clone(&last_from),
                replay_gate: RwLock::new(()),
                commit_delay_ms: AtomicU64::new(0),
                inject_conflict_once: AtomicBool::new(false),
                fatal_fault: AtomicBool::new(false),
            },
            reads,
            last_from,
        )
    }

    fn set_commit_delay_ms(&self, millis: u64) {
        self.commit_delay_ms.store(millis, Ordering::Release);
    }

    fn set_mode(&self, mode: InjectedStoreMode) {
        match mode {
            InjectedStoreMode::OneOptimisticConflict => {
                self.inject_conflict_once.store(true, Ordering::Release);
            }
            InjectedStoreMode::FatalStorageFault => {
                self.fatal_fault.store(true, Ordering::Release);
            }
        }
    }
}

impl OverMemory for InstrumentedStore {
    fn memory(&self) -> &InMemoryStore {
        self.inner.raw()
    }
}

delegate_durable_backend!(InstrumentedStore);

impl RawEventStore for InstrumentedStore {
    type Error = InMemoryStoreError;
    type Stream = <InMemoryStore as RawEventStore>::Stream;
    type AllStream = <InMemoryStore as RawEventStore>::AllStream;
    type AllPosition = InMemoryAllPos;

    async fn append(
        &self,
        id: &StreamKey,
        expected_version: Option<Version>,
        batch: PendingBatch<'_>,
    ) -> Result<InMemoryAllPos, AppendError<InMemoryStoreError>> {
        self.inner.append(id, expected_version, batch).await
    }

    async fn read_stream(
        &self,
        id: &StreamKey,
        from: Version,
    ) -> Result<Self::Stream, InMemoryStoreError> {
        self.read_stream_calls.fetch_add(1, Ordering::AcqRel);
        self.last_read_from.store(from.as_u64(), Ordering::Release);
        let _permit = self.replay_gate.read().await;
        self.inner.read_stream(id, from).await
    }

    async fn read_all(
        &self,
        from: Option<InMemoryAllPos>,
    ) -> Result<Self::AllStream, InMemoryStoreError> {
        self.inner.read_all(from).await
    }
}

impl CommandInbox for InstrumentedStore {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, InboxError<InMemoryStoreError>> {
        self.inner.raw().transfer_authority(stream, expected).await
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<InMemoryAllPos>, InboxError<InMemoryStoreError>> {
        self.inner.raw().lookup_command(stream, key).await
    }

    async fn commit_command(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandCommit<InMemoryAllPos>, AppendError<InMemoryStoreError>> {
        self.inner.raw().commit_command(stream, write).await
    }
}

impl PolicyInbox for InstrumentedStore {
    async fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<InMemoryAllPos>, InboxError<InMemoryStoreError>> {
        self.inner.raw().read_policy(stream, key).await
    }

    async fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> Result<PolicyChange, InboxError<InMemoryStoreError>> {
        self.inner
            .raw()
            .compare_policy(stream, expected, value)
            .await
    }

    async fn commit_guarded(
        &self,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> Result<GuardedCommit<InMemoryAllPos>, AppendError<InMemoryStoreError>> {
        if self.inject_conflict_once.swap(false, Ordering::AcqRel) {
            let next_actual = match write.expected {
                Some(prev) => prev.next(),
                None => Some(Version::INITIAL),
            };
            return Err(AppendError::Conflict {
                stream_id: ErrorId::from_display(stream),
                expected: write.expected,
                actual: next_actual,
            });
        }
        if self.fatal_fault.load(Ordering::Acquire) {
            return Err(AppendError::Store(InMemoryStoreError::GlobalSeqOverflow));
        }
        let delay_ms = self.commit_delay_ms.load(Ordering::Acquire);
        if delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        self.inner
            .raw()
            .commit_guarded(stream, expected_policy, write)
            .await
    }
}

// =============================================================================
// B5 Test: FailClosedShutdown + Defect Inversion on Rejected & Conflict
// =============================================================================

#[tokio::test]
async fn b5_fail_closed_store_fault_escalates_while_rejection_and_conflict_do_not() {
    let (instrumented, _reads, _last_from) = InstrumentedStore::new();
    let store = Store::new(instrumented);
    let config =
        StoreConfig::new(store.clone()).fault_escalation(StoreFaultEscalation::FailClosedShutdown);

    let mut app = within(App::begin().store(config).open())
        .await
        .expect("app starts");
    let durable_counters = within(app.entity(DurableCounter))
        .await
        .expect("app starts");
    let app = within(app.ready()).await.expect("app starts");

    let alpha = durable_counters.get("alpha");
    let beta = durable_counters.get("beta");

    assert_eq!(
        within(alpha.handle(Add(10))).await.expect("initial add"),
        Decision::Changed(CounterState {
            total: 10,
            events_applied: 1,
            reminders: Vec::new(),
        })
    );

    // Defect inversion 1: domain rejection (`Add(0)`) MUST NOT escalate or poison.
    assert_eq!(
        within(alpha.handle(Add(0)))
            .await
            .expect("domain rejection is an ordinary decision"),
        Decision::Rejected(InvalidIncrement)
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(25), app.stopped())
            .await
            .is_err(),
        "domain rejection must never latch app.stopped()"
    );

    // Defect inversion 2: optimistic concurrency conflict MUST NOT escalate or poison.
    store
        .raw()
        .set_mode(InjectedStoreMode::OneOptimisticConflict);
    let conflict_err = within(alpha.handle(Add(5)))
        .await
        .expect_err("injected optimistic conflict refuses write");
    assert!(
        !matches!(conflict_err, EntityError::StorePoisoned),
        "conflict must not report StorePoisoned, got {conflict_err:?}"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(25), app.stopped())
            .await
            .is_err(),
        "optimistic conflict must never latch app.stopped()"
    );
    assert_eq!(
        within(beta.handle(Add(7)))
            .await
            .expect("beta still healthy"),
        Decision::Changed(CounterState {
            total: 7,
            events_applied: 1,
            reminders: Vec::new(),
        })
    );

    // Now inject a fatal persistence fault (`AppendError::Store`) on `beta`:
    store.raw().set_mode(InjectedStoreMode::FatalStorageFault);
    let fatal_err = within(beta.handle(Add(99)))
        .await
        .expect_err("fatal persistence error fails command");
    assert!(
        matches!(fatal_err, EntityError::Uncertain { .. }),
        "first caller conserves Uncertain commit outcome, got {fatal_err:?}"
    );

    // `app.stopped()` must resolve immediately without calling `stop_handle().stop()`!
    within(app.stopped()).await;

    // Subsequent calls across the entire store family fail closed with `StorePoisoned`.
    let poisoned_alpha = within(alpha.handle(Add(1)))
        .await
        .expect_err("poisoned alpha");
    assert!(
        matches!(poisoned_alpha, EntityError::StorePoisoned),
        "expected StorePoisoned on alpha, got {poisoned_alpha:?}"
    );
    let poisoned_beta = within(beta.state()).await.expect_err("poisoned beta");
    assert!(
        matches!(poisoned_beta, EntityError::StorePoisoned),
        "expected StorePoisoned on beta, got {poisoned_beta:?}"
    );

    // Shutdown surfaces `ShutdownError::Unclean` so process supervisor knows a fatal store fault occurred.
    let shutdown_res = within(app.shutdown()).await;
    assert!(
        matches!(shutdown_res, Err(ShutdownError::Unclean { .. })),
        "expected ShutdownError::Unclean after FailClosedShutdown, got {shutdown_res:?}"
    );
}

// =============================================================================
// B14 Test: `.snapshot_every` (0-event cold replay after 1,000 events) + `.idle_passivate_after`
// =============================================================================

#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn b14_snapshot_every_rehydrates_1000_events_with_zero_replays_and_fjall_persistence() {
    // Part A: Instrumented store proving exact 0 `read_stream` calls when snapshot == head (1,000 events).
    let (instrumented, read_calls, last_from) = InstrumentedStore::new();
    let store = Store::new(instrumented);
    let snap_store = InMemorySnapshotStore::<CounterState, Version>::new();

    let mut app = within(App::begin().store(store).open())
        .await
        .expect("app starts");
    let durable_counters = within(
        app.entity(
            DurableCounter
                .hosting()
                .snapshot_every_with(NonZeroU64::new(100).expect("cadence"), snap_store),
        ),
    )
    .await
    .expect("app starts");
    let app = within(app.ready()).await.expect("app starts");

    let entity = durable_counters.get("thousand");
    for _ in 0..1_000 {
        let _decision = within(entity.handle(Add(1))).await.expect("add 1");
    }

    // Retire the entity completely so its next call performs a cold hydration.
    let _retired = within(entity.retire()).await.expect("retire entity");
    read_calls.store(0, Ordering::Release);

    let hydrated = within(entity.state())
        .await
        .expect("cold state from snapshot");
    assert_eq!(hydrated.total, 1_000);
    assert_eq!(hydrated.events_applied, 1_000);
    assert_eq!(
        read_calls.load(Ordering::Acquire),
        0,
        "cold rehydration at exact snapshot version 1,000 must replay 0 events (0 read_stream calls)"
    );

    // Append 5 tail events (1001..=1005), retire again, and prove partial replay starts at 1001!
    for _ in 0..5 {
        let _decision = within(entity.handle(Add(2))).await.expect("tail add");
    }
    let _retired = within(entity.retire()).await.expect("retire entity");
    read_calls.store(0, Ordering::Release);
    last_from.store(0, Ordering::Release);

    let tail_hydrated = within(entity.state())
        .await
        .expect("snapshot + 5 tail events");
    assert_eq!(tail_hydrated.total, 1_010);
    assert_eq!(tail_hydrated.events_applied, 1_005);
    assert_eq!(read_calls.load(Ordering::Acquire), 1);
    assert_eq!(
        last_from.load(Ordering::Acquire),
        1_001,
        "replay must start strictly at Version(1001) after snapshot 1000"
    );

    within(app.shutdown()).await.expect("clean shutdown");

    // Part B: End-to-end `.snapshot_every(100)` over native `FjallStore` across reopen!
    let dir = tempdir().expect("tempdir");
    {
        let fjall = FjallStore::builder(dir.path()).open().expect("open fjall");
        let mut app = within(App::begin().store(fjall).open())
            .await
            .expect("fjall app starts");
        let fjall_counters = within(
            app.entity(
                DurableCounter
                    .hosting()
                    .snapshot_every(NonZeroU64::new(100).expect("100")),
            ),
        )
        .await
        .expect("fjall app starts");
        let app = within(app.ready()).await.expect("fjall app starts");
        let counter = fjall_counters.get("fjall-counter");
        for _ in 0..200 {
            let _ = within(counter.handle(Add(3))).await.expect("fjall add");
        }
        within(app.shutdown()).await.expect("fjall app shutdown");
    }
    {
        let fjall_reopened = FjallStore::builder(dir.path())
            .open()
            .expect("reopen fjall");
        let mut app = within(App::begin().store(fjall_reopened).open())
            .await
            .expect("reopened fjall app starts");
        let fjall_counters = within(
            app.entity(
                DurableCounter
                    .hosting()
                    .snapshot_every(NonZeroU64::new(100).expect("100")),
            ),
        )
        .await
        .expect("reopened fjall app starts");
        let app = within(app.ready())
            .await
            .expect("reopened fjall app starts");
        let counter = fjall_counters.get("fjall-counter");
        let state = within(counter.state())
            .await
            .expect("rehydrated fjall state");
        assert_eq!(state.total, 600);
        assert_eq!(state.events_applied, 200);
        within(app.shutdown())
            .await
            .expect("reopened fjall app shutdown");
    }
}

#[tokio::test]
async fn b14_idle_passivate_after_evicts_dormant_entity_and_skips_active_entity() {
    // Cap resident capacity to strictly 1 entity so resident occupancy is directly observable!
    let single_resident = EntityCapacity::new(
        NonZeroUsize::new(1).expect("hydrations"),
        NonZeroUsize::new(1).expect("single resident slot"),
    )
    .expect("valid capacity")
    .with_retention(ResidentRetention::RefuseWhenFull);

    let mut app = within(App::begin().store(InMemoryStore::new()).open())
        .await
        .expect("app starts");
    let durable_counters = within(
        app.entity(
            DurableCounter
                .hosting()
                .capacity(single_resident)
                .idle_passivate_after(Duration::from_millis(70)),
        ),
    )
    .await
    .expect("app starts");
    let app = within(app.ready()).await.expect("app starts");

    let alice = durable_counters.get("alice");
    let bob = durable_counters.get("bob");

    // Defect inversion: keep sending commands to `alice` every 25ms across 100ms (> 70ms idle window).
    // `alice` must NOT be passivated mid-activity, so `bob` must still see the 1-resident slot occupied!
    let _ = within(alice.handle(Add(1))).await.expect("alice 1");
    for _ in 0..4 {
        tokio::time::sleep(Duration::from_millis(25)).await;
        let _ = within(alice.handle(Add(1))).await.expect("alice active");
    }
    let bob_while_alice_active = within(bob.handle(Add(1))).await;
    assert!(
        matches!(bob_while_alice_active, Err(EntityError::Refused(_))),
        "active traffic before timer expiry must reset idle passivation, got {bob_while_alice_active:?}"
    );

    // Now leave `alice` completely quiescent past 70ms; idle sweep passivates `alice`, freeing the slot for `bob`!
    tokio::time::sleep(Duration::from_millis(140)).await;
    let bob_after_idle = within(bob.handle(Add(42)))
        .await
        .expect("bob admits once quiescent alice passivates");
    assert_eq!(
        bob_after_idle,
        Decision::Changed(CounterState {
            total: 42,
            events_applied: 1,
            reminders: Vec::new(),
        })
    );

    // H4 defect inversion: race concurrent `bob.handle(...)` calls directly across the 70ms idle
    // passivation boundary; fenced directory passivation must never hang any caller!
    tokio::time::sleep(Duration::from_millis(68)).await;
    let outcomes = within(futures_util::future::join_all(
        (0..8).map(|_| bob.handle(Add(1))),
    ))
    .await;
    let committed = outcomes
        .into_iter()
        .filter(|res| matches!(res, Ok(Decision::Changed(_))))
        .count() as u64;
    let final_bob = within(bob.state()).await.expect("bob state readable");
    assert_eq!(final_bob.total, 42 + committed);

    within(app.shutdown()).await.expect("clean shutdown");
}

#[tokio::test]
async fn b14_multi_resident_in_flight_slow_commit_is_not_passivated_until_quiescent() {
    // Defect inversion (H-1): under multi-resident `EntityCapacity::standard()` (32 resident
    // permits), 31 permits remain free while one resident blocks inside an async store commit
    // longer than `idle_passivate_after` (60ms). Per-activation `InFlightWorkGuard` must keep
    // the resident pinned across the slow commit (0 cold-rehydration `read_stream` calls right
    // after commit) and evict it only once quiescent (> 60ms after commit completion).
    let (instrumented, read_calls, _last_from) = InstrumentedStore::new();
    let store = Store::new(instrumented);
    let mut app = within(App::begin().store(store.clone()).open())
        .await
        .expect("multi-resident app starts");
    let durable_counters = within(
        app.entity(
            DurableCounter
                .hosting()
                .capacity(EntityCapacity::standard())
                .idle_passivate_after(Duration::from_millis(60)),
        ),
    )
    .await
    .expect("multi-resident app starts");
    let app = within(app.ready())
        .await
        .expect("multi-resident app starts");

    let slow = durable_counters.get("slow-writer");
    let bystander = durable_counters.get("bystander");
    let _ = within(slow.handle(Add(1))).await.expect("hydrate slow");
    let _ = within(bystander.handle(Add(5)))
        .await
        .expect("hydrate bystander while 30 permits remain free");
    read_calls.store(0, Ordering::Release);

    // Block inside `commit_guarded` for 140ms (> 2x the 60ms idle passivation window).
    store.raw().set_commit_delay_ms(140);
    let committed = within(slow.handle(Add(10)))
        .await
        .expect("slow commit succeeds");
    store.raw().set_commit_delay_ms(0);
    assert_eq!(
        committed,
        Decision::Changed(CounterState {
            total: 11,
            events_applied: 2,
            reminders: Vec::new(),
        })
    );

    // Immediate post-commit `.state()` MUST hit the still-warm resident (0 cold `read_stream` calls),
    // proving `spawn_resident_watcher` did NOT passivate `slow` mid-commit! Also confirm quiescent
    // `bystander` WAS passivated during the 140ms window.
    let immediate_state = within(slow.state()).await.expect("warm slow state");
    assert_eq!(immediate_state.total, 11);
    assert_eq!(
        read_calls.load(Ordering::Acquire),
        0,
        "in-flight slow commit must never be passivated mid-commit under multi-resident capacity"
    );

    let bystander_state = within(bystander.state())
        .await
        .expect("cold rehydrate passivated bystander");
    assert_eq!(bystander_state.total, 5);
    assert_eq!(
        read_calls.load(Ordering::Acquire),
        1,
        "quiescent bystander must still passivate independently while slow-writer is in flight"
    );

    // Once `slow` is quiescent for > 60ms, it passivates too and rehydrates on next read.
    tokio::time::sleep(Duration::from_millis(120)).await;
    let after_quiescent = within(slow.state())
        .await
        .expect("rehydrated slow after quiescence");
    assert_eq!(after_quiescent.total, 11);
    assert_eq!(
        read_calls.load(Ordering::Acquire),
        2,
        "quiescent slow-writer must passivate once in-flight guard drops"
    );

    within(app.shutdown()).await.expect("clean shutdown");
}

// =============================================================================
// B8 Test: Supervised Event-Driven Job Queue + Resume on Reopen
// =============================================================================

struct CounterJobs;

impl JobQueueSchema for CounterJobs {
    const NAME: &'static str = "counter-jobs";
    type Payload = CounterJob;
}

#[derive(Clone, Debug, Deserialize, Serialize)]
enum CounterJob {
    Publish(String),
    Remind { counter: String, tag: String },
}

/// Turns what a counter asked for into jobs.
struct CounterRequests;

impl JobSource<CounterJobs> for CounterRequests {
    type Event = CounterEvent;

    fn accepts(&self, _stream: &StreamKey, event_type: &str) -> bool {
        matches!(event_type, "PublicationAsked" | "ReminderSet")
    }

    fn changes(
        &self,
        event: &ProjectedEvent<CounterEvent>,
    ) -> impl IntoIterator<Item = JobChange<CounterJobs>> {
        match &event.event {
            CounterEvent::Added(_) | CounterEvent::ReminderFired(_) => None,
            CounterEvent::PublicationAsked { payload, .. } => {
                Some(JobDraft::new(CounterJob::Publish(payload.clone())))
            }
            CounterEvent::ReminderSet { tag, due_ms, .. } => {
                // A counter without a family is stored under its own identity.
                let counter = String::from_utf8_lossy(event.stream.as_bytes()).into_owned();
                let slot = UniqueKey::new(event.stream.as_bytes()).expect("a valid unique key");
                let remind = CounterJob::Remind {
                    counter,
                    tag: tag.clone(),
                };
                let due = PersistentTimestamp::from_unix_millis(*due_ms);
                Some(
                    JobDraft::new(remind)
                        .scheduled(JobSchedule::At(due))
                        .unique(slot),
                )
            }
        }
        .map(JobChange::Enqueue)
    }
}

/// What the worker did, shared with the test.
#[derive(Clone, Default)]
struct WorkLog {
    published_payloads: Arc<parking_lot::Mutex<Vec<String>>>,
    published: Arc<Notify>,
    reminded: Arc<Notify>,
}

/// Publishes payloads and delivers reminders to the counters that set them.
struct CounterWorker {
    counters: Entities<DurableCounter>,
    log: WorkLog,
}

impl JobWorker<CounterJobs> for CounterWorker {
    type Error = EntityError<DurableCounter>;

    async fn run(&self, attempt: JobAttempt<CounterJob>) -> Result<JobOutcome, Self::Error> {
        match attempt.payload() {
            CounterJob::Publish(payload) => {
                self.log.published_payloads.lock().push(payload.clone());
                self.log.published.notify_waiters();
            }
            CounterJob::Remind { counter, tag } => {
                let _applied = self
                    .counters
                    .get(counter.clone())
                    .handle_job(attempt.delivery(), FireReminder(tag.clone()))
                    .await?;
                self.log.reminded.notify_waiters();
            }
        }
        Ok(JobOutcome::Done)
    }
}

fn due_in(delay_ms: u64) -> PersistentTimestamp {
    let now = u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("after unix epoch")
            .as_millis(),
    )
    .expect("fits u64");
    PersistentTimestamp::from_unix_millis(now + delay_ms)
}

/// The queue that does what counters ask for, and logs it in `log`.
fn counter_queue(
    counters: &Entities<DurableCounter>,
    log: WorkLog,
) -> JobQueueHosting<CounterJobs, CounterWorker, (FedBy<DurableCounter, CounterRequests>, ())> {
    let timings = JobTimings::standard(Duration::from_secs(30)).expect("a whole attempt timeout");
    let worker = CounterWorker {
        counters: counters.clone(),
        log,
    };
    JobQueueHosting::new(worker, timings).fed_by(counters, CounterRequests)
}

#[tokio::test]
async fn b8_job_queue_runs_on_wake_and_resumes_on_reopen() {
    let dir = tempdir().expect("tempdir");
    verify_live_queue_runs_on_wake(dir.path()).await;
    verify_queue_resumes_on_reopen(dir.path()).await;
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn verify_live_queue_runs_on_wake(path: &std::path::Path) {
    let log = WorkLog::default();
    let hosted_log = log.clone();
    let fjall = FjallStore::builder(path).open().expect("open fjall");
    let mut app = within(App::begin().store(fjall).open())
        .await
        .expect("app starts with its queue");
    let durable_counters = within(app.entity(DurableCounter))
        .await
        .expect("app starts with its queue");
    within(app.job_queue(counter_queue(&durable_counters, hosted_log)))
        .await
        .expect("app starts with its queue");
    let app = within(app.ready())
        .await
        .expect("app starts with its queue");

    let acct = durable_counters.get("acct-live");
    let published = log.published.notified();
    let decided = within(acct.handle(AddAndPublish {
        delta: 10,
        payload: "hello-outbox",
    }))
    .await
    .expect("commit with a publication");
    assert!(matches!(decided, Decision::Changed(_)));
    within(published).await;
    assert_eq!(log.published_payloads.lock().as_slice(), ["hello-outbox"]);

    let reminded = log.reminded.notified();
    let decided = within(acct.handle(AddAndRemind {
        delta: 5,
        tag: "live-tick",
        due: due_in(35),
    }))
    .await
    .expect("commit with a reminder");
    assert!(matches!(decided, Decision::Changed(_)));
    within(reminded).await;

    let state = within(acct.state()).await.expect("state after reminder");
    assert_eq!(state.total, 15);
    assert_eq!(state.reminders, vec!["live-tick".to_string()]);

    within(app.shutdown()).await.expect("clean shutdown");
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn verify_queue_resumes_on_reopen(path: &std::path::Path) {
    {
        // This process hosts the counters alone, so nothing takes up what they ask for.
        let fjall_seed = FjallStore::builder(path).open().expect("open seed");
        let mut seed_app = within(App::begin().store(fjall_seed).open())
            .await
            .expect("seed app starts");
        let durable_counters = within(seed_app.entity(DurableCounter))
            .await
            .expect("seed app starts");
        let seed_app = within(seed_app.ready()).await.expect("seed app starts");
        let acct = durable_counters.get("acct-reopen");
        let _published = within(acct.handle(AddAndPublish {
            delta: 20,
            payload: "reopen-outbox",
        }))
        .await
        .expect("seed publication");
        let _reminded = within(acct.handle(AddAndRemind {
            delta: 1,
            tag: "reopen-tick",
            due: due_in(20),
        }))
        .await
        .expect("seed reminder");
        within(seed_app.shutdown()).await.expect("seed shutdown");
    }

    let log = WorkLog::default();
    let hosted_log = log.clone();
    let published = log.published.notified();
    let reminded = log.reminded.notified();
    let fjall_reopened = FjallStore::builder(path).open().expect("reopen");
    let mut app = within(App::begin().store(fjall_reopened).open())
        .await
        .expect("reopened app starts");
    let durable_counters = within(app.entity(DurableCounter))
        .await
        .expect("reopened app starts");
    within(app.job_queue(counter_queue(&durable_counters, hosted_log)))
        .await
        .expect("reopened app starts");
    let app = within(app.ready()).await.expect("reopened app starts");

    within(published).await;
    within(reminded).await;

    // The jobs the first process finished do not run again.
    assert_eq!(log.published_payloads.lock().as_slice(), ["reopen-outbox"]);
    let state = within(durable_counters.get("acct-reopen").state())
        .await
        .expect("reopened entity state");
    assert_eq!(state.total, 21);
    assert_eq!(state.reminders, vec!["reopen-tick".to_string()]);
    let live = within(durable_counters.get("acct-live").state())
        .await
        .expect("entity of the first process");
    assert_eq!(live.reminders, vec!["live-tick".to_string()]);

    within(app.shutdown())
        .await
        .expect("reopened clean shutdown");
}

// =============================================================================
// B19 Test: read-only access, cold version reads and atomic versioned state
// =============================================================================

type CounterSnapshot = VersionedState<CounterState>;

fn after_adds(count: u64) -> CounterSnapshot {
    VersionedState {
        state: CounterState {
            total: count,
            events_applied: count,
            reminders: Vec::new(),
        },
        version: Version::new(count),
    }
}

#[tokio::test]
async fn b19_reading_a_pristine_entity_answers_no_version_and_writes_nothing() {
    let (instrumented, replays, _last_from) = InstrumentedStore::new();
    let store = Store::new(instrumented);
    let mut app = within(App::begin().store(store.clone()).open())
        .await
        .expect("app starts");
    let durable_counters = within(app.entity(DurableCounter))
        .await
        .expect("app starts");
    let app = within(app.ready()).await.expect("app starts");
    let pristine = durable_counters.read_only().get("pristine");

    assert_eq!(within(pristine.version()).await.expect("version"), None);
    assert_eq!(
        replays.load(Ordering::Acquire),
        0,
        "no replay for a version"
    );
    assert_eq!(within(pristine.read()).await.expect("read"), after_adds(0));
    assert_eq!(
        within(pristine.state()).await.expect("state"),
        CounterState::default()
    );
    assert_eq!(within(pristine.hosting_epoch()).await.expect("epoch"), None);

    let stored = store
        .raw()
        .read_policy(&StreamKey::from_slice(b"pristine"), None)
        .await
        .expect("the in-memory policy reads");
    assert_eq!(stored.epoch, None, "a read takes no writer epoch");
    assert_eq!(stored.head, None, "a read appends nothing");
    assert!(stored.policy.is_none(), "a read opens no command window");
    within(app.shutdown()).await.expect("clean shutdown");
}

#[tokio::test]
async fn b19_a_cold_version_reads_the_stream_head_without_replaying() {
    let (instrumented, replays, _last_from) = InstrumentedStore::new();
    let mut app = within(App::begin().store(Store::new(instrumented)).open())
        .await
        .expect("app starts");
    let durable_counters = within(app.entity(DurableCounter))
        .await
        .expect("app starts");
    let app = within(app.ready()).await.expect("app starts");
    let writer = durable_counters.get("cold");
    let reader = writer.read_only();
    for _ in 0..3 {
        let _decision = within(writer.handle(Add(1))).await.expect("add");
    }
    replays.store(0, Ordering::Release);
    assert_eq!(
        within(reader.version()).await.expect("warm version"),
        Version::new(3)
    );
    assert_eq!(
        within(reader.read()).await.expect("warm read"),
        after_adds(3)
    );
    assert_eq!(replays.load(Ordering::Acquire), 0, "the warm root answers");

    let _retired = within(writer.retire()).await.expect("retire");
    assert_eq!(
        within(reader.version()).await.expect("cold version"),
        Version::new(3)
    );
    assert_eq!(
        replays.load(Ordering::Acquire),
        0,
        "a cold version must not call read_stream"
    );
    assert_eq!(
        within(reader.hosting_epoch()).await.expect("epoch"),
        None,
        "a cold version claims no writer"
    );
    assert_eq!(
        within(reader.read()).await.expect("cold read"),
        after_adds(3)
    );
    assert_eq!(replays.load(Ordering::Acquire), 1);
    within(app.shutdown()).await.expect("clean shutdown");
}

#[tokio::test]
async fn b19_a_cold_read_pairs_its_state_with_the_version_it_replayed() {
    let (instrumented, replays, _last_from) = InstrumentedStore::new();
    let shared = instrumented.inner.clone();
    let store = Store::new(instrumented);
    let mut writing = within(App::begin().store(shared).open())
        .await
        .expect("writing app starts");
    let written = within(writing.entity(DurableCounter))
        .await
        .expect("writing app starts");
    let writing = within(writing.ready()).await.expect("writing app starts");
    let mut reading = within(App::begin().store(store.clone()).open())
        .await
        .expect("reading app starts");
    let durable_counters = within(reading.entity(DurableCounter))
        .await
        .expect("reading app starts");
    let reading = within(reading.ready()).await.expect("reading app starts");
    let writer = written.get("shared");
    let _first = within(writer.handle(Add(1))).await.expect("first add");

    // The cold read observes head 1, then waits in `read_stream` while the other app commits 2.
    let held = store.raw().replay_gate.write().await;
    let read = tokio::spawn({
        let reader = durable_counters.read_only().get("shared");
        async move { reader.read().await }
    });
    within(async {
        while replays.load(Ordering::Acquire) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let _second = within(writer.handle(Add(1))).await.expect("second add");
    drop(held);

    let read = within(read).await.expect("the read joins").expect("read");
    assert_eq!(read, after_adds(2));
    within(reading.shutdown()).await.expect("clean shutdown");
    within(writing.shutdown()).await.expect("clean shutdown");
}

#[tokio::test]
async fn b19_a_superseded_writer_refuses_to_answer_a_version() {
    let store = Store::new(InMemoryStore::new());
    let mut first = within(App::begin().store(store.clone()).open())
        .await
        .expect("first app starts");
    let first_counters = within(first.entity(DurableCounter))
        .await
        .expect("first app starts");
    let first = within(first.ready()).await.expect("first app starts");
    let mut second = within(App::begin().store(store).open())
        .await
        .expect("second app starts");
    let second_counters = within(second.entity(DurableCounter))
        .await
        .expect("second app starts");
    let second = within(second.ready()).await.expect("second app starts");
    let superseded = first_counters.get("fenced");
    let successor = second_counters.get("fenced");
    let _one = within(superseded.handle(Add(1))).await.expect("first add");
    let _two = within(successor.handle(Add(1))).await.expect("second add");

    let refused = within(superseded.read_only().version())
        .await
        .expect_err("the stale writer is fenced");
    let EntityError::Store(evidence) = refused else {
        panic!("expected store evidence, got {refused:?}");
    };
    assert!(matches!(
        *evidence,
        Resolution::Authority(AuthorityError::Stale { .. })
    ));
    assert_eq!(
        within(superseded.read_only().version())
            .await
            .expect("the drained entity is cold"),
        Version::new(2)
    );
    within(first.shutdown()).await.expect("clean shutdown");
    within(second.shutdown()).await.expect("clean shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b19_concurrent_reads_never_tear_state_from_version() {
    const TURNS: u64 = 100;
    let mut app = within(App::begin().store(InMemoryStore::new()).open())
        .await
        .expect("app starts");
    let durable_counters = within(app.entity(DurableCounter))
        .await
        .expect("app starts");
    let app = within(app.ready()).await.expect("app starts");
    let entity = durable_counters.get("contended");
    let reader = entity.read_only();
    let start = Arc::new(Barrier::new(2));
    let writes = tokio::spawn({
        let start = Arc::clone(&start);
        async move {
            start.wait().await;
            for _ in 0..TURNS {
                let _decision = entity.handle(Add(1)).await.expect("add");
            }
        }
    });
    let reads = tokio::spawn({
        let reader = reader.clone();
        async move {
            start.wait().await;
            let mut floor = 0;
            for _ in 0..TURNS {
                let read = reader.read().await.expect("read");
                let version = read.version.map_or(0, Version::as_u64);
                assert_eq!(read, after_adds(version));
                assert!(version >= floor, "versions never go back");
                floor = version;
            }
        }
    });
    within(writes).await.expect("the writer joins");
    within(reads).await.expect("the reader joins");
    assert_eq!(
        within(reader.read()).await.expect("final read"),
        after_adds(TURNS)
    );
    drop(reader);
    within(app.shutdown()).await.expect("clean shutdown");
}

#[tokio::test]
async fn b19_a_snapshot_answers_a_cold_read_with_its_exact_version() {
    let (instrumented, replays, last_from) = InstrumentedStore::new();
    let mut app = within(App::begin().store(Store::new(instrumented)).open())
        .await
        .expect("app starts");
    let entities = within(app.entity(DurableCounter.hosting().snapshot_every_with(
        NonZeroU64::new(2).expect("cadence"),
        InMemorySnapshotStore::<CounterState, Version>::new(),
    )))
    .await
    .expect("app starts");
    let app = within(app.ready()).await.expect("app starts");
    let reader = entities.read_only().get("snapshotted");
    let id = "snapshotted".to_owned();
    for _ in 0..4 {
        let _decision = within(entities.get("snapshotted").handle(Add(1)))
            .await
            .expect("add");
    }
    let _retired = within(entities.retire(&id)).await.expect("retire");
    replays.store(0, Ordering::Release);
    assert_eq!(
        within(reader.version()).await.expect("version"),
        Version::new(4)
    );
    assert_eq!(within(reader.read()).await.expect("read"), after_adds(4));
    assert_eq!(
        replays.load(Ordering::Acquire),
        0,
        "the snapshot at the head replays nothing"
    );

    let _tail = within(entities.get("snapshotted").handle(Add(1)))
        .await
        .expect("tail add");
    let _retired = within(entities.retire(&id)).await.expect("retire");
    replays.store(0, Ordering::Release);
    assert_eq!(
        within(reader.version())
            .await
            .expect("version past snapshot"),
        Version::new(5)
    );
    assert_eq!(replays.load(Ordering::Acquire), 0);
    assert_eq!(within(reader.read()).await.expect("read"), after_adds(5));
    assert_eq!(replays.load(Ordering::Acquire), 1);
    assert_eq!(
        last_from.load(Ordering::Acquire),
        5,
        "only the tail replays"
    );
    within(app.shutdown()).await.expect("clean shutdown");
}

type SnapshottedCounters = ReadOnlyEntities<DurableCounter>;
type SnapshottedCounter = ReadOnlyEntityRef<DurableCounter>;

struct Observer {
    counters: SnapshottedCounters,
    counter: SnapshottedCounter,
}

#[bombay::actor]
impl Observer {
    fn counters(&self) -> SnapshottedCounters {
        self.counters.clone()
    }

    fn counter(&self) -> SnapshottedCounter {
        self.counter.clone()
    }
}

#[tokio::test]
async fn b19_startup_and_running_handles_read_snapshotted_entities_alike() {
    let dir = tempdir().expect("tempdir");
    let fjall = FjallStore::builder(dir.path()).open().expect("open fjall");
    let mut app = within(App::begin().store(fjall).open())
        .await
        .expect("app starts");
    let durable_counters = within(
        app.entity(
            DurableCounter
                .hosting()
                .snapshot_every(NonZeroU64::new(2).expect("cadence")),
        ),
    )
    .await
    .expect("app starts");
    let observer = within(app.actor(Observer {
        counters: durable_counters.read_only(),
        counter: durable_counters.read_only().get("wired"),
    }))
    .await
    .expect("app starts");
    let app = within(app.ready()).await.expect("app starts");
    let writable = durable_counters.clone();
    let wired = within(observer.counters()).await.expect("wired family");
    let readers = [
        within(observer.counter()).await.expect("wired entity"),
        wired.get("wired"),
        durable_counters.read_only().get("wired"),
        durable_counters.get("wired").read_only(),
        writable.read_only().get("wired"),
        writable.get("wired").read_only(),
    ];

    for reader in &readers {
        assert_eq!(within(reader.version()).await.expect("pristine"), None);
        assert_eq!(within(reader.read()).await.expect("read"), after_adds(0));
    }
    for _ in 0..3 {
        let _decision = within(writable.get("wired").handle(Add(1)))
            .await
            .expect("add");
    }
    let _retired = within(writable.retire(&"wired".to_owned()))
        .await
        .expect("retire");
    for reader in &readers {
        assert_eq!(
            within(reader.version()).await.expect("cold version"),
            Version::new(3)
        );
        assert_eq!(within(reader.read()).await.expect("read"), after_adds(3));
    }
    within(app.shutdown()).await.expect("clean shutdown");
}

#[cfg(feature = "remote")]
mod h1_fail_closed_withdrawal {
    use core::time::Duration;

    use bombay::prelude::*;
    use bombay::remote::{
        DeploymentId, Network, NodeAid, RemoteRefusal, TopicName, TopicPublisherConfig,
    };
    use bombay::testing::SimulatedMeshIdentity;
    use mnesis_store::Store;

    use super::application_support::within;
    use super::network_support::network::endpoints;
    use super::network_support::network::reserve_localhost_addresses;
    use super::{Add, DurableCounter, InjectedStoreMode, InstrumentedStore};

    #[derive(Default)]
    struct PingActor;

    #[bombay::actor(remote)]
    impl PingActor {
        fn ping(&self) -> u64 {
            1
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fail_closed_fault_withdraws_discovery_even_after_topic_publisher_and_actor_with() {
        let [host_addr, peer_addr] = reserve_localhost_addresses::<2>();
        let host_aid: NodeAid = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("valid host aid");
        let peer_aid: NodeAid = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("valid peer aid");
        let dep = DeploymentId::try_from(Box::<str>::from("h1-fault-withdrawal")).expect("dep");

        let (instrumented, _, _) = InstrumentedStore::new();
        let store = Store::new(instrumented);
        let store_cfg = StoreConfig::new(store.clone())
            .fault_escalation(StoreFaultEscalation::FailClosedShutdown);

        let mut host = within(
            App::begin()
                .store(store_cfg)
                .test_identity(SimulatedMeshIdentity::new(
                    host_aid.clone(),
                    dep.clone(),
                    Network::peer(
                        Some(endpoints(vec![host_addr.clone()])),
                        Some(endpoints(vec![peer_addr.clone()])),
                    ),
                    0x5eed,
                ))
                .open(),
        )
        .await
        .expect("host starts");
        let durable_counters = within(host.entity(DurableCounter))
            .await
            .expect("host starts");
        within(host.topic_publisher::<u64>(
            TopicName::try_from("events/h1").expect("valid topic"),
            TopicPublisherConfig::standard(),
        ))
        .await
        .expect("host starts");
        within(host.actor(PingActor.expose()))
            .await
            .expect("host starts");
        let host = within(host.ready()).await.expect("host starts");

        let peer = within(
            App::begin()
                .test_identity(SimulatedMeshIdentity::new(
                    peer_aid,
                    dep,
                    Network::peer(
                        Some(endpoints(vec![peer_addr])),
                        Some(endpoints(vec![host_addr])),
                    ),
                    0x5eed,
                ))
                .open(),
        )
        .await
        .expect("peer starts");
        let peer = within(peer.ready()).await.expect("peer starts");

        let remote = peer
            .remote::<PingActor>(host_aid)
            .with_timeout(Duration::from_secs(2));
        let mut reachable = false;
        for _ in 0..60 {
            if remote.ping().await.is_ok() {
                reachable = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(reachable, "host must be reachable before store fault");

        // Trigger a fatal store fault on the aggregate registered BEFORE `.topic_publisher`
        // and `.actor_with`: fail-closed escalation MUST withdraw mesh discovery BEFORE
        // `host.shutdown()` is ever called!
        store.raw().set_mode(InjectedStoreMode::FatalStorageFault);
        let _fault = within(durable_counters.get("x").handle(Add(1))).await;
        within(host.stopped()).await;

        let mut withdrawn = false;
        for _ in 0..60 {
            if matches!(
                remote.ping().await,
                Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
            ) {
                withdrawn = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            withdrawn,
            "poisoned host must withdraw mesh discovery before owner calls shutdown"
        );

        within(peer.shutdown()).await.expect("peer shuts down");
        assert!(matches!(
            within(host.shutdown()).await,
            Err(ShutdownError::Unclean { .. })
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deferred_fail_closed_aggregate_withdraws_discovery_on_store_fault() {
        let [host_addr, peer_addr] = reserve_localhost_addresses::<2>();
        let host_aid: NodeAid = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("valid host aid");
        let peer_aid: NodeAid = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("valid peer aid");
        let dep = DeploymentId::try_from(Box::<str>::from("hb-deferred-fault")).expect("dep");

        let (instrumented, _, _) = InstrumentedStore::new();
        let store = Store::new(instrumented);
        let store_cfg = StoreConfig::new(store.clone())
            .fault_escalation(StoreFaultEscalation::FailClosedShutdown);

        // Defect inversion (H-B / M4): register the ONLY FailClosedShutdown aggregate
        // through `App::actor_with` (no earlier eager aggregate).
        let mut host = within(
            App::begin()
                .store(store_cfg)
                .test_identity(SimulatedMeshIdentity::new(
                    host_aid.clone(),
                    dep.clone(),
                    Network::peer(
                        Some(endpoints(vec![host_addr.clone()])),
                        Some(endpoints(vec![peer_addr.clone()])),
                    ),
                    0x5eed,
                ))
                .open(),
        )
        .await
        .expect("host starts");
        let durable_counters = within(host.entity(DurableCounter))
            .await
            .expect("host starts");
        within(host.actor(PingActor.expose()))
            .await
            .expect("host starts");
        let host = within(host.ready()).await.expect("host starts");

        let peer = within(
            App::begin()
                .test_identity(SimulatedMeshIdentity::new(
                    peer_aid,
                    dep,
                    Network::peer(
                        Some(endpoints(vec![peer_addr])),
                        Some(endpoints(vec![host_addr])),
                    ),
                    0x5eed,
                ))
                .open(),
        )
        .await
        .expect("peer starts");
        let peer = within(peer.ready()).await.expect("peer starts");

        let remote = peer
            .remote::<PingActor>(host_aid)
            .with_timeout(Duration::from_secs(2));
        let mut reachable = false;
        for _ in 0..60 {
            if remote.ping().await.is_ok() {
                reachable = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(reachable, "host must be reachable before store fault");

        store.raw().set_mode(InjectedStoreMode::FatalStorageFault);
        let _fault = within(durable_counters.get("x").handle(Add(1))).await;
        within(host.stopped()).await;

        let mut withdrawn = false;
        for _ in 0..60 {
            if matches!(
                remote.ping().await,
                Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
            ) {
                withdrawn = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            withdrawn,
            "deferred FailClosedShutdown aggregate must withdraw mesh discovery on fatal fault"
        );

        within(peer.shutdown()).await.expect("peer shuts down");
        assert!(matches!(
            within(host.shutdown()).await,
            Err(ShutdownError::Unclean { .. })
        ));
    }
}
