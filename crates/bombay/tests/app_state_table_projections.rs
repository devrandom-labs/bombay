//! Adversarial integration suite for `U8-2b`: `StateTable<T>`, `App::table_projection`,
//! `App::projection_sink`, `SinkRef::catch_up`, and `ProjectionHosting::max_state_bytes`.
#![cfg(feature = "durable")]

mod application_support;

use core::convert::Infallible;
use core::future::{Future, ready};
use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use core::ops::Bound;
use core::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::Arc;

use application_support::{retired, retired_clean, within};
use bombay::durable::{
    CommittedBatch, Decision, DurableStoreBackend, EntityRef, ExpectedEntry, ExpiredCursor,
    ExpiredPage, ExpiryTick, KeyConflict, MAX_TABLE_BATCH_MUTATIONS, Namespace, ProjectedEvent,
    ProjectionHosting, ProjectionOwner, ProjectionProgress, ProjectionRef, ProjectionSchemaPolicy,
    ProjectionSink, ProjectionSinkHosting, ProjectionStatus, ProjectionTables, ReadOnlyStateTable,
    ScanLimit, SingleTable, SinkCatchUpError, SinkRef, StateTable, StateTableError,
    StateTableHosting, StateTableReadError, StateTableSchema, StoreConfig, StoreFaultEscalation,
    TableBatch, TableBatchBuildError, TableChangeset, TableEntry, TableKey, TablePage,
    TableProjectionHosting, TableProjectionOwner, TableProjector, TableRange, TableRejection,
};
use bombay::ports::identity::{DeploymentId, PrincipalAid, ProtocolName, TenantId};
use bombay::prelude::*;
use bombay::{
    ActorFailureAssessment, MailboxCapacity, RetirementAssessment, RunningApp, ShutdownError,
    StartupError,
};
use bombay_durable_drivers::fjall::FjallStore;
use bombay_durable_drivers::memory::{InMemoryAllPos, InMemoryStore, InMemoryStoreError};
use bombay_durable_drivers::tempdir;
use mnesis::{AggregateState, DomainEvent, Events, Handle, Id, Version};
use mnesis_store::bytes::Bytes;
use mnesis_store::checkpoint::{
    CheckpointError, CheckpointHydrated, CheckpointStore, CheckpointWrite,
};
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandWrite,
    GuardedCommit, GuardedWrite, InboxError, PolicyChange, PolicyInbox, PolicyRead, PolicyRevision,
    PolicyValue,
};
use mnesis_store::projection::Projector;
use mnesis_store::state::{Hydrated, SnapshotStore};
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, ScopedTableBatch, StateTableStore,
    TableBatchesError, TableError,
};
use mnesis_store::{
    AllWatermarkStore, AppendError, PendingBatch, RawEventStore, Store, StreamKey, WakeSource,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, watch};

const CATCH_UP_LIMIT: Duration = Duration::from_secs(5);
const TABLE_FAULT_NONE: u8 = 0;
const TABLE_FAULT_COMMIT_STORE: u8 = 1;
const TABLE_FAULT_PAUSE_COMMIT: u8 = 2;
const TABLE_FAULT_GET_STORE: u8 = 3;
const TABLE_FAULT_PANIC_GET: u8 = 4;
const TABLE_FAULT_PANIC_COMMIT: u8 = 5;
const TABLE_FAULT_PAUSE_GET: u8 = 6;
const TABLE_FAULT_CHECKPOINT_CONFLICT: u8 = 7;
const TABLE_FAULT_ATOMIC_TABLE_CONFLICT: u8 = 8;
const TABLE_FAULT_ATOMIC_CKPT_CONFLICT_ONCE: u8 = 9;
const SINK_REJECT_SENTINEL: u64 = 777_777;
const SINK_PAUSE_SENTINEL: u64 = 888_888;

macro_rules! await_ready {
    ($cond:expr) => {
        within(async {
            while !($cond) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
    };
}

fn pname(raw: &str) -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from(raw)).expect("valid protocol name")
}

fn tkey(raw: &[u8]) -> TableKey {
    TableKey::try_from_slice(raw).expect("valid table key")
}

fn limit_of(max_items: usize) -> ScanLimit {
    ScanLimit::new(max_items).expect("valid scan limit")
}

fn decode_u64_be(bytes: &[u8]) -> u64 {
    let arr: [u8; 8] = bytes.try_into().expect("8-byte big-endian u64");
    u64::from_be_bytes(arr)
}

fn encode_u64_be(val: u64) -> Bytes {
    Bytes::copy_from_slice(&val.to_be_bytes())
}

fn fail_closed_cfg<Backend>(store: Store<Backend>) -> StoreConfig<Backend> {
    StoreConfig::new(store).fault_escalation(StoreFaultEscalation::FailClosedShutdown)
}

async fn retire_ok(app: RunningApp) {
    let report = retired_clean(app).await;
    assert_eq!(
        report.internal_failures(),
        ActorFailureAssessment::NoFailuresFound
    );
}

fn startup_err<Started>(res: Result<Started, StartupError>) -> StartupError {
    let Err(err) = res else {
        panic!("expected StartupError");
    };
    err
}

// =============================================================================
// Domain Aggregate & Schemas
// =============================================================================

#[derive(Clone, Debug, Deserialize, Serialize, DomainEvent, PartialEq, Eq)]
enum CommerceEvent {
    OrderPlaced { customer: String, cents: u64 },
    BurstRecorded { fanout: usize },
    CatalogTagged { tag: String },
    HeartbeatSkipped { seq: u64 },
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct LedgerState {
    total_cents: u64,
    entries: u64,
}

impl AggregateState for LedgerState {
    type Event = CommerceEvent;

    fn initial() -> Self {
        Self::default()
    }

    fn apply(mut self, event: &CommerceEvent) -> Self {
        if let CommerceEvent::OrderPlaced { cents, .. } = event {
            self.total_cents = self.total_cents.saturating_add(*cents);
        }
        self.entries = self.entries.saturating_add(1);
        self
    }
}

#[mnesis::aggregate(state = LedgerState, error = Infallible, id = String)]
struct OrderLedger;

impl Handle<CommerceEvent> for OrderLedger {
    fn handle(
        _state: &LedgerState,
        cmd: CommerceEvent,
    ) -> Result<Option<Events<CommerceEvent>>, Infallible> {
        Ok(Some(Events::new(cmd)))
    }
}

async fn append_event(entity: EntityRef<OrderLedger>, event: CommerceEvent) {
    let outcome = within(entity.handle(event)).await;
    assert!(matches!(outcome, Ok(Decision::Changed(_))));
}

struct LeaseTable;
impl StateTableSchema for LeaseTable {
    const NAME: &'static str = "leases";
}

struct LeaseCollisionTable;
impl StateTableSchema for LeaseCollisionTable {
    const NAME: &'static str = "leases";
}

struct EmptyNameTable;
impl StateTableSchema for EmptyNameTable {
    const NAME: &'static str = "";
}

struct CustomerTotalsTable;
impl StateTableSchema for CustomerTotalsTable {
    const NAME: &'static str = "customer-totals";
}

struct OrderPrimaryTable;
impl StateTableSchema for OrderPrimaryTable {
    const NAME: &'static str = "orders-primary";
}

struct TierSecondaryTable;
impl StateTableSchema for TierSecondaryTable {
    const NAME: &'static str = "customer-tiers";
}

struct BurstIndexTable;
impl StateTableSchema for BurstIndexTable {
    const NAME: &'static str = "burst-index";
}

struct HotCounterTable;
impl StateTableSchema for HotCounterTable {
    const NAME: &'static str = "hot-counter";
}

// =============================================================================
// Actors & Builders That Hold Table Handles
// =============================================================================

#[derive(Clone, Debug, Default)]
struct ProbeActor {
    marker: u64,
}

#[bombay::actor]
impl ProbeActor {
    fn ping(&self) -> u64 {
        self.marker
    }
}

fn assert_probe_retired(report: &ShutdownReport) {
    let row = report
        .actors()
        .iter()
        .find(|entry| entry.actor().contains("ProbeActor"))
        .expect("ProbeActor retired before startup refusal");
    assert_eq!(
        row.retirement().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        row.retirement().failures(),
        ActorFailureAssessment::NoFailuresFound
    );
}

#[derive(Clone, Debug)]
struct LeaseCustodianActor {
    writable: StateTable<LeaseTable>,
    readonly: ReadOnlyStateTable<LeaseTable>,
}

#[bombay::actor]
impl LeaseCustodianActor {
    async fn put_absent(&self, raw_key: Vec<u8>, payload: Vec<u8>, ttl: Option<u64>) -> u64 {
        let key = TableKey::try_from(raw_key).expect("key");
        let expiry = ttl.map(ExpiryTick::from_raw);
        let mut batch = TableBatch::builder();
        batch
            .expect(key.clone(), ExpectedEntry::Absent)
            .put(key, Bytes::from(payload), expiry);
        let committed = self
            .writable
            .commit(batch.build().expect("valid batch"))
            .await
            .expect("commit succeeds");
        committed
            .last_revision
            .expect("put produces revision")
            .get()
    }

    async fn read_via_readonly(&self, raw_key: Vec<u8>) -> Option<Vec<u8>> {
        let key = TableKey::try_from(raw_key).expect("key");
        self.readonly
            .get(&key)
            .await
            .expect("read succeeds")
            .map(|entry| entry.value.to_vec())
    }
}

// =============================================================================
// Fault-Injecting Store for StateTable Law 2 & Drain Proofs
// =============================================================================

struct FaultyTableStore {
    inner: InMemoryStore,
    mode: Arc<AtomicU8>,
    entered_commits: Arc<AtomicUsize>,
    release_rx: watch::Receiver<bool>,
}

impl FaultyTableStore {
    fn new(mode: Arc<AtomicU8>) -> Self {
        let (_tx, release_rx) = watch::channel(true);
        Self {
            inner: InMemoryStore::new(),
            mode,
            entered_commits: Arc::new(AtomicUsize::new(0)),
            release_rx,
        }
    }

    fn with_gate(
        mode: Arc<AtomicU8>,
        entered_commits: Arc<AtomicUsize>,
        release_rx: watch::Receiver<bool>,
    ) -> Self {
        Self {
            inner: InMemoryStore::new(),
            mode,
            entered_commits,
            release_rx,
        }
    }

    /// Fail, unwind or hold a table commit before it reaches the inner store.
    async fn disturb_commit(&self) -> Result<(), InMemoryStoreError> {
        match self.mode.load(Ordering::Acquire) {
            TABLE_FAULT_COMMIT_STORE => return Err(InMemoryStoreError::CorruptVersion),
            TABLE_FAULT_PANIC_COMMIT => {
                panic!("deliberate state table commit_table_batch adapter panic");
            }
            TABLE_FAULT_PAUSE_COMMIT => {
                self.entered_commits.fetch_add(1, Ordering::AcqRel);
                let mut rx = self.release_rx.clone();
                let _opened = rx.wait_for(|open| *open).await;
            }
            _ => {}
        }
        Ok(())
    }
}

type MemPos = InMemoryAllPos;
type MemRes<Val> = Result<Val, InMemoryStoreError>;
type MemInbox<Val> = Result<Val, InboxError<InMemoryStoreError>>;
type MemApp<Val> = Result<Val, AppendError<InMemoryStoreError>>;

impl RawEventStore for FaultyTableStore {
    type Error = InMemoryStoreError;
    type Stream = <InMemoryStore as RawEventStore>::Stream;
    type AllStream = <InMemoryStore as RawEventStore>::AllStream;
    type AllPosition = MemPos;

    async fn append(
        &self,
        key: &StreamKey,
        expected: Option<Version>,
        batch: PendingBatch<'_>,
    ) -> MemApp<MemPos> {
        self.inner.append(key, expected, batch).await
    }

    async fn read_stream(&self, key: &StreamKey, from: Version) -> MemRes<Self::Stream> {
        self.inner.read_stream(key, from).await
    }

    async fn read_all(&self, from: Option<MemPos>) -> MemRes<Self::AllStream> {
        self.inner.read_all(from).await
    }
}

impl WakeSource for FaultyTableStore {
    type Registration = <InMemoryStore as WakeSource>::Registration;
    type Error = <InMemoryStore as WakeSource>::Error;

    fn register(&self, stream: Option<&[u8]>) -> Result<Self::Registration, Self::Error> {
        self.inner.register(stream)
    }

    fn wake(&self, stream: &[u8]) {
        self.inner.wake(stream);
    }
}

impl AllWatermarkStore for FaultyTableStore {
    async fn await_readable_head(&self) -> MemRes<Option<MemPos>> {
        self.inner.await_readable_head().await
    }
}

impl CommandInbox for FaultyTableStore {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> MemInbox<AuthorityChange> {
        self.inner.transfer_authority(stream, expected).await
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> MemInbox<CommandLookup<MemPos>> {
        self.inner.lookup_command(stream, key).await
    }

    async fn commit_command(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> MemApp<CommandCommit<MemPos>> {
        self.inner.commit_command(stream, write).await
    }
}

impl PolicyInbox for FaultyTableStore {
    async fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> MemInbox<PolicyRead<MemPos>> {
        self.inner.read_policy(stream, key).await
    }

    async fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> MemInbox<PolicyChange> {
        self.inner.compare_policy(stream, expected, value).await
    }

    async fn commit_guarded(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> MemApp<GuardedCommit<MemPos>> {
        self.inner.commit_guarded(stream, expected, write).await
    }
}

impl SnapshotStore<Vec<u8>, Version> for FaultyTableStore {
    type Error = InMemoryStoreError;

    async fn hydrate(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
    ) -> MemRes<Hydrated<Vec<u8>, Version>> {
        SnapshotStore::<Vec<u8>, Version>::hydrate(&self.inner, id, schema_version).await
    }

    async fn commit(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
        position: Version,
        state: &Vec<u8>,
    ) -> MemRes<()> {
        SnapshotStore::<Vec<u8>, Version>::commit(&self.inner, id, schema_version, position, state)
            .await
    }
}

impl CheckpointStore<Vec<u8>, MemPos> for FaultyTableStore {
    type Error = InMemoryStoreError;

    async fn hydrate_checkpoint(
        &self,
        id: &impl Id,
        version: NonZeroU32,
    ) -> MemRes<CheckpointHydrated<Vec<u8>, MemPos>> {
        CheckpointStore::<Vec<u8>, MemPos>::hydrate_checkpoint(&self.inner, id, version).await
    }

    async fn commit_checkpoint(
        &self,
        id: &impl Id,
        write: CheckpointWrite<'_, Vec<u8>, MemPos>,
    ) -> Result<NonZeroU64, CheckpointError<InMemoryStoreError>> {
        if self.mode.load(Ordering::Acquire) == TABLE_FAULT_CHECKPOINT_CONFLICT {
            return Err(CheckpointError::Rejected(
                mnesis_store::checkpoint::CheckpointRejection::Conflict {
                    expected: write.expected,
                    actual: NonZeroU64::new(999),
                },
            ));
        }
        self.inner.commit_checkpoint(id, write).await
    }
}

impl StateTableStore for FaultyTableStore {
    type Error = InMemoryStoreError;

    async fn get_entry(
        &self,
        table: &impl Id,
        key: &TableKey,
    ) -> Result<Option<TableEntry>, TableError<Self::Error>> {
        match self.mode.load(Ordering::Acquire) {
            TABLE_FAULT_GET_STORE => {
                return Err(TableError::Store(InMemoryStoreError::CorruptVersion));
            }
            TABLE_FAULT_PANIC_GET => {
                panic!("deliberate state table get_entry adapter panic");
            }
            TABLE_FAULT_PAUSE_GET => {
                self.entered_commits.fetch_add(1, Ordering::AcqRel);
                let mut rx = self.release_rx.clone();
                let _opened = rx.wait_for(|open| *open).await;
            }
            _ => {}
        }
        self.inner.get_entry(table, key).await
    }

    async fn scan_entries(
        &self,
        table: &impl Id,
        range: &TableRange,
        limit: ScanLimit,
    ) -> Result<TablePage, TableError<Self::Error>> {
        self.inner.scan_entries(table, range, limit).await
    }

    async fn scan_expired_entries(
        &self,
        table: &impl Id,
        as_of: ExpiryTick,
        after: Option<&ExpiredCursor>,
        limit: ScanLimit,
    ) -> Result<ExpiredPage, TableError<Self::Error>> {
        self.inner
            .scan_expired_entries(table, as_of, after, limit)
            .await
    }

    async fn commit_table_batch(
        &self,
        table: &impl Id,
        batch: &TableBatch,
    ) -> Result<CommittedBatch, TableError<Self::Error>> {
        self.disturb_commit().await.map_err(TableError::Store)?;
        self.inner.commit_table_batch(table, batch).await
    }

    async fn commit_table_batches(
        &self,
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<Vec<CommittedBatch>, TableBatchesError<Self::Error>> {
        self.disturb_commit()
            .await
            .map_err(TableBatchesError::Store)?;
        self.inner.commit_table_batches(tables).await
    }

    fn point_lock_keys(&self) -> Option<NonZeroUsize> {
        self.inner.point_lock_keys()
    }
}

impl AtomicProjectionStore<MemPos> for FaultyTableStore {
    async fn commit_checkpoint_with_tables(
        &self,
        checkpoint_id: &impl Id,
        checkpoint: CheckpointWrite<'_, Vec<u8>, MemPos>,
        tables_to_clear: &[&StreamKey],
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<NonZeroU64, AtomicCheckpointError<InMemoryStoreError>> {
        match self.mode.load(Ordering::Acquire) {
            TABLE_FAULT_CHECKPOINT_CONFLICT => {
                return Err(AtomicCheckpointError::CheckpointRejected(
                    mnesis_store::checkpoint::CheckpointRejection::Conflict {
                        expected: checkpoint.expected,
                        actual: NonZeroU64::new(999),
                    },
                ));
            }
            TABLE_FAULT_ATOMIC_CKPT_CONFLICT_ONCE => {
                self.mode.store(TABLE_FAULT_NONE, Ordering::Release);
                return Err(AtomicCheckpointError::CheckpointRejected(
                    mnesis_store::checkpoint::CheckpointRejection::Conflict {
                        expected: checkpoint.expected,
                        actual: NonZeroU64::new(888),
                    },
                ));
            }
            TABLE_FAULT_ATOMIC_TABLE_CONFLICT => {
                self.entered_commits.fetch_add(1, Ordering::AcqRel);
                return Err(AtomicCheckpointError::Tables(
                    TableBatchesError::TableRejected {
                        table: StreamKey::from_bytes(b"conflict".to_vec()),
                        rejection: TableRejection::Conflict {
                            first: KeyConflict {
                                key: tkey(b"row"),
                                expected: ExpectedEntry::Absent,
                                actual: Some(NonZeroU64::MIN),
                            },
                            rest: Vec::new(),
                        },
                    },
                ));
            }
            _ => {}
        }
        self.inner
            .commit_checkpoint_with_tables(checkpoint_id, checkpoint, tables_to_clear, tables)
            .await
    }
}

// =============================================================================
// 1. StateTable<T> & ReadOnlyStateTable<T> End-to-End + Drain + Reopen
// =============================================================================

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn exercise_state_table_crud<Backend: DurableStoreBackend>(store: Store<Backend>) {
    let cap = MailboxCapacity::new(16).expect("capacity");
    let mut app = within(App::begin().store(store).open())
        .await
        .expect("open");
    let table: StateTable<LeaseTable> =
        within(app.state_table(StateTableHosting::<LeaseTable>::new().max_in_flight(cap)))
            .await
            .expect("open");
    let ro_table: ReadOnlyStateTable<LeaseTable> = table.read_only();
    within(app.state_table(
        StateTableHosting::<LeaseCollisionTable>::new().with_name(pname("leases-secondary")),
    ))
    .await
    .expect("open");
    within(app.state_table(StateTableHosting::<CustomerTotalsTable>::new()))
        .await
        .expect("open");
    let actor: ActorRef<LeaseCustodianActor> = within(app.actor(LeaseCustodianActor {
        writable: table.clone(),
        readonly: ro_table.clone(),
    }))
    .await
    .expect("open");
    assert!(
        within(ro_table.get(&tkey(b"lease/alpha")))
            .await
            .expect("get")
            .is_none()
    );
    let app = within(app.ready()).await.expect("ready");

    let rev1_raw = within(actor.put_absent(b"lease/alpha".to_vec(), b"owner-1".to_vec(), Some(10)))
        .await
        .expect("actor put");
    assert_eq!(rev1_raw, 1);
    let alpha_bytes = within(actor.read_via_readonly(b"lease/alpha".to_vec()))
        .await
        .expect("actor get");
    assert_eq!(alpha_bytes.as_deref(), Some(&b"owner-1"[..]));

    assert_ne!(format!("{table:?}"), "");

    verify_cas_mutations_and_scans(&table, &ro_table).await;

    let shutdown_table = table.clone();
    let shutdown_ro = ro_table.clone();
    within(app.shutdown()).await.expect("clean shutdown");

    verify_stopped_handles(&shutdown_table, &shutdown_ro).await;
}

async fn verify_cas_mutations_and_scans(
    table: &StateTable<LeaseTable>,
    ro_table: &ReadOnlyStateTable<LeaseTable>,
) {
    let alpha = tkey(b"lease/alpha");
    let beta = tkey(b"lease/beta");
    let gamma = tkey(b"lease/gamma");
    let temp1 = tkey(b"scratch/one");
    let temp2 = tkey(b"scratch/two");
    let rev1 = NonZeroU64::MIN;

    let mut update_batch = TableBatch::builder();
    update_batch
        .expect(alpha.clone(), ExpectedEntry::Revision(rev1))
        .expect(beta.clone(), ExpectedEntry::Absent)
        .expect(gamma.clone(), ExpectedEntry::Absent)
        .put(
            alpha,
            Bytes::from_static(b"owner-2"),
            Some(ExpiryTick::from_raw(30)),
        )
        .put(
            beta,
            Bytes::from_static(b"owner-beta"),
            Some(ExpiryTick::from_raw(20)),
        )
        .put(gamma, Bytes::from_static(b"permanent"), None)
        .put(
            temp1,
            Bytes::from_static(b"ephemeral-1"),
            Some(ExpiryTick::from_raw(15)),
        )
        .put(temp2, Bytes::from_static(b"ephemeral-2"), None);
    let committed = within(table.commit(update_batch.build().expect("batch")))
        .await
        .expect("cas batch commits");
    assert_eq!(committed.deleted_entries, 0);
    assert!(committed.last_revision.is_some());

    verify_prefix_scan(ro_table).await;
    verify_expiry_scan(ro_table).await;
    verify_delete_and_delete_range(table, ro_table).await;
}

async fn verify_prefix_scan(ro_table: &ReadOnlyStateTable<LeaseTable>) {
    let alpha = tkey(b"lease/alpha");
    let beta = tkey(b"lease/beta");
    let gamma = tkey(b"lease/gamma");

    let prefix_range = TableRange::prefix(b"lease/").expect("prefix");
    let page1 = within(ro_table.scan(prefix_range, limit_of(2)))
        .await
        .expect("scan page 1");
    assert_eq!(page1.entries.len(), 2);
    assert_eq!(page1.entries[0].key, alpha);
    assert_eq!(page1.entries[0].value.as_ref(), b"owner-2");
    assert_eq!(page1.entries[1].key, beta);
    let cursor_key = page1.next_after.expect("more entries remain");
    let tail_range = TableRange::new(Bound::Excluded(cursor_key), Bound::Included(gamma.clone()))
        .expect("tail range");
    let page2 = within(ro_table.scan(tail_range, limit_of(2)))
        .await
        .expect("scan page 2");
    assert_eq!(page2.entries.len(), 1);
    assert_eq!(page2.entries[0].key, gamma);
}

async fn verify_expiry_scan(ro_table: &ReadOnlyStateTable<LeaseTable>) {
    let beta = tkey(b"lease/beta");
    let temp1 = tkey(b"scratch/one");

    let exp1 = within(ro_table.scan_expired(ExpiryTick::from_raw(25), None, limit_of(1)))
        .await
        .expect("expired page 1");
    assert_eq!(exp1.entries.len(), 1);
    assert_eq!(exp1.entries[0].key, temp1);
    assert_eq!(exp1.entries[0].expires_at, Some(ExpiryTick::from_raw(15)));
    let exp_cursor = exp1.next_after.expect("expired cursor");

    let exp2 =
        within(ro_table.scan_expired(ExpiryTick::from_raw(25), Some(exp_cursor), limit_of(4)))
            .await
            .expect("expired page 2");
    assert_eq!(exp2.entries.len(), 1);
    assert_eq!(exp2.entries[0].key, beta);
}

async fn verify_delete_and_delete_range(
    table: &StateTable<LeaseTable>,
    ro_table: &ReadOnlyStateTable<LeaseTable>,
) {
    let beta = tkey(b"lease/beta");
    let mut cleanup = TableBatch::builder();
    cleanup
        .expect(beta.clone(), ExpectedEntry::Present)
        .delete(beta.clone())
        .delete_range(TableRange::prefix(b"scratch/").expect("scratch prefix"));
    let deleted = within(table.commit(cleanup.build().expect("cleanup batch")))
        .await
        .expect("delete and delete_range commit");
    assert_eq!(deleted.deleted_entries, 3);
    assert!(
        within(ro_table.get(&beta))
            .await
            .expect("get beta")
            .is_none()
    );
    let scratch_left = within(ro_table.scan(
        TableRange::prefix(b"scratch/").expect("scratch"),
        ScanLimit::MAX,
    ))
    .await
    .expect("scan scratch");
    assert_eq!(scratch_left.entries.len(), 0);
}

async fn verify_stopped_handles(
    table: &StateTable<LeaseTable>,
    ro_table: &ReadOnlyStateTable<LeaseTable>,
) {
    let probe_key = tkey(b"lease/alpha");
    assert!(matches!(
        within(ro_table.get(&probe_key)).await,
        Err(StateTableReadError::Stopped)
    ));
    assert!(matches!(
        within(ro_table.scan(TableRange::all(), ScanLimit::MAX)).await,
        Err(StateTableReadError::Stopped)
    ));
    assert!(matches!(
        within(ro_table.scan_expired(ExpiryTick::from_raw(100), None, ScanLimit::MAX)).await,
        Err(StateTableReadError::Stopped)
    ));
    let mut late = TableBatch::builder();
    late.put(probe_key, Bytes::from_static(b"late"), None);
    assert!(matches!(
        within(table.commit(late.build().expect("late"))).await,
        Err(StateTableError::Stopped)
    ));
}

#[bombay::test(worker_threads = 2)]
async fn state_table_and_read_only_crud_open_phase_drain_reopen_and_post_shutdown_stopped() {
    let mem_store = Store::new(InMemoryStore::new());
    exercise_state_table_crud(mem_store.clone()).await;

    let mut mem_reopen = within(App::begin().store(mem_store).open())
        .await
        .expect("application starts");
    let lease_table = within(mem_reopen.state_table(StateTableHosting::<LeaseTable>::new()))
        .await
        .expect("application starts");
    let mem_reopen = within(mem_reopen.ready())
        .await
        .expect("application starts");
    let mem_ro: ReadOnlyStateTable<LeaseTable> = lease_table.read_only();
    let mem_alpha = within(mem_ro.get(&tkey(b"lease/alpha")))
        .await
        .expect("get alpha")
        .expect("alpha survived");
    assert_eq!(mem_alpha.value.as_ref(), b"owner-2");
    assert_eq!(mem_alpha.revision.get(), 2);
    assert_eq!(mem_alpha.expires_at, Some(ExpiryTick::from_raw(30)));
    retire_ok(mem_reopen).await;

    // FjallStore end-to-end: drain before FjallStore::close(), then reopen from disk.
    let dir = tempdir().expect("tempdir");
    let fjall_first = FjallStore::builder(dir.path()).open().expect("open fjall");
    exercise_state_table_crud(Store::new(fjall_first.clone())).await;
    fjall_first.flush().await.expect("flush fjall");
    fjall_first
        .close()
        .await
        .expect("close fjall after custodian drain");

    let fjall_second = FjallStore::builder(dir.path())
        .open()
        .expect("reopen fjall");
    let mut fjall_reopen = within(App::begin().store(Store::new(fjall_second.clone())).open())
        .await
        .expect("application starts");
    let lease_table = within(fjall_reopen.state_table(StateTableHosting::<LeaseTable>::new()))
        .await
        .expect("application starts");
    let fjall_reopen = within(fjall_reopen.ready())
        .await
        .expect("application starts");
    let fjall_ro: ReadOnlyStateTable<LeaseTable> = lease_table.read_only();
    let fjall_alpha = within(fjall_ro.get(&tkey(b"lease/alpha")))
        .await
        .expect("fjall get alpha")
        .expect("fjall alpha survived reopen");
    assert_eq!(fjall_alpha.value.as_ref(), b"owner-2");
    assert_eq!(fjall_alpha.revision.get(), 2);
    assert_eq!(fjall_alpha.expires_at, Some(ExpiryTick::from_raw(30)));
    let fjall_gamma = within(fjall_ro.get(&tkey(b"lease/gamma")))
        .await
        .expect("fjall get gamma")
        .expect("fjall gamma survived reopen");
    assert_eq!(fjall_gamma.value.as_ref(), b"permanent");
    assert_eq!(fjall_gamma.expires_at, None);
    retire_ok(fjall_reopen).await;
    fjall_second.close().await.expect("close reopened fjall");

    // Verify custodian drains in-flight & queued commits on shutdown when woken accurately.
    verify_pre_family_shutdown_drain().await;
}

async fn verify_pre_family_shutdown_drain() {
    let mode = Arc::new(AtomicU8::new(TABLE_FAULT_PAUSE_COMMIT));
    let entered_commits = Arc::new(AtomicUsize::new(0));
    let (release_tx, release_rx) = watch::channel(false);
    let store = Store::new(FaultyTableStore::with_gate(
        Arc::clone(&mode),
        Arc::clone(&entered_commits),
        release_rx,
    ));
    let mut app = within(App::begin().store(store.clone()).open())
        .await
        .expect("application starts");
    let table = within(app.state_table(StateTableHosting::<LeaseTable>::new()))
        .await
        .expect("application starts");
    let app = within(app.ready()).await.expect("application starts");

    let mut first_batch = TableBatch::builder();
    first_batch.put(tkey(b"drained/first"), Bytes::from_static(b"one"), None);
    let first_batch = first_batch.build().expect("first");

    let mut second_batch = TableBatch::builder();
    second_batch.put(tkey(b"drained/second"), Bytes::from_static(b"two"), None);
    let second_batch = second_batch.build().expect("second");

    let t1 = table.clone();
    let t2 = table.clone();
    let (res1, res2, shutdown_res) = tokio::join!(
        within(t1.commit(first_batch)),
        within(t2.commit(second_batch)),
        async {
            await_ready!(entered_commits.load(Ordering::Acquire) == 2);
            let (shut, ()) = tokio::join!(within(app.shutdown()), async {
                tokio::task::yield_now().await;
                mode.store(TABLE_FAULT_NONE, Ordering::Release);
                release_tx.send_replace(true);
            });
            shut
        }
    );
    shutdown_res.expect("clean shutdown after draining in-flight commits");
    assert!(res1.is_ok());
    assert!(res2.is_ok());

    let mut reopen = within(App::begin().store(store).open())
        .await
        .expect("application starts");
    let lease_table = within(reopen.state_table(StateTableHosting::<LeaseTable>::new()))
        .await
        .expect("application starts");
    let reopen = within(reopen.ready()).await.expect("application starts");
    let ro: ReadOnlyStateTable<LeaseTable> = lease_table.read_only();
    assert_eq!(
        within(ro.get(&tkey(b"drained/first")))
            .await
            .expect("get first")
            .expect("first committed")
            .value
            .as_ref(),
        b"one"
    );
    assert_eq!(
        within(ro.get(&tkey(b"drained/second")))
            .await
            .expect("get second")
            .expect("second committed")
            .value
            .as_ref(),
        b"two"
    );
    retire_ok(reopen).await;
}

// =============================================================================
// 2. Fault Escalation vs Non-Mutating Rejection (Bombay Law 2)
// =============================================================================

async fn verify_conflict_does_not_escalate<Backend: DurableStoreBackend>(store: Store<Backend>) {
    let mut app = within(App::begin().store(fail_closed_cfg(store)).open())
        .await
        .expect("application starts");
    let handles = within(app.entity(OrderLedger))
        .await
        .expect("application starts");
    let table = within(app.state_table(StateTableHosting::<LeaseTable>::new()))
        .await
        .expect("application starts");
    let app = within(app.ready()).await.expect("application starts");
    let rev1 = seed_and_check_present_conflict(&table).await;
    assert!(!app.shutdown_signal().is_triggered());

    check_absent_and_revision_conflicts(&table, rev1).await;
    assert!(!app.shutdown_signal().is_triggered());

    append_event(
        handles.get("ord-healthy"),
        CommerceEvent::OrderPlaced {
            customer: "alice".to_owned(),
            cents: 120,
        },
    )
    .await;
    within(app.shutdown())
        .await
        .expect("non-mutating CAS conflicts keep shutdown clean");
}

async fn seed_and_check_present_conflict(table: &StateTable<LeaseTable>) -> NonZeroU64 {
    let key = tkey(b"cas/slot");
    let mut must_exist = TableBatch::builder();
    must_exist
        .expect(key.clone(), ExpectedEntry::Present)
        .delete(key.clone());
    let err_absent = within(table.commit(must_exist.build().expect("present")))
        .await
        .expect_err("missing key must conflict");
    assert!(matches!(
        err_absent,
        StateTableError::Rejected(TableRejection::Conflict {
            first: KeyConflict {
                expected: ExpectedEntry::Present,
                actual: None,
                ..
            },
            ..
        })
    ));

    let mut seed = TableBatch::builder();
    seed.expect(key.clone(), ExpectedEntry::Absent)
        .put(key, Bytes::from_static(b"initial"), None);
    within(table.commit(seed.build().expect("seed")))
        .await
        .expect("seed commits")
        .last_revision
        .expect("rev1")
}

async fn check_absent_and_revision_conflicts(table: &StateTable<LeaseTable>, rev1: NonZeroU64) {
    let key = tkey(b"cas/slot");
    let mut dup = TableBatch::builder();
    dup.expect(key.clone(), ExpectedEntry::Absent).put(
        key.clone(),
        Bytes::from_static(b"intruder"),
        None,
    );
    let err_dup = within(table.commit(dup.build().expect("dup")))
        .await
        .expect_err("existing key must conflict");
    assert!(matches!(
        err_dup,
        StateTableError::Rejected(TableRejection::Conflict {
            first: KeyConflict { expected: ExpectedEntry::Absent, actual: Some(actual), .. },
            ..
        }) if actual == rev1
    ));

    let wrong_rev = NonZeroU64::new(99).expect("99");
    let mut stale = TableBatch::builder();
    stale
        .expect(key.clone(), ExpectedEntry::Revision(wrong_rev))
        .put(key, Bytes::from_static(b"stale"), None);
    let err_stale = within(table.commit(stale.build().expect("stale")))
        .await
        .expect_err("stale revision must conflict");
    assert!(matches!(
        err_stale,
        StateTableError::Rejected(TableRejection::Conflict {
            first: KeyConflict { expected: ExpectedEntry::Revision(exp), actual: Some(actual), .. },
            ..
        }) if exp == wrong_rev && actual == rev1
    ));
}

#[bombay::test(worker_threads = 2)]
async fn state_table_conflict_rejections_preserve_liveness_while_store_commit_faults_escalate_uncertain()
 {
    verify_conflict_does_not_escalate(Store::new(InMemoryStore::new())).await;

    let dir = tempdir().expect("tempdir");
    let fjall = FjallStore::builder(dir.path()).open().expect("open fjall");
    verify_conflict_does_not_escalate(Store::new(fjall.clone())).await;
    fjall.close().await.expect("close fjall");

    // Store error in commit_table_batch -> Err(StateTableError::Uncertain(_)) AND FailClosedShutdown!
    let commit_mode = Arc::new(AtomicU8::new(TABLE_FAULT_NONE));
    let faulty_store = Store::new(FaultyTableStore::new(Arc::clone(&commit_mode)));
    let mut app = within(App::begin().store(fail_closed_cfg(faulty_store)).open())
        .await
        .expect("application starts");
    within(app.entity(OrderLedger))
        .await
        .expect("application starts");
    let table = within(app.state_table(StateTableHosting::<LeaseTable>::new()))
        .await
        .expect("application starts");
    let app = within(app.ready()).await.expect("application starts");
    let stop_sig = app.shutdown_signal();
    assert!(!stop_sig.is_triggered());

    commit_mode.store(TABLE_FAULT_COMMIT_STORE, Ordering::Release);
    let mut doomed = TableBatch::builder();
    doomed.put(tkey(b"fault/commit"), Bytes::from_static(b"payload"), None);
    let err = within(table.commit(doomed.build().expect("doomed")))
        .await
        .expect_err("store fault must fail commit");
    let StateTableError::Uncertain(cause) = err else {
        panic!("expected StateTableError::Uncertain under Law 2, got {err:?}");
    };
    assert!(cause.is::<InMemoryStoreError>());
    assert!(stop_sig.is_triggered());
    within(app.stopped()).await;
    let shutdown_outcome = within(app.shutdown()).await;
    assert!(matches!(
        shutdown_outcome,
        Err(ShutdownError::Unclean { .. })
    ));

    // Store error in get_entry -> Err(StateTableReadError::Store(_)) AND FailClosedShutdown.
    let read_mode = Arc::new(AtomicU8::new(TABLE_FAULT_NONE));
    let faulty_read_store = Store::new(FaultyTableStore::new(Arc::clone(&read_mode)));
    let mut read_app = within(
        App::begin()
            .store(fail_closed_cfg(faulty_read_store))
            .open(),
    )
    .await
    .expect("application starts");
    let lease_table = within(read_app.state_table(StateTableHosting::<LeaseTable>::new()))
        .await
        .expect("application starts");
    let read_app = within(read_app.ready()).await.expect("application starts");
    let ro: ReadOnlyStateTable<LeaseTable> = lease_table.read_only();
    read_mode.store(TABLE_FAULT_GET_STORE, Ordering::Release);
    let read_err = within(ro.get(&tkey(b"fault/get")))
        .await
        .expect_err("store read fault");
    let StateTableReadError::Store(read_cause) = read_err else {
        panic!("expected StateTableReadError::Store, got {read_err:?}");
    };
    assert!(read_cause.is::<InMemoryStoreError>());
    assert!(read_app.shutdown_signal().is_triggered());
    let rep = retired(read_app).await;
    assert_eq!(
        rep.internal_failures(),
        ActorFailureAssessment::FailuresFound
    );
}

// =============================================================================
// 3. Exclusive StoreClaim & Name Validation
// =============================================================================

struct LeaseClaimProjector;
impl TableProjector for LeaseClaimProjector {
    type Event = CommerceEvent;
    type Tables = LeaseTable;
    type Error = Infallible;

    fn plan_batch(
        &self,
        _tables: &ProjectionTables<'_, Self::Tables>,
        _batch: &[ProjectedEvent<Self::Event>],
    ) -> impl Future<Output = Result<TableChangeset<Self::Tables>, Self::Error>> + Send {
        ready(Ok(TableChangeset::new()))
    }
}

struct SecondLeaseClaimProjector;
impl TableProjector for SecondLeaseClaimProjector {
    type Event = CommerceEvent;
    type Tables = LeaseTable;
    type Error = Infallible;

    fn plan_batch(
        &self,
        _tables: &ProjectionTables<'_, Self::Tables>,
        _batch: &[ProjectedEvent<Self::Event>],
    ) -> impl Future<Output = Result<TableChangeset<Self::Tables>, Self::Error>> + Send {
        ready(Ok(TableChangeset::new()))
    }
}

struct EmptyTableProjector;
impl TableProjector for EmptyTableProjector {
    type Event = CommerceEvent;
    type Tables = EmptyNameTable;
    type Error = Infallible;

    fn plan_batch(
        &self,
        _tables: &ProjectionTables<'_, Self::Tables>,
        _batch: &[ProjectedEvent<Self::Event>],
    ) -> impl Future<Output = Result<TableChangeset<Self::Tables>, Self::Error>> + Send {
        ready(Ok(TableChangeset::new()))
    }
}

struct DuplicateTupleProjector;
impl TableProjector for DuplicateTupleProjector {
    type Event = CommerceEvent;
    type Tables = (LeaseTable, LeaseTable);
    type Error = Infallible;

    fn plan_batch(
        &self,
        _tables: &ProjectionTables<'_, Self::Tables>,
        _batch: &[ProjectedEvent<Self::Event>],
    ) -> impl Future<Output = Result<TableChangeset<Self::Tables>, Self::Error>> + Send {
        ready(Ok(TableChangeset::new()))
    }
}

struct DuplicateNameTupleProjector;
impl TableProjector for DuplicateNameTupleProjector {
    type Event = CommerceEvent;
    type Tables = (LeaseTable, LeaseCollisionTable);
    type Error = Infallible;

    fn plan_batch(
        &self,
        _tables: &ProjectionTables<'_, Self::Tables>,
        _batch: &[ProjectedEvent<Self::Event>],
    ) -> impl Future<Output = Result<TableChangeset<Self::Tables>, Self::Error>> + Send {
        ready(Ok(TableChangeset::new()))
    }
}

async fn verify_store_claims_and_validation<Backend: DurableStoreBackend>(store: Store<Backend>) {
    verify_invalid_state_table_names_and_tuples(store.clone()).await;
    verify_tuple_table_validation(store.clone()).await;
    verify_duplicate_state_table_claims(store.clone()).await;
    verify_namespace_equivalence_and_claim_collision(store).await;
}

async fn verify_invalid_state_table_names_and_tuples<Backend: DurableStoreBackend>(
    store: Store<Backend>,
) {
    let mut app = within(App::begin().store(store.clone()).open())
        .await
        .expect("the application opens");
    let empty_err =
        startup_err(within(app.state_table(StateTableHosting::<EmptyNameTable>::new())).await);
    let StartupError::InvalidStateTable {
        schema, started, ..
    } = empty_err
    else {
        panic!("expected InvalidStateTable for empty NAME, got {empty_err:?}");
    };
    assert!(schema.contains("EmptyNameTable"));
    assert_eq!(started.actors().len(), 0);

    let proj_empty = TableProjectionHosting::new(
        pname("empty-table-proj"),
        TableProjectionOwner::SharedSingleCheckpoint,
        EmptyTableProjector,
    );
    let mut app = within(App::begin().store(store.clone()).open())
        .await
        .expect("the application opens");
    let proj_empty_err = startup_err(within(app.table_projection(proj_empty)).await);
    assert!(matches!(
        proj_empty_err,
        StartupError::InvalidStateTable { schema, .. } if schema.contains("EmptyNameTable")
    ));
}

async fn verify_tuple_table_validation<Backend: DurableStoreBackend>(store: Store<Backend>) {
    let dup_tuple = TableProjectionHosting::new(
        pname("dup-tuple-proj"),
        TableProjectionOwner::SharedSingleCheckpoint,
        DuplicateTupleProjector,
    );
    let mut app = within(App::begin().store(store.clone()).open())
        .await
        .expect("the application opens");
    let dup_tuple_err = startup_err(within(app.table_projection(dup_tuple)).await);
    assert!(matches!(
        dup_tuple_err,
        StartupError::InvalidStateTable { schema, .. } if schema.contains("LeaseTable")
    ));

    let same_name_tuple = TableProjectionHosting::new(
        pname("dup-name-tuple-proj"),
        TableProjectionOwner::SharedSingleCheckpoint,
        DuplicateNameTupleProjector,
    );
    let mut app = within(App::begin().store(store).open())
        .await
        .expect("the application opens");
    let same_name_err = startup_err(within(app.table_projection(same_name_tuple)).await);
    assert!(matches!(
        same_name_err,
        StartupError::DuplicateStateTable { first, second, .. }
            if first.contains("LeaseTable") && second.contains("LeaseCollisionTable")
    ));
}

fn make_ns(dep: &str, tenant: &str, family: &str) -> Namespace {
    let d = DeploymentId::try_from(Box::<str>::from(dep)).expect("deployment");
    let t = TenantId::try_from(Box::<str>::from(tenant)).expect("tenant");
    let c = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse::<PrincipalAid>()
        .expect("principal");
    Namespace::new(d, t, pname(family), c)
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn verify_namespace_equivalence_and_claim_collision<Backend: DurableStoreBackend>(
    store: Store<Backend>,
) {
    let ns_a = make_ns("dep-alpha", "tenant-alpha", "leases-fam");
    let ns_b = make_ns("dep-beta", "tenant-beta", "leases-fam");

    // `StoreConfig::namespace(ns_a)` + `StateTableHosting::new()` and
    // `StoreConfig::namespace(ns_b)` + `StateTableHosting::new().in_namespace(ns_a)`
    // must resolve to the exact same durable table key AND collide in `StoreClaim`.
    let mut app = within(
        App::begin()
            .store(StoreConfig::new(store.clone()).namespace(ns_a.clone()))
            .open(),
    )
    .await
    .expect("the application opens");
    within(app.state_table(StateTableHosting::<LeaseTable>::new()))
        .await
        .expect("the earlier registrations start");
    let collision_err = startup_err(
        within(app.state_table(
            StateTableHosting::<LeaseCollisionTable>::new().in_namespace(ns_a.clone()),
        ))
        .await,
    );
    assert!(matches!(
        collision_err,
        StartupError::DuplicateStateTable { first, second, .. }
            if first.contains("LeaseTable") && second.contains("LeaseCollisionTable")
    ));

    let mut app_one = within(
        App::begin()
            .store(StoreConfig::new(store.clone()).namespace(ns_a.clone()))
            .open(),
    )
    .await
    .expect("application starts");
    let tbl_one = within(app_one.state_table(StateTableHosting::<LeaseTable>::new()))
        .await
        .expect("application starts");
    let app_one = within(app_one.ready()).await.expect("application starts");
    let mut batch = TableBatch::builder();
    batch.put(tkey(b"ns-key"), Bytes::from_static(b"shared-ns"), None);
    within(tbl_one.commit(batch.build().expect("batch")))
        .await
        .expect("commit in store namespace");
    retire_ok(app_one).await;

    let mut app_two = within(
        App::begin()
            .store(StoreConfig::new(store).namespace(ns_b))
            .open(),
    )
    .await
    .expect("application starts");
    let lease_table =
        within(app_two.state_table(StateTableHosting::<LeaseTable>::new().in_namespace(ns_a)))
            .await
            .expect("application starts");
    let app_two = within(app_two.ready()).await.expect("application starts");
    let tbl_two: ReadOnlyStateTable<LeaseTable> = lease_table.read_only();
    let loaded = within(tbl_two.get(&tkey(b"ns-key")))
        .await
        .expect("read via in_namespace(ns_a)")
        .expect("entry written under StoreConfig::namespace(ns_a) is visible");
    assert_eq!(loaded.value, Bytes::from_static(b"shared-ns"));
    retire_ok(app_two).await;
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn verify_duplicate_state_table_claims<Backend: DurableStoreBackend>(store: Store<Backend>) {
    let mut app = within(App::begin().store(store.clone()).open())
        .await
        .expect("the application opens");
    within(app.state_table(StateTableHosting::<LeaseTable>::new()))
        .await
        .expect("the earlier registrations start");
    let dup_tables_err =
        startup_err(within(app.state_table(StateTableHosting::<LeaseCollisionTable>::new())).await);
    let StartupError::DuplicateStateTable {
        first,
        second,
        started,
    } = dup_tables_err
    else {
        panic!("expected DuplicateStateTable, got {dup_tables_err:?}");
    };
    assert!(first.contains("LeaseTable") && second.contains("LeaseCollisionTable"));
    assert_eq!(started.actors().len(), 0);

    let mut app = within(App::begin().store(store.clone()).open())
        .await
        .expect("the application opens");
    within(app.actor(ProbeActor::default()))
        .await
        .expect("the earlier registrations start");
    within(app.state_table(StateTableHosting::<LeaseTable>::new()))
        .await
        .expect("the earlier registrations start");
    let mixed_err = startup_err(
        within(app.table_projection({
            TableProjectionHosting::new(
                pname("lease-proj"),
                TableProjectionOwner::SharedSingleCheckpoint,
                LeaseClaimProjector,
            )
        }))
        .await,
    );
    let StartupError::DuplicateStateTable {
        first: mix_first,
        second: mix_second,
        started: mix_started,
    } = mixed_err
    else {
        panic!("expected DuplicateStateTable, got {mixed_err:?}");
    };
    assert!(mix_first.contains("LeaseTable") && mix_second.contains("LeaseTable"));
    assert_probe_retired(&mix_started);

    let mut app = within(App::begin().store(store).open())
        .await
        .expect("the application opens");
    within(app.table_projection(TableProjectionHosting::new(
        pname("lease-proj-a"),
        TableProjectionOwner::SharedSingleCheckpoint,
        LeaseClaimProjector,
    )))
    .await
    .expect("the earlier registrations start");
    let two_projs_err = startup_err(
        within(app.table_projection(TableProjectionHosting::new(
            pname("lease-proj-b"),
            TableProjectionOwner::SharedSingleCheckpoint,
            SecondLeaseClaimProjector,
        )))
        .await,
    );
    assert!(matches!(
        two_projs_err,
        StartupError::DuplicateStateTable { first, second, .. }
            if first.contains("LeaseTable") && second.contains("LeaseTable")
    ));
}

#[bombay::test(worker_threads = 2)]
async fn exclusive_store_claims_and_state_table_name_validation_fail_startup_cleanly() {
    verify_store_claims_and_validation(Store::new(InMemoryStore::new())).await;
}

// =============================================================================
// 4. App::table_projection (Single & Multi-Table) + SinkRef::catch_up + ReplicaScoped
// =============================================================================

struct SingleCustomerProjector {
    batches_seen: Arc<AtomicUsize>,
    replica_tag: &'static str,
}

impl SingleCustomerProjector {
    fn new(batches_seen: &Arc<AtomicUsize>, replica_tag: &'static str) -> Self {
        Self {
            batches_seen: Arc::clone(batches_seen),
            replica_tag,
        }
    }
}

impl TableProjector for SingleCustomerProjector {
    type Event = CommerceEvent;
    type Tables = CustomerTotalsTable;
    type Error = Infallible;

    fn accepts(&self, _stream: &StreamKey, event_type: &str) -> bool {
        event_type == "OrderPlaced"
    }

    async fn plan_batch(
        &self,
        tables: &ProjectionTables<'_, Self::Tables>,
        batch: &[ProjectedEvent<Self::Event>],
    ) -> Result<TableChangeset<Self::Tables>, Self::Error> {
        self.batches_seen.fetch_add(1, Ordering::AcqRel);
        let mut deltas = BTreeMap::<String, u64>::new();
        for item in batch {
            if let CommerceEvent::OrderPlaced { customer, cents } = &item.event {
                let slot = deltas.entry(customer.clone()).or_insert(0);
                *slot = slot.saturating_add(*cents);
            }
        }
        let mut changeset = TableChangeset::new();
        for (customer, added) in deltas {
            let key = tkey(format!("{}:{customer}", self.replica_tag).as_bytes());
            let (expected, prior) = match tables.get::<CustomerTotalsTable, _>(&key).await {
                Ok(Some(entry)) => (
                    ExpectedEntry::Revision(entry.revision),
                    decode_u64_be(&entry.value),
                ),
                Ok(None) => (ExpectedEntry::Absent, 0),
                Err(err) => panic!("unexpected table read error in plan_batch: {err}"),
            };
            changeset
                .on::<CustomerTotalsTable, _>()
                .expect(key.clone(), expected)
                .put(key, encode_u64_be(prior.saturating_add(added)), None);
        }
        Ok(changeset)
    }
}

const fn tier_for(total: u64) -> &'static str {
    if total >= 500 { "gold" } else { "silver" }
}

struct MultiCommerceProjector;

impl TableProjector for MultiCommerceProjector {
    type Event = CommerceEvent;
    type Tables = (OrderPrimaryTable, TierSecondaryTable);
    type Error = Infallible;

    fn accepts(&self, _stream: &StreamKey, event_type: &str) -> bool {
        event_type == "OrderPlaced"
    }

    async fn plan_batch(
        &self,
        tables: &ProjectionTables<'_, Self::Tables>,
        batch: &[ProjectedEvent<Self::Event>],
    ) -> Result<TableChangeset<Self::Tables>, Self::Error> {
        let mut changeset = TableChangeset::new();
        let mut per_customer = BTreeMap::<String, u64>::new();

        for item in batch {
            if let CommerceEvent::OrderPlaced { customer, cents } = &item.event {
                let order_key = tkey(
                    format!(
                        "order/{}/v{}",
                        String::from_utf8_lossy(item.stream.as_bytes()),
                        item.version.as_u64()
                    )
                    .as_bytes(),
                );
                changeset
                    .on::<OrderPrimaryTable, _>()
                    .expect(order_key.clone(), ExpectedEntry::Absent)
                    .put(order_key, encode_u64_be(*cents), None);
                let acc = per_customer.entry(customer.clone()).or_insert(0);
                *acc = acc.saturating_add(*cents);
            }
        }

        for (customer, added) in per_customer {
            let prefix = format!("cust/{customer}/");
            let existing = tables
                .scan::<TierSecondaryTable, _>(
                    TableRange::prefix(prefix.as_bytes()).expect("prefix"),
                    ScanLimit::MAX,
                )
                .await
                .expect("tier scan");
            let prior_total = existing
                .entries
                .first()
                .map_or(0, |prev| decode_u64_be(&prev.value));
            let updated_total = prior_total.saturating_add(added);
            let next_tier_key =
                tkey(format!("cust/{customer}/{}", tier_for(updated_total)).as_bytes());
            match existing.entries.first() {
                Some(prev) if prev.key == next_tier_key => {
                    changeset
                        .on::<TierSecondaryTable, _>()
                        .expect(prev.key.clone(), ExpectedEntry::Revision(prev.revision))
                        .put(prev.key.clone(), encode_u64_be(updated_total), None);
                }
                Some(prev) => {
                    changeset
                        .on::<TierSecondaryTable, _>()
                        .expect(prev.key.clone(), ExpectedEntry::Revision(prev.revision))
                        .delete(prev.key.clone())
                        .expect(next_tier_key.clone(), ExpectedEntry::Absent)
                        .put(next_tier_key, encode_u64_be(updated_total), None);
                }
                None => {
                    changeset
                        .on::<TierSecondaryTable, _>()
                        .expect(next_tier_key.clone(), ExpectedEntry::Absent)
                        .put(next_tier_key, encode_u64_be(updated_total), None);
                }
            }
        }
        Ok(changeset)
    }
}

async fn verify_table_projections_and_replicas<Backend: DurableStoreBackend>(
    store: Store<Backend>,
) {
    let single_calls = Arc::new(AtomicUsize::new(0));
    let single_hosting = TableProjectionHosting::new(
        pname("customer-totals"),
        TableProjectionOwner::SharedSingleCheckpoint,
        SingleCustomerProjector::new(&single_calls, "shared"),
    );
    let multi_hosting = TableProjectionHosting::new(
        pname("orders-and-tiers"),
        TableProjectionOwner::SharedSingleCheckpoint,
        MultiCommerceProjector,
    );

    let mut app = within(App::begin().store(store.clone()).open())
        .await
        .expect("open");
    let orders = within(app.entity(OrderLedger)).await.expect("open");
    let single = within(app.table_projection(single_hosting))
        .await
        .expect("open");
    let multi = within(app.table_projection(multi_hosting))
        .await
        .expect("open");
    assert_eq!(single.follower().status(), ProjectionStatus::Live);
    let totals: ReadOnlyStateTable<CustomerTotalsTable> = single.table();
    let app = within(app.ready()).await.expect("ready");

    seed_ada_orders(orders.get("ord-100"), orders.get("ord-101")).await;
    verify_projected_ada_views(&single, &multi).await;
    stress_concurrent_appends_and_catch_up(
        orders.get("ord-stress"),
        single.follower(),
        multi.follower(),
        &totals,
    )
    .await;

    let stopped_sink = single.follower();
    retire_ok(app).await;
    assert!(matches!(
        stopped_sink.catch_up(CATCH_UP_LIMIT).await,
        Err(SinkCatchUpError::Stopped)
    ));

    verify_replica_scoped_isolation(store).await;
}

async fn seed_ada_orders(ord_a: EntityRef<OrderLedger>, ord_b: EntityRef<OrderLedger>) {
    append_event(
        ord_a.clone(),
        CommerceEvent::OrderPlaced {
            customer: "ada".to_owned(),
            cents: 300,
        },
    )
    .await;
    append_event(ord_a, CommerceEvent::HeartbeatSkipped { seq: 1 }).await;
    append_event(
        ord_b,
        CommerceEvent::OrderPlaced {
            customer: "ada".to_owned(),
            cents: 250,
        },
    )
    .await;
}

async fn verify_projected_ada_views(
    single: &TableProjectionRef<CustomerTotalsTable>,
    multi: &TableProjectionRef<(OrderPrimaryTable, TierSecondaryTable)>,
) {
    let (single_sink, multi_sink) = (single.follower(), multi.follower());
    let totals_ro: ReadOnlyStateTable<CustomerTotalsTable> = single.table();
    let orders_ro: ReadOnlyStateTable<OrderPrimaryTable> = multi.table();
    let tiers_ro: ReadOnlyStateTable<TierSecondaryTable> = multi.table();
    assert_ne!(format!("{single_sink:?}"), "");
    let single_prog: ProjectionProgress = single_sink
        .catch_up(CATCH_UP_LIMIT)
        .await
        .expect("single catch_up");
    let multi_prog: ProjectionProgress = multi_sink
        .catch_up(CATCH_UP_LIMIT)
        .await
        .expect("multi catch_up");
    assert_eq!(single_prog.status, ProjectionStatus::Live);
    assert_eq!(single_prog.applied_events, 2);
    assert_eq!(multi_prog.applied_events, 2);

    let ada_total = within(totals_ro.get(&tkey(b"shared:ada")))
        .await
        .expect("get ada")
        .expect("ada present");
    assert_eq!(decode_u64_be(&ada_total.value), 550);

    let order_page = within(orders_ro.scan(TableRange::all(), ScanLimit::MAX))
        .await
        .expect("scan primary orders");
    assert_eq!(order_page.entries.len(), 2);

    assert!(
        within(tiers_ro.get(&tkey(b"cust/ada/silver")))
            .await
            .expect("get silver")
            .is_none()
    );
    let gold_entry = within(tiers_ro.get(&tkey(b"cust/ada/gold")))
        .await
        .expect("get gold")
        .expect("ada upgraded to gold");
    assert_eq!(decode_u64_be(&gold_entry.value), 550);
}

async fn stress_concurrent_appends_and_catch_up(
    entity: EntityRef<OrderLedger>,
    single_sink: &SinkRef<CustomerTotalsTable>,
    multi_sink: &SinkRef<(OrderPrimaryTable, TierSecondaryTable)>,
    totals_ro: &ReadOnlyStateTable<CustomerTotalsTable>,
) {
    // Exercise rapid interleaved appends + `catch_up` barriers so a pending
    // subscription poll on a fair store lock never deadlocks `await_readable_head`.
    for round in 1_u64..=12 {
        append_event(
            entity.clone(),
            CommerceEvent::OrderPlaced {
                customer: "grace".to_owned(),
                cents: 10,
            },
        )
        .await;
        append_event(
            entity.clone(),
            CommerceEvent::HeartbeatSkipped { seq: round },
        )
        .await;
        let (single_res, multi_res) = tokio::join!(
            single_sink.catch_up(CATCH_UP_LIMIT),
            multi_sink.catch_up(CATCH_UP_LIMIT),
        );
        single_res.expect("single concurrent catch_up");
        multi_res.expect("multi concurrent catch_up");
        let grace = within(totals_ro.get(&tkey(b"shared:grace")))
            .await
            .expect("get grace")
            .expect("grace present");
        assert_eq!(decode_u64_be(&grace.value), round * 10);
    }
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn verify_replica_scoped_isolation<Backend: DurableStoreBackend>(store: Store<Backend>) {
    let east_calls = Arc::new(AtomicUsize::new(0));
    let west_calls = Arc::new(AtomicUsize::new(0));

    let mut east_app = within(App::begin().store(store.clone()).open())
        .await
        .expect("application starts");
    let east = within(east_app.table_projection(TableProjectionHosting::new(
        pname("replica-totals"),
        TableProjectionOwner::ReplicaScoped(pname("rep-east")),
        SingleCustomerProjector::new(&east_calls, "east"),
    )))
    .await
    .expect("application starts");
    let east_app = within(east_app.ready()).await.expect("application starts");
    let mut west_app = within(App::begin().store(store.clone()).open())
        .await
        .expect("application starts");
    let west = within(west_app.table_projection(TableProjectionHosting::new(
        pname("replica-totals"),
        TableProjectionOwner::ReplicaScoped(pname("rep-west")),
        SingleCustomerProjector::new(&west_calls, "west"),
    )))
    .await
    .expect("application starts");
    let west_app = within(west_app.ready()).await.expect("application starts");

    assert_replica_table_isolated(&east.table(), b"east:ada", b"west:ada", 550).await;
    assert_replica_table_isolated(&west.table(), b"west:ada", b"east:ada", 550).await;

    retire_ok(east_app).await;
    retire_ok(west_app).await;

    let east_resume_calls = Arc::new(AtomicUsize::new(0));
    let mut east_resumed = within(App::begin().store(store).open())
        .await
        .expect("application starts");
    within(east_resumed.table_projection(TableProjectionHosting::new(
        pname("replica-totals"),
        TableProjectionOwner::ReplicaScoped(pname("rep-east")),
        SingleCustomerProjector::new(&east_resume_calls, "east"),
    )))
    .await
    .expect("application starts");
    let east_resumed = within(east_resumed.ready())
        .await
        .expect("application starts");
    assert_eq!(east_resume_calls.load(Ordering::Acquire), 0);
    retire_ok(east_resumed).await;
}

async fn assert_replica_table_isolated(
    table: &ReadOnlyStateTable<CustomerTotalsTable>,
    own_key: &[u8],
    peer_key: &[u8],
    expected_cents: u64,
) {
    let own = within(table.get(&tkey(own_key)))
        .await
        .expect("own get")
        .expect("own entry");
    assert_eq!(decode_u64_be(&own.value), expected_cents);
    assert!(
        within(table.get(&tkey(peer_key)))
            .await
            .expect("peer get")
            .is_none(),
        "ReplicaScoped table keys must be physically isolated per replica"
    );
}

#[bombay::test(worker_threads = 2)]
async fn table_projection_single_and_multi_table_causal_catch_up_and_replica_scoped_isolation() {
    verify_table_projections_and_replicas(Store::new(InMemoryStore::new())).await;

    let dir = tempdir().expect("tempdir");
    let fjall = FjallStore::builder(dir.path()).open().expect("open fjall");
    verify_table_projections_and_replicas(Store::new(fjall.clone())).await;
    fjall.flush().await.expect("flush fjall");
    fjall.close().await.expect("close fjall");

    // Reopen FjallStore from disk and verify durable checkpoint + projected tables survived.
    let fjall_reopened = FjallStore::builder(dir.path())
        .open()
        .expect("reopen fjall");
    let resume_calls = Arc::new(AtomicUsize::new(0));
    let mut app = within(
        App::begin()
            .store(Store::new(fjall_reopened.clone()))
            .open(),
    )
    .await
    .expect("application starts");
    let resumed = within(app.table_projection(TableProjectionHosting::new(
        pname("customer-totals"),
        TableProjectionOwner::SharedSingleCheckpoint,
        SingleCustomerProjector::new(&resume_calls, "shared"),
    )))
    .await
    .expect("application starts");
    let app = within(app.ready()).await.expect("application starts");
    assert_eq!(
        resume_calls.load(Ordering::Acquire),
        0,
        "reopened FjallStore must resume from checkpoint without replaying backlog"
    );
    let totals_ro: ReadOnlyStateTable<CustomerTotalsTable> = resumed.table();
    let ada = within(totals_ro.get(&tkey(b"shared:ada")))
        .await
        .expect("get ada")
        .expect("ada persisted in fjall");
    assert_eq!(decode_u64_be(&ada.value), 550);
    retire_ok(app).await;
    fjall_reopened.close().await.expect("close reopened fjall");
}

// =============================================================================
// 5. RebuildOnMismatch Atomic Table Clear & Pre-Rebuild Read Masking
// =============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("stale pre-rebuild rows leaked through ProjectionTables during RebuildOnMismatch")]
struct StalePreRebuildLeak;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RebuildPhase {
    V1WriteLegacy,
    V2VerifyMaskedAndRewrite,
    V3SkipEveryEvent,
}

struct SchemaEvolutionTableProjector {
    phase: RebuildPhase,
    saw_live_v2_on_follow_up: Arc<AtomicBool>,
}

impl TableProjector for SchemaEvolutionTableProjector {
    type Event = CommerceEvent;
    type Tables = (OrderPrimaryTable, TierSecondaryTable);
    type Error = StalePreRebuildLeak;

    fn accepts(&self, _stream: &StreamKey, event_type: &str) -> bool {
        match self.phase {
            RebuildPhase::V1WriteLegacy | RebuildPhase::V2VerifyMaskedAndRewrite => {
                event_type == "OrderPlaced"
            }
            RebuildPhase::V3SkipEveryEvent => false,
        }
    }

    async fn plan_batch(
        &self,
        tables: &ProjectionTables<'_, Self::Tables>,
        batch: &[ProjectedEvent<Self::Event>],
    ) -> Result<TableChangeset<Self::Tables>, Self::Error> {
        let mut changeset = TableChangeset::new();
        match self.phase {
            RebuildPhase::V1WriteLegacy => {
                for item in batch {
                    if let CommerceEvent::OrderPlaced { customer, cents } = &item.event {
                        let legacy_key = tkey(format!("v1/{customer}").as_bytes());
                        changeset.on::<OrderPrimaryTable, _>().put(
                            legacy_key.clone(),
                            encode_u64_be(*cents),
                            None,
                        );
                        changeset.on::<TierSecondaryTable, _>().put(
                            legacy_key,
                            Bytes::from_static(b"legacy-tier"),
                            None,
                        );
                    }
                }
            }
            RebuildPhase::V2VerifyMaskedAndRewrite => {
                // Stale v1 rows MUST never be visible before or after rebuild!
                let stale_get = tables
                    .get::<OrderPrimaryTable, _>(&tkey(b"v1/grace"))
                    .await
                    .expect("get v1/grace");
                let stale_tier_scan = tables
                    .scan::<TierSecondaryTable, _>(
                        TableRange::prefix(b"v1/").expect("v1 prefix"),
                        ScanLimit::MAX,
                    )
                    .await
                    .expect("scan v1/");
                if stale_get.is_some() || !stale_tier_scan.entries.is_empty() {
                    return Err(StalePreRebuildLeak);
                }

                // During initial catch-up rebuild (`PreRebuildMask::Masked`), full scan MUST be empty;
                // on a subsequent live event (`PreRebuildMask::Live`), existing v2 rows ARE visible.
                let full_scan = tables
                    .scan::<OrderPrimaryTable, _>(TableRange::all(), ScanLimit::MAX)
                    .await
                    .expect("full scan");
                if full_scan
                    .entries
                    .iter()
                    .any(|entry| entry.key.as_bytes().starts_with(b"v1/"))
                {
                    return Err(StalePreRebuildLeak);
                }
                if tables
                    .get::<OrderPrimaryTable, _>(&tkey(b"v2/grace"))
                    .await
                    .expect("probe v2/grace")
                    .is_some()
                {
                    self.saw_live_v2_on_follow_up.store(true, Ordering::Release);
                }

                for item in batch {
                    if let CommerceEvent::OrderPlaced { customer, cents } = &item.event {
                        let v2_key = tkey(format!("v2/{customer}").as_bytes());
                        changeset.on::<OrderPrimaryTable, _>().put(
                            v2_key.clone(),
                            encode_u64_be(cents.saturating_mul(2)),
                            None,
                        );
                        changeset.on::<TierSecondaryTable, _>().put(
                            v2_key,
                            Bytes::from_static(b"v2-tier"),
                            None,
                        );
                    }
                }
            }
            RebuildPhase::V3SkipEveryEvent => {}
        }
        Ok(changeset)
    }
}

async fn verify_rebuild_masking_and_skipped_clear<Backend: DurableStoreBackend>(
    store: Store<Backend>,
) {
    seed_v1_legacy_projection(store.clone()).await;
    verify_v2_fail_closed_and_masked_rebuild(store.clone()).await;
    verify_v3_skipped_only_rebuild_clears_and_upgrades_checkpoint(store).await;
}

async fn seed_v1_legacy_projection<Backend: DurableStoreBackend>(store: Store<Backend>) {
    let v1 = NonZeroU32::MIN;
    let mut app_v1 = within(App::begin().store(store).open())
        .await
        .expect("application starts");
    let handles = within(app_v1.entity(OrderLedger))
        .await
        .expect("application starts");
    let evolving = within(
        app_v1.table_projection(
            TableProjectionHosting::new(
                pname("evolving-idx"),
                TableProjectionOwner::SharedSingleCheckpoint,
                SchemaEvolutionTableProjector {
                    phase: RebuildPhase::V1WriteLegacy,
                    saw_live_v2_on_follow_up: Arc::new(AtomicBool::new(false)),
                },
            )
            .schema_version(v1),
        ),
    )
    .await
    .expect("application starts");
    let app_v1 = within(app_v1.ready()).await.expect("application starts");
    append_event(
        handles.get("ord-evo-1"),
        CommerceEvent::OrderPlaced {
            customer: "grace".to_owned(),
            cents: 150,
        },
    )
    .await;
    evolving
        .follower()
        .catch_up(CATCH_UP_LIMIT)
        .await
        .expect("v1 catch_up");
    assert!(
        within(
            evolving
                .table::<OrderPrimaryTable, _>()
                .get(&tkey(b"v1/grace"))
        )
        .await
        .expect("v1 get")
        .is_some()
    );
    retire_ok(app_v1).await;
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn verify_v2_fail_closed_and_masked_rebuild<Backend: DurableStoreBackend>(
    store: Store<Backend>,
) {
    let v2 = NonZeroU32::new(2).expect("v2");
    let flag = Arc::new(AtomicBool::new(false));
    let mut app = within(App::begin().store(store.clone()).open())
        .await
        .expect("the application opens");
    let fail_closed_res = within(
        app.table_projection(
            TableProjectionHosting::new(
                pname("evolving-idx"),
                TableProjectionOwner::SharedSingleCheckpoint,
                SchemaEvolutionTableProjector {
                    phase: RebuildPhase::V2VerifyMaskedAndRewrite,
                    saw_live_v2_on_follow_up: Arc::clone(&flag),
                },
            )
            .schema_version(v2)
            .on_schema_mismatch(ProjectionSchemaPolicy::FailClosed),
        ),
    )
    .await;
    assert!(matches!(
        startup_err(fail_closed_res),
        StartupError::Projection { .. }
    ));

    let mut app_v2 = within(App::begin().store(store).open())
        .await
        .expect("application starts");
    let handles = within(app_v2.entity(OrderLedger))
        .await
        .expect("application starts");
    let evolving = within(
        app_v2.table_projection(
            TableProjectionHosting::new(
                pname("evolving-idx"),
                TableProjectionOwner::SharedSingleCheckpoint,
                SchemaEvolutionTableProjector {
                    phase: RebuildPhase::V2VerifyMaskedAndRewrite,
                    saw_live_v2_on_follow_up: Arc::clone(&flag),
                },
            )
            .schema_version(v2)
            .on_schema_mismatch(ProjectionSchemaPolicy::RebuildOnMismatch),
        ),
    )
    .await
    .expect("application starts");
    let app_v2 = within(app_v2.ready()).await.expect("application starts");
    let prim_v2: ReadOnlyStateTable<OrderPrimaryTable> = evolving.table();
    let tier_v2: ReadOnlyStateTable<TierSecondaryTable> = evolving.table();
    assert!(
        within(prim_v2.get(&tkey(b"v1/grace")))
            .await
            .expect("v1")
            .is_none()
    );
    assert!(
        within(tier_v2.get(&tkey(b"v1/grace")))
            .await
            .expect("v1")
            .is_none()
    );
    let grace_v2 = within(prim_v2.get(&tkey(b"v2/grace")))
        .await
        .expect("v2 get")
        .expect("v2/grace written");
    assert_eq!(decode_u64_be(&grace_v2.value), 300);

    append_event(
        handles.get("ord-evo-2"),
        CommerceEvent::OrderPlaced {
            customer: "hopper".to_owned(),
            cents: 90,
        },
    )
    .await;
    evolving
        .follower()
        .catch_up(CATCH_UP_LIMIT)
        .await
        .expect("v2 live catch_up");
    assert!(flag.load(Ordering::Acquire));
    retire_ok(app_v2).await;
}

async fn verify_v3_skipped_only_rebuild_clears_and_upgrades_checkpoint<
    Backend: DurableStoreBackend,
>(
    store: Store<Backend>,
) {
    let v3 = NonZeroU32::new(3).expect("v3");
    let mut app_v3 = within(App::begin().store(store.clone()).open())
        .await
        .expect("application starts");
    let evolving = within(
        app_v3.table_projection(
            TableProjectionHosting::new(
                pname("evolving-idx"),
                TableProjectionOwner::SharedSingleCheckpoint,
                SchemaEvolutionTableProjector {
                    phase: RebuildPhase::V3SkipEveryEvent,
                    saw_live_v2_on_follow_up: Arc::new(AtomicBool::new(false)),
                },
            )
            .schema_version(v3)
            .on_schema_mismatch(ProjectionSchemaPolicy::RebuildOnMismatch),
        ),
    )
    .await
    .expect("application starts");
    let app_v3 = within(app_v3.ready()).await.expect("application starts");
    let prim_v3: ReadOnlyStateTable<OrderPrimaryTable> = evolving.table();
    let tier_v3: ReadOnlyStateTable<TierSecondaryTable> = evolving.table();
    assert_eq!(
        within(prim_v3.scan(TableRange::all(), ScanLimit::MAX))
            .await
            .expect("v3 primary scan")
            .entries
            .len(),
        0
    );
    assert_eq!(
        within(tier_v3.scan(TableRange::all(), ScanLimit::MAX))
            .await
            .expect("v3 tier scan")
            .entries
            .len(),
        0
    );
    retire_ok(app_v3).await;

    let mut app_v3_verify = within(App::begin().store(store).open())
        .await
        .expect("application starts");
    within(
        app_v3_verify.table_projection(
            TableProjectionHosting::new(
                pname("evolving-idx"),
                TableProjectionOwner::SharedSingleCheckpoint,
                SchemaEvolutionTableProjector {
                    phase: RebuildPhase::V3SkipEveryEvent,
                    saw_live_v2_on_follow_up: Arc::new(AtomicBool::new(false)),
                },
            )
            .schema_version(v3)
            .on_schema_mismatch(ProjectionSchemaPolicy::FailClosed),
        ),
    )
    .await
    .expect("application starts");
    let app_v3_verify = within(app_v3_verify.ready())
        .await
        .expect("application starts");
    retire_ok(app_v3_verify).await;
}

#[bombay::test(worker_threads = 2)]
async fn table_projection_rebuild_on_mismatch_masks_stale_reads_and_atomically_clears_even_when_all_skipped()
 {
    verify_rebuild_masking_and_skipped_clear(Store::new(InMemoryStore::new())).await;

    let dir = tempdir().expect("tempdir");
    let fjall = FjallStore::builder(dir.path()).open().expect("open fjall");
    verify_rebuild_masking_and_skipped_clear(Store::new(fjall.clone())).await;
    fjall.close().await.expect("close fjall");
}

// =============================================================================
// 6. Batch Halving on TableBatchBuildError vs Single-Event Overshoot
// =============================================================================

struct BurstFanoutProjector {
    observed_slice_sizes: Arc<Mutex<Vec<usize>>>,
}

impl TableProjector for BurstFanoutProjector {
    type Event = CommerceEvent;
    type Tables = BurstIndexTable;
    type Error = Infallible;

    fn accepts(&self, _stream: &StreamKey, event_type: &str) -> bool {
        event_type == "BurstRecorded"
    }

    fn plan_batch(
        &self,
        _tables: &ProjectionTables<'_, Self::Tables>,
        batch: &[ProjectedEvent<Self::Event>],
    ) -> impl Future<Output = Result<TableChangeset<Self::Tables>, Self::Error>> + Send {
        self.observed_slice_sizes.lock().push(batch.len());
        let mut changeset = TableChangeset::new();
        for item in batch {
            if let CommerceEvent::BurstRecorded { fanout } = item.event {
                for slot in 0..fanout {
                    let key = tkey(
                        format!(
                            "burst/{}/v{}/{slot:04}",
                            String::from_utf8_lossy(item.stream.as_bytes()),
                            item.version.as_u64()
                        )
                        .as_bytes(),
                    );
                    changeset
                        .on::<BurstIndexTable, _>()
                        .put(key, encode_u64_be(slot as u64), None);
                }
            }
        }
        ready(Ok(changeset))
    }
}

struct HotCounterProjector {
    observed_slice_sizes: Arc<Mutex<Vec<usize>>>,
}

impl TableProjector for HotCounterProjector {
    type Event = CommerceEvent;
    type Tables = HotCounterTable;
    type Error = Infallible;

    fn accepts(&self, _stream: &StreamKey, event_type: &str) -> bool {
        event_type == "OrderPlaced"
    }

    async fn plan_batch(
        &self,
        tables: &ProjectionTables<'_, Self::Tables>,
        batch: &[ProjectedEvent<Self::Event>],
    ) -> Result<TableChangeset<Self::Tables>, Self::Error> {
        self.observed_slice_sizes.lock().push(batch.len());
        let hot_key = tkey(b"global/orders");
        let existing = tables
            .get::<HotCounterTable, _>(&hot_key)
            .await
            .expect("get hot counter");
        let (expected, mut running_sum) = match existing {
            Some(entry) => (
                ExpectedEntry::Revision(entry.revision),
                decode_u64_be(&entry.value),
            ),
            None => (ExpectedEntry::Absent, 0),
        };
        let mut changeset = TableChangeset::new();
        // Intentionally call `.expect(hot_key, ...)` per event in `batch` so any slice > 1
        // triggers `TableBatchBuildError::DuplicateConditionKey` and exercises halving to 1!
        for item in batch {
            if let CommerceEvent::OrderPlaced { cents, .. } = item.event {
                running_sum = running_sum.saturating_add(cents);
                changeset
                    .on::<HotCounterTable, _>()
                    .expect(hot_key.clone(), expected)
                    .put(hot_key.clone(), encode_u64_be(running_sum), None);
            }
        }
        Ok(changeset)
    }
}

async fn seed_halving_backlog<Backend: DurableStoreBackend>(store: Store<Backend>) {
    let mut seed_app = within(App::begin().store(store).open())
        .await
        .expect("application starts");
    let handles = within(seed_app.entity(OrderLedger))
        .await
        .expect("application starts");
    let seed_app = within(seed_app.ready()).await.expect("application starts");
    for idx in 0..4_u64 {
        append_event(
            handles.get(format!("burst-{idx}")),
            CommerceEvent::BurstRecorded { fanout: 200 },
        )
        .await;
        append_event(
            handles.get(format!("hot-{idx}")),
            CommerceEvent::OrderPlaced {
                customer: "shared".to_owned(),
                cents: 25,
            },
        )
        .await;
    }
    retire_ok(seed_app).await;
}

async fn verify_batch_halving_and_single_overshoot<Backend: DurableStoreBackend>(
    store: Store<Backend>,
) {
    seed_halving_backlog(store.clone()).await;

    let burst_slices = Arc::new(Mutex::new(Vec::new()));
    let hot_slices = Arc::new(Mutex::new(Vec::new()));

    let mut app = within(App::begin().store(fail_closed_cfg(store)).open())
        .await
        .expect("application starts");
    let handles = within(app.entity(OrderLedger))
        .await
        .expect("application starts");
    let burst_sink = within(app.table_projection(TableProjectionHosting::new(
        pname("burst-fanout"),
        TableProjectionOwner::SharedSingleCheckpoint,
        BurstFanoutProjector {
            observed_slice_sizes: Arc::clone(&burst_slices),
        },
    )))
    .await
    .expect("application starts");
    let hot_sink = within(app.table_projection(TableProjectionHosting::new(
        pname("hot-counter"),
        TableProjectionOwner::SharedSingleCheckpoint,
        HotCounterProjector {
            observed_slice_sizes: Arc::clone(&hot_slices),
        },
    )))
    .await
    .expect("application starts");
    let app = within(app.ready()).await.expect("application starts");

    let burst_ro: ReadOnlyStateTable<BurstIndexTable> = burst_sink.table();
    let hot_ro: ReadOnlyStateTable<HotCounterTable> = hot_sink.table();

    let hot_rev = verify_halved_backlog_committed(
        burst_sink.follower(),
        hot_sink.follower(),
        &burst_ro,
        &hot_ro,
        &burst_slices,
        &hot_slices,
    )
    .await;

    verify_single_overshoot_isolates_from_store_and_siblings(
        handles.get("burst-overshoot"),
        handles.get("hot-after-overshoot"),
        burst_sink.follower(),
        hot_sink.follower(),
        &hot_ro,
        hot_rev,
    )
    .await;
    assert!(!app.shutdown_signal().is_triggered());
    within(app.shutdown())
        .await
        .expect("read-side TableBatchBuildError leaves shutdown clean");
}

async fn verify_halved_backlog_committed(
    burst_sink: &SinkRef<BurstIndexTable>,
    hot_sink: &SinkRef<HotCounterTable>,
    burst_ro: &ReadOnlyStateTable<BurstIndexTable>,
    hot_ro: &ReadOnlyStateTable<HotCounterTable>,
    burst_slices: &Arc<Mutex<Vec<usize>>>,
    hot_slices: &Arc<Mutex<Vec<usize>>>,
) -> NonZeroU64 {
    assert_eq!(burst_sink.progress().applied_events, 4);
    assert!(burst_sink.progress().applied_batches >= 2);
    assert_eq!(burst_slices.lock().first().copied(), Some(4));

    let burst_all = within(burst_ro.scan(TableRange::all(), ScanLimit::MAX))
        .await
        .expect("scan all 800 burst rows");
    assert_eq!(burst_all.entries.len(), 800);

    assert_eq!(hot_sink.progress().applied_events, 4);
    assert_eq!(hot_sink.progress().applied_batches, 4);
    assert_eq!(hot_slices.lock().first().copied(), Some(4));
    let hot_entry = within(hot_ro.get(&tkey(b"global/orders")))
        .await
        .expect("get hot counter")
        .expect("hot counter present");
    assert_eq!(decode_u64_be(&hot_entry.value), 100);
    assert!(hot_entry.revision.get() >= 4);
    hot_entry.revision
}

async fn verify_single_overshoot_isolates_from_store_and_siblings(
    overshoot_entity: EntityRef<OrderLedger>,
    healthy_entity: EntityRef<OrderLedger>,
    burst_sink: &SinkRef<BurstIndexTable>,
    hot_sink: &SinkRef<HotCounterTable>,
    hot_ro: &ReadOnlyStateTable<HotCounterTable>,
    prior_hot_rev: NonZeroU64,
) {
    let overshoot_count = MAX_TABLE_BATCH_MUTATIONS + 1;
    assert_eq!(overshoot_count, 513);
    append_event(
        overshoot_entity,
        CommerceEvent::BurstRecorded {
            fanout: overshoot_count,
        },
    )
    .await;

    let catch_err = burst_sink
        .catch_up(CATCH_UP_LIMIT)
        .await
        .expect_err("513-mutation single event must fail table projector");
    let SinkCatchUpError::Failed(cause) = catch_err else {
        panic!("expected SinkCatchUpError::Failed, got {catch_err:?}");
    };
    assert!(cause.is::<TableBatchBuildError>());
    assert_eq!(burst_sink.status(), ProjectionStatus::Failed);
    assert!(
        burst_sink
            .failure()
            .expect("failure stored")
            .is::<TableBatchBuildError>()
    );

    append_event(
        healthy_entity,
        CommerceEvent::OrderPlaced {
            customer: "shared".to_owned(),
            cents: 50,
        },
    )
    .await;
    hot_sink
        .catch_up(CATCH_UP_LIMIT)
        .await
        .expect("sibling hot_sink still live");
    let updated_hot = within(hot_ro.get(&tkey(b"global/orders")))
        .await
        .expect("get updated hot")
        .expect("present");
    assert_eq!(decode_u64_be(&updated_hot.value), 150);
    assert!(updated_hot.revision > prior_hot_rev);
}

#[bombay::test(worker_threads = 2)]
async fn table_projection_batch_halving_commits_oversized_and_conflicting_batches_while_single_overshoot_fails_isolated()
 {
    verify_batch_halving_and_single_overshoot(Store::new(InMemoryStore::new())).await;

    let dir = tempdir().expect("tempdir");
    let fjall = FjallStore::builder(dir.path()).open().expect("open fjall");
    verify_batch_halving_and_single_overshoot(Store::new(fjall.clone())).await;
    fjall.close().await.expect("close fjall");
}

// =============================================================================
// 7. App::projection_sink + SinkRef::catch_up + ProjectionHosting::max_state_bytes
// =============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("external projection sink rejected batch")]
struct ExternalSinkRejected;

struct ExternalAuditSink {
    delivered: Arc<Mutex<Vec<ProjectedEvent<CommerceEvent>>>>,
    paused_entered: Arc<Notify>,
    paused_release_rx: watch::Receiver<bool>,
}

impl ExternalAuditSink {
    fn new(delivered: &Arc<Mutex<Vec<ProjectedEvent<CommerceEvent>>>>) -> Self {
        let (_tx, paused_release_rx) = watch::channel(true);
        Self {
            delivered: Arc::clone(delivered),
            paused_entered: Arc::new(Notify::new()),
            paused_release_rx,
        }
    }

    fn with_pause(
        delivered: &Arc<Mutex<Vec<ProjectedEvent<CommerceEvent>>>>,
        paused_entered: Arc<Notify>,
        paused_release_rx: watch::Receiver<bool>,
    ) -> Self {
        Self {
            delivered: Arc::clone(delivered),
            paused_entered,
            paused_release_rx,
        }
    }
}

impl ProjectionSink for ExternalAuditSink {
    type Event = CommerceEvent;
    type Error = ExternalSinkRejected;

    fn accepts(&self, _stream: &StreamKey, event_type: &str) -> bool {
        event_type == "OrderPlaced"
    }

    async fn apply_batch<'a>(
        &'a self,
        batch: &'a [ProjectedEvent<Self::Event>],
    ) -> Result<(), Self::Error> {
        for item in batch {
            if let CommerceEvent::OrderPlaced { cents, .. } = item.event {
                if cents == SINK_REJECT_SENTINEL {
                    return Err(ExternalSinkRejected);
                }
                if cents == SINK_PAUSE_SENTINEL {
                    self.paused_entered.notify_one();
                    let mut rx = self.paused_release_rx.clone();
                    let _opened = rx.wait_for(|open| *open).await;
                }
            }
        }
        self.delivered.lock().extend_from_slice(batch);
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct BoundedCatalogView {
    tags: Vec<String>,
}

struct BoundedCatalogProjector;

impl Projector for BoundedCatalogProjector {
    type Event = CommerceEvent;
    type State = BoundedCatalogView;
    type Error = Infallible;

    fn initial(&self) -> Self::State {
        BoundedCatalogView::default()
    }

    fn accepts(&self, _stream: &StreamKey, event_type: &str) -> bool {
        event_type == "CatalogTagged"
    }

    fn apply(
        &self,
        mut state: Self::State,
        event: &Self::Event,
    ) -> Result<Self::State, Infallible> {
        if let CommerceEvent::CatalogTagged { tag } = event {
            state.tags.push(tag.clone());
        }
        Ok(state)
    }
}

async fn verify_projection_sink_and_max_state_bytes<Backend>(store: Store<Backend>)
where
    Backend: DurableStoreBackend,
    Backend::AllStream: Unpin,
{
    let delivered_first = Arc::new(Mutex::new(Vec::new()));
    let paused_in = Arc::new(Notify::new());
    let (paused_out_tx, paused_out_rx) = watch::channel(false);

    let sink_hosting = ProjectionSinkHosting::new(
        pname("audit-sink"),
        ProjectionOwner::SingleProcess,
        ExternalAuditSink::with_pause(&delivered_first, Arc::clone(&paused_in), paused_out_rx),
    );
    let max_bytes = NonZeroUsize::new(64).expect("64 bytes");
    let catalog_hosting = ProjectionHosting::new(
        pname("bounded-catalog"),
        ProjectionOwner::SingleProcess,
        BoundedCatalogProjector,
    )
    .checkpoint_every(NonZeroU64::MIN)
    .max_state_bytes(max_bytes);
    assert_eq!(catalog_hosting.max_state_bytes_limit(), Some(max_bytes));

    let mut app = within(App::begin().store(fail_closed_cfg(store)).open())
        .await
        .expect("app starts");
    let orders = within(app.entity(OrderLedger)).await.expect("app starts");
    let catalog_ref: ProjectionRef<BoundedCatalogProjector> =
        within(app.projection(catalog_hosting))
            .await
            .expect("app starts");
    let sink_ref: SinkRef<ExternalAuditSink> = within(app.projection_sink(sink_hosting))
        .await
        .expect("app starts");
    let app = within(app.ready()).await.expect("app starts");

    exercise_live_sink_delivery(orders.get("sink-ord-1"), &sink_ref, &delivered_first).await;
    exercise_sink_catch_up_timeout(
        orders.get("sink-pause"),
        &sink_ref,
        &paused_in,
        &paused_out_tx,
    )
    .await;

    exercise_max_state_bytes_live_overshoot(
        orders.get("cat-1"),
        orders.get("sink-ord-after-catalog-fail"),
        &catalog_ref,
        &sink_ref,
    )
    .await;
    assert!(!app.shutdown_signal().is_triggered());
    within(app.shutdown())
        .await
        .expect("max_state_bytes read-side failure leaves shutdown clean");
}

async fn exercise_live_sink_delivery(
    ord_entity: EntityRef<OrderLedger>,
    sink_ref: &SinkRef<ExternalAuditSink>,
    delivered: &Arc<Mutex<Vec<ProjectedEvent<CommerceEvent>>>>,
) {
    append_event(
        ord_entity.clone(),
        CommerceEvent::OrderPlaced {
            customer: "linus".to_owned(),
            cents: 110,
        },
    )
    .await;
    append_event(
        ord_entity.clone(),
        CommerceEvent::HeartbeatSkipped { seq: 9 },
    )
    .await;
    append_event(
        ord_entity,
        CommerceEvent::OrderPlaced {
            customer: "linus".to_owned(),
            cents: 220,
        },
    )
    .await;
    let prog = sink_ref
        .catch_up(CATCH_UP_LIMIT)
        .await
        .expect("sink catch_up");
    assert_eq!(prog.status, ProjectionStatus::Live);
    assert_eq!(prog.applied_events, 2);
    let snapshot = delivered.lock();
    assert_eq!(snapshot.len(), 2);
    assert_eq!(snapshot[0].version.as_u64(), 1);
    assert_eq!(snapshot[0].event_type.as_ref(), "OrderPlaced");
    assert_eq!(snapshot[1].version.as_u64(), 3);
}

async fn exercise_sink_catch_up_timeout(
    pause_entity: EntityRef<OrderLedger>,
    sink_ref: &SinkRef<ExternalAuditSink>,
    paused_in: &Arc<Notify>,
    paused_out_tx: &watch::Sender<bool>,
) {
    append_event(
        pause_entity,
        CommerceEvent::OrderPlaced {
            customer: "pause".to_owned(),
            cents: SINK_PAUSE_SENTINEL,
        },
    )
    .await;
    within(paused_in.notified()).await;
    let short = Duration::from_millis(15);
    let timeout_err = sink_ref
        .catch_up(short)
        .await
        .expect_err("paused sink must time out");
    assert!(matches!(timeout_err, SinkCatchUpError::Timeout(d) if d == short));
    paused_out_tx.send_replace(true);
    let resumed_prog = sink_ref
        .catch_up(CATCH_UP_LIMIT)
        .await
        .expect("catch_up after unpause");
    assert_eq!(resumed_prog.applied_events, 3);
}

async fn exercise_max_state_bytes_live_overshoot(
    catalog_entity: EntityRef<OrderLedger>,
    order_entity: EntityRef<OrderLedger>,
    catalog_ref: &ProjectionRef<BoundedCatalogProjector>,
    sink_ref: &SinkRef<ExternalAuditSink>,
) {
    append_event(
        catalog_entity.clone(),
        CommerceEvent::CatalogTagged {
            tag: "ok".to_owned(),
        },
    )
    .await;
    await_ready!(catalog_ref.folded_count() == 1);
    assert_eq!(catalog_ref.status(), ProjectionStatus::Live);
    assert_eq!(catalog_ref.state().tags, vec!["ok".to_owned()]);

    let huge_tag = "x".repeat(128);
    append_event(
        catalog_entity,
        CommerceEvent::CatalogTagged { tag: huge_tag },
    )
    .await;
    await_ready!(catalog_ref.status() == ProjectionStatus::Failed);
    let overshoot_msg = catalog_ref
        .failure()
        .expect("max_state_bytes cause")
        .to_string();
    assert!(overshoot_msg.contains("exceeds configured max_state_bytes (64)"));

    append_event(
        order_entity,
        CommerceEvent::OrderPlaced {
            customer: "healthy".to_owned(),
            cents: 45,
        },
    )
    .await;
    let prog_after = sink_ref
        .catch_up(CATCH_UP_LIMIT)
        .await
        .expect("sink still live");
    assert_eq!(prog_after.applied_events, 4);
}

async fn verify_startup_max_bytes_refusal<Backend>(store: Store<Backend>)
where
    Backend: DurableStoreBackend,
    Backend::AllStream: Unpin,
{
    let tiny_limit = NonZeroUsize::new(16).expect("16 bytes");
    // 1. Reopening the ALREADY-CHECKPOINTED `"bounded-catalog"` projection under a
    //    tighter `max_state_bytes` must fail closed during `BoundedStateCodec::decode`
    //    even with zero new `$all` events after that checkpoint.
    let mut app = within(App::begin().store(store.clone()).open())
        .await
        .expect("the application opens");
    let decode_overshoot = within(
        app.projection(
            ProjectionHosting::new(
                pname("bounded-catalog"),
                ProjectionOwner::SingleProcess,
                BoundedCatalogProjector,
            )
            .max_state_bytes(tiny_limit),
        ),
    )
    .await;
    let StartupError::Projection {
        error: decode_err, ..
    } = startup_err(decode_overshoot)
    else {
        panic!("expected StartupError::Projection on checkpoint decode max_state_bytes overshoot");
    };
    assert!(
        decode_err
            .to_string()
            .contains("exceeds configured max_state_bytes (16)"),
        "got {decode_err}"
    );

    // 2. Fresh checkpoint startup overshoot during catch-up encode (`BoundedStateCodec::encode`).
    let mut app = within(App::begin().store(store).open())
        .await
        .expect("the application opens");
    let startup_overshoot = within(
        app.projection(
            ProjectionHosting::new(
                pname("bounded-catalog-startup"),
                ProjectionOwner::SingleProcess,
                BoundedCatalogProjector,
            )
            .max_state_bytes(tiny_limit),
        ),
    )
    .await;
    let StartupError::Projection { error, .. } = startup_err(startup_overshoot) else {
        panic!("expected StartupError::Projection on startup max_state_bytes overshoot");
    };
    assert!(
        error
            .to_string()
            .contains("exceeds configured max_state_bytes (16)")
    );
}

async fn verify_sink_resume_and_error_isolation<Backend>(store: Store<Backend>)
where
    Backend: DurableStoreBackend,
    Backend::AllStream: Unpin,
{
    let delivered_resumed = Arc::new(Mutex::new(Vec::new()));
    let mut app = within(App::begin().store(fail_closed_cfg(store)).open())
        .await
        .expect("application starts");
    let handles = within(app.entity(OrderLedger))
        .await
        .expect("application starts");
    let sink_ref = within(app.projection_sink(ProjectionSinkHosting::new(
        pname("audit-sink"),
        ProjectionOwner::SingleProcess,
        ExternalAuditSink::new(&delivered_resumed),
    )))
    .await
    .expect("application starts");
    let app = within(app.ready()).await.expect("application starts");
    assert_eq!(sink_ref.status(), ProjectionStatus::Live);
    assert_eq!(sink_ref.progress().applied_events, 0);
    assert_eq!(delivered_resumed.lock().len(), 0);

    append_event(
        handles.get("sink-resumed-1"),
        CommerceEvent::OrderPlaced {
            customer: "resumed".to_owned(),
            cents: 75,
        },
    )
    .await;
    let resumed_prog = sink_ref
        .catch_up(CATCH_UP_LIMIT)
        .await
        .expect("resumed catch_up");
    assert_eq!(resumed_prog.applied_events, 1);
    assert_eq!(delivered_resumed.lock().len(), 1);

    verify_sink_error_leaves_writes_healthy(
        handles.get("sink-reject"),
        handles.get("still-writable"),
        &sink_ref,
    )
    .await;
    assert!(!app.shutdown_signal().is_triggered());
    within(app.shutdown())
        .await
        .expect("projection sink read-side error leaves shutdown clean");
}

async fn verify_sink_error_leaves_writes_healthy(
    reject_entity: EntityRef<OrderLedger>,
    healthy_entity: EntityRef<OrderLedger>,
    sink_ref: &SinkRef<ExternalAuditSink>,
) {
    append_event(
        reject_entity,
        CommerceEvent::OrderPlaced {
            customer: "bad".to_owned(),
            cents: SINK_REJECT_SENTINEL,
        },
    )
    .await;
    let sink_err = sink_ref
        .catch_up(CATCH_UP_LIMIT)
        .await
        .expect_err("sink error must surface via catch_up");
    let SinkCatchUpError::Failed(cause) = sink_err else {
        panic!("expected SinkCatchUpError::Failed, got {sink_err:?}");
    };
    assert!(cause.is::<ExternalSinkRejected>());
    assert_eq!(sink_ref.status(), ProjectionStatus::Failed);

    append_event(
        healthy_entity,
        CommerceEvent::OrderPlaced {
            customer: "post-sink-err".to_owned(),
            cents: 33,
        },
    )
    .await;
}

#[bombay::test(worker_threads = 2)]
async fn projection_sink_catch_up_resume_isolation_and_projection_max_state_bytes_fail_closed() {
    let mem = Store::new(InMemoryStore::new());
    verify_projection_sink_and_max_state_bytes(mem.clone()).await;
    verify_startup_max_bytes_refusal(mem.clone()).await;
    verify_sink_resume_and_error_isolation(mem).await;

    // FjallStore end-to-end: run phase 1, flush + close, reopen from disk, then verify
    // startup max_state_bytes refusal AND durable ProjectionSink checkpoint resume + isolation!
    let dir = tempdir().expect("fjall sink tempdir");
    let fjall_one = FjallStore::builder(dir.path()).open().expect("open fjall");
    verify_projection_sink_and_max_state_bytes(Store::new(fjall_one.clone())).await;
    fjall_one.flush().await.expect("flush fjall");
    fjall_one.close().await.expect("close fjall");

    let fjall_two = FjallStore::builder(dir.path())
        .open()
        .expect("reopen fjall");
    verify_startup_max_bytes_refusal(Store::new(fjall_two.clone())).await;
    verify_sink_resume_and_error_isolation(Store::new(fjall_two.clone())).await;
    fjall_two.close().await.expect("close reopened fjall");
}

// =============================================================================
// 8. R3 Council Regression Proofs (F1, F3, F4, Judge A #1, #2, #5, #6)
// =============================================================================

struct SwallowingReadFaultProjector;

impl TableProjector for SwallowingReadFaultProjector {
    type Event = CommerceEvent;
    type Tables = LeaseTable;
    type Error = Infallible;

    async fn plan_batch(
        &self,
        tables: &ProjectionTables<'_, Self::Tables>,
        _batch: &[ProjectedEvent<Self::Event>],
    ) -> Result<TableChangeset<Self::Tables>, Self::Error> {
        // Deliberately swallow the store read error with `.ok()` to prove
        // `TableProjectionWorker` still conserves `FailureOrigin::Store` (Law 2).
        let _swallowed = tables
            .get::<LeaseTable, SingleTable>(&tkey(b"probe"))
            .await
            .ok();
        let mut cs = TableChangeset::new();
        cs.on::<LeaseTable, SingleTable>()
            .put(tkey(b"probe"), Bytes::from_static(b"bad"), None);
        Ok(cs)
    }
}

#[bombay::test(worker_threads = 2)]
async fn renamed_table_projection_over_populated_table_fails_closed() {
    let mem = Store::new(InMemoryStore::new());
    let seen = Arc::new(AtomicUsize::new(0));

    let mut app_v1 = within(App::begin().store(mem.clone()).open())
        .await
        .expect("application starts");
    let handles = within(app_v1.entity(OrderLedger))
        .await
        .expect("application starts");
    let sink_v1 = within(app_v1.table_projection(TableProjectionHosting::new(
        pname("totals"),
        TableProjectionOwner::SharedSingleCheckpoint,
        SingleCustomerProjector::new(&seen, "shared"),
    )))
    .await
    .expect("application starts");
    let app_v1 = within(app_v1.ready()).await.expect("application starts");
    append_event(
        handles.get("ord-1"),
        CommerceEvent::OrderPlaced {
            customer: "alice".to_owned(),
            cents: 300,
        },
    )
    .await;
    sink_v1
        .follower()
        .catch_up(CATCH_UP_LIMIT)
        .await
        .expect("v1 catch_up");
    retire_ok(app_v1).await;

    // Renaming the checkpoint without `RebuildOnMismatch` over a populated table
    // must fail closed at `App::start()` instead of replaying `$all` (`300 -> 600`).
    let mut app = within(App::begin().store(mem).open())
        .await
        .expect("the application opens");
    let renamed_res = within(app.table_projection(TableProjectionHosting::new(
        pname("totals-v2"),
        TableProjectionOwner::SharedSingleCheckpoint,
        SingleCustomerProjector::new(&seen, "shared"),
    )))
    .await;
    let StartupError::Projection { error, .. } = startup_err(renamed_res) else {
        panic!("expected StartupError::Projection for uncheckpointed populated table");
    };
    assert!(
        error
            .to_string()
            .contains("already contains persisted rows without a matching checkpoint"),
        "got {error}"
    );
}

#[bombay::test(worker_threads = 2)]
async fn state_table_panics_and_swallowed_projector_read_faults_conserve_law_two() {
    // 1. Adapter panic on `get_entry` escalates `StoreFaultMonitor`, returns
    //    `StateTableReadError::Store` (never `Stopped`), and marks `internal_failures`.
    let mode_get = Arc::new(AtomicU8::new(TABLE_FAULT_PANIC_GET));
    let mut app_get = within(
        App::begin()
            .store(fail_closed_cfg(Store::new(FaultyTableStore::new(
                Arc::clone(&mode_get),
            ))))
            .open(),
    )
    .await
    .expect("application starts");
    let tbl_get = within(app_get.state_table(StateTableHosting::<LeaseTable>::new()))
        .await
        .expect("application starts");
    let app_get = within(app_get.ready()).await.expect("application starts");
    let get_err = within(tbl_get.get(&tkey(b"k")))
        .await
        .expect_err("panicked get_entry must fail");
    assert!(
        matches!(get_err, StateTableReadError::Store(_)),
        "expected Store, got {get_err:?}"
    );
    await_ready!(app_get.shutdown_signal().is_triggered());
    let get_report = retired(app_get).await;
    assert_eq!(
        get_report.internal_failures(),
        ActorFailureAssessment::FailuresFound
    );

    // 2. Adapter panic on `commit_table_batch` returns `StateTableError::Uncertain`.
    let mode_commit = Arc::new(AtomicU8::new(TABLE_FAULT_PANIC_COMMIT));
    let mut app_commit = within(
        App::begin()
            .store(fail_closed_cfg(Store::new(FaultyTableStore::new(
                Arc::clone(&mode_commit),
            ))))
            .open(),
    )
    .await
    .expect("application starts");
    let tbl_commit = within(app_commit.state_table(StateTableHosting::<LeaseTable>::new()))
        .await
        .expect("application starts");
    let app_commit = within(app_commit.ready())
        .await
        .expect("application starts");
    let mut batch = TableBatch::builder();
    batch.put(tkey(b"k"), Bytes::from_static(b"v"), None);
    let commit_err = within(tbl_commit.commit(batch.build().expect("batch")))
        .await
        .expect_err("panicked commit must fail");
    assert!(
        matches!(commit_err, StateTableError::Uncertain(_)),
        "expected Uncertain, got {commit_err:?}"
    );
    let commit_report = retired(app_commit).await;
    assert_eq!(
        commit_report.internal_failures(),
        ActorFailureAssessment::FailuresFound
    );

    // 3. Under default `ReturnErrorOnly`, a store read fault swallowed inside
    //    `TableProjector::plan_batch` still short-circuits as `FailureOrigin::Store`.
    let mode_proj = Arc::new(AtomicU8::new(TABLE_FAULT_NONE));
    let mut app_proj = within(
        App::begin()
            .store(Store::new(FaultyTableStore::new(Arc::clone(&mode_proj))))
            .open(),
    )
    .await
    .expect("application starts");
    let handles = within(app_proj.entity(OrderLedger))
        .await
        .expect("application starts");
    let sink = within(app_proj.table_projection(TableProjectionHosting::new(
        pname("swallow-probe"),
        TableProjectionOwner::SharedSingleCheckpoint,
        SwallowingReadFaultProjector,
    )))
    .await
    .expect("application starts");
    let app_proj = within(app_proj.ready()).await.expect("application starts");
    mode_proj.store(TABLE_FAULT_GET_STORE, Ordering::Release);
    append_event(
        handles.get("ord-fault"),
        CommerceEvent::OrderPlaced {
            customer: "bob".to_owned(),
            cents: 10,
        },
    )
    .await;
    await_ready!(sink.follower().status() == ProjectionStatus::Failed);
    let proj_report = retired(app_proj).await;
    assert_eq!(
        proj_report.internal_failures(),
        ActorFailureAssessment::FailuresFound
    );
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn verify_in_flight_cap_and_mid_read_shutdown() {
    let mode = Arc::new(AtomicU8::new(TABLE_FAULT_PAUSE_COMMIT));
    let entered = Arc::new(AtomicUsize::new(0));
    let (release_tx, release_rx) = watch::channel(false);
    let store = Store::new(FaultyTableStore::with_gate(
        Arc::clone(&mode),
        Arc::clone(&entered),
        release_rx,
    ));
    let cap_two = MailboxCapacity::new(2).expect("cap 2");
    let mut app = within(App::begin().store(store).open())
        .await
        .expect("application starts");
    let handles = within(app.entity(OrderLedger))
        .await
        .expect("application starts");
    let tbl =
        within(app.state_table(StateTableHosting::<LeaseTable>::new().max_in_flight(cap_two)))
            .await
            .expect("application starts");
    within(app.table_projection(TableProjectionHosting::new(
        pname("lifo-totals"),
        TableProjectionOwner::SharedSingleCheckpoint,
        SingleCustomerProjector::new(&Arc::new(AtomicUsize::new(0)), "lifo"),
    )))
    .await
    .expect("application starts");
    let app = within(app.ready()).await.expect("application starts");
    let mk_commit = |k: &'static [u8]| {
        let tbl_cl = tbl.clone();
        tokio::spawn(async move {
            let mut b = TableBatch::builder();
            b.put(tkey(k), Bytes::from_static(b"1"), None);
            tbl_cl.commit(b.build().expect("batch")).await
        })
    };
    let c1 = mk_commit(b"c1");
    let c2 = mk_commit(b"c2");
    let c3 = mk_commit(b"c3");
    await_ready!(entered.load(Ordering::Acquire) == 2);
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(
        entered.load(Ordering::Acquire),
        2,
        "max_in_flight(2) caps concurrent store commits at 2"
    );
    release_tx.send_replace(true);
    within(c1).await.expect("join c1").expect("commit c1");
    within(c2).await.expect("join c2").expect("commit c2");
    within(c3).await.expect("join c3").expect("commit c3");

    // Pause `TableProjector::plan_batch` mid-read (`tables.get`) during shutdown
    // to prove LIFO `internal_pre_family` keeps `StateTableCustodian` alive.
    entered.store(0, Ordering::Release);
    release_tx.send_replace(false);
    mode.store(TABLE_FAULT_PAUSE_GET, Ordering::Release);
    append_event(
        handles.get("ord-lifo"),
        CommerceEvent::OrderPlaced {
            customer: "lifo".to_owned(),
            cents: 99,
        },
    )
    .await;
    await_ready!(entered.load(Ordering::Acquire) == 1);
    let release_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        release_tx.send_replace(true);
    });
    retire_ok(app).await;
    within(release_task).await.expect("release task");
}

#[bombay::test(worker_threads = 2)]
async fn shutdown_checkpoint_conflict_retry_and_in_flight_cap_hold() {
    verify_in_flight_cap_and_mid_read_shutdown().await;

    // Runtime checkpoint-conflict reload + shutdown checkpoint conflict after skipped event
    // (must NOT re-poll completed `stop` future) + table-conflict retry cap (9 total attempts).
    let mode = Arc::new(AtomicU8::new(TABLE_FAULT_NONE));
    let attempts = Arc::new(AtomicUsize::new(0));
    let (_tx, rx) = watch::channel(true);
    let store = Store::new(FaultyTableStore::with_gate(
        Arc::clone(&mode),
        Arc::clone(&attempts),
        rx,
    ));
    let delivered = Arc::new(Mutex::new(Vec::new()));
    let mut app = within(App::begin().store(store.clone()).open())
        .await
        .expect("application starts");
    let handles = within(app.entity(OrderLedger))
        .await
        .expect("application starts");
    let table_sink = within(app.table_projection(TableProjectionHosting::new(
        pname("conflict-totals"),
        TableProjectionOwner::SharedSingleCheckpoint,
        SingleCustomerProjector::new(&Arc::new(AtomicUsize::new(0)), "cf"),
    )))
    .await
    .expect("application starts");
    within(app.projection_sink(ProjectionSinkHosting::new(
        pname("conflict-sink"),
        ProjectionOwner::SingleProcess,
        ExternalAuditSink::new(&delivered),
    )))
    .await
    .expect("application starts");
    let app = within(app.ready()).await.expect("application starts");

    // Runtime CheckpointRejection::Conflict reloads cursor and applies cleanly.
    mode.store(TABLE_FAULT_ATOMIC_CKPT_CONFLICT_ONCE, Ordering::Release);
    append_event(
        handles.get("ord-ckpt-reload"),
        CommerceEvent::OrderPlaced {
            customer: "reload".to_owned(),
            cents: 50,
        },
    )
    .await;
    table_sink
        .follower()
        .catch_up(CATCH_UP_LIMIT)
        .await
        .expect("reloaded after checkpoint conflict");

    // Append a skipped event (`CatalogTagged`) and arm `TABLE_FAULT_CHECKPOINT_CONFLICT`
    // so both `TableProjectionWorker` and `ProjectionSinkWorker` hit `Conflict` during
    // `FollowEnd::StopRequested` final checkpoint commit without panicking!
    append_event(
        handles.get("ord-skipped-stop"),
        CommerceEvent::CatalogTagged {
            tag: "skip".to_owned(),
        },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    mode.store(TABLE_FAULT_CHECKPOINT_CONFLICT, Ordering::Release);
    retire_ok(app).await;

    // Unchanged `TableRejection::Conflict` stops after 8 retries (9 total attempts) as ReadSideError.
    mode.store(TABLE_FAULT_NONE, Ordering::Release);
    let mut app_exhaust = within(App::begin().store(store).open())
        .await
        .expect("application starts");
    let handles = within(app_exhaust.entity(OrderLedger))
        .await
        .expect("application starts");
    let exhaust_sink = within(app_exhaust.table_projection(TableProjectionHosting::new(
        pname("conflict-totals"),
        TableProjectionOwner::SharedSingleCheckpoint,
        SingleCustomerProjector::new(&Arc::new(AtomicUsize::new(0)), "cf"),
    )))
    .await
    .expect("application starts");
    let app_exhaust = within(app_exhaust.ready())
        .await
        .expect("application starts");
    attempts.store(0, Ordering::Release);
    mode.store(TABLE_FAULT_ATOMIC_TABLE_CONFLICT, Ordering::Release);
    append_event(
        handles.get("ord-exhaust"),
        CommerceEvent::OrderPlaced {
            customer: "exhaust".to_owned(),
            cents: 10,
        },
    )
    .await;
    let exhaust_err = exhaust_sink
        .follower()
        .catch_up(CATCH_UP_LIMIT)
        .await
        .expect_err("unchanged table conflict must fail after 8 retries");
    assert!(matches!(exhaust_err, SinkCatchUpError::Failed(_)));
    assert_eq!(attempts.load(Ordering::Acquire), 9);
    retire_ok(app_exhaust).await;
}
