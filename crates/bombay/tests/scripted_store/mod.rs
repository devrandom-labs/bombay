//! A store decorator that records table writes and loses, refuses, delays or
//! outraces the writes a test names.

#![allow(
    dead_code,
    reason = "integration tests compile their shared support independently"
)]

use core::future::Future;
use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use bombay::durable::DurableStoreBackend;
use futures_util::stream::{Inspect, MapErr};
use futures_util::{StreamExt, TryStreamExt};
use mnesis::{Id, Version};
use mnesis_store::checkpoint::{
    CheckpointError, CheckpointHydrated, CheckpointStore, CheckpointWrite,
};
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandWrite,
    GuardedCommit, GuardedWrite, InboxError, PolicyChange, PolicyInbox, PolicyRead, PolicyRevision,
    PolicyValue,
};
use mnesis_store::state::{Hydrated, SnapshotStore};
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, CommittedBatch, ExpectedEntry, ExpiredCursor,
    ExpiredPage, ExpiryTick, ScanLimit, ScopedTableBatch, StateTableStore, TableBatch,
    TableBatchesError, TableEntry, TableError, TableKey, TableMutation, TablePage, TableRange,
};
use mnesis_store::{
    AllWatermarkStore, AppendError, ErrorProvenance, PendingBatch, PersistedEnvelope,
    RawEventStore, Store, StoreError, StreamKey, WakeSource,
};
use parking_lot::Mutex;
use tokio::sync::watch;

/// Why a table or checkpoint call of a [`ScriptedStore`] failed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ScriptedStoreError<Cause> {
    #[error("the script refused the call before it ran")]
    Refused,
    #[error("the script lost the answer")]
    AnswerLost,
    #[error("the inner store returned an unrecognized variant: {0}")]
    Unrecognized(String),
    #[error("the inner store failed")]
    Inner(#[source] Cause),
}

impl<Cause: StoreError> StoreError for ScriptedStoreError<Cause> {
    fn provenance(&self) -> ErrorProvenance {
        match self {
            Self::Refused => ErrorProvenance::NotApplied,
            Self::AnswerLost | Self::Unrecognized(_) => ErrorProvenance::Store,
            Self::Inner(cause) => cause.provenance(),
        }
    }
}

/// What happens to one table write that a test scripts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WriteFault {
    /// Nothing is written, and the error proves it.
    Refuse,
    /// Everything is written, and the answer is lost.
    LoseAnswer,
    /// Nothing is written, and the answer is lost.
    LoseWrite,
    /// Another writer rewrites every row the batch depends on first.
    LoseRace,
}

/// A lasting property a broken store has.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Defect {
    None,
    /// Every `Revision` precondition counts as satisfied.
    IgnoreRowRevision,
    /// A job delivery is never found among the recorded commands.
    SkipJobDeliveryDedup,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Gate {
    Open,
    Held,
}

/// The table changes one call committed atomically.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CommittedCall {
    pub(crate) origin: CallOrigin,
    pub(crate) tables: Vec<CommittedTable>,
}

/// Which kind of call committed table changes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CallOrigin {
    /// One or several tables, written on their own.
    Tables,
    /// A log follower's checkpoint and the tables derived from it.
    Checkpoint,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CommittedTable {
    pub(crate) table: StreamKey,
    pub(crate) batch: TableBatch,
}

impl CommittedCall {
    fn of(origin: CallOrigin, tables: &[ScopedTableBatch<'_>]) -> Self {
        Self {
            origin,
            tables: tables
                .iter()
                .map(|scoped| CommittedTable {
                    table: scoped.table.clone(),
                    batch: scoped.batch.clone(),
                })
                .collect(),
        }
    }
}

struct Script {
    defect: Defect,
    writes: Mutex<VecDeque<WriteFault>>,
    intake: Mutex<VecDeque<WriteFault>>,
    commands: Mutex<VecDeque<WriteFault>>,
    committed: Mutex<Vec<CommittedCall>>,
    tables: Mutex<Vec<StreamKey>>,
    table_reads: AtomicUsize,
    table_writes: AtomicUsize,
    log_events: Arc<AtomicUsize>,
    invented_ids: AtomicU64,
    writes_gate: watch::Sender<Gate>,
    intake_gate: watch::Sender<Gate>,
    head_gate: watch::Sender<Gate>,
}

/// The test's side of a [`ScriptedStore`]. Clones share the script.
#[derive(Clone)]
pub(crate) struct StoreScript {
    script: Arc<Script>,
}

impl StoreScript {
    fn new(defect: Defect) -> Self {
        Self {
            script: Arc::new(Script {
                defect,
                writes: Mutex::new(VecDeque::new()),
                intake: Mutex::new(VecDeque::new()),
                commands: Mutex::new(VecDeque::new()),
                committed: Mutex::new(Vec::new()),
                tables: Mutex::new(Vec::new()),
                table_reads: AtomicUsize::new(0),
                table_writes: AtomicUsize::new(0),
                log_events: Arc::new(AtomicUsize::new(0)),
                invented_ids: AtomicU64::new(1),
                writes_gate: watch::Sender::new(Gate::Open),
                intake_gate: watch::Sender::new(Gate::Open),
                head_gate: watch::Sender::new(Gate::Open),
            }),
        }
    }

    /// Give the next table writes these faults, one each, in order.
    pub(crate) fn fault_writes(&self, faults: impl IntoIterator<Item = WriteFault>) {
        self.script.writes.lock().extend(faults);
    }

    /// Give the next checkpoint commits these faults, one each, in order.
    pub(crate) fn fault_intake(&self, faults: impl IntoIterator<Item = WriteFault>) {
        self.script.intake.lock().extend(faults);
    }

    /// Give the next entity commits these faults, one each, in order.
    pub(crate) fn fault_commands(&self, faults: impl IntoIterator<Item = WriteFault>) {
        self.script.commands.lock().extend(faults);
    }

    /// How many scripted faults no write has met yet.
    pub(crate) fn faults_left(&self) -> usize {
        [
            &self.script.writes,
            &self.script.intake,
            &self.script.commands,
        ]
        .into_iter()
        .map(|faults| faults.lock().len())
        .sum()
    }

    /// Keep every table write waiting until [`Self::release_writes`].
    pub(crate) fn hold_writes(&self) {
        self.script.writes_gate.send_replace(Gate::Held);
    }

    pub(crate) fn release_writes(&self) {
        self.script.writes_gate.send_replace(Gate::Open);
    }

    /// Keep every checkpoint commit waiting until [`Self::release_intake`].
    pub(crate) fn hold_intake(&self) {
        self.script.intake_gate.send_replace(Gate::Held);
    }

    pub(crate) fn release_intake(&self) {
        self.script.intake_gate.send_replace(Gate::Open);
    }

    /// Keep every read of the log's head waiting until [`Self::release_head`].
    pub(crate) fn hold_head(&self) {
        self.script.head_gate.send_replace(Gate::Held);
    }

    pub(crate) fn release_head(&self) {
        self.script.head_gate.send_replace(Gate::Open);
    }

    /// Every table write committed so far, oldest first.
    pub(crate) fn committed(&self) -> Vec<CommittedCall> {
        self.script.committed.lock().clone()
    }

    /// The table whose identity contains `name`, once anything has touched it.
    pub(crate) fn table(&self, name: &str) -> Option<StreamKey> {
        self.script
            .tables
            .lock()
            .iter()
            .find(|table| {
                table
                    .as_bytes()
                    .windows(name.len())
                    .any(|window| window == name.as_bytes())
            })
            .cloned()
    }

    /// How many single-row reads any table has answered.
    pub(crate) fn table_reads(&self) -> usize {
        self.script.table_reads.load(Ordering::Acquire)
    }

    /// How many atomic table writes were offered, whether or not they committed.
    pub(crate) fn table_writes(&self) -> usize {
        self.script.table_writes.load(Ordering::Acquire)
    }

    /// How many events reads of the whole log have delivered.
    pub(crate) fn log_events_read(&self) -> usize {
        self.script.log_events.load(Ordering::Acquire)
    }

    fn touched(&self, table: &[u8]) {
        let mut tables = self.script.tables.lock();
        if tables.iter().all(|known| known.as_bytes() != table) {
            tables.push(StreamKey::from_slice(table));
        }
    }

    fn record(&self, call: CommittedCall) {
        self.script.committed.lock().push(call);
    }
}

async fn opened(gate: &watch::Sender<Gate>) {
    let mut watched = gate.subscribe();
    // The script owns the sender, so the channel cannot close during this wait.
    drop(watched.wait_for(|gate| *gate == Gate::Open).await);
}

/// A backend whose table writes follow a [`StoreScript`].
pub(crate) struct ScriptedStore<Backend> {
    inner: Store<Backend>,
    script: StoreScript,
}

impl<Backend: DurableStoreBackend> ScriptedStore<Backend> {
    /// Decorate `inner`, which several decorators may share like several processes do.
    pub(crate) fn over(inner: Store<Backend>) -> (Store<Self>, StoreScript) {
        Self::with_defect(inner, Defect::None)
    }

    pub(crate) fn with_defect(inner: Store<Backend>, defect: Defect) -> (Store<Self>, StoreScript) {
        let script = StoreScript::new(defect);
        let store = Self {
            inner,
            script: script.clone(),
        };
        (Store::new(store), script)
    }

    /// Rewrite every row `batch` depends on, so that its preconditions no longer hold.
    async fn outrace(&self, table: &StreamKey, batch: &TableBatch) {
        for condition in batch.conditions() {
            let stored = self
                .inner
                .raw()
                .get_entry(table, &condition.key)
                .await
                .expect("the inner store reads the row");
            if let Some(entry) = stored {
                let mut rewrite = TableBatch::builder();
                rewrite.put(entry.key, entry.value, entry.expires_at);
                let rewrite = rewrite.build().expect("one row forms a batch");
                self.inner
                    .raw()
                    .commit_table_batch(table, &rewrite)
                    .await
                    .expect("the inner store rewrites the row");
            }
        }
    }

    fn weakened(&self, batch: &TableBatch) -> TableBatch {
        if self.script.script.defect != Defect::IgnoreRowRevision {
            return batch.clone();
        }
        let mut weakened = TableBatch::builder();
        for condition in batch.conditions() {
            if !matches!(condition.expected, ExpectedEntry::Revision(_)) {
                weakened.expect(condition.key.clone(), condition.expected);
            }
        }
        for mutation in batch.mutations() {
            match mutation.clone() {
                TableMutation::Put { key, value, expiry } => match expiry {
                    Some(expiry) => weakened.put_expiring(key, value, expiry),
                    None => weakened.put(key, value, None),
                },
                TableMutation::Delete { key } => weakened.delete(key),
                TableMutation::DeleteRange { range } => weakened.delete_range(range),
            };
        }
        weakened.build().expect("a weaker batch still builds")
    }

    /// The key under which this store looks a command up and records it.
    fn command_key(&self, key: CommandKey) -> CommandKey {
        // Bit 0 of the last byte marks a job delivery.
        let is_job = key.id[31] & 1 == 1;
        if self.script.script.defect != Defect::SkipJobDeliveryDedup || !is_job {
            return key;
        }
        let invented = self
            .script
            .script
            .invented_ids
            .fetch_add(1, Ordering::Relaxed);
        let mut id = key.id;
        id[16..24].copy_from_slice(&invented.to_be_bytes());
        CommandKey { id, ..key }
    }
}

type TableCause<Backend> = <Backend as StateTableStore>::Error;

fn table_error<Cause: StoreError>(
    error: TableError<Cause>,
) -> TableError<ScriptedStoreError<Cause>> {
    match error {
        TableError::Rejected(rejection) => TableError::Rejected(rejection),
        TableError::NotApplied(cause) => TableError::NotApplied(ScriptedStoreError::Inner(cause)),
        TableError::Store(cause) => TableError::Store(ScriptedStoreError::Inner(cause)),
        unknown => TableError::Store(ScriptedStoreError::Unrecognized(unknown.to_string())),
    }
}

fn batches_error<Cause: StoreError>(
    error: TableBatchesError<Cause>,
) -> TableBatchesError<ScriptedStoreError<Cause>> {
    match error {
        TableBatchesError::DuplicateTable { table } => TableBatchesError::DuplicateTable { table },
        TableBatchesError::TableRejected { table, rejection } => {
            TableBatchesError::TableRejected { table, rejection }
        }
        TableBatchesError::NotApplied(cause) => {
            TableBatchesError::NotApplied(ScriptedStoreError::Inner(cause))
        }
        TableBatchesError::Store(cause) => {
            TableBatchesError::Store(ScriptedStoreError::Inner(cause))
        }
        unknown => TableBatchesError::Store(ScriptedStoreError::Unrecognized(unknown.to_string())),
    }
}

fn checkpoint_error<Cause: StoreError>(
    error: CheckpointError<Cause>,
) -> CheckpointError<ScriptedStoreError<Cause>> {
    match error {
        CheckpointError::Rejected(rejection) => CheckpointError::Rejected(rejection),
        CheckpointError::NotApplied(cause) => {
            CheckpointError::NotApplied(ScriptedStoreError::Inner(cause))
        }
        CheckpointError::Store(cause) => CheckpointError::Store(ScriptedStoreError::Inner(cause)),
        unknown => CheckpointError::Store(ScriptedStoreError::Unrecognized(unknown.to_string())),
    }
}

impl<Backend: DurableStoreBackend> StateTableStore for ScriptedStore<Backend> {
    type Error = ScriptedStoreError<TableCause<Backend>>;

    async fn get_entry(
        &self,
        table: &impl Id,
        key: &TableKey,
    ) -> Result<Option<TableEntry>, TableError<Self::Error>> {
        self.script.touched(table.as_ref());
        self.script
            .script
            .table_reads
            .fetch_add(1, Ordering::AcqRel);
        self.inner
            .raw()
            .get_entry(table, key)
            .await
            .map_err(table_error)
    }

    async fn scan_entries(
        &self,
        table: &impl Id,
        range: &TableRange,
        limit: ScanLimit,
    ) -> Result<TablePage, TableError<Self::Error>> {
        self.script.touched(table.as_ref());
        self.inner
            .raw()
            .scan_entries(table, range, limit)
            .await
            .map_err(table_error)
    }

    async fn scan_expired_entries(
        &self,
        table: &impl Id,
        as_of: ExpiryTick,
        after: Option<&ExpiredCursor>,
        limit: ScanLimit,
    ) -> Result<ExpiredPage, TableError<Self::Error>> {
        self.script.touched(table.as_ref());
        self.inner
            .raw()
            .scan_expired_entries(table, as_of, after, limit)
            .await
            .map_err(table_error)
    }

    async fn commit_table_batch(
        &self,
        table: &impl Id,
        batch: &TableBatch,
    ) -> Result<CommittedBatch, TableError<Self::Error>> {
        let table = StreamKey::from_slice(table.as_ref());
        let scoped = [ScopedTableBatch {
            table: &table,
            batch,
        }];
        match self.commit_table_batches(&scoped).await {
            Ok(committed) => Ok(committed
                .into_iter()
                .next()
                .expect("one batch has one answer")),
            Err(TableBatchesError::TableRejected { rejection, .. }) => {
                Err(TableError::Rejected(rejection))
            }
            Err(TableBatchesError::NotApplied(cause)) => Err(TableError::NotApplied(cause)),
            Err(TableBatchesError::Store(cause)) => Err(TableError::Store(cause)),
            Err(other) => Err(TableError::Store(ScriptedStoreError::Unrecognized(
                other.to_string(),
            ))),
        }
    }

    async fn commit_table_batches(
        &self,
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<Vec<CommittedBatch>, TableBatchesError<Self::Error>> {
        for scoped in tables {
            self.script.touched(scoped.table.as_bytes());
        }
        self.script
            .script
            .table_writes
            .fetch_add(1, Ordering::AcqRel);
        opened(&self.script.script.writes_gate).await;
        let fault = self.script.script.writes.lock().pop_front();
        match fault {
            Some(WriteFault::Refuse) => {
                return Err(TableBatchesError::NotApplied(ScriptedStoreError::Refused));
            }
            Some(WriteFault::LoseWrite) => {
                return Err(TableBatchesError::Store(ScriptedStoreError::AnswerLost));
            }
            Some(WriteFault::LoseRace) => {
                for scoped in tables {
                    self.outrace(scoped.table, scoped.batch).await;
                }
            }
            Some(WriteFault::LoseAnswer) | None => {}
        }
        let weakened: Vec<TableBatch> = tables
            .iter()
            .map(|scoped| self.weakened(scoped.batch))
            .collect();
        let offered: Vec<ScopedTableBatch<'_>> = tables
            .iter()
            .zip(&weakened)
            .map(|(scoped, batch)| ScopedTableBatch {
                table: scoped.table,
                batch,
            })
            .collect();
        let committed = self
            .inner
            .raw()
            .commit_table_batches(&offered)
            .await
            .map_err(batches_error)?;
        self.script
            .record(CommittedCall::of(CallOrigin::Tables, tables));
        if fault == Some(WriteFault::LoseAnswer) {
            return Err(TableBatchesError::Store(ScriptedStoreError::AnswerLost));
        }
        Ok(committed)
    }

    fn point_lock_keys(&self) -> Option<NonZeroUsize> {
        self.inner.raw().point_lock_keys()
    }
}

impl<Backend: DurableStoreBackend> CheckpointStore<Vec<u8>, Backend::AllPosition>
    for ScriptedStore<Backend>
{
    type Error = ScriptedStoreError<TableCause<Backend>>;

    async fn hydrate_checkpoint(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
    ) -> Result<
        CheckpointHydrated<Vec<u8>, Backend::AllPosition>,
        <Self as CheckpointStore<Vec<u8>, Backend::AllPosition>>::Error,
    > {
        self.inner
            .raw()
            .hydrate_checkpoint(id, schema_version)
            .await
            .map_err(ScriptedStoreError::Inner)
    }

    async fn commit_checkpoint(
        &self,
        id: &impl Id,
        write: CheckpointWrite<'_, Vec<u8>, Backend::AllPosition>,
    ) -> Result<
        NonZeroU64,
        CheckpointError<<Self as CheckpointStore<Vec<u8>, Backend::AllPosition>>::Error>,
    > {
        opened(&self.script.script.intake_gate).await;
        self.inner
            .raw()
            .commit_checkpoint(id, write)
            .await
            .map_err(checkpoint_error)
    }
}

impl<Backend: DurableStoreBackend> AtomicProjectionStore<Backend::AllPosition>
    for ScriptedStore<Backend>
{
    async fn commit_checkpoint_with_tables(
        &self,
        checkpoint_id: &impl Id,
        checkpoint: CheckpointWrite<'_, Vec<u8>, Backend::AllPosition>,
        tables_to_clear: &[&StreamKey],
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<NonZeroU64, AtomicCheckpointError<<Self as StateTableStore>::Error>> {
        opened(&self.script.script.intake_gate).await;
        let fault = self.script.script.intake.lock().pop_front();
        match fault {
            Some(WriteFault::Refuse) => {
                return Err(TableBatchesError::NotApplied(ScriptedStoreError::Refused).into());
            }
            Some(WriteFault::LoseWrite) => {
                return Err(TableBatchesError::Store(ScriptedStoreError::AnswerLost).into());
            }
            Some(WriteFault::LoseRace) => {
                for scoped in tables {
                    self.outrace(scoped.table, scoped.batch).await;
                }
            }
            Some(WriteFault::LoseAnswer) | None => {}
        }
        let committed = self
            .inner
            .raw()
            .commit_checkpoint_with_tables(checkpoint_id, checkpoint, tables_to_clear, tables)
            .await
            .map_err(|error| match error {
                AtomicCheckpointError::CheckpointRejected(rejection) => {
                    AtomicCheckpointError::CheckpointRejected(rejection)
                }
                AtomicCheckpointError::Tables(error) => {
                    AtomicCheckpointError::Tables(batches_error(error))
                }
                unknown => AtomicCheckpointError::Tables(TableBatchesError::Store(
                    ScriptedStoreError::Unrecognized(unknown.to_string()),
                )),
            })?;
        self.script
            .record(CommittedCall::of(CallOrigin::Checkpoint, tables));
        if fault == Some(WriteFault::LoseAnswer) {
            return Err(TableBatchesError::Store(ScriptedStoreError::AnswerLost).into());
        }
        Ok(committed)
    }
}

type EventCause<Backend> = <Backend as RawEventStore>::Error;
type Scripted<Cause> = fn(Cause) -> ScriptedStoreError<Cause>;
/// Sees every item a read of the whole log delivers.
type LogProbe<Item> = Box<dyn FnMut(&Item) + Send + Sync>;
type LoggedEvent<Backend> = Result<
    (
        <Backend as RawEventStore>::AllPosition,
        StreamKey,
        PersistedEnvelope,
    ),
    EventCause<Backend>,
>;

fn append_error<Cause: StoreError>(
    error: AppendError<Cause>,
) -> AppendError<ScriptedStoreError<Cause>> {
    match error {
        AppendError::Conflict {
            stream_id,
            expected,
            actual,
        } => AppendError::Conflict {
            stream_id,
            expected,
            actual,
        },
        AppendError::NotApplied(cause) => AppendError::NotApplied(ScriptedStoreError::Inner(cause)),
        AppendError::Store(cause) => AppendError::Store(ScriptedStoreError::Inner(cause)),
        unknown => AppendError::Store(ScriptedStoreError::Unrecognized(unknown.to_string())),
    }
}

fn inbox_error<Cause: StoreError>(
    error: InboxError<Cause>,
) -> InboxError<ScriptedStoreError<Cause>> {
    match error {
        InboxError::NotApplied(cause) => InboxError::NotApplied(ScriptedStoreError::Inner(cause)),
        InboxError::Store(cause) => InboxError::Store(ScriptedStoreError::Inner(cause)),
        unknown => InboxError::Store(ScriptedStoreError::Unrecognized(unknown.to_string())),
    }
}

impl<Backend: DurableStoreBackend> RawEventStore for ScriptedStore<Backend> {
    type Error = ScriptedStoreError<EventCause<Backend>>;
    type Stream = MapErr<Backend::Stream, Scripted<EventCause<Backend>>>;
    type AllPosition = Backend::AllPosition;
    type AllStream = MapErr<
        Inspect<Backend::AllStream, LogProbe<LoggedEvent<Backend>>>,
        Scripted<EventCause<Backend>>,
    >;

    async fn append(
        &self,
        id: &StreamKey,
        expected_version: Option<Version>,
        batch: PendingBatch<'_>,
    ) -> Result<Self::AllPosition, AppendError<<Self as RawEventStore>::Error>> {
        self.inner
            .raw()
            .append(id, expected_version, batch)
            .await
            .map_err(append_error)
    }

    async fn read_stream(
        &self,
        id: &StreamKey,
        from: Version,
    ) -> Result<Self::Stream, <Self as RawEventStore>::Error> {
        let mapped: Scripted<EventCause<Backend>> = ScriptedStoreError::Inner;
        self.inner
            .raw()
            .read_stream(id, from)
            .await
            .map(|events| events.map_err(mapped))
            .map_err(ScriptedStoreError::Inner)
    }

    async fn read_all(
        &self,
        from: Option<Self::AllPosition>,
    ) -> Result<Self::AllStream, <Self as RawEventStore>::Error> {
        let mapped: Scripted<EventCause<Backend>> = ScriptedStoreError::Inner;
        let delivered = Arc::clone(&self.script.script.log_events);
        let probe: LogProbe<LoggedEvent<Backend>> = Box::new(move |_event| {
            delivered.fetch_add(1, Ordering::AcqRel);
        });
        self.inner
            .raw()
            .read_all(from)
            .await
            .map(|events| events.inspect(probe).map_err(mapped))
            .map_err(ScriptedStoreError::Inner)
    }
}

impl<Backend: DurableStoreBackend> CommandInbox for ScriptedStore<Backend> {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, InboxError<<Self as RawEventStore>::Error>> {
        self.inner
            .raw()
            .transfer_authority(stream, expected)
            .await
            .map_err(inbox_error)
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<Self::AllPosition>, InboxError<<Self as RawEventStore>::Error>> {
        self.inner
            .raw()
            .lookup_command(stream, self.command_key(key))
            .await
            .map_err(inbox_error)
    }

    async fn commit_command(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandCommit<Self::AllPosition>, AppendError<<Self as RawEventStore>::Error>> {
        self.inner
            .raw()
            .commit_command(stream, write)
            .await
            .map_err(append_error)
    }
}

impl<Backend: DurableStoreBackend> PolicyInbox for ScriptedStore<Backend> {
    async fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<Self::AllPosition>, InboxError<<Self as RawEventStore>::Error>> {
        self.inner
            .raw()
            .read_policy(stream, key.map(|key| self.command_key(key)))
            .await
            .map_err(inbox_error)
    }

    async fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> Result<PolicyChange, InboxError<<Self as RawEventStore>::Error>> {
        self.inner
            .raw()
            .compare_policy(stream, expected, value)
            .await
            .map_err(inbox_error)
    }

    async fn commit_guarded(
        &self,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> Result<GuardedCommit<Self::AllPosition>, AppendError<<Self as RawEventStore>::Error>> {
        let fault = self.script.script.commands.lock().pop_front();
        match fault {
            Some(WriteFault::Refuse) => {
                return Err(AppendError::NotApplied(ScriptedStoreError::Refused));
            }
            Some(WriteFault::LoseWrite) => {
                return Err(AppendError::Store(ScriptedStoreError::AnswerLost));
            }
            Some(WriteFault::LoseRace) => {
                return Err(AppendError::Store(ScriptedStoreError::Unrecognized(
                    String::from("LoseRace fault is defined only for table writes"),
                )));
            }
            Some(WriteFault::LoseAnswer) | None => {}
        }
        let write = GuardedWrite {
            key: self.command_key(write.key),
            ..write
        };
        let committed = self
            .inner
            .raw()
            .commit_guarded(stream, expected_policy, write)
            .await
            .map_err(append_error)?;
        if fault == Some(WriteFault::LoseAnswer) {
            return Err(AppendError::Store(ScriptedStoreError::AnswerLost));
        }
        Ok(committed)
    }
}

impl<Backend: DurableStoreBackend> AllWatermarkStore for ScriptedStore<Backend> {
    async fn await_readable_head(
        &self,
    ) -> Result<Option<Self::AllPosition>, <Self as RawEventStore>::Error> {
        opened(&self.script.script.head_gate).await;
        self.inner
            .raw()
            .await_readable_head()
            .await
            .map_err(ScriptedStoreError::Inner)
    }
}

impl<Backend: DurableStoreBackend> WakeSource for ScriptedStore<Backend> {
    type Registration = <Backend as WakeSource>::Registration;
    type Error = <Backend as WakeSource>::Error;

    fn register(
        &self,
        stream: Option<&[u8]>,
    ) -> Result<Self::Registration, <Self as WakeSource>::Error> {
        self.inner.raw().register(stream)
    }

    fn wake(&self, stream: &[u8]) {
        self.inner.raw().wake(stream);
    }
}

impl<Backend: DurableStoreBackend> SnapshotStore<Vec<u8>, Version> for ScriptedStore<Backend> {
    type Error = <Backend as SnapshotStore<Vec<u8>, Version>>::Error;

    fn hydrate(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
    ) -> impl Future<
        Output = Result<
            Hydrated<Vec<u8>, Version>,
            <Self as SnapshotStore<Vec<u8>, Version>>::Error,
        >,
    > + Send {
        self.inner.raw().hydrate(id, schema_version)
    }

    fn commit(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
        position: Version,
        state: &Vec<u8>,
    ) -> impl Future<Output = Result<(), <Self as SnapshotStore<Vec<u8>, Version>>::Error>> + Send
    {
        self.inner.raw().commit(id, schema_version, position, state)
    }
}
