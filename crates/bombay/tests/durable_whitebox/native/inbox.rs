use core::future::{Future, ready};
use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use core::pin::Pin;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bombay_durable_drivers::memory::{InMemoryAllPos, InMemoryStore, InMemoryStoreError};
use futures_util::{Stream, TryStreamExt, stream};
use mnesis::{Id, Version};
use mnesis_store::checkpoint::{
    CheckpointError, CheckpointHydrated, CheckpointStore, CheckpointWrite,
};
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandOutcome,
    CommandReceipt, CommandWrite, GuardedCommit, GuardedWrite, InboxError, PolicyChange,
    PolicyInbox, PolicyRead, PolicyRevision, PolicyValue, RecordedCommand,
};
use mnesis_store::state::{Hydrated, SnapshotStore};
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, CommittedBatch, ExpiredCursor, ExpiredPage,
    ExpiryTick, ScanLimit, ScopedTableBatch, StateTableStore, TableBatch, TableBatchesError,
    TableEntry, TableError, TableKey, TablePage, TableRange,
};
use mnesis_store::{
    AllPosition, AllWatermarkStore, AppendError, ErrorProvenance, PendingBatch, PendingEnvelope,
    PersistedEnvelope, RawEventStore, Store, StoreError, StreamKey, WakeSource,
};
use tokio::sync::{mpsc, oneshot};

use super::super::Gate;

#[derive(Debug, thiserror::Error)]
pub(crate) enum Fault {
    #[error(transparent)]
    Native(#[from] InMemoryStoreError),
    #[error("store acknowledgement lost")]
    Lost(#[source] oneshot::error::RecvError),
    #[error("transfer acknowledgement lost")]
    LostTransfer,
    #[error("policy acknowledgement lost")]
    LostPolicy,
    #[error("cursor belongs to another test partition")]
    WrongPartition,
    #[error("expected a guarded write")]
    Unguarded,
    #[error("test transport failed with marker {0}")]
    Transport(Box<u64>),
}

impl StoreError for Fault {
    /// No injected failure proves that nothing was written.
    fn provenance(&self) -> ErrorProvenance {
        match self {
            Self::Native(cause) => cause.provenance(),
            Self::Lost(_)
            | Self::LostTransfer
            | Self::LostPolicy
            | Self::WrongPartition
            | Self::Unguarded
            | Self::Transport(_) => ErrorProvenance::Store,
        }
    }
}

pub(crate) enum ReadReply {
    Failed(Fault),
    Restored(Store<InMemoryStore>),
}

#[derive(Default)]
pub(crate) struct Reads(Mutex<Option<ReadReply>>);

impl Reads {
    pub(crate) fn next(&self, reply: ReadReply) {
        let previous = self.0.lock().expect("point read fixture").replace(reply);
        assert!(
            previous.is_none(),
            "each injected observation is consumed once"
        );
    }
}

pub(crate) type Commit = Result<GuardedCommit<Cursor>, AppendError<Fault>>;

pub(crate) const PARTITION: [u8; 8] = *b"wallet-A";

/// A checkpoint names the backing partition and the native position within it.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct Cursor {
    pub(crate) partition: [u8; 8],
    pub(crate) position: InMemoryAllPos,
}

impl Cursor {
    pub(crate) const fn at(position: InMemoryAllPos) -> Self {
        Self {
            partition: PARTITION,
            position,
        }
    }
}

impl AllPosition for Cursor {}

pub(super) fn receipt(saved: CommandReceipt<InMemoryAllPos>) -> CommandReceipt<Cursor> {
    CommandReceipt {
        version: saved.version,
        position: saved.position.map(Cursor::at),
    }
}

fn record(saved: RecordedCommand<InMemoryAllPos>) -> RecordedCommand<Cursor> {
    RecordedCommand {
        receipt: receipt(saved.receipt),
        outcome: saved.outcome,
    }
}

fn lookup(saved: CommandLookup<InMemoryAllPos>) -> CommandLookup<Cursor> {
    match saved {
        CommandLookup::Recorded(saved) => CommandLookup::Recorded(record(saved)),
        CommandLookup::Missing => CommandLookup::Missing,
        CommandLookup::FingerprintMismatch => CommandLookup::FingerprintMismatch,
    }
}

fn point(saved: PolicyRead<InMemoryAllPos>) -> PolicyRead<Cursor> {
    PolicyRead {
        epoch: saved.epoch,
        head: saved.head,
        policy: saved.policy,
        command: saved.command.map(lookup),
    }
}

fn commit(saved: GuardedCommit<InMemoryAllPos>) -> GuardedCommit<Cursor> {
    match saved {
        GuardedCommit::Checked(checked) => GuardedCommit::Checked(match checked {
            CommandCommit::Committed(saved) => CommandCommit::Committed(receipt(saved)),
            CommandCommit::Replayed(saved) => CommandCommit::Replayed(record(saved)),
            CommandCommit::FingerprintMismatch => CommandCommit::FingerprintMismatch,
            CommandCommit::StaleAuthority { current } => CommandCommit::StaleAuthority { current },
        }),
        GuardedCommit::StalePolicy(saved) => GuardedCommit::StalePolicy(point(saved)),
        GuardedCommit::HeadRegressed { actual } => GuardedCommit::HeadRegressed { actual },
    }
}

#[derive(Default)]
pub(crate) struct Counts {
    pub(crate) reads: AtomicUsize,
    pub(crate) scans: AtomicUsize,
    pub(crate) transfers: AtomicUsize,
    pub(crate) submits: AtomicUsize,
}

pub(crate) struct Pending {
    pub(crate) write: StoredWrite,
    pub(crate) ack: oneshot::Sender<Commit>,
}

pub(crate) struct StoredWrite {
    pub(crate) stream: StreamKey,
    pub(crate) revision: Option<PolicyRevision>,
    pub(crate) key: CommandKey,
    pub(crate) epoch: NonZeroU64,
    pub(crate) expected: Option<Version>,
    pub(crate) events: Vec<PendingEnvelope>,
    pub(crate) record: Option<CommandOutcome>,
}

impl StoredWrite {
    pub(crate) async fn apply(&self, store: &InMemoryStore) -> Commit {
        let events = self
            .events
            .split_first()
            .map(|(first, rest)| PendingBatch::from_parts(first, rest));
        store
            .commit_guarded(
                &self.stream,
                self.revision,
                GuardedWrite {
                    key: self.key,
                    epoch: self.epoch,
                    expected: self.expected,
                    events,
                    record: self.record.clone(),
                },
            )
            .await
            .map(commit)
            .map_err(append_error)
    }
}

pub(crate) enum Acknowledgement {
    Acknowledge,
    Lost,
}

pub(crate) struct Observed {
    pub(crate) store: Store<InMemoryStore>,
    pub(crate) counts: Arc<Counts>,
    pub(crate) gate: Option<mpsc::Sender<Pending>>,
    pub(crate) scans: Option<Arc<Gate>>,
    pub(crate) before_submit: Option<Arc<Gate>>,
    pub(crate) transfer_reply: Acknowledgement,
    pub(crate) policy_reply: Acknowledgement,
    pub(crate) policy_gate: Option<Arc<Gate>>,
    pub(crate) reads: Arc<Reads>,
}

impl Observed {
    pub(crate) fn new(store: Store<InMemoryStore>) -> Self {
        Self {
            store,
            counts: Arc::default(),
            gate: None,
            scans: None,
            before_submit: None,
            transfer_reply: Acknowledgement::Acknowledge,
            policy_reply: Acknowledgement::Acknowledge,
            policy_gate: None,
            reads: Arc::default(),
        }
    }
}

fn append_error(error: AppendError<InMemoryStoreError>) -> AppendError<Fault> {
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
        AppendError::NotApplied(cause) => AppendError::NotApplied(Fault::Native(cause)),
        AppendError::Store(cause) => AppendError::Store(Fault::Native(cause)),
        _ => panic!("unexpected append error in the pinned inbox"),
    }
}

fn inbox_error(error: InboxError<InMemoryStoreError>) -> InboxError<Fault> {
    match error {
        InboxError::NotApplied(cause) => InboxError::NotApplied(Fault::Native(cause)),
        InboxError::Store(cause) => InboxError::Store(Fault::Native(cause)),
        _ => panic!("unexpected inbox error in the pinned inbox"),
    }
}

impl RawEventStore for Observed {
    type Error = Fault;
    type Stream =
        stream::MapErr<<InMemoryStore as RawEventStore>::Stream, fn(InMemoryStoreError) -> Fault>;
    type AllStream =
        Pin<Box<dyn Stream<Item = Result<(Cursor, StreamKey, PersistedEnvelope), Fault>> + Send>>;
    type AllPosition = Cursor;

    async fn read_stream(&self, stream: &StreamKey, from: Version) -> Result<Self::Stream, Fault> {
        self.counts.scans.fetch_add(1, Ordering::Relaxed);
        if let Some(gate) = &self.scans {
            gate.wait().await;
        }
        Ok(self
            .store
            .raw()
            .read_stream(stream, from)
            .await?
            .map_err(Fault::Native as fn(_) -> _))
    }

    async fn read_all(&self, from: Option<Cursor>) -> Result<Self::AllStream, Fault> {
        if from.is_some_and(|cursor| cursor.partition != PARTITION) {
            return Err(Fault::WrongPartition);
        }
        let events = self
            .store
            .raw()
            .read_all(from.map(|cursor| cursor.position))
            .await?;
        Ok(Box::pin(
            events
                .map_ok(|(position, key, event)| (Cursor::at(position), key, event))
                .map_err(Fault::Native),
        ))
    }

    async fn append(
        &self,
        stream: &StreamKey,
        expected: Option<Version>,
        batch: PendingBatch<'_>,
    ) -> Result<Cursor, AppendError<Fault>> {
        self.store
            .raw()
            .append(stream, expected, batch)
            .await
            .map(Cursor::at)
            .map_err(append_error)
    }
}

impl CommandInbox for Observed {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, InboxError<Fault>> {
        self.counts.transfers.fetch_add(1, Ordering::Relaxed);
        let reply = self
            .store
            .raw()
            .transfer_authority(stream, expected)
            .await
            .map_err(inbox_error)?;
        match (&self.transfer_reply, reply) {
            (Acknowledgement::Lost, AuthorityChange::Advanced(_)) => {
                Err(InboxError::from_store(Fault::LostTransfer))
            }
            (_, reply) => Ok(reply),
        }
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<Cursor>, InboxError<Fault>> {
        self.store
            .raw()
            .lookup_command(stream, key)
            .await
            .map(lookup)
            .map_err(inbox_error)
    }

    fn commit_command(
        &self,
        _: &StreamKey,
        _: CommandWrite<'_>,
    ) -> impl Future<Output = Result<CommandCommit<Cursor>, AppendError<Fault>>> + Send {
        ready(Err(AppendError::Store(Fault::Unguarded)))
    }
}

impl PolicyInbox for Observed {
    async fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<Cursor>, InboxError<Fault>> {
        let mut store = &self.store;
        let restored;
        if key.is_some() {
            self.counts.reads.fetch_add(1, Ordering::Relaxed);
            let next = self.reads.0.lock().expect("point read fixture").take();
            match next {
                Some(ReadReply::Failed(cause)) => return Err(InboxError::from_store(cause)),
                Some(ReadReply::Restored(previous)) => {
                    restored = previous;
                    store = &restored;
                }
                None => {}
            }
        }
        store
            .raw()
            .read_policy(stream, key)
            .await
            .map(point)
            .map_err(inbox_error)
    }

    async fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> Result<PolicyChange, InboxError<Fault>> {
        if let Some(gate) = &self.policy_gate {
            gate.wait().await;
        }
        let reply = self
            .store
            .raw()
            .compare_policy(stream, expected, value)
            .await
            .map_err(inbox_error)?;
        match (&self.policy_reply, reply) {
            (Acknowledgement::Lost, PolicyChange::Applied(_)) => {
                Err(InboxError::from_store(Fault::LostPolicy))
            }
            (_, reply) => Ok(reply),
        }
    }

    async fn commit_guarded(
        &self,
        stream: &StreamKey,
        revision: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> Commit {
        self.counts.submits.fetch_add(1, Ordering::Relaxed);
        if let Some(before_submit) = &self.before_submit {
            before_submit.wait().await;
        }
        let Some(gate) = &self.gate else {
            return self
                .store
                .raw()
                .commit_guarded(stream, revision, write)
                .await
                .map(commit)
                .map_err(append_error);
        };
        let (ack, answer) = oneshot::channel();
        let pending = Pending {
            write: StoredWrite {
                stream: stream.clone(),
                revision,
                key: write.key,
                epoch: write.epoch,
                expected: write.expected,
                events: write
                    .events
                    .map_or_else(Vec::new, |events| events.iter().cloned().collect()),
                record: write.record,
            },
            ack,
        };
        gate.try_send(pending)
            .expect("the controller admits exactly one pending operation");
        answer
            .await
            .map_err(|cause| AppendError::Store(Fault::Lost(cause)))?
    }
}

// The writer's guarded path alone is observed. Checkpoints, tables, snapshots and wakes
// pass through to the backing store, whose positions are those of this one partition.

impl AllWatermarkStore for Observed {
    async fn await_readable_head(&self) -> Result<Option<Cursor>, Fault> {
        self.store
            .raw()
            .await_readable_head()
            .await
            .map(|head| head.map(Cursor::at))
            .map_err(Fault::Native)
    }
}

impl WakeSource for Observed {
    type Registration = <InMemoryStore as WakeSource>::Registration;
    type Error = <InMemoryStore as WakeSource>::Error;

    fn register(
        &self,
        stream: Option<&[u8]>,
    ) -> Result<Self::Registration, <Self as WakeSource>::Error> {
        self.store.raw().register(stream)
    }

    fn wake(&self, stream: &[u8]) {
        self.store.raw().wake(stream);
    }
}

impl SnapshotStore<Vec<u8>, Version> for Observed {
    type Error = InMemoryStoreError;

    fn hydrate(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
    ) -> impl Future<Output = Result<Hydrated<Vec<u8>, Version>, InMemoryStoreError>> + Send {
        SnapshotStore::<Vec<u8>, Version>::hydrate(self.store.raw(), id, schema_version)
    }

    fn commit(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
        position: Version,
        state: &Vec<u8>,
    ) -> impl Future<Output = Result<(), InMemoryStoreError>> + Send {
        SnapshotStore::<Vec<u8>, Version>::commit(
            self.store.raw(),
            id,
            schema_version,
            position,
            state,
        )
    }
}

fn native_write<'state>(
    write: &CheckpointWrite<'state, Vec<u8>, Cursor>,
) -> CheckpointWrite<'state, Vec<u8>, InMemoryAllPos> {
    CheckpointWrite {
        expected: write.expected,
        schema_version: write.schema_version,
        position: write.position.position,
        state: write.state,
        mode: write.mode,
    }
}

impl CheckpointStore<Vec<u8>, Cursor> for Observed {
    type Error = InMemoryStoreError;

    async fn hydrate_checkpoint(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
    ) -> Result<CheckpointHydrated<Vec<u8>, Cursor>, InMemoryStoreError> {
        let hydrated = CheckpointStore::<Vec<u8>, InMemoryAllPos>::hydrate_checkpoint(
            self.store.raw(),
            id,
            schema_version,
        )
        .await?;
        Ok(match hydrated {
            CheckpointHydrated::Absent => CheckpointHydrated::Absent,
            CheckpointHydrated::Stale {
                revision,
                stored_schema,
            } => CheckpointHydrated::Stale {
                revision,
                stored_schema,
            },
            CheckpointHydrated::Found {
                revision,
                position,
                state,
            } => CheckpointHydrated::Found {
                revision,
                position: Cursor::at(position),
                state,
            },
        })
    }

    fn commit_checkpoint(
        &self,
        id: &impl Id,
        write: CheckpointWrite<'_, Vec<u8>, Cursor>,
    ) -> impl Future<Output = Result<NonZeroU64, CheckpointError<InMemoryStoreError>>> + Send {
        self.store.raw().commit_checkpoint(id, native_write(&write))
    }
}

impl StateTableStore for Observed {
    type Error = InMemoryStoreError;

    fn get_entry(
        &self,
        table: &impl Id,
        key: &TableKey,
    ) -> impl Future<Output = Result<Option<TableEntry>, TableError<InMemoryStoreError>>> + Send
    {
        self.store.raw().get_entry(table, key)
    }

    fn scan_entries(
        &self,
        table: &impl Id,
        range: &TableRange,
        limit: ScanLimit,
    ) -> impl Future<Output = Result<TablePage, TableError<InMemoryStoreError>>> + Send {
        self.store.raw().scan_entries(table, range, limit)
    }

    fn scan_expired_entries(
        &self,
        table: &impl Id,
        as_of: ExpiryTick,
        after: Option<&ExpiredCursor>,
        limit: ScanLimit,
    ) -> impl Future<Output = Result<ExpiredPage, TableError<InMemoryStoreError>>> + Send {
        self.store
            .raw()
            .scan_expired_entries(table, as_of, after, limit)
    }

    fn commit_table_batch(
        &self,
        table: &impl Id,
        batch: &TableBatch,
    ) -> impl Future<Output = Result<CommittedBatch, TableError<InMemoryStoreError>>> + Send {
        self.store.raw().commit_table_batch(table, batch)
    }

    fn commit_table_batches(
        &self,
        tables: &[ScopedTableBatch<'_>],
    ) -> impl Future<Output = Result<Vec<CommittedBatch>, TableBatchesError<InMemoryStoreError>>> + Send
    {
        self.store.raw().commit_table_batches(tables)
    }

    fn point_lock_keys(&self) -> Option<NonZeroUsize> {
        self.store.raw().point_lock_keys()
    }
}

impl AtomicProjectionStore<Cursor> for Observed {
    fn commit_checkpoint_with_tables(
        &self,
        checkpoint_id: &impl Id,
        checkpoint: CheckpointWrite<'_, Vec<u8>, Cursor>,
        tables_to_clear: &[&StreamKey],
        tables: &[ScopedTableBatch<'_>],
    ) -> impl Future<Output = Result<NonZeroU64, AtomicCheckpointError<InMemoryStoreError>>> + Send
    {
        self.store.raw().commit_checkpoint_with_tables(
            checkpoint_id,
            native_write(&checkpoint),
            tables_to_clear,
            tables,
        )
    }
}
