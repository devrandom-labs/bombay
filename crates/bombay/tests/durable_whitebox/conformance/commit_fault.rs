//! Store decorator that loses, delays or contradicts one write on demand
//! (`DUR-07`, `DUR-18`, `JOB-07`).

use core::error::Error;
use core::future::Future;
use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use core::pin::Pin;
use core::task::{Context, Poll};
use std::sync::Arc;

use futures_util::Stream;
use mnesis::{Id, Version};
use mnesis_store::checkpoint::{
    CheckpointError, CheckpointHydrated, CheckpointStore, CheckpointWrite,
};
use mnesis_store::envelope::EnvelopeError;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandWrite,
    GuardedCommit, GuardedWrite, InboxError, PolicyChange, PolicyInbox, PolicyRead, PolicyRevision,
    PolicyValue,
};
use mnesis_store::state::{Hydrated, SnapshotStore};
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, CommittedBatch, ExpiredCursor, ExpiredPage,
    ExpiryTick, ScanLimit, ScopedTableBatch, StateTableStore, TableBatch, TableBatchesError,
    TableEntry, TableError, TableKey, TablePage, TableRange,
};
use mnesis_store::{
    AllWatermarkStore, AppendError, Encode, ErrorProvenance, JsonCodec, PendingBatch,
    PersistedEnvelope, RawEventStore, SchemaVersion, Store, StoreError, StreamKey, WakeSource,
    pending_envelope,
};
use parking_lot::Mutex;
use tokio::sync::watch;

use crate::durable::{DurableStoreBackend, SharedError};

use super::DurableConformanceFailure;
use super::model::LedgerEvent;

#[derive(Debug, thiserror::Error)]
pub(super) enum CommitFaultError {
    #[error("inner store failed: {0}")]
    Inner(#[source] SharedError),
    #[error("injected uncertain store failure")]
    InjectedUncertainty,
    #[error("fault store failed to encode external event")]
    Encode(#[source] serde_json::Error),
    #[error("fault store failed to build envelope")]
    Envelope(#[source] EnvelopeError),
    #[error("internal fault store setup error: {0}")]
    Internal(String),
    #[error("unexpected append error from inner store: {0}")]
    OtherAppend(String),
}

impl StoreError for CommitFaultError {
    /// Every injected failure stands for a write whose outcome is unknown.
    fn provenance(&self) -> ErrorProvenance {
        ErrorProvenance::Store
    }
}

fn inner_failure<Cause: Error + Send + Sync + 'static>(cause: Cause) -> CommitFaultError {
    CommitFaultError::Inner(SharedError::new(cause))
}

pub(super) fn extract_commit_fault_error<SetupError, Cause>(
    cause: SharedError,
) -> DurableConformanceFailure<SetupError, Cause> {
    match cause.downcast_ref::<CommitFaultError>() {
        Some(CommitFaultError::InjectedUncertainty) => {
            DurableConformanceFailure::InvariantViolated {
                detail: String::from(
                    "unexpected injected uncertainty surfaced outside fault probe",
                ),
            }
        }
        Some(CommitFaultError::Encode(err)) => DurableConformanceFailure::InvariantViolated {
            detail: format!("internal commit fault event encoding failed: {err}"),
        },
        Some(CommitFaultError::Envelope(err)) => DurableConformanceFailure::InvariantViolated {
            detail: format!("internal commit fault envelope encoding failed: {err}"),
        },
        Some(CommitFaultError::Internal(detail) | CommitFaultError::OtherAppend(detail)) => {
            DurableConformanceFailure::InvariantViolated {
                detail: detail.clone(),
            }
        }
        Some(CommitFaultError::Inner(inner)) => {
            DurableConformanceFailure::EntityStore(inner.clone())
        }
        None => DurableConformanceFailure::EntityStore(cause),
    }
}

#[derive(Clone, Debug)]
pub(super) enum CommitFaultMode {
    PassThrough,
    CommitThenFail,
    FailBeforeCommit,
    InjectExternalConflict { amount: u64 },
    LagPolicyHead { lagged_head: Option<Version> },
    ReturnCommitHeadRegressed { actual: Option<Version> },
}

/// Whether a job queue's intake may commit its progress.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum IntakeGate {
    Open,
    Held,
}

#[derive(Clone)]
pub(super) struct CommitFaultController {
    mode: Arc<Mutex<CommitFaultMode>>,
    intake: Arc<watch::Sender<IntakeGate>>,
}

impl CommitFaultController {
    pub(super) fn arm(&self, mode: CommitFaultMode) {
        *self.mode.lock() = mode;
    }

    pub(super) fn disarm(&self) {
        *self.mode.lock() = CommitFaultMode::PassThrough;
    }

    /// Keep every checkpoint commit waiting until [`Self::release_intake`].
    pub(super) fn hold_intake(&self) {
        self.intake.send_replace(IntakeGate::Held);
    }

    pub(super) fn release_intake(&self) {
        self.intake.send_replace(IntakeGate::Open);
    }

    fn current(&self) -> CommitFaultMode {
        self.mode.lock().clone()
    }

    async fn intake_released(&self) {
        let mut gate = self.intake.subscribe();
        // `self` owns the sender, so the channel cannot close during this wait.
        drop(gate.wait_for(|gate| *gate == IntakeGate::Open).await);
    }
}

pub(super) struct CommitFaultEventStream<Inner> {
    inner: Pin<Box<Inner>>,
}

impl<Inner, Cause> Stream for CommitFaultEventStream<Inner>
where
    Inner: Stream<Item = Result<PersistedEnvelope, Cause>> + Send + 'static,
    Cause: Error + Send + Sync + 'static,
{
    type Item = Result<PersistedEnvelope, CommitFaultError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner
            .as_mut()
            .poll_next(cx)
            .map(|opt| opt.map(|res| res.map_err(inner_failure)))
    }
}

pub(super) struct CommitFaultAllStream<Inner> {
    inner: Pin<Box<Inner>>,
}

impl<Inner, Position, Cause> Stream for CommitFaultAllStream<Inner>
where
    Inner: Stream<Item = Result<(Position, StreamKey, PersistedEnvelope), Cause>> + Send + 'static,
    Cause: Error + Send + Sync + 'static,
{
    type Item = Result<(Position, StreamKey, PersistedEnvelope), CommitFaultError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner
            .as_mut()
            .poll_next(cx)
            .map(|opt| opt.map(|res| res.map_err(inner_failure)))
    }
}

pub(super) struct CommitFaultStore<Backend> {
    inner: Store<Backend>,
    controller: CommitFaultController,
}

impl<Backend> CommitFaultStore<Backend> {
    pub(super) fn new(inner: Store<Backend>) -> Self {
        let controller = CommitFaultController {
            mode: Arc::new(Mutex::new(CommitFaultMode::PassThrough)),
            intake: Arc::new(watch::Sender::new(IntakeGate::Open)),
        };
        Self { inner, controller }
    }

    pub(super) fn controller(&self) -> CommitFaultController {
        self.controller.clone()
    }
}

fn map_append_error<Cause>(err: AppendError<Cause>) -> AppendError<CommitFaultError>
where
    Cause: Error + Send + Sync + 'static,
{
    match err {
        AppendError::Conflict {
            stream_id,
            expected,
            actual,
        } => AppendError::Conflict {
            stream_id,
            expected,
            actual,
        },
        AppendError::NotApplied(cause) => AppendError::NotApplied(inner_failure(cause)),
        AppendError::Store(cause) => AppendError::Store(inner_failure(cause)),
        other => AppendError::Store(CommitFaultError::OtherAppend(format!("{other}"))),
    }
}

fn map_inbox_error<Cause>(err: InboxError<Cause>) -> InboxError<CommitFaultError>
where
    Cause: Error + Send + Sync + 'static,
{
    match err {
        InboxError::NotApplied(cause) => InboxError::NotApplied(inner_failure(cause)),
        InboxError::Store(cause) => InboxError::Store(inner_failure(cause)),
        other => InboxError::Store(CommitFaultError::Internal(format!(
            "unexpected inbox error from inner store: {other}"
        ))),
    }
}

impl<Backend: RawEventStore + 'static> RawEventStore for CommitFaultStore<Backend> {
    type Error = CommitFaultError;
    type Stream = CommitFaultEventStream<Backend::Stream>;
    type AllPosition = Backend::AllPosition;
    type AllStream = CommitFaultAllStream<Backend::AllStream>;

    async fn append(
        &self,
        id: &StreamKey,
        expected_version: Option<Version>,
        batch: PendingBatch<'_>,
    ) -> Result<Self::AllPosition, AppendError<Self::Error>> {
        self.inner
            .raw()
            .append(id, expected_version, batch)
            .await
            .map_err(map_append_error)
    }

    async fn read_stream(
        &self,
        id: &StreamKey,
        from: Version,
    ) -> Result<Self::Stream, Self::Error> {
        let stream = self
            .inner
            .raw()
            .read_stream(id, from)
            .await
            .map_err(inner_failure)?;
        Ok(CommitFaultEventStream {
            inner: Box::pin(stream),
        })
    }

    async fn read_all(
        &self,
        from: Option<Self::AllPosition>,
    ) -> Result<Self::AllStream, Self::Error> {
        let stream = self
            .inner
            .raw()
            .read_all(from)
            .await
            .map_err(inner_failure)?;
        Ok(CommitFaultAllStream {
            inner: Box::pin(stream),
        })
    }
}

impl<Backend: CommandInbox + 'static> CommandInbox for CommitFaultStore<Backend> {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, InboxError<Self::Error>> {
        self.inner
            .raw()
            .transfer_authority(stream, expected)
            .await
            .map_err(map_inbox_error)
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<Self::AllPosition>, InboxError<Self::Error>> {
        self.inner
            .raw()
            .lookup_command(stream, key)
            .await
            .map_err(map_inbox_error)
    }

    async fn commit_command(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandCommit<Self::AllPosition>, AppendError<Self::Error>> {
        self.inner
            .raw()
            .commit_command(stream, write)
            .await
            .map_err(map_append_error)
    }
}

impl<Backend: PolicyInbox + 'static> PolicyInbox for CommitFaultStore<Backend> {
    async fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<Self::AllPosition>, InboxError<Self::Error>> {
        let mut read = self
            .inner
            .raw()
            .read_policy(stream, key)
            .await
            .map_err(map_inbox_error)?;
        if let CommitFaultMode::LagPolicyHead { lagged_head } = self.controller.current() {
            read.head = lagged_head;
        }
        Ok(read)
    }

    async fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> Result<PolicyChange, InboxError<Self::Error>> {
        self.inner
            .raw()
            .compare_policy(stream, expected, value)
            .await
            .map_err(map_inbox_error)
    }

    async fn commit_guarded(
        &self,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> Result<GuardedCommit<Self::AllPosition>, AppendError<Self::Error>> {
        match self.controller.current() {
            CommitFaultMode::PassThrough | CommitFaultMode::LagPolicyHead { .. } => self
                .inner
                .raw()
                .commit_guarded(stream, expected_policy, write)
                .await
                .map_err(map_append_error),
            CommitFaultMode::FailBeforeCommit => {
                Err(AppendError::Store(CommitFaultError::InjectedUncertainty))
            }
            CommitFaultMode::CommitThenFail => {
                let committed = self
                    .inner
                    .raw()
                    .commit_guarded(stream, expected_policy, write)
                    .await
                    .map_err(map_append_error)?;
                drop(committed);
                Err(AppendError::Store(CommitFaultError::InjectedUncertainty))
            }
            CommitFaultMode::InjectExternalConflict { amount } => {
                let next_version = match write.expected {
                    Some(prev) => prev.next().ok_or_else(|| {
                        AppendError::Store(CommitFaultError::Internal(String::from(
                            "external conflict probe version overflowed",
                        )))
                    })?,
                    None => Version::INITIAL,
                };
                let encoded = JsonCodec::default()
                    .encode(&LedgerEvent::Credited(amount))
                    .map_err(|err| AppendError::Store(CommitFaultError::Encode(err)))?;
                let external_env = pending_envelope(next_version)
                    .event_type("Credited")
                    .payload(encoded)
                    .schema_version(SchemaVersion::INITIAL)
                    .build()
                    .map_err(|err| AppendError::Store(CommitFaultError::Envelope(err)))?;
                let batch =
                    PendingBatch::new(core::slice::from_ref(&external_env)).ok_or_else(|| {
                        AppendError::Store(CommitFaultError::Internal(String::from(
                            "external conflict probe single-envelope batch was empty",
                        )))
                    })?;
                let _ = self
                    .inner
                    .raw()
                    .append(stream, write.expected, batch)
                    .await
                    .map_err(map_append_error)?;
                self.inner
                    .raw()
                    .commit_guarded(stream, expected_policy, write)
                    .await
                    .map_err(map_append_error)
            }
            CommitFaultMode::ReturnCommitHeadRegressed { actual } => {
                Ok(GuardedCommit::HeadRegressed { actual })
            }
        }
    }
}

impl<Backend: DurableStoreBackend> AllWatermarkStore for CommitFaultStore<Backend> {
    async fn await_readable_head(&self) -> Result<Option<Self::AllPosition>, Self::Error> {
        self.inner
            .raw()
            .await_readable_head()
            .await
            .map_err(inner_failure)
    }
}

impl<Backend: DurableStoreBackend> WakeSource for CommitFaultStore<Backend> {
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

impl<Backend: DurableStoreBackend> SnapshotStore<Vec<u8>, Version> for CommitFaultStore<Backend> {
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

impl<Backend: DurableStoreBackend> CheckpointStore<Vec<u8>, Backend::AllPosition>
    for CommitFaultStore<Backend>
{
    type Error = <Backend as StateTableStore>::Error;

    fn hydrate_checkpoint(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
    ) -> impl Future<
        Output = Result<
            CheckpointHydrated<Vec<u8>, Backend::AllPosition>,
            <Backend as StateTableStore>::Error,
        >,
    > + Send {
        self.inner.raw().hydrate_checkpoint(id, schema_version)
    }

    async fn commit_checkpoint(
        &self,
        id: &impl Id,
        write: CheckpointWrite<'_, Vec<u8>, Backend::AllPosition>,
    ) -> Result<NonZeroU64, CheckpointError<<Backend as StateTableStore>::Error>> {
        self.controller.intake_released().await;
        self.inner.raw().commit_checkpoint(id, write).await
    }
}

impl<Backend: DurableStoreBackend> StateTableStore for CommitFaultStore<Backend> {
    type Error = <Backend as StateTableStore>::Error;

    fn get_entry(
        &self,
        table: &impl Id,
        key: &TableKey,
    ) -> impl Future<
        Output = Result<Option<TableEntry>, TableError<<Backend as StateTableStore>::Error>>,
    > + Send {
        self.inner.raw().get_entry(table, key)
    }

    fn scan_entries(
        &self,
        table: &impl Id,
        range: &TableRange,
        limit: ScanLimit,
    ) -> impl Future<Output = Result<TablePage, TableError<<Backend as StateTableStore>::Error>>> + Send
    {
        self.inner.raw().scan_entries(table, range, limit)
    }

    fn scan_expired_entries(
        &self,
        table: &impl Id,
        as_of: ExpiryTick,
        after: Option<&ExpiredCursor>,
        limit: ScanLimit,
    ) -> impl Future<Output = Result<ExpiredPage, TableError<<Backend as StateTableStore>::Error>>> + Send
    {
        self.inner
            .raw()
            .scan_expired_entries(table, as_of, after, limit)
    }

    fn commit_table_batch(
        &self,
        table: &impl Id,
        batch: &TableBatch,
    ) -> impl Future<
        Output = Result<CommittedBatch, TableError<<Backend as StateTableStore>::Error>>,
    > + Send {
        self.inner.raw().commit_table_batch(table, batch)
    }

    fn commit_table_batches(
        &self,
        tables: &[ScopedTableBatch<'_>],
    ) -> impl Future<
        Output = Result<
            Vec<CommittedBatch>,
            TableBatchesError<<Backend as StateTableStore>::Error>,
        >,
    > + Send {
        self.inner.raw().commit_table_batches(tables)
    }

    fn point_lock_keys(&self) -> Option<NonZeroUsize> {
        self.inner.raw().point_lock_keys()
    }
}

impl<Backend: DurableStoreBackend> AtomicProjectionStore<Backend::AllPosition>
    for CommitFaultStore<Backend>
{
    async fn commit_checkpoint_with_tables(
        &self,
        checkpoint_id: &impl Id,
        checkpoint: CheckpointWrite<'_, Vec<u8>, Backend::AllPosition>,
        tables_to_clear: &[&StreamKey],
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<NonZeroU64, AtomicCheckpointError<<Backend as StateTableStore>::Error>> {
        self.controller.intake_released().await;
        self.inner
            .raw()
            .commit_checkpoint_with_tables(checkpoint_id, checkpoint, tables_to_clear, tables)
            .await
    }
}
