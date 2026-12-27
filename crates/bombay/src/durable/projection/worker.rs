//! Follows the store's `$all` log for one projection and keeps its checkpoint.

use core::any::Any;
use core::fmt;
use core::future::Future;
use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use core::pin::{Pin, pin};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, OnceLock};

use futures_util::{FutureExt, StreamExt};
use mnesis_store::bytes::Bytes;
use mnesis_store::checkpoint::{CheckpointError, CheckpointRejection, CheckpointStore};
use mnesis_store::projection::{Projection, ProjectionError, Projector};
use mnesis_store::{
    AfterEventTypes, CodecSnapshotStore, CodecSnapshotStoreError, Decode, Decoded, Encode,
    PersistedEnvelope, RawEventStore, Step, Store, StreamKey, Subscription,
};
use tokio::task::yield_now;

use super::{
    CheckpointId, ProjectionBackend, ProjectionCodec, ProjectionHosting, ProjectionRef,
    ProjectionSchemaPolicy, ProjectionStatus, ProjectionView, StreamSelection,
};
use crate::durable::SharedError;
use crate::local::outbox_relay::OutboxRetryPolicy;
use crate::local::snapshot::{Snapshot, SnapshotWriter};

/// How many ready log items one publication may cover.
const MAX_READY_BATCH: usize = 256;

/// The store position a projection of `Backend` resumes from.
type PositionOf<Backend> = <Backend as RawEventStore>::AllPosition;

/// One `$all` subscription step yielded by `Backend`.
type LogStep<Backend> = Step<(PositionOf<Backend>, StreamKey, PersistedEnvelope)>;

/// Next item polled from `Backend`'s `$all` subscription stream.
type NextLogItem<Backend> = Option<Result<LogStep<Backend>, <Backend as RawEventStore>::Error>>;

/// Codec wrapper enforcing [`ProjectionHosting::max_state_bytes`] during
/// checkpoint state serialization without affecting event decoding.
#[derive(Clone)]
pub(crate) struct BoundedStateCodec<Codec> {
    codec: Arc<Codec>,
    max_state_bytes: Option<NonZeroUsize>,
}

/// Error returned when encoding a checkpoint state fails or exceeds
/// [`ProjectionHosting::max_state_bytes`].
#[derive(Debug, thiserror::Error)]
pub(crate) enum BoundedStateEncodeError<E> {
    #[error("{0}")]
    Encode(#[source] E),
    #[error(
        "serialized projection state size {actual} bytes exceeds configured max_state_bytes ({limit})"
    )]
    StateTooLarge { actual: usize, limit: NonZeroUsize },
}

impl<Codec, T> Encode<T> for BoundedStateCodec<Codec>
where
    Codec: Encode<T>,
{
    type Error = BoundedStateEncodeError<Codec::Error>;

    fn encode(&self, value: &T) -> Result<Bytes, Self::Error> {
        let bytes = self
            .codec
            .encode(value)
            .map_err(BoundedStateEncodeError::Encode)?;
        if let Some(limit) = self.max_state_bytes
            && bytes.len() > limit.get()
        {
            return Err(BoundedStateEncodeError::StateTooLarge {
                actual: bytes.len(),
                limit,
            });
        }
        Ok(bytes)
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum BoundedStateDecodeError<E> {
    #[error("{0}")]
    Decode(#[source] E),
    #[error(
        "stored projection checkpoint state size {actual} bytes exceeds configured max_state_bytes ({limit})"
    )]
    StateTooLarge { actual: usize, limit: NonZeroUsize },
}

impl<Codec, T> Decode<T> for BoundedStateCodec<Codec>
where
    Codec: Decode<T>,
{
    type Output<'a>
        = Codec::Output<'a>
    where
        Self: 'a;
    type Error = BoundedStateDecodeError<Codec::Error>;

    fn decode<'a>(
        &'a self,
        envelope: &'a PersistedEnvelope,
    ) -> Result<Self::Output<'a>, Self::Error> {
        if let Some(limit) = self.max_state_bytes
            && envelope.payload().len() > limit.get()
        {
            return Err(BoundedStateDecodeError::StateTooLarge {
                actual: envelope.payload().len(),
                limit,
            });
        }
        self.codec
            .decode(envelope)
            .map_err(BoundedStateDecodeError::Decode)
    }
}

/// Stores typed projection state through the application's bounded codec.
type StateStore<Backend, Codec> = CodecSnapshotStore<Store<Backend>, BoundedStateCodec<Codec>>;

/// Why a checkpoint of `P` could not be loaded.
type LoadError<P, Backend, Codec> =
    CheckpointError<
        <StateStore<Backend, Codec> as CheckpointStore<
            <P as Projector>::State,
            PositionOf<Backend>,
        >>::Error,
    >;

/// One loaded checkpoint and the state folded from it.
type LoadedProjection<P, Backend, Codec> = Projection<
    CheckpointId,
    Arc<P>,
    AfterEventTypes,
    StateStore<Backend, Codec>,
    PositionOf<Backend>,
>;

/// Extract any human-readable message from a caught panic payload (`Law 2`).
pub(crate) fn panic_detail(payload: &(dyn Any + Send)) -> Option<Arc<str>> {
    if let Some(message) = payload.downcast_ref::<&'static str>() {
        return Some(Arc::from(*message));
    }
    payload
        .downcast_ref::<String>()
        .map(|message| Arc::from(message.as_str()))
}

/// Everything a projection needs to load, or reload, its checkpoint.
pub(crate) struct ProjectionSource<P, Backend, Codec> {
    store: Store<Backend>,
    codec: Arc<Codec>,
    projector: Arc<P>,
    checkpoint: CheckpointId,
    streams: StreamSelection,
    schema_version: NonZeroU32,
    schema_policy: ProjectionSchemaPolicy,
    checkpoint_every: NonZeroU64,
    max_state_bytes: Option<NonZeroUsize>,
}

impl<P, Backend, Codec> ProjectionSource<P, Backend, Codec>
where
    P: Projector<State: Clone>,
    Backend: ProjectionBackend,
    Codec: ProjectionCodec<P>,
{
    pub(crate) fn new(
        store: Store<Backend>,
        codec: Arc<Codec>,
        hosting: ProjectionHosting<P>,
        checkpoint: CheckpointId,
        streams: StreamSelection,
    ) -> Self {
        let max_state_bytes = hosting.max_state_bytes_limit();
        Self {
            store,
            codec,
            projector: Arc::new(hosting.projector),
            checkpoint,
            streams,
            schema_version: hosting.schema_version,
            schema_policy: hosting.schema_policy,
            checkpoint_every: hosting.checkpoint_every,
            max_state_bytes,
        }
    }

    async fn load(
        &self,
        policy: ProjectionSchemaPolicy,
    ) -> Result<LoadedProjection<P, Backend, Codec>, ProjectionFailure> {
        let loaded = match (policy, self.load_stored().await) {
            (
                ProjectionSchemaPolicy::RebuildOnMismatch,
                Err(CheckpointError::Rejected(CheckpointRejection::SchemaMismatch { .. })),
            ) => match self.load_rebuild().await {
                // Another process finished the same rebuild in between.
                Err(CheckpointError::Rejected(CheckpointRejection::InvalidRebuild)) => {
                    self.load_stored().await
                }
                rebuilt => rebuilt,
            },
            (_, stored) => stored,
        };
        loaded.map_err(checkpoint_failure)
    }

    fn state_store(&self) -> StateStore<Backend, Codec> {
        CodecSnapshotStore::new(
            self.store.clone(),
            BoundedStateCodec {
                codec: Arc::clone(&self.codec),
                max_state_bytes: self.max_state_bytes,
            },
        )
    }

    async fn load_stored(
        &self,
    ) -> Result<LoadedProjection<P, Backend, Codec>, LoadError<P, Backend, Codec>> {
        Projection::load(
            self.checkpoint.clone(),
            Arc::clone(&self.projector),
            AfterEventTypes::new(&[]),
            self.state_store(),
            self.schema_version,
        )
        .await
    }

    async fn load_rebuild(
        &self,
    ) -> Result<LoadedProjection<P, Backend, Codec>, LoadError<P, Backend, Codec>> {
        Projection::rebuild(
            self.checkpoint.clone(),
            Arc::clone(&self.projector),
            AfterEventTypes::new(&[]),
            self.state_store(),
            self.schema_version,
        )
        .await
    }

    fn folds(
        &self,
        stream: &StreamKey,
        envelope: &PersistedEnvelope,
    ) -> Result<bool, ProjectionFailure> {
        if !self.streams.includes(stream) {
            return Ok(false);
        }
        let event_type = envelope.event_type();
        catch_unwind(AssertUnwindSafe(|| {
            self.projector.accepts(stream, event_type)
        }))
        .map_err(|payload| ProjectionFailure::panicked(&*payload))
    }

    fn decode(&self, envelope: &PersistedEnvelope) -> Result<Decoded<P::Event>, ProjectionFailure> {
        let decoded = catch_unwind(AssertUnwindSafe(|| {
            <Codec as Decode<P::Event>>::decode(&self.codec, envelope)
        }))
        .map_err(|payload| ProjectionFailure::panicked(&*payload))?;
        let event = decoded.map_err(ProjectionFailure::read_side)?;
        Ok(Decoded {
            event,
            version: envelope.version(),
            metadata: envelope.metadata_bytes(),
        })
    }
}

/// Which side a projection failed on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FailureOrigin {
    /// The store failed to read, wake or commit, or broke its ordering contract.
    Store,
    /// The projector, its codec or its checkpoint schema returned an error.
    /// Writes are unaffected and shutdown remains clean.
    ReadSideError,
    /// A projector or codec callback panicked. Writes are unaffected (the store
    /// is healthy), while shutdown reports the panic as an internal failure.
    ReadSidePanic,
}

/// Why a projection stopped, with its original cause.
#[derive(Debug)]
pub(crate) struct ProjectionFailure {
    pub(crate) origin: FailureOrigin,
    pub(crate) cause: SharedError,
}

impl ProjectionFailure {
    /// A projector or event-codec callback panicked.
    pub(crate) fn panicked(payload: &(dyn Any + Send)) -> Self {
        Self {
            origin: FailureOrigin::ReadSidePanic,
            cause: SharedError::new(FollowError::ProjectorPanicked(panic_detail(payload))),
        }
    }

    /// Another callback inside projection loading, checkpoint encoding/decoding,
    /// state cloning or log following panicked.
    pub(crate) fn worker_panicked(payload: &(dyn Any + Send)) -> Self {
        Self {
            origin: FailureOrigin::ReadSidePanic,
            cause: SharedError::new(FollowError::WorkerPanicked(panic_detail(payload))),
        }
    }

    fn store<Cause: core::error::Error + Send + Sync + 'static>(cause: Cause) -> Self {
        Self {
            origin: FailureOrigin::Store,
            cause: SharedError::new(cause),
        }
    }

    fn read_side<Cause: core::error::Error + Send + Sync + 'static>(cause: Cause) -> Self {
        Self {
            origin: FailureOrigin::ReadSideError,
            cause: SharedError::new(cause),
        }
    }
}

/// A failure Bombay itself detects while following the log.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum FollowError {
    SubscriptionEnded,
    PositionRegressed,
    FoldCountOverflow,
    ProjectorPanicked(Option<Arc<str>>),
    WorkerPanicked(Option<Arc<str>>),
}

impl fmt::Display for FollowError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SubscriptionEnded => {
                formatter.write_str("the store ended its subscription, which must stay open")
            }
            Self::PositionRegressed => {
                formatter.write_str("the store delivered a log position that did not increase")
            }
            Self::FoldCountOverflow => {
                formatter.write_str("the projection folded more events than a `u64` counts")
            }
            Self::ProjectorPanicked(Some(detail)) => {
                write!(formatter, "the projector panicked: {detail}")
            }
            Self::ProjectorPanicked(None) => formatter.write_str("the projector panicked"),
            Self::WorkerPanicked(Some(detail)) => {
                write!(formatter, "the projection worker panicked: {detail}")
            }
            Self::WorkerPanicked(None) => formatter.write_str("the projection worker panicked"),
        }
    }
}

impl core::error::Error for FollowError {}

/// Why one pass over the log ended early.
enum Interruption {
    /// Another writer replaced the checkpoint; the state must be reloaded.
    Conflict,
    Failed(ProjectionFailure),
}

impl From<ProjectionFailure> for Interruption {
    fn from(failure: ProjectionFailure) -> Self {
        Self::Failed(failure)
    }
}

fn checkpoint_failure<StoreError, EncodeError, DecodeError>(
    error: CheckpointError<CodecSnapshotStoreError<StoreError, EncodeError, DecodeError>>,
) -> ProjectionFailure
where
    StoreError: core::error::Error + Send + Sync + 'static,
    EncodeError: core::error::Error + Send + Sync + 'static,
    DecodeError: core::error::Error + Send + Sync + 'static,
{
    match error {
        CheckpointError::Store(CodecSnapshotStoreError::Store(cause)) => {
            ProjectionFailure::store(cause)
        }
        CheckpointError::Store(CodecSnapshotStoreError::Encode(cause)) => {
            ProjectionFailure::read_side(cause)
        }
        CheckpointError::Store(CodecSnapshotStoreError::Decode(cause)) => {
            ProjectionFailure::read_side(cause)
        }
        CheckpointError::Rejected(
            rejection @ (CheckpointRejection::NonIncreasingPosition
            | CheckpointRejection::RevisionOverflow),
        ) => ProjectionFailure::store(rejection),
        CheckpointError::Rejected(rejection) => ProjectionFailure::read_side(rejection),
        other => ProjectionFailure::read_side(other),
    }
}

fn interruption<ApplyError, StoreError, EncodeError, DecodeError>(
    error: ProjectionError<
        ApplyError,
        CodecSnapshotStoreError<StoreError, EncodeError, DecodeError>,
    >,
) -> Interruption
where
    ApplyError: core::error::Error + Send + Sync + 'static,
    StoreError: core::error::Error + Send + Sync + 'static,
    EncodeError: core::error::Error + Send + Sync + 'static,
    DecodeError: core::error::Error + Send + Sync + 'static,
{
    Interruption::Failed(match error {
        ProjectionError::Commit(CheckpointError::Rejected(CheckpointRejection::Conflict {
            ..
        })) => return Interruption::Conflict,
        ProjectionError::Commit(cause) => checkpoint_failure(cause),
        ProjectionError::Apply(cause) => ProjectionFailure::read_side(cause),
        ProjectionError::NonIncreasingPosition => {
            ProjectionFailure::store(FollowError::PositionRegressed)
        }
        other => ProjectionFailure::read_side(other),
    })
}

/// Shares what a projection publishes with its [`ProjectionRef`]s.
struct Publication<State> {
    writer: SnapshotWriter<ProjectionView<State>>,
    failure: Arc<OnceLock<SharedError>>,
}

impl<State> Publication<State> {
    /// Publish `status` over the last published state and count.
    fn mark(&self, status: ProjectionStatus) {
        let last = self.writer.load();
        self.writer.publish(ProjectionView {
            state: Arc::clone(&last.state),
            status,
            folded_count: last.folded_count,
        });
    }

    /// Record the first failure's cause, then publish `Failed`, so whoever
    /// reads the status also finds the cause.
    fn fail(&self, cause: SharedError) {
        let _first_cause_stays = self.failure.set(cause);
        self.mark(ProjectionStatus::Failed);
    }
}

/// How far [`ProjectionWorker::follow`] follows the log.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FollowGoal {
    /// Return once the backlog is folded and checkpointed.
    LiveTail,
    /// Keep following until asked to stop.
    StopRequest,
}

/// Why [`ProjectionWorker::follow`] returned without a failure.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FollowEnd {
    ReachedLiveTail,
    StopRequested,
}

/// One projection: its loaded state, its checkpoint and what it published.
pub(crate) struct ProjectionWorker<P, Backend, Codec>
where
    P: Projector<State: Clone>,
    Backend: ProjectionBackend,
    Codec: ProjectionCodec<P>,
{
    source: ProjectionSource<P, Backend, Codec>,
    projection: LoadedProjection<P, Backend, Codec>,
    publication: Publication<P::State>,
    status: ProjectionStatus,
    folded_count: u64,
    /// The published view lacks folded events.
    unpublished: bool,
    /// Events left, folded or skipped, before the next cadence checkpoint.
    until_checkpoint: NonZeroU64,
    /// Conflicts since the last checkpoint this worker wrote.
    conflicts: u32,
}

impl<P, Backend, Codec> ProjectionWorker<P, Backend, Codec>
where
    P: Projector<State: Clone>,
    Backend: ProjectionBackend,
    Codec: ProjectionCodec<P>,
{
    /// Load the stored checkpoint, or begin without one, cancelling promptly if
    /// `stop` resolves first.
    pub(crate) async fn open<Stop: Future<Output = ()> + Send>(
        source: ProjectionSource<P, Backend, Codec>,
        mut stop: Pin<&mut Stop>,
    ) -> Result<Option<Self>, ProjectionFailure> {
        let initial = catch_unwind(AssertUnwindSafe(|| source.projector.initial()))
            .map_err(|payload| ProjectionFailure::panicked(&*payload))?;
        let loaded = tokio::select! {
            biased;
            () = stop.as_mut() => return Ok(None),
            loaded = AssertUnwindSafe(source.load(source.schema_policy)).catch_unwind() => {
                loaded.map_err(|payload| ProjectionFailure::worker_panicked(&*payload))?
            }
        };
        let projection = loaded?;
        let Snapshot { writer, .. } = Snapshot::new(ProjectionView {
            state: Arc::new(initial),
            status: ProjectionStatus::CatchingUp,
            folded_count: 0,
        });
        Ok(Some(Self {
            until_checkpoint: source.checkpoint_every,
            source,
            projection,
            publication: Publication {
                writer,
                failure: Arc::new(OnceLock::new()),
            },
            status: ProjectionStatus::CatchingUp,
            folded_count: 0,
            unpublished: false,
            conflicts: 0,
        }))
    }

    pub(crate) fn reader(&self) -> ProjectionRef<P> {
        ProjectionRef {
            reader: self.publication.writer.reader(),
            failure: Arc::clone(&self.publication.failure),
        }
    }

    /// Follow the log to `goal`, reloading whenever another writer replaced
    /// the checkpoint. `stop` ends it early, after a final checkpoint.
    pub(crate) async fn follow<Stop: Future<Output = ()> + Send>(
        &mut self,
        goal: FollowGoal,
        mut stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, ProjectionFailure> {
        let followed = AssertUnwindSafe(self.follow_through_conflicts(goal, stop.as_mut()))
            .catch_unwind()
            .await
            .unwrap_or_else(|payload| Err(ProjectionFailure::worker_panicked(&*payload)));
        if let Err(failure) = &followed {
            if self.status == ProjectionStatus::Live
                && failure.origin != FailureOrigin::ReadSidePanic
            {
                let _best_effort = self.publish_folded();
            }
            self.publication.fail(failure.cause.clone());
        }
        followed
    }

    async fn follow_through_conflicts<Stop: Future<Output = ()> + Send>(
        &mut self,
        goal: FollowGoal,
        mut stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, ProjectionFailure> {
        // Only startup may discard a checkpoint of another schema: two running
        // processes with different schemas would rebuild over each other.
        let policy = match goal {
            FollowGoal::LiveTail => self.source.schema_policy,
            FollowGoal::StopRequest => ProjectionSchemaPolicy::FailClosed,
        };
        loop {
            match self.follow_once(goal, stop.as_mut()).await {
                Ok(end) => return Ok(end),
                Err(Interruption::Failed(failure)) => return Err(failure),
                Err(Interruption::Conflict) => {}
            }
            self.conflicts = self.conflicts.saturating_add(1);
            if self.status == ProjectionStatus::Live {
                self.status = ProjectionStatus::Reloading;
                self.publication.mark(self.status);
            }
            let backoff = OutboxRetryPolicy::standard().backoff_for_attempt(self.conflicts);
            tokio::select! {
                biased;
                () = stop.as_mut() => return Ok(FollowEnd::StopRequested),
                () = tokio::time::sleep(backoff) => {}
            }
            let reloaded = tokio::select! {
                biased;
                () = stop.as_mut() => return Ok(FollowEnd::StopRequested),
                loaded = self.source.load(policy) => loaded,
            };
            self.projection = reloaded?;
            self.until_checkpoint = self.source.checkpoint_every;
        }
    }

    /// Follow one subscription, then write the final checkpoint a stop request asks for.
    async fn follow_once<Stop: Future<Output = ()> + Send>(
        &mut self,
        goal: FollowGoal,
        stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, Interruption> {
        match self.follow_log(goal, stop).await? {
            // The subscription is closed by now: a read it left pending could otherwise be
            // handed the store's lock while the final checkpoint waits behind it.
            FollowEnd::StopRequested => self.stop().await,
            reached @ FollowEnd::ReachedLiveTail => Ok(reached),
        }
    }

    /// Follow one subscription, opened after the last observed position.
    async fn follow_log<Stop: Future<Output = ()> + Send>(
        &mut self,
        goal: FollowGoal,
        mut stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, Interruption> {
        let log = Subscription::new(&self.source.store)
            .subscribe_all(self.projection.observed())
            .map_err(ProjectionFailure::store)?;
        let mut log = pin!(log);
        loop {
            let first = tokio::select! {
                biased;
                () = stop.as_mut() => return Ok(FollowEnd::StopRequested),
                item = log.next() => item,
            };
            self.step_log_item(first).await?;
            let mut drained = 1;
            while drained < MAX_READY_BATCH {
                let Some(ready_item) = log.next().now_or_never() else {
                    break;
                };
                self.step_log_item(ready_item).await?;
                drained += 1;
            }
            if self.status == ProjectionStatus::Live {
                self.publish_folded()?;
                if goal == FollowGoal::LiveTail {
                    return Ok(FollowEnd::ReachedLiveTail);
                }
            }
            yield_now().await;
        }
    }

    async fn step_log_item(&mut self, item: NextLogItem<Backend>) -> Result<(), Interruption> {
        let Some(delivered) = item else {
            return Err(ProjectionFailure::store(FollowError::SubscriptionEnded).into());
        };
        match delivered.map_err(ProjectionFailure::store)? {
            Step::Event((position, stream, envelope)) => {
                self.observe(position, stream, envelope).await
            }
            Step::CaughtUp => self.catch_up().await,
        }
    }

    /// Fold or skip one event, then checkpoint when the cadence is due.
    async fn observe(
        &mut self,
        position: PositionOf<Backend>,
        stream: StreamKey,
        envelope: PersistedEnvelope,
    ) -> Result<(), Interruption> {
        if self.source.folds(&stream, &envelope)? {
            let decoded = self.source.decode(&envelope)?;
            // `AfterEventTypes::new(&[])` never triggers persistence inside
            // `advance`, so any panic inside `advance` originates in the
            // projector's `apply_attributed` / `apply` callback.
            let advanced = AssertUnwindSafe(self.projection.advance((position, stream, decoded)))
                .catch_unwind()
                .await
                .map_err(|payload| Interruption::from(ProjectionFailure::panicked(&*payload)))?;
            advanced.map_err(interruption)?;
            self.folded_count = self
                .folded_count
                .checked_add(1)
                .ok_or_else(|| ProjectionFailure::read_side(FollowError::FoldCountOverflow))?;
            self.unpublished = true;
        } else {
            self.projection
                .record_skipped(position)
                .map_err(interruption)?;
        }
        match self
            .until_checkpoint
            .get()
            .checked_sub(1)
            .and_then(NonZeroU64::new)
        {
            Some(left) => {
                self.until_checkpoint = left;
                Ok(())
            }
            None => self.write_checkpoint().await,
        }
    }

    /// The backlog is drained: checkpoint it before anyone reads it as live.
    async fn catch_up(&mut self) -> Result<(), Interruption> {
        if self.status != ProjectionStatus::Live {
            self.write_checkpoint().await?;
            self.status = ProjectionStatus::Live;
            self.unpublished = true;
        }
        Ok(())
    }

    async fn write_checkpoint(&mut self) -> Result<(), Interruption> {
        self.projection.flush().await.map_err(interruption)?;
        self.until_checkpoint = self.source.checkpoint_every;
        self.conflicts = 0;
        Ok(())
    }

    /// Write the final checkpoint. When another writer replaced it, that
    /// writer's checkpoint stands and the next start resumes from it.
    async fn stop(&mut self) -> Result<FollowEnd, Interruption> {
        match self.write_checkpoint().await {
            Ok(()) | Err(Interruption::Conflict) => Ok(FollowEnd::StopRequested),
            Err(failed) => Err(failed),
        }
    }

    fn publish_folded(&mut self) -> Result<(), ProjectionFailure> {
        if self.unpublished {
            let state = self
                .projection
                .state()
                .map_err(ProjectionFailure::read_side)?;
            let cloned = catch_unwind(AssertUnwindSafe(|| state.clone()))
                .map_err(|payload| ProjectionFailure::worker_panicked(&*payload))?;
            self.publication.writer.publish(ProjectionView {
                state: Arc::new(cloned),
                status: self.status,
                folded_count: self.folded_count,
            });
            self.unpublished = false;
        }
        Ok(())
    }
}
