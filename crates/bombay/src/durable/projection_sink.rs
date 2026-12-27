//! Zero-RAM-bloat external projection sinks ([`App::projection_sink`](crate::App::projection_sink))
//! and shared `$all` log-following utilities.

mod publication;

use core::any::{Any, type_name};
use core::fmt;
use core::future::Future;
use core::num::NonZeroU32;
use core::pin::{Pin, pin};
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use futures_util::{FutureExt, StreamExt};
use mnesis::DomainEvent;
use mnesis_store::checkpoint::{
    CheckpointError, CheckpointHydrated, CheckpointMode, CheckpointRejection, CheckpointStore,
    CheckpointWrite,
};
use mnesis_store::inbox::PolicyInbox;
use mnesis_store::{
    AllWatermarkStore, Decode, OwningCodec, PersistedEnvelope, RawEventStore, Step, Store,
    StreamKey, Subscription, WakeSource,
};
use tokio::task::yield_now;

use super::error_cause::SharedError;
use super::mnesis_port::Streams;
use super::projection::worker::{
    FailureOrigin, FollowEnd, FollowError, FollowGoal, ProjectionFailure, panic_detail,
};
use super::projection::{
    CheckpointId, ProjectionOwner, ProjectionSchemaPolicy, ProjectionStatus,
    ProjectionStreamFilter, StreamSelection, UnsupportedFilter, push_framed, store_scoped_key,
};
use crate::local::outbox_relay::OutboxRetryPolicy;
use crate::ports::identity::ProtocolName;

pub(crate) use publication::SinkPublication;
pub use publication::{ProjectedEvent, ProjectionProgress, SinkCatchUpError, SinkRef};

const SINK_CHECKPOINT_PREFIX: &[u8] = b"bombay/durable/projection_sink/v1\0";
pub(crate) const MAX_SINK_BATCH: usize = 256;
pub(crate) const LIVE_SKIPPED_CHECKPOINT_CADENCE: u32 = 256;

pub(crate) type LogItem<Backend> = Result<
    Step<(
        <Backend as RawEventStore>::AllPosition,
        StreamKey,
        PersistedEnvelope,
    )>,
    <Backend as RawEventStore>::Error,
>;

pub(crate) type NextLogStep<Backend> = Option<LogItem<Backend>>;

pub(crate) async fn next_log_step<St: futures_util::Stream>(
    mut log: Pin<&mut St>,
    buffered: &mut VecDeque<Option<St::Item>>,
) -> Option<St::Item> {
    if let Some(item) = buffered.pop_front() {
        return item;
    }
    log.next().await
}

/// Await `fut` while driving an in-flight read on `log` so a pending subscription
/// poll queued ahead of `fut` on a fair store lock or bounded I/O queue releases it.
pub(crate) async fn await_with_log<St: futures_util::Stream, Fut: Future>(
    mut log: Pin<&mut St>,
    buffered: &mut VecDeque<Option<St::Item>>,
    fut: Fut,
) -> Fut::Output {
    let mut fut = pin!(fut);
    tokio::select! {
        biased;
        output = fut.as_mut() => output,
        item = log.next() => {
            buffered.push_back(item);
            fut.await
        }
    }
}

pub(crate) fn accepts_stream_event(
    streams: &StreamSelection,
    stream: &StreamKey,
    envelope: &PersistedEnvelope,
    accepts: impl FnOnce(&StreamKey, &str) -> bool,
) -> Result<bool, ProjectionFailure> {
    if !streams.includes(stream) {
        return Ok(false);
    }
    let event_type = envelope.event_type();
    catch_unwind(AssertUnwindSafe(|| accepts(stream, event_type)))
        .map_err(|payload| sink_panicked(&*payload))
}

pub(crate) fn decode_stream_event<Event, Codec>(
    codec: &Codec,
    envelope: &PersistedEnvelope,
) -> Result<Event, ProjectionFailure>
where
    Codec: OwningCodec<Event>,
{
    let decoded = catch_unwind(AssertUnwindSafe(|| {
        <Codec as Decode<Event>>::decode(codec, envelope)
    }))
    .map_err(|payload| sink_panicked(&*payload))?;
    decoded.map_err(|cause| ProjectionFailure {
        origin: FailureOrigin::ReadSideError,
        cause: SharedError::new(cause),
    })
}

/// External at-least-once event sink (e.g. Tantivy full-text index or external
/// analytics database) with `O(1)` RAM watermark custody.
///
/// A crash between [`Self::apply_batch`] and checkpoint commit replays the
/// batch on restart; implementations MUST deduplicate on
/// `(event.stream, event.version)`.
pub trait ProjectionSink: Send + Sync + 'static {
    /// Decoded domain event type consumed from `$all`.
    type Event: DomainEvent;
    /// Sink-side failure type (never trips store-fault escalation).
    type Error: core::error::Error + Send + Sync + 'static;

    /// Default checkpoint schema version; override or configure via
    /// [`ProjectionSinkHosting::schema_version`].
    const SCHEMA_VERSION: NonZeroU32 = NonZeroU32::MIN;

    /// Fast pre-decode filter on `(stream, event_type)`.
    fn accepts(&self, _stream: &StreamKey, _event_type: &str) -> bool {
        true
    }

    /// Durably apply a contiguous batch of accepted events to the external sink.
    fn apply_batch<'a>(
        &'a self,
        batch: &'a [ProjectedEvent<Self::Event>],
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'a;
}

/// Configuration of one external [`ProjectionSink`] for [`App::projection_sink`](crate::App::projection_sink).
pub struct ProjectionSinkHosting<S: ProjectionSink> {
    name: ProtocolName,
    owner: ProjectionOwner,
    sink: S,
    schema_version: NonZeroU32,
    schema_policy: ProjectionSchemaPolicy,
    stream_filter: ProjectionStreamFilter,
}

impl<S: ProjectionSink> ProjectionSinkHosting<S> {
    /// Host `sink` under durable checkpoint `name` owned by `owner`.
    #[must_use]
    pub const fn new(name: ProtocolName, owner: ProjectionOwner, sink: S) -> Self {
        Self {
            name,
            owner,
            sink,
            schema_version: S::SCHEMA_VERSION,
            schema_policy: ProjectionSchemaPolicy::FailClosed,
            stream_filter: ProjectionStreamFilter::StoreScope,
        }
    }

    /// Override the durable checkpoint schema version.
    #[must_use]
    pub const fn schema_version(mut self, version: NonZeroU32) -> Self {
        self.schema_version = version;
        self
    }

    /// Choose what startup does when a stored checkpoint has a different schema version.
    #[must_use]
    pub const fn on_schema_mismatch(mut self, policy: ProjectionSchemaPolicy) -> Self {
        self.schema_policy = policy;
        self
    }

    /// Select which streams of the store this sink reads.
    #[must_use]
    pub fn filter(mut self, filter: ProjectionStreamFilter) -> Self {
        self.stream_filter = filter;
        self
    }

    /// Durable checkpoint name.
    #[must_use]
    pub const fn name(&self) -> &ProtocolName {
        &self.name
    }

    /// Checkpoint owner.
    #[must_use]
    pub const fn owner(&self) -> &ProjectionOwner {
        &self.owner
    }

    pub(crate) fn checkpoint_id<Authority>(&self, streams: &Streams<Authority>) -> CheckpointId {
        let mut key = store_scoped_key(SINK_CHECKPOINT_PREFIX, streams);
        match &self.owner {
            ProjectionOwner::SingleProcess => key.push(0),
            ProjectionOwner::Replica(replica) => {
                key.push(1);
                push_framed(&mut key, replica.as_str().as_bytes());
            }
        }
        push_framed(&mut key, self.name.as_str().as_bytes());
        key.extend_from_slice(&self.stream_filter.fingerprint());
        CheckpointId::new(&self.name, key)
    }

    pub(crate) fn selection<Authority>(
        &self,
        streams: &Streams<Authority>,
    ) -> Result<StreamSelection, UnsupportedFilter> {
        self.stream_filter.resolve(streams)
    }
}

impl<S: ProjectionSink> fmt::Debug for ProjectionSinkHosting<S> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProjectionSinkHosting")
            .field("sink", &type_name::<S>())
            .field("name", &self.name)
            .field("owner", &self.owner)
            .field("schema_version", &self.schema_version)
            .field("schema_policy", &self.schema_policy)
            .field("stream_filter", &self.stream_filter)
            .finish()
    }
}

/// A store backend capable of hosting a [`ProjectionSink`].
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot host projection sinks",
    label = "expected a `PolicyInbox` backend with `WakeSource`, `AllWatermarkStore` and `CheckpointStore<Vec<u8>, AllPosition>`"
)]
pub trait ProjectionSinkBackend:
    PolicyInbox
    + RawEventStore<AllStream: Unpin>
    + AllWatermarkStore
    + WakeSource
    + CheckpointStore<Vec<u8>, <Self as RawEventStore>::AllPosition>
    + 'static
{
}

impl<Backend> ProjectionSinkBackend for Backend where
    Backend: PolicyInbox
        + RawEventStore<AllStream: Unpin>
        + AllWatermarkStore
        + WakeSource
        + CheckpointStore<Vec<u8>, <Backend as RawEventStore>::AllPosition>
        + 'static
{
}

/// A codec capable of decoding events for [`ProjectionSink`] `S`.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot decode the events of projection sink `{S}`"
)]
pub trait ProjectionSinkCodec<S: ProjectionSink>: OwningCodec<S::Event> {}

impl<S: ProjectionSink, Codec: OwningCodec<S::Event>> ProjectionSinkCodec<S> for Codec {}

pub(crate) struct LoadedCursor<Pos> {
    pub(crate) observed: Option<Pos>,
    pub(crate) expected_revision: Option<core::num::NonZeroU64>,
    pub(crate) mode: CheckpointMode,
}

pub(crate) async fn load_raw_cursor<Backend>(
    store: &Store<Backend>,
    checkpoint_id: &CheckpointId,
    schema_version: NonZeroU32,
    policy: ProjectionSchemaPolicy,
) -> Result<LoadedCursor<Backend::AllPosition>, ProjectionFailure>
where
    Backend: RawEventStore + CheckpointStore<Vec<u8>, <Backend as RawEventStore>::AllPosition>,
{
    let hydrated: CheckpointHydrated<Vec<u8>, Backend::AllPosition> = store
        .hydrate_checkpoint(checkpoint_id, schema_version)
        .await
        .map_err(|cause| ProjectionFailure {
            origin: FailureOrigin::Store,
            cause: SharedError::new(cause),
        })?;
    match hydrated {
        CheckpointHydrated::Absent => Ok(LoadedCursor {
            observed: None,
            expected_revision: None,
            mode: CheckpointMode::Advance,
        }),
        CheckpointHydrated::Found {
            revision, position, ..
        } => Ok(LoadedCursor {
            observed: Some(position),
            expected_revision: Some(revision),
            mode: CheckpointMode::Advance,
        }),
        CheckpointHydrated::Stale {
            revision,
            stored_schema,
        } => match policy {
            ProjectionSchemaPolicy::FailClosed => Err(ProjectionFailure {
                origin: FailureOrigin::ReadSideError,
                cause: SharedError::new(CheckpointRejection::SchemaMismatch {
                    stored: stored_schema,
                    requested: schema_version,
                }),
            }),
            ProjectionSchemaPolicy::RebuildOnMismatch => Ok(LoadedCursor {
                observed: None,
                expected_revision: Some(revision),
                mode: CheckpointMode::Rebuild,
            }),
        },
    }
}

pub(crate) fn raw_checkpoint_failure<StoreError>(
    error: CheckpointError<StoreError>,
) -> ProjectionFailure
where
    StoreError: core::error::Error + Send + Sync + 'static,
{
    match error {
        CheckpointError::Store(cause) => ProjectionFailure {
            origin: FailureOrigin::Store,
            cause: SharedError::new(cause),
        },
        CheckpointError::Rejected(
            rejection @ (CheckpointRejection::NonIncreasingPosition
            | CheckpointRejection::RevisionOverflow),
        ) => ProjectionFailure {
            origin: FailureOrigin::Store,
            cause: SharedError::new(rejection),
        },
        CheckpointError::Rejected(rejection) => ProjectionFailure {
            origin: FailureOrigin::ReadSideError,
            cause: SharedError::new(rejection),
        },
        other => ProjectionFailure {
            origin: FailureOrigin::ReadSideError,
            cause: SharedError::new(other),
        },
    }
}

pub(crate) fn sink_panicked(payload: &(dyn Any + Send)) -> ProjectionFailure {
    ProjectionFailure {
        origin: FailureOrigin::ReadSidePanic,
        cause: SharedError::new(FollowError::ProjectorPanicked(panic_detail(payload))),
    }
}

enum SinkInterruption {
    Conflict,
    Failed(ProjectionFailure),
}

impl From<ProjectionFailure> for SinkInterruption {
    fn from(failure: ProjectionFailure) -> Self {
        Self::Failed(failure)
    }
}

pub(crate) struct ProjectionSinkWorker<S, Backend, Codec>
where
    S: ProjectionSink,
    Backend: ProjectionSinkBackend,
    Codec: ProjectionSinkCodec<S>,
{
    store: Store<Backend>,
    codec: Arc<Codec>,
    sink: Arc<S>,
    checkpoint: CheckpointId,
    streams: StreamSelection,
    schema_version: NonZeroU32,
    schema_policy: ProjectionSchemaPolicy,
    cursor: LoadedCursor<Backend::AllPosition>,
    last_seen_pos: Option<Backend::AllPosition>,
    skipped_since_checkpoint: u32,
    publication: SinkPublication<Backend::AllPosition>,
    status: ProjectionStatus,
    applied_events: u64,
    applied_batches: u64,
    conflicts: u32,
}

impl<S, Backend, Codec> ProjectionSinkWorker<S, Backend, Codec>
where
    S: ProjectionSink,
    Backend: ProjectionSinkBackend,
    Codec: ProjectionSinkCodec<S>,
{
    pub(crate) async fn open<Stop: Future<Output = ()> + Send>(
        store: Store<Backend>,
        codec: Arc<Codec>,
        hosting: ProjectionSinkHosting<S>,
        checkpoint: CheckpointId,
        streams: StreamSelection,
        mut stop: Pin<&mut Stop>,
    ) -> Result<Option<Self>, ProjectionFailure> {
        let schema_version = hosting.schema_version;
        let schema_policy = hosting.schema_policy;
        let cursor = tokio::select! {
            biased;
            () = stop.as_mut() => return Ok(None),
            loaded = load_raw_cursor(&store, &checkpoint, schema_version, schema_policy) => loaded?,
        };
        let last_seen_pos = cursor.observed;
        Ok(Some(Self {
            store,
            codec,
            sink: Arc::new(hosting.sink),
            checkpoint,
            streams,
            schema_version,
            schema_policy,
            cursor,
            last_seen_pos,
            skipped_since_checkpoint: 0,
            publication: SinkPublication::new(),
            status: ProjectionStatus::CatchingUp,
            applied_events: 0,
            applied_batches: 0,
            conflicts: 0,
        }))
    }

    pub(crate) fn reader(&self) -> SinkRef<S> {
        self.publication.sink_ref()
    }

    const fn progress(&self) -> ProjectionProgress {
        ProjectionProgress {
            status: self.status,
            applied_events: self.applied_events,
            applied_batches: self.applied_batches,
        }
    }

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
            self.publication.fail(&failure.cause);
        }
        followed
    }

    async fn follow_through_conflicts<Stop: Future<Output = ()> + Send>(
        &mut self,
        goal: FollowGoal,
        mut stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, ProjectionFailure> {
        let policy = match goal {
            FollowGoal::LiveTail => self.schema_policy,
            FollowGoal::StopRequest => ProjectionSchemaPolicy::FailClosed,
        };
        loop {
            match self.follow_once(goal, stop.as_mut()).await {
                Ok(end) => return Ok(end),
                Err(SinkInterruption::Failed(failure)) => return Err(failure),
                Err(SinkInterruption::Conflict) => {}
            }
            self.conflicts = self.conflicts.saturating_add(1);
            if self.status == ProjectionStatus::Live {
                self.status = ProjectionStatus::Reloading;
                self.publication.publish(self.progress());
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
                loaded = load_raw_cursor(&self.store, &self.checkpoint, self.schema_version, policy) => loaded,
            };
            self.cursor = reloaded?;
            self.last_seen_pos = self.cursor.observed;
            self.skipped_since_checkpoint = 0;
        }
    }

    async fn follow_once<Stop: Future<Output = ()> + Send>(
        &mut self,
        goal: FollowGoal,
        stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, SinkInterruption> {
        match self.follow_log(goal, stop).await? {
            // The subscription is dropped before the final checkpoint so a read it
            // left pending cannot hold the store's fair lock ahead of the write.
            // A checkpoint conflict at shutdown means a peer stored a newer cursor;
            // never propagate `Conflict` back to re-poll the already-completed `stop`.
            FollowEnd::StopRequested => match self.checkpoint_skipped_if_needed().await {
                Ok(()) | Err(SinkInterruption::Conflict) => Ok(FollowEnd::StopRequested),
                Err(err @ SinkInterruption::Failed(_)) => Err(err),
            },
            reached @ FollowEnd::ReachedLiveTail => Ok(reached),
        }
    }

    async fn follow_log<Stop: Future<Output = ()> + Send>(
        &mut self,
        goal: FollowGoal,
        mut stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, SinkInterruption> {
        let log = Subscription::new(&self.store)
            .subscribe_all(self.cursor.observed)
            .map_err(|cause| ProjectionFailure {
                origin: FailureOrigin::Store,
                cause: SharedError::new(cause),
            })?;
        let mut log = pin!(log);
        let mut buffered = VecDeque::new();
        let mut batch = Vec::new();
        let mut batch_last_pos: Option<Backend::AllPosition> = None;
        loop {
            let first = tokio::select! {
                biased;
                () = stop.as_mut() => return Ok(FollowEnd::StopRequested),
                Some(reply) = self.publication.catch_up_rx.recv(),
                    if goal == FollowGoal::StopRequest && buffered.is_empty() =>
                {
                    let progress = self.progress();
                    await_with_log(
                        log.as_mut(),
                        &mut buffered,
                        self.publication.admit_waiter(
                            &self.store,
                            self.last_seen_pos.as_ref(),
                            progress,
                            reply,
                        ),
                    )
                    .await?;
                    continue;
                }
                item = next_log_step(log.as_mut(), &mut buffered) => item,
            };
            let saw_caught_up = self.drain_ready_batch(
                first,
                log.as_mut(),
                &mut buffered,
                &mut batch,
                &mut batch_last_pos,
            )?;
            await_with_log(
                log.as_mut(),
                &mut buffered,
                self.flush_batch(&mut batch, &mut batch_last_pos),
            )
            .await?;
            await_with_log(
                log.as_mut(),
                &mut buffered,
                self.finish_iteration(saw_caught_up),
            )
            .await?;
            if self.status == ProjectionStatus::Live && goal == FollowGoal::LiveTail {
                return Ok(FollowEnd::ReachedLiveTail);
            }
            yield_now().await;
        }
    }

    fn drain_ready_batch(
        &mut self,
        first: NextLogStep<Backend>,
        mut log: Pin<&mut impl futures_util::Stream<Item = LogItem<Backend>>>,
        buffered: &mut VecDeque<NextLogStep<Backend>>,
        batch: &mut Vec<ProjectedEvent<S::Event>>,
        batch_last_pos: &mut Option<Backend::AllPosition>,
    ) -> Result<bool, SinkInterruption> {
        let mut saw_caught_up = false;
        self.collect_item(first, batch, batch_last_pos, &mut saw_caught_up)?;
        let mut drained = 1_usize;
        while drained < MAX_SINK_BATCH && batch.len() < MAX_SINK_BATCH && !saw_caught_up {
            let next_ready = buffered.pop_front().or_else(|| log.next().now_or_never());
            let Some(ready) = next_ready else {
                break;
            };
            self.collect_item(ready, batch, batch_last_pos, &mut saw_caught_up)?;
            drained += 1;
        }
        Ok(saw_caught_up)
    }

    async fn finish_iteration(&mut self, saw_caught_up: bool) -> Result<(), SinkInterruption> {
        if saw_caught_up && self.status != ProjectionStatus::Live {
            self.checkpoint_skipped_if_needed().await?;
            self.status = ProjectionStatus::Live;
            self.publication.publish(self.progress());
        } else if self.status == ProjectionStatus::Live
            && self.skipped_since_checkpoint >= LIVE_SKIPPED_CHECKPOINT_CADENCE
        {
            self.checkpoint_skipped_if_needed().await?;
        }
        if self.publication.has_waiters() {
            let progress = self.progress();
            self.publication
                .satisfy_reached(self.last_seen_pos.as_ref(), progress);
        }
        Ok(())
    }

    fn collect_item(
        &mut self,
        item: NextLogStep<Backend>,
        batch: &mut Vec<ProjectedEvent<S::Event>>,
        batch_last_pos: &mut Option<Backend::AllPosition>,
        saw_caught_up: &mut bool,
    ) -> Result<(), SinkInterruption> {
        let Some(delivered) = item else {
            return Err(ProjectionFailure {
                origin: FailureOrigin::Store,
                cause: SharedError::new(FollowError::SubscriptionEnded),
            }
            .into());
        };
        match delivered.map_err(|cause| ProjectionFailure {
            origin: FailureOrigin::Store,
            cause: SharedError::new(cause),
        })? {
            Step::Event((position, stream, envelope)) => {
                if self
                    .last_seen_pos
                    .as_ref()
                    .is_some_and(|prev| position <= *prev)
                {
                    return Err(ProjectionFailure {
                        origin: FailureOrigin::Store,
                        cause: SharedError::new(FollowError::PositionRegressed),
                    }
                    .into());
                }
                self.last_seen_pos = Some(position);
                let sink = &self.sink;
                if accepts_stream_event(&self.streams, &stream, &envelope, |s, et| {
                    sink.accepts(s, et)
                })? {
                    let event = decode_stream_event::<S::Event, Codec>(&self.codec, &envelope)?;
                    batch.push(ProjectedEvent {
                        stream,
                        version: envelope.version(),
                        event_type: Box::from(envelope.event_type()),
                        event,
                    });
                    *batch_last_pos = Some(position);
                } else {
                    self.skipped_since_checkpoint = self.skipped_since_checkpoint.saturating_add(1);
                }
                Ok(())
            }
            Step::CaughtUp => {
                *saw_caught_up = true;
                Ok(())
            }
        }
    }

    async fn flush_batch(
        &mut self,
        batch: &mut Vec<ProjectedEvent<S::Event>>,
        batch_last_pos: &mut Option<Backend::AllPosition>,
    ) -> Result<(), SinkInterruption> {
        if batch.is_empty() {
            return Ok(());
        }
        let Some(target_pos) = batch_last_pos.take() else {
            batch.clear();
            return Ok(());
        };
        let applied = AssertUnwindSafe(self.sink.apply_batch(batch))
            .catch_unwind()
            .await
            .map_err(|payload| SinkInterruption::from(sink_panicked(&*payload)))?;
        applied.map_err(|cause| ProjectionFailure {
            origin: FailureOrigin::ReadSideError,
            cause: SharedError::new(cause),
        })?;
        self.save_cursor(target_pos).await?;
        let batch_len = u64::try_from(batch.len()).unwrap_or(u64::MAX);
        batch.clear();
        self.applied_events =
            self.applied_events
                .checked_add(batch_len)
                .ok_or_else(|| ProjectionFailure {
                    origin: FailureOrigin::ReadSideError,
                    cause: SharedError::new(FollowError::FoldCountOverflow),
                })?;
        self.applied_batches = self.applied_batches.saturating_add(1);
        self.publication.publish(self.progress());
        let progress = self.progress();
        self.publication
            .satisfy_reached(self.cursor.observed.as_ref(), progress);
        Ok(())
    }

    async fn checkpoint_skipped_if_needed(&mut self) -> Result<(), SinkInterruption> {
        if let Some(pos) = self.last_seen_pos
            && self.cursor.observed != Some(pos)
        {
            self.save_cursor(pos).await?;
        } else {
            self.skipped_since_checkpoint = 0;
        }
        Ok(())
    }

    async fn save_cursor(
        &mut self,
        position: Backend::AllPosition,
    ) -> Result<(), SinkInterruption> {
        let empty = Vec::new();
        let write = CheckpointWrite {
            position,
            schema_version: self.schema_version,
            state: &empty,
            expected: self.cursor.expected_revision,
            mode: self.cursor.mode,
        };
        match self.store.commit_checkpoint(&self.checkpoint, write).await {
            Ok(revision) => {
                self.cursor.observed = Some(position);
                self.cursor.expected_revision = Some(revision);
                self.cursor.mode = CheckpointMode::Advance;
                self.skipped_since_checkpoint = 0;
                self.conflicts = 0;
                Ok(())
            }
            Err(CheckpointError::Rejected(CheckpointRejection::Conflict { .. })) => {
                Err(SinkInterruption::Conflict)
            }
            Err(other) => Err(raw_checkpoint_failure(other).into()),
        }
    }
}
