//! `$all` log follower and atomic checkpoint + table committer for [`TableProjector`].

use core::future::Future;
use core::num::NonZeroU32;
use core::pin::{Pin, pin};
use std::collections::VecDeque;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use futures_util::{FutureExt, StreamExt};
use mnesis_store::checkpoint::{CheckpointMode, CheckpointRejection, CheckpointWrite};
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, ScanLimit, ScopedTableBatch, StateTableStore,
    TableBatch, TableBatchBuildError, TableError, TableRange, TableRejection,
};
use mnesis_store::{Step, Store, StreamKey, Subscription};
use tokio::task::yield_now;

use super::{
    DeclaredTableChannel, PreRebuildMask, ProjectionTables, TableProjectionBackend,
    TableProjectionCodec, TableProjectionHosting, TableProjector,
};
use crate::durable::error_cause::SharedError;
use crate::durable::projection::worker::{
    FailureOrigin, FollowEnd, FollowError, FollowGoal, ProjectionFailure,
};
use crate::durable::projection::{
    CheckpointId, ProjectionSchemaPolicy, ProjectionStatus, StreamSelection,
};
use crate::durable::projection_sink::{
    LIVE_SKIPPED_CHECKPOINT_CADENCE, LoadedCursor, LogItem, MAX_SINK_BATCH, NextLogStep,
    ProjectedEvent, ProjectionProgress, SinkPublication, SinkRef, accepts_stream_event,
    await_with_log, decode_stream_event, load_raw_cursor, next_log_step, sink_panicked,
};
use crate::local::outbox_relay::OutboxRetryPolicy;

const MAX_UNCHANGED_CONFLICT_RETRIES: u32 = 8;

#[derive(Debug, thiserror::Error)]
#[error(
    "projected state table `{table}` already contains persisted rows without a matching checkpoint for projection `{projection}`; bump `schema_version` with `ProjectionSchemaPolicy::RebuildOnMismatch` instead of renaming or re-filtering an existing table"
)]
struct UncheckpointedTableNotEmpty {
    projection: Box<str>,
    table: &'static str,
}

#[derive(Debug, thiserror::Error)]
#[error("table changeset contained mutations for an undeclared state table")]
struct UndeclaredTableInChangeset;

struct BuiltTableSlice {
    table_key: StreamKey,
    batch: TableBatch,
}

enum TableInterruption {
    CheckpointConflict,
    Failed(ProjectionFailure),
}

impl From<ProjectionFailure> for TableInterruption {
    fn from(failure: ProjectionFailure) -> Self {
        Self::Failed(failure)
    }
}

async fn verify_absent_tables_empty<Backend>(
    store: &Store<Backend>,
    checkpoint: &CheckpointId,
    schema_version: NonZeroU32,
    policy: ProjectionSchemaPolicy,
    channels: &[DeclaredTableChannel],
    mut cursor: LoadedCursor<Backend::AllPosition>,
) -> Result<LoadedCursor<Backend::AllPosition>, ProjectionFailure>
where
    Backend: TableProjectionBackend,
{
    if cursor.observed.is_some() || cursor.expected_revision.is_some() {
        return Ok(cursor);
    }
    let probe_limit = ScanLimit::new(1).expect("non-zero scan limit");
    for channel in channels {
        let page = store
            .scan_entries(&channel.key, &TableRange::all(), probe_limit)
            .await
            .map_err(|err| match err {
                TableError::Rejected(rejection) => ProjectionFailure {
                    origin: FailureOrigin::ReadSideError,
                    cause: SharedError::new(rejection),
                },
                TableError::Store(cause) => ProjectionFailure {
                    origin: FailureOrigin::Store,
                    cause: SharedError::new(cause),
                },
                other => ProjectionFailure {
                    origin: FailureOrigin::Store,
                    cause: SharedError::new(other),
                },
            })?;
        if !page.entries.is_empty() {
            // Re-check once in case a concurrent `SharedSingleCheckpoint` peer
            // committed the initial checkpoint atomically alongside those rows.
            cursor = load_raw_cursor(store, checkpoint, schema_version, policy).await?;
            if cursor.observed.is_some() || cursor.expected_revision.is_some() {
                return Ok(cursor);
            }
            return Err(ProjectionFailure {
                origin: FailureOrigin::ReadSideError,
                cause: SharedError::new(UncheckpointedTableNotEmpty {
                    projection: checkpoint.to_string().into_boxed_str(),
                    table: channel.schema_name,
                }),
            });
        }
    }
    Ok(cursor)
}

pub(crate) struct TableProjectionWorker<P, Backend, Codec>
where
    P: TableProjector,
    Backend: TableProjectionBackend,
    Codec: TableProjectionCodec<P>,
{
    store: Store<Backend>,
    codec: Arc<Codec>,
    projector: Arc<P>,
    checkpoint: CheckpointId,
    streams: StreamSelection,
    channels: Vec<DeclaredTableChannel>,
    schema_version: NonZeroU32,
    schema_policy: ProjectionSchemaPolicy,
    cursor: LoadedCursor<Backend::AllPosition>,
    mask: PreRebuildMask,
    last_seen_pos: Option<Backend::AllPosition>,
    skipped_since_checkpoint: u32,
    publication: SinkPublication<Backend::AllPosition>,
    status: ProjectionStatus,
    applied_events: u64,
    applied_batches: u64,
    conflicts: u32,
}

impl<P, Backend, Codec> TableProjectionWorker<P, Backend, Codec>
where
    P: TableProjector,
    Backend: TableProjectionBackend,
    Codec: TableProjectionCodec<P>,
{
    pub(crate) async fn open<Stop: Future<Output = ()> + Send>(
        store: Store<Backend>,
        codec: Arc<Codec>,
        hosting: TableProjectionHosting<P>,
        checkpoint: CheckpointId,
        streams: StreamSelection,
        channels: Vec<DeclaredTableChannel>,
        mut stop: Pin<&mut Stop>,
    ) -> Result<Option<Self>, ProjectionFailure> {
        let schema_version = hosting.schema_version;
        let schema_policy = hosting.schema_policy;
        let cursor = tokio::select! {
            biased;
            () = stop.as_mut() => return Ok(None),
            loaded = async {
                let initial = load_raw_cursor(&store, &checkpoint, schema_version, schema_policy).await?;
                verify_absent_tables_empty(
                    &store,
                    &checkpoint,
                    schema_version,
                    schema_policy,
                    &channels,
                    initial,
                )
                .await
            } => loaded?,
        };
        let mask = match cursor.mode {
            CheckpointMode::Rebuild => PreRebuildMask::Masked,
            CheckpointMode::Advance => PreRebuildMask::Live,
        };
        let last_seen_pos = cursor.observed;
        Ok(Some(Self {
            store,
            codec,
            projector: Arc::new(hosting.projector),
            checkpoint,
            streams,
            channels,
            schema_version,
            schema_policy,
            cursor,
            mask,
            last_seen_pos,
            skipped_since_checkpoint: 0,
            publication: SinkPublication::new(),
            status: ProjectionStatus::CatchingUp,
            applied_events: 0,
            applied_batches: 0,
            conflicts: 0,
        }))
    }

    pub(crate) fn reader(&self) -> SinkRef<P> {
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
                Err(TableInterruption::Failed(failure)) => return Err(failure),
                Err(TableInterruption::CheckpointConflict) => {}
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
                loaded = async {
                    let next = load_raw_cursor(&self.store, &self.checkpoint, self.schema_version, policy).await?;
                    verify_absent_tables_empty(
                        &self.store,
                        &self.checkpoint,
                        self.schema_version,
                        policy,
                        &self.channels,
                        next,
                    )
                    .await
                } => loaded,
            };
            self.cursor = reloaded?;
            self.mask = match self.cursor.mode {
                CheckpointMode::Rebuild => PreRebuildMask::Masked,
                CheckpointMode::Advance => PreRebuildMask::Live,
            };
            self.last_seen_pos = self.cursor.observed;
            self.skipped_since_checkpoint = 0;
        }
    }

    async fn follow_once<Stop: Future<Output = ()> + Send>(
        &mut self,
        goal: FollowGoal,
        stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, TableInterruption> {
        match self.follow_log(goal, stop).await? {
            // The subscription is dropped before the final checkpoint so a read it
            // left pending cannot hold the store's fair lock ahead of the write.
            // A checkpoint conflict at shutdown means a peer stored a newer cursor;
            // never propagate `CheckpointConflict` back to re-poll completed `stop`.
            FollowEnd::StopRequested => match self.commit_skipped_or_rebuild_clear().await {
                Ok(()) | Err(TableInterruption::CheckpointConflict) => Ok(FollowEnd::StopRequested),
                Err(err @ TableInterruption::Failed(_)) => Err(err),
            },
            reached @ FollowEnd::ReachedLiveTail => Ok(reached),
        }
    }

    async fn follow_log<Stop: Future<Output = ()> + Send>(
        &mut self,
        goal: FollowGoal,
        mut stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, TableInterruption> {
        let log = Subscription::new(&self.store)
            .subscribe_all(self.cursor.observed)
            .map_err(|cause| ProjectionFailure {
                origin: FailureOrigin::Store,
                cause: SharedError::new(cause),
            })?;
        let mut log = pin!(log);
        let mut buffered = VecDeque::new();
        let mut staged_events = Vec::new();
        let mut staged_positions = Vec::new();
        loop {
            let item = tokio::select! {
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
                item,
                log.as_mut(),
                &mut buffered,
                &mut staged_events,
                &mut staged_positions,
            )?;
            await_with_log(
                log.as_mut(),
                &mut buffered,
                self.flush_staged(&mut staged_events, &mut staged_positions),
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
        staged_events: &mut Vec<ProjectedEvent<P::Event>>,
        staged_positions: &mut Vec<Backend::AllPosition>,
    ) -> Result<bool, TableInterruption> {
        let mut saw_caught_up = false;
        self.collect_item(first, staged_events, staged_positions, &mut saw_caught_up)?;
        let mut drained = 1_usize;
        while drained < MAX_SINK_BATCH && staged_events.len() < MAX_SINK_BATCH && !saw_caught_up {
            let next_ready = buffered.pop_front().or_else(|| log.next().now_or_never());
            let Some(ready) = next_ready else {
                break;
            };
            self.collect_item(ready, staged_events, staged_positions, &mut saw_caught_up)?;
            drained += 1;
        }
        Ok(saw_caught_up)
    }

    async fn finish_iteration(&mut self, saw_caught_up: bool) -> Result<(), TableInterruption> {
        if saw_caught_up && self.status != ProjectionStatus::Live {
            self.commit_skipped_or_rebuild_clear().await?;
            self.status = ProjectionStatus::Live;
            self.publication.publish(self.progress());
        } else if self.cursor.mode == CheckpointMode::Rebuild
            || (self.status == ProjectionStatus::Live
                && self.skipped_since_checkpoint >= LIVE_SKIPPED_CHECKPOINT_CADENCE)
        {
            self.commit_skipped_or_rebuild_clear().await?;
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
        staged_events: &mut Vec<ProjectedEvent<P::Event>>,
        staged_positions: &mut Vec<Backend::AllPosition>,
        saw_caught_up: &mut bool,
    ) -> Result<(), TableInterruption> {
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
                let projector = &self.projector;
                if accepts_stream_event(&self.streams, &stream, &envelope, |s, et| {
                    projector.accepts(s, et)
                })? {
                    let event = decode_stream_event::<P::Event, Codec>(&self.codec, &envelope)?;
                    staged_positions.push(position);
                    staged_events.push(ProjectedEvent {
                        stream,
                        version: envelope.version(),
                        event_type: Box::from(envelope.event_type()),
                        event,
                    });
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

    async fn flush_staged(
        &mut self,
        staged_events: &mut Vec<ProjectedEvent<P::Event>>,
        staged_positions: &mut Vec<Backend::AllPosition>,
    ) -> Result<(), TableInterruption> {
        let mut offset = 0_usize;
        while offset < staged_events.len() {
            let remaining = staged_events.len() - offset;
            let mut slice_len = remaining;
            let mut table_conflicts = 0_u32;
            loop {
                let slice_end = offset + slice_len;
                let events = &staged_events[offset..slice_end];
                let target_pos = staged_positions[slice_end - 1];
                let built = match self.plan_and_build(events).await? {
                    Ok(built) => built,
                    Err(build_err) => {
                        // Halving handles `TooManyConditions`, `TooManyMutations`,
                        // and cross-event `DuplicateConditionKey` collisions inside
                        // a multi-event batch before failing on a single event.
                        if slice_len > 1 {
                            slice_len /= 2;
                            continue;
                        }
                        staged_events.clear();
                        staged_positions.clear();
                        return Err(ProjectionFailure {
                            origin: FailureOrigin::ReadSideError,
                            cause: SharedError::new(build_err),
                        }
                        .into());
                    }
                };
                match self.commit_slice(target_pos, &built).await {
                    Ok(()) => {
                        let committed_count = u64::try_from(slice_len).unwrap_or(u64::MAX);
                        self.applied_events = self
                            .applied_events
                            .checked_add(committed_count)
                            .ok_or_else(|| ProjectionFailure {
                                origin: FailureOrigin::ReadSideError,
                                cause: SharedError::new(FollowError::FoldCountOverflow),
                            })?;
                        self.applied_batches = self.applied_batches.saturating_add(1);
                        self.publication.publish(self.progress());
                        let progress = self.progress();
                        self.publication
                            .satisfy_reached(self.cursor.observed.as_ref(), progress);
                        offset = slice_end;
                        break;
                    }
                    Err(CommitSliceError::TableConflict(rejection)) => {
                        table_conflicts = table_conflicts.saturating_add(1);
                        if table_conflicts > MAX_UNCHANGED_CONFLICT_RETRIES {
                            staged_events.clear();
                            staged_positions.clear();
                            return Err(ProjectionFailure {
                                origin: FailureOrigin::ReadSideError,
                                cause: SharedError::new(rejection),
                            }
                            .into());
                        }
                        yield_now().await;
                    }
                    Err(CommitSliceError::Interruption(interruption)) => {
                        staged_events.clear();
                        staged_positions.clear();
                        return Err(interruption);
                    }
                }
            }
        }
        staged_events.clear();
        staged_positions.clear();
        Ok(())
    }

    async fn plan_and_build(
        &self,
        events: &[ProjectedEvent<P::Event>],
    ) -> Result<Result<Vec<BuiltTableSlice>, TableBatchBuildError>, TableInterruption> {
        let view = ProjectionTables::<P::Tables>::new(&self.channels, self.mask);
        let planned = AssertUnwindSafe(self.projector.plan_batch(&view, events))
            .catch_unwind()
            .await
            .map_err(|payload| TableInterruption::from(sink_panicked(&*payload)))?;
        if let Some(store_cause) = view.into_store_fault() {
            return Err(ProjectionFailure {
                origin: FailureOrigin::Store,
                cause: store_cause,
            }
            .into());
        }
        let changeset = planned.map_err(|cause| ProjectionFailure {
            origin: FailureOrigin::ReadSideError,
            cause: SharedError::new(cause),
        })?;
        let mut built = Vec::with_capacity(changeset.batches.len());
        for (type_id, builder) in changeset.batches {
            let Some(channel) = self.channels.iter().find(|entry| entry.type_id == type_id) else {
                return Err(ProjectionFailure {
                    origin: FailureOrigin::ReadSideError,
                    cause: SharedError::new(UndeclaredTableInChangeset),
                }
                .into());
            };
            if builder.conditions_len() == 0 && builder.mutations_len() == 0 {
                continue;
            }
            match builder.build() {
                Ok(batch) => built.push(BuiltTableSlice {
                    table_key: channel.key.clone(),
                    batch,
                }),
                Err(build_err) => return Ok(Err(build_err)),
            }
        }
        Ok(Ok(built))
    }

    async fn commit_skipped_or_rebuild_clear(&mut self) -> Result<(), TableInterruption> {
        let Some(pos) = self.last_seen_pos else {
            self.skipped_since_checkpoint = 0;
            return Ok(());
        };
        if self.cursor.mode != CheckpointMode::Rebuild && self.cursor.observed == Some(pos) {
            self.skipped_since_checkpoint = 0;
            return Ok(());
        }
        match self.commit_slice(pos, &[]).await {
            Ok(()) => Ok(()),
            Err(CommitSliceError::TableConflict(rejection)) => Err(ProjectionFailure {
                origin: FailureOrigin::ReadSideError,
                cause: SharedError::new(rejection),
            }
            .into()),
            Err(CommitSliceError::Interruption(interruption)) => Err(interruption),
        }
    }

    async fn commit_slice(
        &mut self,
        position: Backend::AllPosition,
        built: &[BuiltTableSlice],
    ) -> Result<(), CommitSliceError> {
        let empty = Vec::new();
        let write = CheckpointWrite {
            position,
            schema_version: self.schema_version,
            state: &empty,
            expected: self.cursor.expected_revision,
            mode: self.cursor.mode,
        };
        let clear_keys: Vec<&StreamKey> = if self.cursor.mode == CheckpointMode::Rebuild {
            self.channels.iter().map(|entry| &entry.key).collect()
        } else {
            Vec::new()
        };
        let scoped: Vec<ScopedTableBatch<'_>> = built
            .iter()
            .map(|slice| ScopedTableBatch {
                table: &slice.table_key,
                batch: &slice.batch,
            })
            .collect();
        match self
            .store
            .commit_checkpoint_with_tables(&self.checkpoint, write, &clear_keys, &scoped)
            .await
        {
            Ok(revision) => {
                self.cursor.observed = Some(position);
                self.cursor.expected_revision = Some(revision);
                self.cursor.mode = CheckpointMode::Advance;
                self.mask = PreRebuildMask::Live;
                self.skipped_since_checkpoint = 0;
                self.conflicts = 0;
                Ok(())
            }
            Err(AtomicCheckpointError::CheckpointRejected(CheckpointRejection::Conflict {
                ..
            })) => Err(CommitSliceError::Interruption(
                TableInterruption::CheckpointConflict,
            )),
            Err(AtomicCheckpointError::TableRejected {
                rejection: rejection @ TableRejection::Conflict { .. },
                ..
            }) => Err(CommitSliceError::TableConflict(rejection)),
            Err(AtomicCheckpointError::Store(cause)) => Err(CommitSliceError::Interruption(
                ProjectionFailure {
                    origin: FailureOrigin::Store,
                    cause: SharedError::new(cause),
                }
                .into(),
            )),
            Err(AtomicCheckpointError::CheckpointRejected(
                rejection @ (CheckpointRejection::NonIncreasingPosition
                | CheckpointRejection::RevisionOverflow),
            )) => Err(CommitSliceError::Interruption(
                ProjectionFailure {
                    origin: FailureOrigin::Store,
                    cause: SharedError::new(rejection),
                }
                .into(),
            )),
            Err(other) => Err(CommitSliceError::Interruption(
                ProjectionFailure {
                    origin: FailureOrigin::ReadSideError,
                    cause: SharedError::new(other),
                }
                .into(),
            )),
        }
    }
}

enum CommitSliceError {
    TableConflict(TableRejection),
    Interruption(TableInterruption),
}
