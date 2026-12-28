//! The one `$all` follower that commits table rows together with its checkpoint.
//!
//! A [`TablePlan`] decides which events matter and which rows they change. The
//! follower owns the subscription, the checkpoint and every retry.

use core::future::{Future, pending};
use core::num::{NonZeroU32, NonZeroUsize};
use core::pin::{Pin, pin};
use core::time::Duration;
use std::collections::VecDeque;
use std::panic::AssertUnwindSafe;

use futures_util::{FutureExt, Stream, StreamExt};
use mnesis_store::checkpoint::{CheckpointMode, CheckpointWrite};
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, ScanLimit, ScopedTableBatch, StateTableStore,
    TableBatch, TableBatchesError, TableError, TableRange, TableRejection,
};
use mnesis_store::{PersistedEnvelope, Step, Store, StoreError, StreamKey, Subscription};
use tokio::task::yield_now;
use tokio::time::{Instant, sleep, sleep_until};

use super::follow::{Paused, Setback, load_until_answered, pause, store_backoff};
use super::projection::worker::{FollowEnd, FollowError, FollowGoal, ProjectionFailure};
use super::projection::{CheckpointId, ProjectionSchemaPolicy, ProjectionStatus};
use super::projection_sink::{
    LIVE_SKIPPED_CHECKPOINT_CADENCE, LoadedCursor, LogItem, MAX_SINK_BATCH, NextLogStep,
    ProjectionProgress, SinkPublication, SinkRef, await_with_log, load_raw_cursor, next_log_step,
};
use super::retry::Backoff;
use super::table_projection::{DeclaredTableSpec, PreRebuildMask, TableProjectionBackend};

#[derive(Debug, thiserror::Error)]
#[error(
    "projected state table `{table}` already contains persisted rows without a matching checkpoint for projection `{projection}`; bump `schema_version` with `ProjectionSchemaPolicy::RebuildOnMismatch` instead of renaming or re-filtering an existing table"
)]
struct UncheckpointedTableNotEmpty {
    projection: Box<str>,
    table: &'static str,
}

/// When positions of skipped events reach the stored checkpoint of a live follower.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SkippedCheckpoint {
    /// Only once enough of them have accumulated.
    ByCount,
    /// Also once the oldest of them has waited this long, whether or not the log
    /// is quiet: someone is waiting for the checkpoint to pass a position.
    Within(Duration),
}

/// What to do about a slice whose table preconditions failed again.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ConflictAnswer {
    /// Plan the slice again after this pause.
    Replan(Duration),
    /// End the follower with the rejection.
    GiveUp,
}

/// One table's share of a planned slice.
pub(crate) struct PlannedBatch {
    pub(crate) table: StreamKey,
    pub(crate) batch: TableBatch,
}

/// The rows of the first `events` staged events, ready to commit.
pub(crate) struct PlannedSlice {
    pub(crate) events: NonZeroUsize,
    pub(crate) batches: Vec<PlannedBatch>,
}

/// Turns staged events into conditional table writes.
pub(crate) trait TablePlan: Send + Sync + 'static {
    type Staged: Send + Sync + 'static;

    const SKIPPED: SkippedCheckpoint;

    /// Decode one event, or `None` when this plan has no use for it.
    fn stage(
        &self,
        stream: StreamKey,
        envelope: &PersistedEnvelope,
    ) -> Result<Option<Self::Staged>, ProjectionFailure>;

    /// Plan a non-empty prefix of `events`, which is never empty itself.
    fn plan(
        &self,
        events: &[Self::Staged],
        mask: PreRebuildMask,
    ) -> impl Future<Output = Result<PlannedSlice, Setback>> + Send;

    /// `conflicts` commits in a row lost the race for the same slice.
    fn after_conflict(&self, conflicts: NonZeroU32) -> ConflictAnswer;

    /// A slice with rows was committed.
    fn committed(&self) {}
}

/// Everything a [`TableFollower`] is started with.
pub(crate) struct FollowedTables<Plan, Backend> {
    pub(crate) store: Store<Backend>,
    pub(crate) plan: Plan,
    pub(crate) checkpoint: CheckpointId,
    /// The tables whose every row this follower derives from the log. They are
    /// cleared by a rebuild and must be empty before the first checkpoint.
    pub(crate) derived: Vec<DeclaredTableSpec>,
    pub(crate) schema_version: NonZeroU32,
    pub(crate) schema_policy: ProjectionSchemaPolicy,
}

impl<Plan: TablePlan, Backend: TableProjectionBackend> FollowedTables<Plan, Backend> {
    pub(crate) async fn load(
        &self,
        policy: ProjectionSchemaPolicy,
    ) -> Result<LoadedCursor<Backend::AllPosition>, Setback> {
        let cursor = self.load_cursor(policy).await?;
        if cursor.expected_revision.is_some() {
            return Ok(cursor);
        }
        for table in &self.derived {
            if self.holds_rows(table).await? {
                // A peer sharing this checkpoint may have committed the first one,
                // together with those rows, in the meantime.
                let peer = self.load_cursor(policy).await?;
                if peer.expected_revision.is_some() {
                    return Ok(peer);
                }
                return Err(ProjectionFailure::read_side(UncheckpointedTableNotEmpty {
                    projection: self.checkpoint.to_string().into_boxed_str(),
                    table: table.schema_name,
                })
                .into());
            }
        }
        Ok(cursor)
    }

    async fn load_cursor(
        &self,
        policy: ProjectionSchemaPolicy,
    ) -> Result<LoadedCursor<Backend::AllPosition>, Setback> {
        load_raw_cursor(&self.store, &self.checkpoint, self.schema_version, policy).await
    }

    async fn holds_rows(&self, table: &DeclaredTableSpec) -> Result<bool, Setback> {
        let one = ScanLimit::new(1).map_err(ProjectionFailure::read_side)?;
        let probe = self
            .store
            .scan_entries(&table.key, &TableRange::all(), one)
            .await;
        match probe {
            Ok(page) => Ok(!page.entries.is_empty()),
            Err(TableError::NotApplied(_)) => Err(Setback::Refused),
            Err(TableError::Rejected(rejection)) => {
                Err(ProjectionFailure::read_side(rejection).into())
            }
            Err(TableError::Store(cause)) => Err(Setback::of_store(cause)),
            Err(unknown) => Err(ProjectionFailure::store(unknown).into()),
        }
    }
}

/// Events read but not yet committed, each with its position.
struct StagedEvents<Staged, Position> {
    events: Vec<Staged>,
    positions: Vec<Position>,
}

/// Where the log stood after the ready items were collected.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Collected {
    Items,
    CaughtUp,
}

enum CommitRefusal {
    Rows(TableRejection),
    Setback(Setback),
}

/// Follows `$all` and commits what its [`TablePlan`] derives from it.
pub(crate) struct TableFollower<Plan, Backend: TableProjectionBackend> {
    followed: FollowedTables<Plan, Backend>,
    cursor: LoadedCursor<Backend::AllPosition>,
    last_seen: Option<Backend::AllPosition>,
    skipped: u32,
    /// When the oldest skipped position not yet checkpointed was read.
    skipped_since: Option<Instant>,
    publication: SinkPublication<Backend::AllPosition>,
    progress: ProjectionProgress,
    backoff: Backoff,
}

impl<Plan: TablePlan, Backend: TableProjectionBackend> TableFollower<Plan, Backend> {
    /// Load the checkpoint, or return `None` when `stop` resolves first.
    pub(crate) async fn open_tables<Stop: Future<Output = ()> + Send>(
        followed: FollowedTables<Plan, Backend>,
        stop: Pin<&mut Stop>,
    ) -> Result<Option<Self>, ProjectionFailure> {
        let mut backoff = store_backoff();
        let loaded =
            load_until_answered(|| followed.load(followed.schema_policy), &mut backoff, stop)
                .await?;
        Ok(loaded.map(|cursor| Self::resume(followed, cursor)))
    }

    /// Follow from a checkpoint that was just read.
    pub(crate) fn resume(
        followed: FollowedTables<Plan, Backend>,
        cursor: LoadedCursor<Backend::AllPosition>,
    ) -> Self {
        Self {
            followed,
            last_seen: cursor.observed,
            cursor,
            skipped: 0,
            skipped_since: None,
            publication: SinkPublication::new(),
            progress: ProjectionProgress {
                status: ProjectionStatus::CatchingUp,
                applied_events: 0,
                applied_batches: 0,
            },
            backoff: store_backoff(),
        }
    }

    pub(crate) fn sink_ref<Reader>(&self) -> SinkRef<Reader> {
        self.publication.sink_ref()
    }

    pub(crate) async fn follow<Stop: Future<Output = ()> + Send>(
        &mut self,
        goal: FollowGoal,
        stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, ProjectionFailure> {
        let followed = AssertUnwindSafe(self.follow_through_setbacks(goal, stop))
            .catch_unwind()
            .await
            .unwrap_or_else(|payload| Err(ProjectionFailure::worker_panicked(&*payload)));
        if let Err(failure) = &followed {
            self.publication.fail(&failure.cause);
        }
        followed
    }

    async fn follow_through_setbacks<Stop: Future<Output = ()> + Send>(
        &mut self,
        goal: FollowGoal,
        mut stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, ProjectionFailure> {
        // Only startup may discard a checkpoint of another schema: two running
        // processes with different schemas would rebuild over each other.
        let policy = match goal {
            FollowGoal::LiveTail => self.followed.schema_policy,
            FollowGoal::StopRequest => ProjectionSchemaPolicy::FailClosed,
        };
        loop {
            match self.follow_once(goal, stop.as_mut()).await {
                Ok(end) => return Ok(end),
                Err(Setback::Failed(failure)) => return Err(failure),
                Err(Setback::Conflict | Setback::Refused) => {}
            }
            if self.progress.status == ProjectionStatus::Live {
                self.progress.status = ProjectionStatus::Reloading;
                self.publication.publish(self.progress);
            }
            if pause(&mut self.backoff, stop.as_mut()).await == Paused::StopRequested {
                return Ok(FollowEnd::StopRequested);
            }
            let followed = &self.followed;
            let reloaded =
                load_until_answered(|| followed.load(policy), &mut self.backoff, stop.as_mut())
                    .await?;
            let Some(cursor) = reloaded else {
                return Ok(FollowEnd::StopRequested);
            };
            self.cursor = cursor;
            self.last_seen = self.cursor.observed;
            self.forget_skips();
        }
    }

    async fn follow_once<Stop: Future<Output = ()> + Send>(
        &mut self,
        goal: FollowGoal,
        stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, Setback> {
        match self.follow_log(goal, stop).await? {
            // The subscription is dropped before the final checkpoint, so a read it
            // left pending cannot hold the store's fair lock ahead of the write.
            // `stop` has resolved and must not be polled again, so no setback that
            // asks for another pass may leave here.
            FollowEnd::StopRequested => match self.checkpoint_skips().await {
                Ok(()) | Err(Setback::Conflict | Setback::Refused) => Ok(FollowEnd::StopRequested),
                Err(failed @ Setback::Failed(_)) => Err(failed),
            },
            reached @ FollowEnd::ReachedLiveTail => Ok(reached),
        }
    }

    async fn follow_log<Stop: Future<Output = ()> + Send>(
        &mut self,
        goal: FollowGoal,
        mut stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, Setback> {
        let store = self.followed.store.clone();
        let log = Subscription::new(&store)
            .subscribe_all(self.cursor.observed)
            .map_err(Setback::of_store)?;
        let mut log = pin!(log);
        let mut buffered = VecDeque::new();
        let mut staged = StagedEvents {
            events: Vec::new(),
            positions: Vec::new(),
        };
        loop {
            let skips_due = self.skips_due();
            let item = tokio::select! {
                biased;
                () = stop.as_mut() => return Ok(FollowEnd::StopRequested),
                Some(reply) = self.publication.catch_up_rx.recv(),
                    if goal == FollowGoal::StopRequest && buffered.is_empty() =>
                {
                    let admitted = self.publication.admit_waiter(
                        &store,
                        self.last_seen.as_ref(),
                        self.progress,
                        reply,
                    );
                    await_with_log(log.as_mut(), &mut buffered, admitted).await?;
                    continue;
                }
                item = next_log_step(log.as_mut(), &mut buffered) => item,
                () = reached(skips_due) => {
                    await_with_log(log.as_mut(), &mut buffered, self.checkpoint_skips()).await?;
                    continue;
                }
            };
            let collected = self.collect_ready(item, log.as_mut(), &mut buffered, &mut staged)?;
            let flushed = await_with_log(
                log.as_mut(),
                &mut buffered,
                self.flush(&mut staged, stop.as_mut()),
            )
            .await?;
            if flushed == Paused::StopRequested {
                // The final checkpoint must not pass the events left uncommitted.
                self.last_seen = self.cursor.observed;
                return Ok(FollowEnd::StopRequested);
            }
            await_with_log(
                log.as_mut(),
                &mut buffered,
                self.finish_iteration(collected),
            )
            .await?;
            if self.progress.status == ProjectionStatus::Live && goal == FollowGoal::LiveTail {
                return Ok(FollowEnd::ReachedLiveTail);
            }
            yield_now().await;
        }
    }

    fn collect_ready(
        &mut self,
        first: NextLogStep<Backend>,
        mut log: Pin<&mut impl Stream<Item = LogItem<Backend>>>,
        buffered: &mut VecDeque<NextLogStep<Backend>>,
        staged: &mut StagedEvents<Plan::Staged, Backend::AllPosition>,
    ) -> Result<Collected, Setback> {
        let mut item = first;
        for _ in 0..MAX_SINK_BATCH {
            if self.collect_item(item, staged)? == Collected::CaughtUp {
                return Ok(Collected::CaughtUp);
            }
            let ready = buffered.pop_front().or_else(|| log.next().now_or_never());
            match ready {
                Some(next) => item = next,
                None => return Ok(Collected::Items),
            }
        }
        // The last item read has not been looked at yet.
        buffered.push_front(item);
        Ok(Collected::Items)
    }

    fn collect_item(
        &mut self,
        item: NextLogStep<Backend>,
        staged: &mut StagedEvents<Plan::Staged, Backend::AllPosition>,
    ) -> Result<Collected, Setback> {
        let Some(delivered) = item else {
            return Err(ProjectionFailure::store(FollowError::SubscriptionEnded).into());
        };
        let Step::Event((position, stream, envelope)) = delivered.map_err(Setback::of_store)?
        else {
            return Ok(Collected::CaughtUp);
        };
        if self.last_seen.is_some_and(|seen| position <= seen) {
            return Err(ProjectionFailure::store(FollowError::PositionRegressed).into());
        }
        let decoded = self.followed.plan.stage(stream, &envelope)?;
        self.last_seen = Some(position);
        if let Some(event) = decoded {
            staged.events.push(event);
            staged.positions.push(position);
        } else {
            self.skipped = self.skipped.checked_add(1).ok_or_else(count_overflow)?;
            let _oldest = self.skipped_since.get_or_insert_with(Instant::now);
        }
        Ok(Collected::Items)
    }

    /// Commit every staged event, slice by slice. A stop request during a pause
    /// leaves the rest uncommitted.
    async fn flush<Stop: Future<Output = ()> + Send>(
        &mut self,
        staged: &mut StagedEvents<Plan::Staged, Backend::AllPosition>,
        mut stop: Pin<&mut Stop>,
    ) -> Result<Paused, Setback> {
        let mut conflicts = 0_u32;
        while !staged.events.is_empty() {
            let slice = self.followed.plan.plan(&staged.events, self.mask()).await?;
            let events = slice.events.get();
            let Some(position) = slice
                .events
                .get()
                .checked_sub(1)
                .and_then(|last| staged.positions.get(last))
                .copied()
            else {
                return Err(ProjectionFailure::read_side(SliceOutOfRange { events }).into());
            };
            match self.commit(position, &slice.batches).await {
                Ok(()) => {
                    conflicts = 0;
                    drop(staged.events.drain(..events));
                    drop(staged.positions.drain(..events));
                    self.count_applied(events)?;
                    if !slice.batches.is_empty() {
                        self.followed.plan.committed();
                    }
                }
                Err(CommitRefusal::Setback(setback)) => return Err(setback),
                Err(CommitRefusal::Rows(rejection)) => {
                    let lost = conflicts
                        .checked_add(1)
                        .and_then(NonZeroU32::new)
                        .ok_or_else(count_overflow)?;
                    conflicts = lost.get();
                    let ConflictAnswer::Replan(delay) = self.followed.plan.after_conflict(lost)
                    else {
                        return Err(ProjectionFailure::read_side(rejection).into());
                    };
                    yield_now().await;
                    tokio::select! {
                        biased;
                        () = stop.as_mut() => return Ok(Paused::StopRequested),
                        () = sleep(delay) => {}
                    }
                }
            }
        }
        Ok(Paused::Elapsed)
    }

    fn count_applied(&mut self, events: usize) -> Result<(), ProjectionFailure> {
        self.progress.applied_events = u64::try_from(events)
            .ok()
            .and_then(|events| self.progress.applied_events.checked_add(events))
            .ok_or_else(count_overflow)?;
        self.progress.applied_batches = self
            .progress
            .applied_batches
            .checked_add(1)
            .ok_or_else(count_overflow)?;
        self.publication.publish(self.progress);
        self.publication
            .satisfy_reached(self.cursor.observed.as_ref(), self.progress);
        Ok(())
    }

    async fn finish_iteration(&mut self, collected: Collected) -> Result<(), Setback> {
        let live = self.progress.status == ProjectionStatus::Live;
        if collected == Collected::CaughtUp && !live {
            self.checkpoint_skips().await?;
            self.progress.status = ProjectionStatus::Live;
            self.publication.publish(self.progress);
        } else if self.cursor.mode == CheckpointMode::Rebuild || (live && self.skips_are_due()) {
            self.checkpoint_skips().await?;
        }
        if self.publication.has_waiters() {
            self.publication
                .satisfy_reached(self.last_seen.as_ref(), self.progress);
        }
        Ok(())
    }

    /// When the skipped positions must be stored, for a plan that sets a limit.
    fn skips_due(&self) -> Option<Instant> {
        let SkippedCheckpoint::Within(limit) = Plan::SKIPPED else {
            return None;
        };
        self.skipped_since
            .filter(|_| self.progress.status == ProjectionStatus::Live)
            .and_then(|since| since.checked_add(limit))
    }

    fn skips_are_due(&self) -> bool {
        self.skipped >= LIVE_SKIPPED_CHECKPOINT_CADENCE
            || self.skips_due().is_some_and(|due| due <= Instant::now())
    }

    const fn forget_skips(&mut self) {
        self.skipped = 0;
        self.skipped_since = None;
    }

    const fn mask(&self) -> PreRebuildMask {
        match self.cursor.mode {
            CheckpointMode::Rebuild => PreRebuildMask::Masked,
            CheckpointMode::Advance => PreRebuildMask::Live,
        }
    }

    /// Store the last position read, unless the checkpoint already covers it. The
    /// first write of a rebuild also clears the derived tables.
    async fn checkpoint_skips(&mut self) -> Result<(), Setback> {
        let Some(position) = self.last_seen.filter(|seen| {
            self.cursor.mode == CheckpointMode::Rebuild || self.cursor.observed != Some(*seen)
        }) else {
            self.forget_skips();
            return Ok(());
        };
        match self.commit(position, &[]).await {
            Ok(()) => Ok(()),
            Err(CommitRefusal::Setback(setback)) => Err(setback),
            Err(CommitRefusal::Rows(rejection)) => {
                Err(ProjectionFailure::read_side(rejection).into())
            }
        }
    }

    async fn commit(
        &mut self,
        position: Backend::AllPosition,
        batches: &[PlannedBatch],
    ) -> Result<(), CommitRefusal> {
        let no_state = Vec::new();
        let write = CheckpointWrite {
            position,
            schema_version: self.followed.schema_version,
            state: &no_state,
            expected: self.cursor.expected_revision,
            mode: self.cursor.mode,
        };
        let cleared: Vec<&StreamKey> = match self.cursor.mode {
            CheckpointMode::Rebuild => self.followed.derived.iter().map(|spec| &spec.key).collect(),
            CheckpointMode::Advance => Vec::new(),
        };
        let scoped: Vec<ScopedTableBatch<'_>> = batches
            .iter()
            .map(|planned| ScopedTableBatch {
                table: &planned.table,
                batch: &planned.batch,
            })
            .collect();
        let revision = self
            .followed
            .store
            .commit_checkpoint_with_tables(&self.followed.checkpoint, write, &cleared, &scoped)
            .await
            .map_err(CommitRefusal::from)?;
        self.cursor = LoadedCursor {
            observed: Some(position),
            expected_revision: Some(revision),
            mode: CheckpointMode::Advance,
        };
        // Positions skipped after this slice are still waiting for a checkpoint.
        if self.last_seen <= self.cursor.observed {
            self.forget_skips();
        }
        self.backoff.succeeded();
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
#[error("a table plan covered {events} events, more than were staged")]
struct SliceOutOfRange {
    events: usize,
}

fn count_overflow() -> ProjectionFailure {
    ProjectionFailure::read_side(FollowError::FoldCountOverflow)
}

async fn reached(due: Option<Instant>) {
    match due {
        Some(due) => sleep_until(due).await,
        None => pending().await,
    }
}

impl<E: StoreError> From<AtomicCheckpointError<E>> for CommitRefusal {
    fn from(error: AtomicCheckpointError<E>) -> Self {
        let tables = match error {
            AtomicCheckpointError::CheckpointRejected(rejection) => {
                return Self::Setback(Setback::of_rejection(rejection));
            }
            AtomicCheckpointError::Tables(tables) => tables,
            unknown => return Self::Setback(ProjectionFailure::store(unknown).into()),
        };
        Self::Setback(match tables {
            TableBatchesError::TableRejected {
                rejection: rejection @ TableRejection::Conflict { .. },
                ..
            } => return Self::Rows(rejection),
            TableBatchesError::NotApplied(_) => Setback::Refused,
            TableBatchesError::Store(cause) => Setback::of_store(cause),
            refused @ (TableBatchesError::DuplicateTable { .. }
            | TableBatchesError::TableRejected { .. }) => {
                ProjectionFailure::read_side(refused).into()
            }
            unknown => ProjectionFailure::store(unknown).into(),
        })
    }
}
