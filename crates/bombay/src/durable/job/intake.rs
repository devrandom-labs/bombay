//! The one log follower that turns a queue's source events into rows.

use core::future::Future;
use core::marker::PhantomData;
use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use core::pin::Pin;
use core::time::Duration;
use std::sync::Arc;

use mnesis_store::checkpoint::{
    CheckpointHydrated, CheckpointMode, CheckpointStore, CheckpointWrite,
};
use mnesis_store::{AllWatermarkStore, PersistedEnvelope, Store, StreamKey};
use serde::Serialize;

use super::super::follow::{Setback, load_until_answered, store_backoff};
use super::super::namespace::StreamAddressing;
use super::super::projection::worker::{FollowError, ProjectionFailure};
use super::super::projection::{CheckpointId, ProjectionSchemaPolicy};
use super::super::projection_sink::LoadedCursor;
use super::super::saga::DurableStoreBackend;
use super::super::table_follower::{
    ConflictAnswer, FollowedTables, PlannedBatch, PlannedSlice, SkippedCheckpoint, TableFollower,
    TablePlan,
};
use super::super::table_projection::PreRebuildMask;
use super::change_plan::ChangePlan;
use super::draft::{NewJob, PreparedChange};
use super::queue::QueueAccess;
use super::recipient::INTAKE_SCHEMA;
use super::sources::{JobSources, LoggedEvent};
use crate::domain::durable::{KeyAdmission, KeyBudget, PersistentTimestamp, RetryPolicy};
use crate::ports::job::{EventOrigin, JobOrigin, JobQueueSchema};

/// How long a live intake keeps skipped positions to itself. A recipient waits at most
/// 200 ms for the stored checkpoint to pass its own last event.
const SKIPPED_LIMIT: Duration = Duration::from_millis(50);

/// Where a queue's intake begins when the store holds no checkpoint for it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IntakeStart {
    /// From the first event in the log.
    Beginning,
    /// From the log's head at the first start: earlier events yield no jobs.
    Head,
}

/// The changes one event asks for.
pub(crate) struct StagedChanges {
    stream: StreamKey,
    version: NonZeroU64,
    changes: Vec<PreparedChange>,
}

/// Plans the rows of one queue from the events of its sources.
pub(crate) struct IntakePlan<Q: JobQueueSchema, Sources, Codec> {
    pub(super) access: QueueAccess,
    pub(super) codec: Arc<Codec>,
    pub(super) sources: Sources,
    pub(super) partitions: Vec<StreamAddressing>,
    pub(super) budget: KeyBudget,
    pub(super) seed: u64,
    pub(super) schema: PhantomData<fn() -> Q>,
}

impl<Q: JobQueueSchema, Sources, Codec> IntakePlan<Q, Sources, Codec> {
    async fn plan_event(
        &self,
        plan: &mut ChangePlan,
        event: &StagedChanges,
        now: PersistentTimestamp,
    ) -> Result<(), Setback> {
        for (index, change) in (0_u32..).zip(&event.changes) {
            match change {
                PreparedChange::Cancel(key) => {
                    let _removed_or_absent = plan.cancel(key).await?;
                }
                PreparedChange::Enqueue(prepared) => {
                    let origin = EventOrigin::new(event.stream.as_bytes(), event.version, index);
                    let origin = JobOrigin::Event(origin);
                    let job = NewJob::new(&self.access.name, origin, prepared.clone());
                    let _created_or_known = plan.create(&job, now).await?;
                }
            }
        }
        Ok(())
    }
}

impl<Q, Sources, Codec> TablePlan for IntakePlan<Q, Sources, Codec>
where
    Q: JobQueueSchema<Payload: Serialize>,
    Sources: JobSources<Q, Codec>,
    Codec: Send + Sync + 'static,
{
    type Staged = StagedChanges;

    const SKIPPED: SkippedCheckpoint = SkippedCheckpoint::Within(SKIPPED_LIMIT);

    fn stage(
        &self,
        stream: StreamKey,
        envelope: &PersistedEnvelope,
    ) -> Result<Option<StagedChanges>, ProjectionFailure> {
        let owner = self
            .partitions
            .iter()
            .position(|partition| partition.entity_id_of(&stream).is_some());
        let Some(owner) = owner else {
            return Ok(None);
        };
        let event = LoggedEvent {
            codec: &*self.codec,
            stream: &stream,
            envelope,
        };
        let changes = self
            .sources
            .changes(owner, &event)?
            .into_iter()
            .map(|change| change.prepare(self.access.retry))
            .collect::<Result<Vec<_>, _>>()
            .map_err(ProjectionFailure::shared_read_side)?;
        if changes.is_empty() {
            return Ok(None);
        }
        let version = NonZeroU64::new(envelope.version().as_u64())
            .ok_or_else(|| ProjectionFailure::store(FollowError::PositionRegressed))?;
        Ok(Some(StagedChanges {
            stream,
            version,
            changes,
        }))
    }

    async fn plan(
        &self,
        events: &[StagedChanges],
        _mask: PreRebuildMask,
    ) -> Result<PlannedSlice, Setback> {
        let now = self.access.clock.now();
        let mut plan = ChangePlan::new(&self.access.table);
        // An event that needs more keys than the budget still commits, alone.
        let mut planned = NonZeroUsize::MIN;
        for (taken, event) in events.iter().enumerate() {
            plan.begin();
            self.plan_event(&mut plan, event, now).await?;
            let Some(before) = NonZeroUsize::new(taken) else {
                continue;
            };
            if self.budget.admit(plan.keys()) == KeyAdmission::Exceeds {
                plan.revert();
                break;
            }
            planned = before
                .checked_add(1)
                .ok_or_else(|| ProjectionFailure::read_side(FollowError::FoldCountOverflow))?;
        }
        let batches = plan
            .batch()?
            .map(|batch| PlannedBatch {
                table: self.access.table.table().clone(),
                batch,
            })
            .into_iter()
            .collect();
        Ok(PlannedSlice {
            events: planned,
            batches,
        })
    }

    fn after_conflict(&self, conflicts: NonZeroU32) -> ConflictAnswer {
        let policy = RetryPolicy::contention();
        if conflicts >= policy.max_attempts() {
            ConflictAnswer::GiveUp
        } else {
            ConflictAnswer::Replan(policy.delay(self.seed, conflicts))
        }
    }

    fn committed(&self) {
        self.access.table.changed().notify_one();
    }
}

/// The follower of one queue's sources.
pub(crate) type JobIntake<Q, Sources, Backend, Codec> =
    TableFollower<IntakePlan<Q, Sources, Codec>, Backend>;

/// Everything an intake is opened with.
pub(crate) struct JobIntakeSource<Q: JobQueueSchema, Sources, Backend, Codec> {
    pub(super) store: Store<Backend>,
    pub(super) checkpoint: CheckpointId,
    pub(super) start: Option<IntakeStart>,
    pub(super) plan: IntakePlan<Q, Sources, Codec>,
}

/// An intake whose checkpoint was read.
pub(crate) enum OpenedIntake<Q, Sources, Backend, Codec>
where
    Q: JobQueueSchema<Payload: Serialize>,
    Sources: JobSources<Q, Codec>,
    Backend: DurableStoreBackend,
    Codec: Send + Sync + 'static,
{
    /// The queue takes jobs from callers and state changes only.
    NoSources,
    /// The application is stopping.
    Stopped,
    Following(Box<JobIntake<Q, Sources, Backend, Codec>>),
}

/// Why an intake did not open.
#[derive(Debug)]
pub(crate) enum JobIntakeRefusal {
    /// The log already holds events, and the hosting does not say what to do about them.
    StartRequired,
    /// The stored checkpoint was written by an intake this binary cannot continue.
    Schema {
        stored: NonZeroU32,
        expected: NonZeroU32,
    },
    Failed(ProjectionFailure),
}

/// What the store says about where to begin.
enum Beginning<Position> {
    From(LoadedCursor<Position>),
    Refused(JobIntakeRefusal),
}

impl<Q, Sources, Backend, Codec> JobIntakeSource<Q, Sources, Backend, Codec>
where
    Q: JobQueueSchema<Payload: Serialize>,
    Sources: JobSources<Q, Codec>,
    Backend: DurableStoreBackend,
    Codec: Send + Sync + 'static,
{
    /// Decide where the intake begins, or return early when `stop` resolves.
    pub(crate) async fn open<Stop: Future<Output = ()> + Send>(
        self,
        stop: Pin<&mut Stop>,
    ) -> Result<OpenedIntake<Q, Sources, Backend, Codec>, JobIntakeRefusal> {
        if self.plan.partitions.is_empty() {
            return Ok(OpenedIntake::NoSources);
        }
        let mut backoff = store_backoff();
        let beginning = load_until_answered(|| self.beginning(), &mut backoff, stop)
            .await
            .map_err(JobIntakeRefusal::Failed)?;
        let cursor = match beginning {
            None => return Ok(OpenedIntake::Stopped),
            Some(Beginning::Refused(refusal)) => return Err(refusal),
            Some(Beginning::From(cursor)) => cursor,
        };
        let followed = FollowedTables {
            store: self.store,
            plan: self.plan,
            checkpoint: self.checkpoint,
            // Attempt counts, claims and callers' jobs are not in the log, so no
            // rebuild may clear the table.
            derived: Vec::new(),
            schema_version: INTAKE_SCHEMA,
            schema_policy: ProjectionSchemaPolicy::FailClosed,
        };
        Ok(OpenedIntake::Following(Box::new(TableFollower::resume(
            followed, cursor,
        ))))
    }

    async fn beginning(&self) -> Result<Beginning<Backend::AllPosition>, Setback> {
        let hydrated: CheckpointHydrated<Vec<u8>, Backend::AllPosition> = self
            .store
            .hydrate_checkpoint(&self.checkpoint, INTAKE_SCHEMA)
            .await
            .map_err(Setback::of_store)?;
        match hydrated {
            CheckpointHydrated::Found {
                revision, position, ..
            } => {
                return Ok(Beginning::From(LoadedCursor {
                    observed: Some(position),
                    expected_revision: Some(revision),
                    mode: CheckpointMode::Advance,
                }));
            }
            CheckpointHydrated::Stale { stored_schema, .. } => {
                return Ok(Beginning::Refused(JobIntakeRefusal::Schema {
                    stored: stored_schema,
                    expected: INTAKE_SCHEMA,
                }));
            }
            CheckpointHydrated::Absent => {}
        }
        let first_event = LoadedCursor {
            observed: None,
            expected_revision: None,
            mode: CheckpointMode::Advance,
        };
        if self.start == Some(IntakeStart::Beginning) {
            return Ok(Beginning::From(first_event));
        }
        let head = self
            .store
            .await_readable_head()
            .await
            .map_err(Setback::of_store)?;
        match (head, self.start) {
            (None, _) => Ok(Beginning::From(first_event)),
            (Some(_), None | Some(IntakeStart::Beginning)) => {
                Ok(Beginning::Refused(JobIntakeRefusal::StartRequired))
            }
            (Some(head), Some(IntakeStart::Head)) => self.begin_at(head).await.map(Beginning::From),
        }
    }

    /// Store `head` before anything is read, so that a crash does not change the answer.
    async fn begin_at(
        &self,
        head: Backend::AllPosition,
    ) -> Result<LoadedCursor<Backend::AllPosition>, Setback> {
        let no_state = Vec::new();
        let write = CheckpointWrite {
            position: head,
            schema_version: INTAKE_SCHEMA,
            state: &no_state,
            expected: None,
            mode: CheckpointMode::Advance,
        };
        let revision = self
            .store
            .commit_checkpoint(&self.checkpoint, write)
            .await
            .map_err(Setback::of_checkpoint)?;
        Ok(LoadedCursor {
            observed: Some(head),
            expected_revision: Some(revision),
            mode: CheckpointMode::Advance,
        })
    }
}
