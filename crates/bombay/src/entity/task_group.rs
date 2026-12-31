//! Owned lifecycle and durable task-group tracking for one local entity family.

use core::mem;
#[cfg(feature = "durable")]
use core::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError};
#[cfg(feature = "durable")]
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
#[cfg(feature = "durable")]
use tokio::task::{JoinError, JoinHandle};

use crate::observe::{Observation, Publisher, pair};

/// Fewer records than this are not worth looking through.
const MIN_REAPED_RECORDS: usize = 16;

struct IdleEpoch {
    publisher: Publisher<()>,
    observation: Observation<()>,
}

#[must_use = "completed family shutdown rows and task failures must be consumed"]
pub(super) struct CompletedShutdown<Family, Retirement, TaskFailure> {
    pub(super) represented: usize,
    pub(super) rows: Vec<Family>,
    pub(super) retirements: Vec<Retirement>,
    pub(super) failures: Vec<TaskFailure>,
}

pub(super) struct EntityTaskGroup<Task, TaskFailure, Family, Retirement> {
    state: Mutex<EntityTaskState<Task, TaskFailure, Family, Retirement>>,
    /// Ready once the family gave up on its tasks.
    abandoned: Observation<()>,
    #[cfg(feature = "durable")]
    jobs: Option<Arc<DurableJobs<Task, TaskFailure>>>,
}

/// The durable jobs of one family: how many may run, and who joins them.
///
/// Incarnations register here without naming the family's own types. Retiring an
/// incarnation can release what its job waits for, so shutdown joins these after
/// every lifecycle task.
#[cfg(feature = "durable")]
pub(super) struct DurableJobs<Task, TaskFailure> {
    permits: Arc<Semaphore>,
    state: Mutex<DurableJobsState<Task, TaskFailure>>,
}

#[cfg(feature = "durable")]
enum DurableJobsState<Task, TaskFailure> {
    Open(Vec<EntityTaskRecord<Task, TaskFailure>>),
    /// Kept only so that the jobs are destroyed with the family.
    Abandoned {
        _jobs: Vec<EntityTaskRecord<Task, TaskFailure>>,
    },
    Closed,
}

enum EntityTaskState<Task, TaskFailure, Family, Retirement> {
    Open {
        active: usize,
        idle_epoch: Option<IdleEpoch>,
        abandonment: Option<Publisher<()>>,
        tasks: Vec<EntityTaskRecord<Task, TaskFailure>>,
        /// How many records there may be before the finished ones are looked for.
        reap_above: usize,
        shutdown: ShutdownClaimPhase,
        drain: FamilyDrainPhase<Family>,
        retired: Vec<Family>,
        retirements: Vec<Retirement>,
    },
    /// The shutdown deadline passed. The remaining owners are kept only so that
    /// they are destroyed with the family, where a panicking destructor is caught.
    Abandoned {
        _tasks: Vec<EntityTaskRecord<Task, TaskFailure>>,
        _drain: FamilyDrainPhase<Family>,
        _retired: Vec<Family>,
        _retirements: Vec<Retirement>,
    },
    Closed,
}

enum ShutdownClaimPhase {
    Available,
    Claimed,
}

enum FamilyDrainPhase<Family> {
    NotStarted,
    Started {
        represented: usize,
        rows: Vec<Family>,
    },
}

pub(super) enum EntityTaskRecord<Task, TaskFailure> {
    Unjoined(Task),
    Joined,
    Failed(TaskFailure),
}

pub(super) struct EntityShutdownClaim<Task, TaskFailure, Family, Retirement> {
    group: Arc<EntityTaskGroup<Task, TaskFailure, Family, Retirement>>,
    tasks: Vec<EntityTaskRecord<Task, TaskFailure>>,
    #[cfg(feature = "durable")]
    jobs: Vec<EntityTaskRecord<Task, TaskFailure>>,
}

pub(super) struct EntityTaskGuard<Task, TaskFailure, Family, Retirement> {
    group: Arc<EntityTaskGroup<Task, TaskFailure, Family, Retirement>>,
}

impl<Task, TaskFailure, Family, Retirement> EntityTaskGroup<Task, TaskFailure, Family, Retirement> {
    pub(super) fn new(#[cfg(feature = "durable")] capacity: Option<NonZeroUsize>) -> Self {
        let (abandonment, abandoned) = pair();
        Self {
            abandoned,
            #[cfg(feature = "durable")]
            jobs: capacity.map(|capacity| Arc::new(DurableJobs::new(capacity))),
            state: Mutex::new(EntityTaskState::Open {
                active: 0,
                idle_epoch: None,
                abandonment: Some(abandonment),
                tasks: Vec::new(),
                reap_above: MIN_REAPED_RECORDS,
                shutdown: ShutdownClaimPhase::Available,
                drain: FamilyDrainPhase::NotStarted,
                retired: Vec::new(),
                retirements: Vec::new(),
            }),
        }
    }

    #[cfg(feature = "durable")]
    pub(super) fn durable_jobs(&self) -> Option<Arc<DurableJobs<Task, TaskFailure>>> {
        self.jobs.clone()
    }

    pub(super) fn begin(
        self: &Arc<Self>,
    ) -> EntityTaskGuard<Task, TaskFailure, Family, Retirement> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        match &mut *state {
            EntityTaskState::Open {
                active, idle_epoch, ..
            } => {
                if *active == 0 {
                    let (publisher, observation) = pair();
                    *idle_epoch = Some(IdleEpoch {
                        publisher,
                        observation,
                    });
                }
                *active = active
                    .checked_add(1)
                    .expect("entity lifecycle task count exhausted");
            }
            // An aborted task runs on to its next suspension point and can still
            // schedule another. `track` aborts that one too.
            EntityTaskState::Abandoned { .. } => {}
            EntityTaskState::Closed => {
                panic!("entity lifecycle task scheduled after family shutdown")
            }
        }
        EntityTaskGuard {
            group: Arc::clone(self),
        }
    }

    pub(super) fn claim(
        self: &Arc<Self>,
    ) -> Option<EntityShutdownClaim<Task, TaskFailure, Family, Retirement>> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        match &mut *state {
            EntityTaskState::Open { shutdown, .. } => match shutdown {
                ShutdownClaimPhase::Available => {
                    *shutdown = ShutdownClaimPhase::Claimed;
                    Some(EntityShutdownClaim {
                        group: Arc::clone(self),
                        tasks: Vec::new(),
                        #[cfg(feature = "durable")]
                        jobs: Vec::new(),
                    })
                }
                ShutdownClaimPhase::Claimed => None,
            },
            EntityTaskState::Abandoned { .. } | EntityTaskState::Closed => None,
        }
    }

    /// Own `task` until shutdown joins it, or `abort` it at once when the family
    /// was abandoned.
    pub(super) fn track(&self, task: Task, abort: impl FnOnce(&Task)) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        match &mut *state {
            EntityTaskState::Open { tasks, .. } => tasks.push(EntityTaskRecord::Unjoined(task)),
            EntityTaskState::Abandoned { .. } => {
                drop(state);
                abort(&task);
            }
            EntityTaskState::Closed => {
                panic!("entity lifecycle task registered after family shutdown")
            }
        }
    }

    /// Drop the records of tasks that ended well, and keep the failures of the others.
    ///
    /// `joined` is the result of a task that has ended. Only as many records as there were
    /// unfinished tasks are added between two looks, so each task costs a constant share.
    pub(super) fn reap(&self, joined: impl Fn(&mut Task) -> Option<Result<(), TaskFailure>>) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let EntityTaskState::Open {
            tasks, reap_above, ..
        } = &mut *state
        else {
            return;
        };
        if tasks.len() <= *reap_above {
            return;
        }
        tasks.retain_mut(|record| {
            let EntityTaskRecord::Unjoined(task) = record else {
                return matches!(record, EntityTaskRecord::Failed(_));
            };
            match joined(task) {
                None => true,
                Some(Ok(())) => false,
                Some(Err(failure)) => {
                    *record = EntityTaskRecord::Failed(failure);
                    true
                }
            }
        });
        *reap_above = tasks
            .len()
            .checked_mul(2)
            .map_or(usize::MAX, |twice| twice.max(MIN_REAPED_RECORDS));
    }

    /// Give up on every task that has not been joined: `abort` each one, and
    /// every task registered from now on. Returns how many were still owed a
    /// result, or `None` when shutdown already completed.
    ///
    /// Nothing is awaited, so what the aborted tasks had finished is unknown.
    pub(super) fn abandon(&self, abort: impl Fn(&Task)) -> Option<usize> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let EntityTaskState::Open {
            active,
            idle_epoch,
            abandonment,
            tasks,
            drain,
            retired,
            retirements,
            ..
        } = &mut *state
        else {
            return None;
        };
        // A finished lifecycle task has left `active` but keeps its record.
        let unjoined = *active;
        abort_unjoined(tasks, &abort);
        let idle_epoch = idle_epoch.take();
        let abandonment = abandonment.take();
        *state = EntityTaskState::Abandoned {
            _tasks: mem::take(tasks),
            _drain: mem::replace(drain, FamilyDrainPhase::NotStarted),
            _retired: mem::take(retired),
            _retirements: mem::take(retirements),
        };
        drop(state);
        if let Some(IdleEpoch { publisher, .. }) = idle_epoch {
            publisher.complete(());
        }
        #[cfg(feature = "durable")]
        let unjoined = self.jobs.as_ref().map_or(unjoined, |jobs| {
            unjoined
                .checked_add(jobs.abandon(&abort))
                .expect("live entity task count exhausted")
        });
        if let Some(publisher) = abandonment {
            publisher.complete(());
        }
        Some(unjoined)
    }

    /// Observe the family giving up on its tasks. A completed shutdown never does.
    ///
    /// A wait for something only a lifecycle task settles ends here instead of
    /// lasting forever once that task was aborted.
    pub(super) fn abandoned(&self) -> Observation<()> {
        self.abandoned.clone()
    }

    pub(super) async fn wait_idle(&self) {
        loop {
            let observation = {
                let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                match &*state {
                    EntityTaskState::Open { idle_epoch, .. } => {
                        idle_epoch.as_ref().map(|epoch| epoch.observation.clone())
                    }
                    EntityTaskState::Abandoned { .. } | EntityTaskState::Closed => None,
                }
            };
            let Some(observation) = observation else {
                return;
            };
            observation.await;
        }
    }

    fn finish(&self) {
        let publisher = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            match &mut *state {
                EntityTaskState::Open {
                    active, idle_epoch, ..
                } => {
                    *active = active
                        .checked_sub(1)
                        .expect("entity lifecycle task completed without registration");
                    (*active == 0)
                        .then(|| idle_epoch.take().map(|epoch| epoch.publisher))
                        .flatten()
                }
                EntityTaskState::Abandoned { .. } => None,
                EntityTaskState::Closed => {
                    panic!("entity lifecycle task completed after family shutdown")
                }
            }
        };
        if let Some(publisher) = publisher {
            publisher.complete(());
        }
    }

    pub(super) fn retirement_failed(&self, retirement: Retirement) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        match &mut *state {
            EntityTaskState::Open { retirements, .. }
            | EntityTaskState::Abandoned {
                _retirements: retirements,
                ..
            } => retirements.push(retirement),
            EntityTaskState::Closed => {
                panic!("retirement failure returned after task owner closed")
            }
        }
    }

    pub(super) fn retain_retired(&self, row: Family, matches: impl Fn(&Retirement) -> bool) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let (EntityTaskState::Open {
            retired,
            retirements,
            ..
        }
        | EntityTaskState::Abandoned {
            _retired: retired,
            _retirements: retirements,
            ..
        }) = &mut *state
        else {
            panic!("original family row removed after task owner closed");
        };
        // A successful live notification explicitly discharged its original key.
        // Only still-owned failure custody keeps a removed live row here.
        if retirements.iter().any(matches) {
            retired.push(row);
        }
    }

    fn close(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let EntityTaskState::Open {
            active,
            idle_epoch,
            tasks,
            shutdown,
            ..
        } = &*state
        else {
            return;
        };
        assert_eq!(*active, 0, "entity lifecycle tasks remain at shutdown");
        assert!(idle_epoch.is_none(), "idle entity epoch was not discharged");
        assert!(
            tasks.is_empty(),
            "entity lifecycle task handles remain at shutdown"
        );
        assert!(matches!(shutdown, ShutdownClaimPhase::Claimed));
        *state = EntityTaskState::Closed;
        drop(state);
        #[cfg(feature = "durable")]
        if let Some(jobs) = &self.jobs {
            jobs.close();
        }
    }
}

impl<Task, TaskFailure, Family, Retirement>
    EntityShutdownClaim<Task, TaskFailure, Family, Retirement>
{
    pub(super) fn record_drain(&self, take: impl FnOnce() -> Vec<Family>) {
        let mut state = self
            .group
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let EntityTaskState::Open { drain, .. } = &mut *state else {
            panic!("family drain requested after shutdown");
        };
        if matches!(drain, FamilyDrainPhase::NotStarted) {
            let rows = take();
            *drain = FamilyDrainPhase::Started {
                represented: rows.len(),
                rows,
            };
        }
    }

    pub(super) fn rows(&self, copy: impl Fn(&Family) -> Family) -> Vec<Family> {
        let state = self
            .group
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let EntityTaskState::Open {
            drain: FamilyDrainPhase::Started { rows, .. },
            ..
        } = &*state
        else {
            panic!("family rows requested before drain");
        };
        rows.iter().map(copy).collect()
    }

    pub(super) fn take_tasks(&mut self) -> &mut [EntityTaskRecord<Task, TaskFailure>] {
        let mut state = self
            .group
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let EntityTaskState::Open {
            tasks,
            shutdown: ShutdownClaimPhase::Claimed,
            ..
        } = &mut *state
        else {
            panic!("only the family shutdown claimant can take lifecycle tasks");
        };
        self.tasks.append(tasks);
        &mut self.tasks
    }

    #[cfg(feature = "durable")]
    pub(super) fn take_jobs(&mut self) -> &mut [EntityTaskRecord<Task, TaskFailure>] {
        if let Some(jobs) = &self.group.jobs {
            self.jobs.append(&mut jobs.take());
        }
        &mut self.jobs
    }

    pub(super) fn complete(mut self) -> CompletedShutdown<Family, Retirement, TaskFailure> {
        let mut failures = Vec::new();
        for task in self.tasks.drain(..) {
            match task {
                EntityTaskRecord::Failed(failure) => failures.push(failure),
                EntityTaskRecord::Joined => {}
                EntityTaskRecord::Unjoined(_) => panic!("unjoined lifecycle task at shutdown"),
            }
        }
        #[cfg(feature = "durable")]
        for job in self.jobs.drain(..) {
            match job {
                EntityTaskRecord::Failed(failure) => failures.push(failure),
                EntityTaskRecord::Joined => {}
                EntityTaskRecord::Unjoined(_) => panic!("unjoined durable job at shutdown"),
            }
        }
        let (represented, rows, retirements) = {
            let mut state = self
                .group
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let EntityTaskState::Open {
                drain,
                retired,
                retirements,
                ..
            } = &mut *state
            else {
                panic!("family shutdown completed twice");
            };
            let FamilyDrainPhase::Started {
                represented,
                mut rows,
            } = mem::replace(drain, FamilyDrainPhase::NotStarted)
            else {
                panic!("family shutdown without owned rows");
            };
            rows.append(retired);
            (represented, rows, mem::take(retirements))
        };
        self.group.close();
        CompletedShutdown {
            represented,
            rows,
            retirements,
            failures,
        }
    }
}

/// `abort` every task whose result nobody took yet and count them.
fn abort_unjoined<Task, TaskFailure>(
    records: &[EntityTaskRecord<Task, TaskFailure>],
    abort: &impl Fn(&Task),
) -> usize {
    records
        .iter()
        .filter_map(|record| match record {
            EntityTaskRecord::Unjoined(task) => Some(task),
            EntityTaskRecord::Joined | EntityTaskRecord::Failed(_) => None,
        })
        .inspect(|task| abort(task))
        .count()
}

#[cfg(feature = "durable")]
impl<Task, TaskFailure> DurableJobs<Task, TaskFailure> {
    fn new(capacity: NonZeroUsize) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(capacity.get())),
            state: Mutex::new(DurableJobsState::Open(Vec::new())),
        }
    }

    /// Room for one more job, or `None` while the family runs as many as it may.
    pub(super) fn reserve(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.permits).try_acquire_owned().ok()
    }

    fn take(&self) -> Vec<EntityTaskRecord<Task, TaskFailure>> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        match &mut *state {
            DurableJobsState::Open(jobs) => mem::take(jobs),
            DurableJobsState::Abandoned { .. } | DurableJobsState::Closed => Vec::new(),
        }
    }

    /// Return jobs a dropped shutdown claim had taken.
    fn restore(&self, mut claimed: Vec<EntityTaskRecord<Task, TaskFailure>>) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        match &mut *state {
            DurableJobsState::Open(jobs) | DurableJobsState::Abandoned { _jobs: jobs } => {
                jobs.append(&mut claimed);
            }
            DurableJobsState::Closed => {}
        }
    }

    fn abandon(&self, abort: &impl Fn(&Task)) -> usize {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let DurableJobsState::Open(jobs) = &mut *state else {
            return 0;
        };
        let unjoined = abort_unjoined(jobs, abort);
        *state = DurableJobsState::Abandoned {
            _jobs: mem::take(jobs),
        };
        unjoined
    }

    fn close(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let DurableJobsState::Open(jobs) = &*state {
            assert!(jobs.is_empty(), "durable job handles remain at shutdown");
        }
        *state = DurableJobsState::Closed;
    }
}

#[cfg(feature = "durable")]
impl DurableJobs<JoinHandle<()>, JoinError> {
    /// Own `job` until shutdown joins it, or abort it at once when the family was
    /// abandoned.
    pub(super) fn track(&self, job: JoinHandle<()>) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let jobs = match &mut *state {
            DurableJobsState::Open(jobs) => jobs,
            DurableJobsState::Abandoned { .. } => {
                drop(state);
                job.abort();
                return;
            }
            DurableJobsState::Closed => panic!("durable job registered after family shutdown"),
        };
        let finished = jobs.iter_mut().enumerate().find_map(|(index, record)| {
            let EntityTaskRecord::Unjoined(job) = record else {
                return None;
            };
            // A finished Tokio task can still yield on its cooperative budget.
            // Poll the borrowed handle so the family retains it on Pending.
            job.is_finished()
                .then(|| futures_util::FutureExt::now_or_never(job))
                .map(|joined| (index, joined))
        });
        match finished {
            Some((index, Some(Ok(())))) => drop(jobs.remove(index)),
            Some((index, Some(Err(failure)))) => jobs[index] = EntityTaskRecord::Failed(failure),
            Some((_, None)) | None => {}
        }
        jobs.push(EntityTaskRecord::Unjoined(job));
    }
}

impl<Task, TaskFailure, Family, Retirement> Drop
    for EntityShutdownClaim<Task, TaskFailure, Family, Retirement>
{
    fn drop(&mut self) {
        let mut state = self
            .group
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let EntityTaskState::Open {
            tasks, shutdown, ..
        } = &mut *state
        {
            tasks.append(&mut self.tasks);
            *shutdown = ShutdownClaimPhase::Available;
        }
        drop(state);
        #[cfg(feature = "durable")]
        if let Some(jobs) = &self.group.jobs {
            jobs.restore(mem::take(&mut self.jobs));
        }
    }
}

impl<Task, TaskFailure, Family, Retirement> Drop
    for EntityTaskGuard<Task, TaskFailure, Family, Retirement>
{
    fn drop(&mut self) {
        self.group.finish();
    }
}

#[cfg(all(test, not(bombay_entity_loom)))]
mod tests {
    use core::future::pending;
    use core::time::Duration;
    use std::sync::Arc;

    use tokio::sync::oneshot;
    use tokio::task::{JoinError, JoinHandle};
    use tokio::time::timeout;

    use super::EntityTaskGroup;

    type Group = EntityTaskGroup<JoinHandle<()>, JoinError, (), ()>;

    /// Track a task that never ends. The receiver resolves once it was destroyed.
    fn hang(group: &Arc<Group>) -> oneshot::Receiver<()> {
        let guard = group.begin();
        let (alive, destroyed) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _guard = guard;
            let _alive = alive;
            pending::<()>().await;
        });
        group.track(task, JoinHandle::abort);
        destroyed
    }

    #[tokio::test(flavor = "current_thread")]
    async fn task_spawned_after_abandon_is_aborted() {
        let group = Arc::new(Group::new(
            #[cfg(feature = "durable")]
            None,
        ));
        let early = hang(&group);
        assert_eq!(group.abandon(JoinHandle::abort), Some(1));
        let late = hang(&group);

        for destroyed in [early, late] {
            let ended = timeout(Duration::from_secs(5), destroyed).await;
            assert!(matches!(ended, Ok(Err(_))), "an abandoned task still runs");
        }
        group.wait_idle().await;
        assert!(group.claim().is_none());
        assert_eq!(group.abandon(JoinHandle::abort), None);
    }
}
