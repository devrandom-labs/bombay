//! Owned lifecycle and durable task-group tracking for one local entity family.

use core::mem;
#[cfg(feature = "durable")]
use core::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError};
#[cfg(feature = "durable")]
use tokio::sync::Semaphore;

use crate::observe::{Observation, Publisher, pair};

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
    #[cfg(feature = "durable")]
    jobs: Option<Arc<Semaphore>>,
}

enum EntityTaskState<Task, TaskFailure, Family, Retirement> {
    Open {
        active: usize,
        idle_epoch: Option<IdleEpoch>,
        tasks: Vec<EntityTaskRecord<Task, TaskFailure>>,
        shutdown: ShutdownClaimPhase,
        drain: FamilyDrainPhase<Family>,
        retired: Vec<Family>,
        retirements: Vec<Retirement>,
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
    Lifecycle(Task),
    #[cfg(feature = "durable")]
    Durable(Task),
    Joined,
    Failed(TaskFailure),
}

#[derive(Clone, Copy)]
pub(super) enum JoinPhase {
    Lifecycle,
    #[cfg(feature = "durable")]
    AfterRetirement,
}

pub(super) struct EntityShutdownClaim<Task, TaskFailure, Family, Retirement> {
    group: Arc<EntityTaskGroup<Task, TaskFailure, Family, Retirement>>,
    tasks: Vec<EntityTaskRecord<Task, TaskFailure>>,
}

pub(super) struct EntityTaskGuard<Task, TaskFailure, Family, Retirement> {
    group: Arc<EntityTaskGroup<Task, TaskFailure, Family, Retirement>>,
}

impl<Task, TaskFailure, Family, Retirement> EntityTaskGroup<Task, TaskFailure, Family, Retirement> {
    pub(super) fn new(#[cfg(feature = "durable")] capacity: Option<NonZeroUsize>) -> Self {
        Self {
            #[cfg(feature = "durable")]
            jobs: capacity.map(|capacity| Arc::new(Semaphore::new(capacity.get()))),
            state: Mutex::new(EntityTaskState::Open {
                active: 0,
                idle_epoch: None,
                tasks: Vec::new(),
                shutdown: ShutdownClaimPhase::Available,
                drain: FamilyDrainPhase::NotStarted,
                retired: Vec::new(),
                retirements: Vec::new(),
            }),
        }
    }

    #[cfg(feature = "durable")]
    pub(super) fn durable_permits(&self) -> Option<Arc<Semaphore>> {
        self.jobs.clone()
    }

    pub(super) fn begin(
        self: &Arc<Self>,
    ) -> EntityTaskGuard<Task, TaskFailure, Family, Retirement> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let EntityTaskState::Open {
            active, idle_epoch, ..
        } = &mut *state
        else {
            panic!("entity lifecycle task scheduled after family shutdown");
        };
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
                    })
                }
                ShutdownClaimPhase::Claimed => None,
            },
            EntityTaskState::Closed => None,
        }
    }

    pub(super) fn track(&self, task: Task) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let EntityTaskState::Open { tasks, .. } = &mut *state else {
            panic!("entity lifecycle task registered after family shutdown");
        };
        tasks.push(EntityTaskRecord::Lifecycle(task));
    }

    pub(super) async fn wait_idle(&self) {
        loop {
            let observation = {
                let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                match &*state {
                    EntityTaskState::Open { idle_epoch, .. } => {
                        idle_epoch.as_ref().map(|epoch| epoch.observation.clone())
                    }
                    EntityTaskState::Closed => None,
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
            let EntityTaskState::Open {
                active, idle_epoch, ..
            } = &mut *state
            else {
                panic!("entity lifecycle task completed after family shutdown");
            };
            *active = active
                .checked_sub(1)
                .expect("entity lifecycle task completed without registration");
            (*active == 0)
                .then(|| idle_epoch.take().map(|epoch| epoch.publisher))
                .flatten()
        };
        if let Some(publisher) = publisher {
            publisher.complete(());
        }
    }

    pub(super) fn retirement_failed(&self, retirement: Retirement) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let EntityTaskState::Open { retirements, .. } = &mut *state else {
            panic!("retirement failure returned after task owner closed");
        };
        retirements.push(retirement);
    }

    pub(super) fn retain_retired(&self, row: Family, matches: impl Fn(&Retirement) -> bool) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let EntityTaskState::Open {
            retired,
            retirements,
            ..
        } = &mut *state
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

    pub(super) fn complete(mut self) -> CompletedShutdown<Family, Retirement, TaskFailure> {
        let mut failures = Vec::new();
        for task in self.tasks.drain(..) {
            match task {
                EntityTaskRecord::Failed(failure) => failures.push(failure),
                EntityTaskRecord::Joined => {}
                EntityTaskRecord::Lifecycle(_) => panic!("unjoined lifecycle task at shutdown"),
                #[cfg(feature = "durable")]
                EntityTaskRecord::Durable(_) => panic!("unjoined durable job at shutdown"),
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

#[cfg(feature = "durable")]
impl<Family, Retirement>
    EntityTaskGroup<tokio::task::JoinHandle<()>, tokio::task::JoinError, Family, Retirement>
{
    pub(super) fn track_durable(&self, handle: tokio::task::JoinHandle<()>) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let EntityTaskState::Open { tasks, .. } = &mut *state else {
            panic!("durable job registered after family shutdown");
        };
        if let Some(index) = tasks.iter().position(
            |record| matches!(record, EntityTaskRecord::Durable(job) if job.is_finished()),
        ) {
            let EntityTaskRecord::Durable(job) = &mut tasks[index] else {
                panic!("the finished durable job remains owned by the family");
            };
            // A finished Tokio task can still yield on its cooperative budget.
            // Poll the borrowed handle so the family retains it on Pending.
            match futures_util::FutureExt::now_or_never(job) {
                Some(Ok(())) => drop(tasks.remove(index)),
                Some(Err(failure)) => tasks[index] = EntityTaskRecord::Failed(failure),
                None => {}
            }
        }
        tasks.push(EntityTaskRecord::Durable(handle));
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
    }
}

impl<Task, TaskFailure, Family, Retirement> Drop
    for EntityTaskGuard<Task, TaskFailure, Family, Retirement>
{
    fn drop(&mut self) {
        self.group.finish();
    }
}
