//! Victim selection and exact idle passivation over a port with stated residency.

use core::future::{Future, ready};
use core::num::NonZeroUsize;
use core::time::Duration;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use behavior::Never;
use tokio::sync::{Notify, Semaphore};
use tokio::task::{JoinError, JoinHandle};
use tokio::time::{Instant, timeout};

use super::super::{
    Activated, AdmissionFailure, EntityRuntime, Eviction, FenceFailure, LocalEntityRuntime,
    Passivation, Residency,
};
use crate::entity::{ActivationId, DirectoryConfig, EntityId, EntityShutdown, RetirementMode};

#[derive(Default)]
struct Ledger {
    residency: Mutex<HashMap<u64, Residency>>,
    retired: Mutex<Vec<u64>>,
    delivering: Notify,
}

impl Ledger {
    fn state(&self, id: u64, residency: Residency) {
        self.residency
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, residency);
    }

    fn retired(&self) -> Vec<u64> {
        self.retired
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

struct Room {
    id: u64,
    ledger: Arc<Ledger>,
}

/// Rooms whose residency the test states. A delivery takes one door permit.
struct Lodgings {
    ledger: Arc<Ledger>,
    door: Arc<Semaphore>,
}

impl LocalEntityRuntime<u64, u64> for Lodgings {
    type Origin = ();
    type Endpoint = ();
    type Lease = Room;
    type ActivationError = Never;
    type Task = JoinHandle<()>;
    type TaskFailure = JoinError;
    type RetirementFailure = Never;

    fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) -> Self::Task {
        tokio::spawn(task)
    }

    async fn join(task: &mut Self::Task) -> Result<(), JoinError> {
        task.await
    }

    fn abort(task: &Self::Task) {
        task.abort();
    }

    fn residency(lease: &Room) -> Residency {
        lease
            .ledger
            .residency
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&lease.id)
            .copied()
            .unwrap_or(Residency::Busy)
    }

    fn activate(
        &self,
        id: EntityId<u64>,
        _: ActivationId,
    ) -> impl Future<Output = Result<Activated<(), Room>, Never>> + Send {
        ready(Ok(Activated {
            endpoint: (),
            lease: Room {
                id: id.into_inner(),
                ledger: Arc::clone(&self.ledger),
            },
        }))
    }

    fn activation_failed(&self, _: EntityId<u64>, _: ActivationId, error: Never) {
        match error {}
    }

    async fn deliver(&self, (): (), (): (), command: u64) -> Result<(), u64> {
        self.ledger.delivering.notify_one();
        match self.door.acquire().await {
            Ok(permit) => {
                permit.forget();
                Ok(())
            }
            Err(_closed) => Err(command),
        }
    }

    fn fence(&self, (): ()) -> impl Future<Output = Result<(), FenceFailure>> + Send {
        ready(Ok(()))
    }

    fn retire(
        &self,
        id: &EntityId<u64>,
        _: ActivationId,
        _: Room,
        _: RetirementMode,
    ) -> impl Future<Output = Result<(), Never>> + Send {
        self.ledger
            .retired
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(*id.get());
        ready(Ok(()))
    }
}

struct House {
    runtime: EntityRuntime<u64, u64, Lodgings>,
    ledger: Arc<Ledger>,
    door: Arc<Semaphore>,
}

impl House {
    fn new(shards: usize, open_doors: usize) -> Self {
        let ledger = Arc::new(Ledger::default());
        let door = Arc::new(Semaphore::new(open_doors));
        let config = DirectoryConfig::new(
            NonZeroUsize::new(shards).expect("at least one shard"),
            NonZeroUsize::MIN,
        )
        .expect("a power of two");
        Self {
            runtime: EntityRuntime::new(
                config,
                Lodgings {
                    ledger: Arc::clone(&ledger),
                    door: Arc::clone(&door),
                },
            ),
            ledger,
            door,
        }
    }

    async fn settle(&self) {
        self.runtime.inner.tasks.wait_idle().await;
    }

    async fn move_in(&self, id: u64, residency: Residency) {
        self.ledger.state(id, residency);
        let admitted = self.runtime.admit((), EntityId::new(id), id).await;
        assert!(matches!(admitted, Ok(())));
        self.settle().await;
    }

    fn activation(&self, id: u64) -> ActivationId {
        self.runtime
            .inner
            .directory
            .current_activation(&EntityId::new(id))
            .expect("the resident is active")
    }

    fn first_shard(&self, id: u64) -> Option<usize> {
        self.runtime
            .inner
            .directory
            .shards_from(&EntityId::new(id))
            .next()
    }
}

#[tokio::test(flavor = "current_thread")]
async fn evicts_the_longest_idle_resident_of_the_shard() {
    let house = House::new(1, Semaphore::MAX_PERMITS);
    let base = Instant::now();
    // The oldest idle resident is neither the first nor the last to move in,
    // and the busy one has no idle time at all.
    for (id, seconds) in [(1, 7), (2, 3), (3, 9), (4, 1), (5, 5), (6, 8)] {
        let since = base + Duration::from_secs(seconds);
        house.move_in(id, Residency::Idle { since }).await;
    }
    house.move_in(7, Residency::Busy).await;

    for _ in 0..3 {
        let eviction = house.runtime.inner.evict_idle(&EntityId::new(99));
        assert_eq!(eviction, Eviction::Begun);
        house.settle().await;
    }

    assert_eq!(house.ledger.retired(), [4, 2, 5]);
}

#[tokio::test(flavor = "current_thread")]
async fn eviction_looks_in_other_shards() {
    let house = House::new(8, Semaphore::MAX_PERMITS);
    house
        .move_in(
            1,
            Residency::Idle {
                since: Instant::now(),
            },
        )
        .await;
    let newcomer = (2..10_000)
        .find(|id| house.first_shard(*id) != house.first_shard(1))
        .expect("ten thousand keys do not share one of eight shards");

    let eviction = house.runtime.inner.evict_idle(&EntityId::new(newcomer));
    assert_eq!(eviction, Eviction::Begun);
    house.settle().await;

    assert_eq!(house.ledger.retired(), [1]);
}

#[tokio::test(flavor = "current_thread")]
async fn a_busy_resident_is_neither_chosen_nor_passivated() {
    let house = House::new(1, Semaphore::MAX_PERMITS);
    house.move_in(1, Residency::Busy).await;
    let id = EntityId::new(1);
    let activation = house.activation(1);

    let eviction = house.runtime.inner.evict_idle(&EntityId::new(2));
    assert_eq!(eviction, Eviction::NoneIdle);
    let refused = house.runtime.inner.passivate_if_idle(&id, activation);
    assert_eq!(refused, Passivation::Busy);
    house.settle().await;
    assert_eq!(house.ledger.retired(), Vec::<u64>::new());

    house.ledger.state(
        1,
        Residency::Idle {
            since: Instant::now(),
        },
    );
    let begun = house.runtime.inner.passivate_if_idle(&id, activation);
    assert_eq!(begun, Passivation::Begun);
    house.settle().await;
    assert_eq!(house.ledger.retired(), [1]);
}

#[tokio::test(flavor = "current_thread")]
async fn a_replaced_resident_is_not_passivated_for_its_predecessor() {
    let house = House::new(1, Semaphore::MAX_PERMITS);
    let idle = Residency::Idle {
        since: Instant::now(),
    };
    let id = EntityId::new(1);
    house.move_in(1, idle).await;
    let predecessor = house.activation(1);
    assert_eq!(house.runtime.passivate(&id), Passivation::Begun);
    house.settle().await;
    house.move_in(1, idle).await;

    let stale = house.runtime.inner.passivate_if_idle(&id, predecessor);

    assert_eq!(stale, Passivation::Superseded);
    house.settle().await;
    assert_eq!(house.ledger.retired(), [1]);
}

#[tokio::test(flavor = "current_thread")]
async fn a_command_on_its_way_keeps_its_resident() {
    let house = House::new(1, 1);
    house
        .move_in(
            1,
            Residency::Idle {
                since: Instant::now(),
            },
        )
        .await;
    house.ledger.delivering.notified().await;
    // The only door permit is spent, so this command waits outside.
    let runtime = house.runtime.clone();
    let waiting = tokio::spawn(async move { runtime.admit((), EntityId::new(1), 2).await });
    house.ledger.delivering.notified().await;

    let eviction = house.runtime.inner.evict_idle(&EntityId::new(9));
    assert_eq!(eviction, Eviction::NoneIdle);

    house.door.add_permits(1);
    let admitted = waiting.await.expect("the caller is not cancelled");
    assert!(matches!(admitted, Ok(())));
    house.settle().await;
    let eviction = house.runtime.inner.evict_idle(&EntityId::new(9));
    assert_eq!(eviction, Eviction::Begun);
}

#[tokio::test(flavor = "current_thread")]
async fn an_abandoned_delivery_answers_its_caller_as_unknown() {
    let house = House::new(1, 0);
    let runtime = house.runtime.clone();
    let waiting = tokio::spawn(async move { runtime.admit((), EntityId::new(1), 2).await });
    house.ledger.delivering.notified().await;

    let shutdown = house.runtime.abandon();

    assert!(matches!(shutdown, EntityShutdown::Abandoned { aborted: 1 }));
    let answer = timeout(Duration::from_secs(5), waiting)
        .await
        .expect("an abandoned caller is answered")
        .expect("the caller is not cancelled");
    assert!(matches!(answer, Err(AdmissionFailure::Abandoned)));
}
