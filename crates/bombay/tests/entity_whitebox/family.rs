//! Eviction and deadline witnesses over installed native families.

use core::future::{pending, poll_fn};
use core::num::NonZeroUsize;
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;
use std::sync::{Arc, Mutex, PoisonError};

use behavior::{Actions, BehaviorActed, Never};
use behavior_actors::StopOnShutdown;
use tokio::runtime::Handle;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{Barrier, Notify, mpsc, oneshot};
use tokio::task::{JoinError, yield_now};
use tokio::time::{Instant, timeout};

use super::{
    EntityActivationError, EntityCapacity, EntityDefinition, InstalledEntityFamily,
    ResidentRetention,
};
use crate::ActorRetirementReport;
use crate::MailboxCapacity;
use crate::actors::ActorExt;
use crate::address::{ApplicationAddresses, MailAddr};
use crate::entity::bombay::EntityHost;
use crate::entity::durable::{
    Answer, DurableCall, DurableEntity, DurablePort, Progress, SessionUpdate, sealed,
};
use crate::entity::{
    ActivationId, AdmissionFailure, DirectoryConfig, EntityId, EntityShutdown, Refusal,
};
use crate::local::reply::correlate;
use crate::topology::AppSpaces;

const ORIGIN: MailAddr = MailAddr(97);
const PATIENCE: Duration = Duration::from_secs(10);
/// More entries than any test here logs.
const LOG: usize = 4_096;

/// Log `id`; a finished test no longer reads its logs.
fn log(entries: &mpsc::Sender<u64>, id: u64) {
    if let Err(TrySendError::Full(lost)) = entries.try_send(id) {
        panic!("the log has no room for {lost}");
    }
}

struct Guest {
    served: mpsc::Sender<u64>,
}

#[crate::actor]
impl Guest {
    fn receive(&mut self, value: u64) -> BehaviorActed<Self> {
        self.served
            .try_send(value)
            .expect("the test keeps the served log open and roomy");
        Ok(Actions::cont())
    }
}

/// Whether a guest's room ever becomes ready.
enum Arrival {
    Prompt,
    Never,
}

struct Inn {
    arrival: Arrival,
    served: mpsc::Sender<u64>,
    hydrated: mpsc::Sender<u64>,
    retired: mpsc::Sender<u64>,
    /// Closed when the hydration that took it is destroyed.
    hydrating: Mutex<Option<oneshot::Sender<()>>>,
    refused: Mutex<Vec<EntityActivationError<Never, StopOnShutdown<Guest>>>>,
}

impl EntityDefinition for Inn {
    type Id = u64;
    type Behavior = StopOnShutdown<Guest>;
    type HydrationError = Never;

    async fn hydrate(&self, id: EntityId<u64>) -> Result<Self::Behavior, Never> {
        let _hydrating = self
            .hydrating
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        log(&self.hydrated, id.into_inner());
        match self.arrival {
            Arrival::Prompt => {}
            Arrival::Never => pending::<()>().await,
        }
        Ok(Guest {
            served: self.served.clone(),
        }
        .stop_on_shutdown())
    }

    fn activation_failed(
        &self,
        _: EntityId<u64>,
        _: ActivationId,
        failure: EntityActivationError<Never, Self::Behavior>,
    ) {
        self.refused
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(failure);
    }

    fn retired(
        &self,
        id: &EntityId<u64>,
        _: ActivationId,
        _: Result<(), JoinError>,
        _: ActorRetirementReport,
    ) {
        log(&self.retired, *id.get());
    }
}

struct Stay {
    family: InstalledEntityFamily<Inn>,
    served: mpsc::Receiver<u64>,
    hydrated: mpsc::Receiver<u64>,
    retired: mpsc::Receiver<u64>,
    hydration_ended: oneshot::Receiver<()>,
}

fn install<D: EntityDefinition>(
    definition: D,
    capacity: EntityCapacity,
) -> InstalledEntityFamily<D> {
    InstalledEntityFamily::install(
        definition,
        DirectoryConfig::new(NonZeroUsize::MIN, NonZeroUsize::MIN).expect("one shard"),
        capacity,
        Arc::new(AppSpaces::default()),
        &EntityHost {
            allocations: ApplicationAddresses::new(),
            executor: Handle::current(),
            mailbox_capacity: MailboxCapacity::default(),
            identity: None,
        },
    )
}

fn rooms(residents: usize) -> EntityCapacity {
    EntityCapacity::new(
        NonZeroUsize::MIN,
        NonZeroUsize::new(residents).expect("at least one resident"),
    )
    .expect("a small capacity")
}

impl Stay {
    fn new(arrival: Arrival, capacity: EntityCapacity) -> Self {
        let (served_tx, served) = mpsc::channel(LOG);
        let (hydrated_tx, hydrated) = mpsc::channel(LOG);
        let (retired_tx, retired) = mpsc::channel(LOG);
        let (hydrating, hydration_ended) = oneshot::channel();
        let inn = Inn {
            arrival,
            served: served_tx,
            hydrated: hydrated_tx,
            retired: retired_tx,
            hydrating: Mutex::new(Some(hydrating)),
            refused: Mutex::new(Vec::new()),
        };
        Self {
            family: install(inn, capacity),
            served,
            hydrated,
            retired,
            hydration_ended,
        }
    }

    async fn admit(&self, id: u64) -> Result<(), AdmissionFailure<u64>> {
        self.family
            .entities()
            .entity(id)
            .admit_from(ORIGIN, id)
            .await
    }

    /// Admit `id` and wait until its resident has nothing left to do.
    async fn visit(&self, id: u64) {
        assert!(matches!(self.admit(id).await, Ok(())));
        let settled = self.family.entities().barrier(&EntityId::new(id)).await;
        assert_eq!(settled, Ok(()));
        // Let the resident wait for its next message, and the clock move on.
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn full_family_of_idle_residents_admits_a_new_key() {
    let mut stay = Stay::new(Arrival::Prompt, rooms(2));
    stay.visit(1).await;
    stay.visit(2).await;

    stay.visit(3).await;

    assert_eq!(stay.retired.recv().await, Some(1));
    let metrics = stay.family.metrics.snapshot();
    assert_eq!(metrics.evicted_idle, 1);
    assert_eq!(metrics.capacity_refusals, 0);
    assert_eq!(metrics.residents, 2);
}

#[tokio::test(flavor = "current_thread")]
async fn refuse_when_full_keeps_every_idle_resident() {
    let capacity = rooms(1).with_retention(ResidentRetention::RefuseWhenFull);
    let mut stay = Stay::new(Arrival::Prompt, capacity);
    stay.visit(1).await;

    let refused = stay.admit(2).await;

    assert!(matches!(
        refused,
        Err(AdmissionFailure::Refused {
            command: 2,
            reason: Refusal::Unavailable,
        })
    ));
    assert!(stay.retired.try_recv().is_err());
    let metrics = stay.family.metrics.snapshot();
    assert_eq!(metrics.evicted_idle, 0);
    assert_eq!(metrics.capacity_refusals, 1);
}

#[tokio::test(flavor = "current_thread")]
async fn evictor_gets_the_freed_slot() {
    let mut stay = Stay::new(Arrival::Prompt, rooms(1));
    stay.visit(1).await;
    let entities = stay.family.entities();
    let evictor = tokio::spawn(async move { entities.entity(2).admit_from(ORIGIN, 2).await });
    // The resident frees its slot right after this notice, before the evictor
    // runs again, so the third key competes for a slot that was just released.
    assert_eq!(stay.retired.recv().await, Some(1));
    let _third: Result<(), AdmissionFailure<u64>> = stay.admit(3).await;

    let admitted = evictor.await.expect("the evictor is not cancelled");

    assert!(matches!(admitted, Ok(())));
    assert_eq!(stay.hydrated.recv().await, Some(1));
    assert_eq!(stay.hydrated.recv().await, Some(2));
}

#[tokio::test(flavor = "current_thread")]
async fn eviction_wait_is_bounded() {
    let wait = Duration::from_millis(50);
    let stay = Stay::new(Arrival::Prompt, rooms(1).with_eviction_wait(wait));
    stay.visit(1).await;
    // An earlier waiter takes the evicted slot, so the evictor never gets one.
    let permits = Arc::clone(stay.family.runtime.runtime().port().resident_permits());
    let mut earlier = pin!(permits.acquire_owned());
    let queued = poll_fn(|cx| Poll::Ready(earlier.as_mut().poll(cx))).await;
    assert!(queued.is_pending());
    let started = Instant::now();

    let refused = timeout(PATIENCE, stay.admit(2)).await;

    assert!(matches!(
        refused,
        Ok(Err(AdmissionFailure::Refused {
            command: 2,
            reason: Refusal::Unavailable,
        }))
    ));
    assert!(started.elapsed() >= wait);
    let metrics = stay.family.metrics.snapshot();
    assert_eq!(metrics.evicted_idle, 1);
    assert_eq!(metrics.capacity_refusals, 1);
}

#[tokio::test(flavor = "current_thread")]
async fn activation_after_family_stop_is_typed() {
    let stay = Stay::new(Arrival::Prompt, rooms(1));
    stay.family
        .runtime
        .runtime()
        .port()
        .resident_permits()
        .close();

    let refused = stay.admit(1).await;
    yield_now().await;

    assert!(matches!(
        refused,
        Err(AdmissionFailure::Refused { command: 1, .. })
    ));
    let entities = stay.family.entities();
    let failures = entities
        .definition
        .refused
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    assert!(matches!(
        failures.as_slice(),
        [EntityActivationError::FamilyStopped]
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn work_arriving_during_eviction_is_never_lost() {
    const ROUNDS: u64 = 1_000;
    let mut stay = Stay::new(Arrival::Prompt, rooms(1));
    let barrier = Arc::new(Barrier::new(2));
    for round in 0..ROUNDS {
        let entities = stay.family.entities();
        let start = Arc::clone(&barrier);
        let evictor = tokio::spawn(async move {
            start.wait().await;
            entities.evict_idle(&EntityId::new(2))
        });
        let caller = stay.family.entities().entity(1);
        barrier.wait().await;
        let mut command = round;
        loop {
            match caller.admit_from(ORIGIN, command).await {
                Ok(()) => break,
                Err(AdmissionFailure::Refused {
                    command: returned, ..
                }) => {
                    command = returned;
                    yield_now().await;
                }
                Err(lost) => panic!("a command of a live family has an owner: {lost}"),
            }
        }
        let served = timeout(PATIENCE, stay.served.recv()).await;
        assert_eq!(served, Ok(Some(round)));
        let _eviction = evictor.await.expect("the evictor does not panic");
    }
    assert!(
        stay.served.try_recv().is_err(),
        "a command was served twice"
    );
    assert_eq!(stay.family.metrics.snapshot().forced_retirements, 0);
}

#[tokio::test(flavor = "current_thread")]
async fn hung_family_is_abandoned_at_the_deadline() {
    let mut stay = Stay::new(Arrival::Never, rooms(1));
    let entities = stay.family.entities();
    let caller = tokio::spawn(async move { entities.entity(1).admit_from(ORIGIN, 1).await });
    assert_eq!(stay.hydrated.recv().await, Some(1));
    let deadline = Instant::now() + Duration::from_millis(50);

    let retirement = timeout(PATIENCE, stay.family.retire(deadline))
        .await
        .expect("the family gives up at its deadline");

    assert!(Instant::now() >= deadline);
    assert!(matches!(
        retirement.shutdown(),
        EntityShutdown::Abandoned { aborted: 1 }
    ));
    assert_eq!(retirement.metrics().peak_hydrations, 1);
    let hydration = timeout(PATIENCE, stay.hydration_ended).await;
    assert!(matches!(hydration, Ok(Err(_))), "the hung task still runs");
    // Its entity never existed, so the caller may be told the command did not run.
    let answer = timeout(PATIENCE, caller)
        .await
        .expect("the caller is answered")
        .expect("the caller is not cancelled");
    assert!(matches!(
        answer,
        Err(AdmissionFailure::Refused {
            command: 1,
            reason: Refusal::Shutdown,
        })
    ));
}

struct HeldPort {
    started: Arc<Notify>,
    release: Arc<Notify>,
}

impl sealed::Sealed for HeldPort {}

impl DurablePort for HeldPort {
    type Id = u64;
    type Request = ();
    type Outcome = ();
    type Session = ();

    fn open(&self, _: EntityId<u64>) {}

    async fn execute(&self, (): (), (): (), progress: &mut Progress<()>) -> SessionUpdate<()> {
        self.started.notify_one();
        self.release.notified().await;
        progress.settle(());
        SessionUpdate::Resume(())
    }
}

#[tokio::test(flavor = "current_thread")]
async fn busy_residents_are_never_evicted() {
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let family = install(
        DurableEntity::new(HeldPort {
            started: Arc::clone(&started),
            release: Arc::clone(&release),
        }),
        rooms(1),
    );
    let (reply, answer) = correlate();
    let admitted = family
        .entities()
        .entity(1)
        .admit_from(ORIGIN, DurableCall::new((), reply))
        .await;
    assert!(matches!(admitted, Ok(())));
    started.notified().await;

    let (reply, _refused) = correlate();
    let refused = family
        .entities()
        .entity(2)
        .admit_from(ORIGIN, DurableCall::new((), reply))
        .await;

    assert!(matches!(
        refused,
        Err(AdmissionFailure::Refused {
            reason: Refusal::Unavailable,
            ..
        })
    ));
    let metrics = family.metrics.snapshot();
    assert_eq!(metrics.evicted_idle, 0);
    assert_eq!(metrics.capacity_refusals, 1);
    assert_eq!(metrics.residents, 1);
    release.notify_one();
    assert!(matches!(
        answer.answer::<Never>().await,
        Ok(Answer::Outcome(()))
    ));
}
