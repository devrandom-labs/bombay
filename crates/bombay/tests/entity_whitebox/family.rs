//! Eviction and deadline witnesses over installed native families.

use core::future::{Future, pending, poll_fn, ready};
use core::num::NonZeroUsize;
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;
use std::sync::{Arc, Mutex, PoisonError, mpsc as std_mpsc};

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
    Answer, DurableCall, DurableEntity, DurablePort, InterruptedBy, Interruption, Progress,
    SessionUpdate, sealed,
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
            entities.evict_idle_for_waiters(
                &EntityId::new(2),
                1,
                crate::entity::runtime::DepartureShield::ShieldPrompt,
            )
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

struct ReadyDurablePort;

impl sealed::Sealed for ReadyDurablePort {}

impl DurablePort for ReadyDurablePort {
    type Id = u64;
    type Request = u64;
    type Outcome = u64;
    type Session = ();

    fn open(&self, _: EntityId<u64>) {}

    fn execute(
        &self,
        (): (),
        req: u64,
        progress: &mut Progress<u64>,
    ) -> impl Future<Output = SessionUpdate<()>> {
        progress.settle(req + 1);
        ready(SessionUpdate::Resume(()))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn concurrent_newcomers_evict_successive_idle_residents_through_a_one_slot_family() {
    let mut stay = Stay::new(Arrival::Prompt, rooms(1));
    stay.visit(1).await;
    let entities_two = stay.family.entities();
    let entities_three = stay.family.entities();

    let second = tokio::spawn(async move { entities_two.entity(2).admit_from(ORIGIN, 2).await });
    let third = tokio::spawn(async move { entities_three.entity(3).admit_from(ORIGIN, 3).await });

    let (second_res, third_res) = timeout(Duration::from_secs(1), async {
        (
            second.await.expect("second newcomer not cancelled"),
            third.await.expect("third newcomer not cancelled"),
        )
    })
    .await
    .expect("second newcomer must re-evict once key 2 finishes its turn instead of stalling 5s");
    assert!(matches!(second_res, Ok(())));
    assert!(matches!(third_res, Ok(())));
    let first_served = timeout(PATIENCE, stay.served.recv()).await;
    let second_served = timeout(PATIENCE, stay.served.recv()).await;
    let third_served = timeout(PATIENCE, stay.served.recv()).await;
    assert_eq!(first_served, Ok(Some(1)));
    assert_eq!(second_served, Ok(Some(2)));
    assert_eq!(third_served, Ok(Some(3)));
    let metrics = stay.family.metrics.snapshot();
    assert_eq!(metrics.capacity_refusals, 0);
    assert_eq!(metrics.evicted_idle, 2);
}

#[tokio::test(flavor = "current_thread")]
async fn durable_epilogue_wakes_next_key_immediately_after_reply_without_sleep() {
    let family = install(DurableEntity::new(ReadyDurablePort), rooms(1));
    for key in 1..=6_u64 {
        let (reply, answer) = correlate();
        let admitted = family
            .entities()
            .entity(key)
            .admit_from(ORIGIN, DurableCall::new(key, reply))
            .await;
        assert!(
            matches!(admitted, Ok(())),
            "key {key} must wait for predecessor turn epilogue instead of failing capacity"
        );
        let settled = answer.answer::<Never>().await;
        assert!(
            matches!(settled, Ok(Answer::Outcome(out)) if out == key + 1),
            "key {key} reply settles cleanly"
        );
    }
    let metrics = family.metrics.snapshot();
    assert_eq!(metrics.capacity_refusals, 0);
    assert_eq!(metrics.evicted_idle, 5);
}

struct EchoCall {
    value: u64,
    reply: crate::Reply<u64>,
}

struct EchoGuest;

#[crate::actor(sends = { replies: behavior::InterpreterRequests<crate::ReplyToCaller<u64>> })]
impl EchoGuest {
    fn receive(&mut self, call: EchoCall) -> BehaviorActed<Self> {
        Ok(Actions::cont().send_replies(call.reply.respond(call.value * 10)))
    }
}

struct EchoInn;

impl EntityDefinition for EchoInn {
    type Id = u64;
    type Behavior = StopOnShutdown<EchoGuest>;
    type HydrationError = Never;

    fn hydrate(&self, _: EntityId<u64>) -> impl Future<Output = Result<Self::Behavior, Never>> {
        ready(Ok(EchoGuest.stop_on_shutdown()))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn actor_reply_epilogue_wakes_next_key_immediately_on_current_thread_without_sleep() {
    let family = install(EchoInn, rooms(1));
    for key in 1..=6_u64 {
        let (reply, answer) = correlate();
        let admitted = family
            .entities()
            .entity(key)
            .admit_from(ORIGIN, EchoCall { value: key, reply })
            .await;
        assert!(
            matches!(admitted, Ok(())),
            "key {key} must wait for actor Reply epilogue instead of failing capacity"
        );
        let settled = answer.answer::<Never>().await;
        assert!(
            matches!(settled, Ok(out) if out == key * 10),
            "key {key} actor reply settles cleanly: {settled:?}"
        );
    }
    let metrics = family.metrics.snapshot();
    assert_eq!(metrics.capacity_refusals, 0);
    assert_eq!(metrics.evicted_idle, 5);
}

#[tokio::test(flavor = "current_thread")]
async fn duration_max_eviction_wait_does_not_overflow_on_contention() {
    let mut stay = Stay::new(Arrival::Prompt, rooms(1).with_eviction_wait(Duration::MAX));
    stay.visit(1).await;

    let admitted = timeout(Duration::from_secs(1), stay.admit(2))
        .await
        .expect("Duration::MAX eviction_wait must not overflow or hang");
    assert!(matches!(admitted, Ok(())));
    let retired = stay.retired.recv().await;
    assert_eq!(retired, Some(1));
}

#[tokio::test(flavor = "current_thread")]
async fn family_retire_wakes_newcomer_waiting_on_stolen_slot_immediately() {
    let stay = Stay::new(Arrival::Prompt, rooms(1).with_eviction_wait(Duration::MAX));
    stay.visit(1).await;
    let permits = Arc::clone(stay.family.runtime.runtime().port().resident_permits());
    let mut stolen = pin!(permits.acquire_owned());
    let queued = poll_fn(|cx| Poll::Ready(stolen.as_mut().poll(cx))).await;
    assert!(queued.is_pending());

    let entities = stay.family.entities();
    let waiter = tokio::spawn(async move { entities.entity(2).admit_from(ORIGIN, 2).await });
    // Let key 1 retire into `stolen` while key 2 remains parked on `Duration::MAX` eviction wait.
    yield_now().await;
    yield_now().await;

    let retired = timeout(
        Duration::from_secs(1),
        stay.family.retire(Instant::now() + Duration::from_secs(2)),
    )
    .await
    .expect("family retirement must wake parked eviction waiter immediately");
    drop(retired);
    let outcome = timeout(Duration::from_secs(1), waiter)
        .await
        .expect("waiter resolves immediately on family retirement")
        .expect("waiter does not panic");
    assert!(
        matches!(
            outcome,
            Err(AdmissionFailure::Refused {
                command: 2,
                reason: Refusal::Unavailable,
            })
        ),
        "unexpected retirement waiter refusal: {outcome:?}"
    );
}

#[derive(Clone, Copy)]
enum UnsettledMode {
    ReturnUnsettled,
    HangForever,
    SettleThenHangBeforeReturn,
    PanicNow,
}

struct UnsettledDurablePort {
    entered: Arc<Notify>,
}

impl sealed::Sealed for UnsettledDurablePort {}

impl DurablePort for UnsettledDurablePort {
    type Id = u64;
    type Request = UnsettledMode;
    type Outcome = u64;
    type Session = ();

    fn open(&self, _: EntityId<u64>) {}

    async fn execute(
        &self,
        (): (),
        mode: UnsettledMode,
        progress: &mut Progress<u64>,
    ) -> SessionUpdate<()> {
        match mode {
            UnsettledMode::ReturnUnsettled => SessionUpdate::Drain,
            UnsettledMode::HangForever => {
                self.entered.notify_one();
                pending::<()>().await;
                SessionUpdate::Drain
            }
            UnsettledMode::SettleThenHangBeforeReturn => {
                progress.settle(77);
                self.entered.notify_one();
                pending::<()>().await;
                SessionUpdate::Resume(())
            }
            UnsettledMode::PanicNow => {
                panic!("simulated durable port panic");
            }
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn durable_job_distinguishes_returned_without_outcome_from_task_lost_and_conserves_settled() {
    let entered = Arc::new(Notify::new());
    let family = install(
        DurableEntity::new(UnsettledDurablePort {
            entered: Arc::clone(&entered),
        }),
        rooms(3),
    );

    let (reply_unsettled, answer_unsettled) = correlate();
    let admitted = family
        .entities()
        .entity(1)
        .admit_from(
            ORIGIN,
            DurableCall::new(UnsettledMode::ReturnUnsettled, reply_unsettled),
        )
        .await;
    assert!(matches!(admitted, Ok(())));
    let unsettled = answer_unsettled.answer::<Never>().await;
    assert!(matches!(
        unsettled,
        Ok(Answer::Interrupted(Interruption::BeforeSubmission(
            InterruptedBy::ReturnedWithoutOutcome
        )))
    ));

    let (reply_lost, answer_lost) = correlate();
    let admitted_hang = family
        .entities()
        .entity(2)
        .admit_from(
            ORIGIN,
            DurableCall::new(UnsettledMode::HangForever, reply_lost),
        )
        .await;
    assert!(matches!(admitted_hang, Ok(())));
    entered.notified().await;

    let (reply_settled, answer_settled) = correlate();
    let admitted_settled = family
        .entities()
        .entity(3)
        .admit_from(
            ORIGIN,
            DurableCall::new(UnsettledMode::SettleThenHangBeforeReturn, reply_settled),
        )
        .await;
    assert!(matches!(admitted_settled, Ok(())));
    entered.notified().await;

    let _retired = family
        .retire(Instant::now() + Duration::from_millis(20))
        .await;
    let lost = timeout(Duration::from_secs(1), answer_lost.answer::<Never>())
        .await
        .expect("abandoned job drops and answers with TaskLost");
    assert!(matches!(
        lost,
        Ok(Answer::Interrupted(Interruption::BeforeSubmission(
            InterruptedBy::TaskLost
        )))
    ));
    let conserved = timeout(Duration::from_secs(1), answer_settled.answer::<Never>())
        .await
        .expect("settled outcome is conserved even when job is dropped on retirement");
    assert!(matches!(conserved, Ok(Answer::Outcome(77))));
}

#[tokio::test(flavor = "current_thread")]
async fn durable_panic_marks_epilogue_so_immediate_one_slot_newcomer_succeeds() {
    let entered = Arc::new(Notify::new());
    let family = install(
        DurableEntity::new(UnsettledDurablePort {
            entered: Arc::clone(&entered),
        }),
        rooms(1),
    );

    let (reply_panic, answer_panic) = correlate();
    let admitted_first = family
        .entities()
        .entity(1)
        .admit_from(
            ORIGIN,
            DurableCall::new(UnsettledMode::PanicNow, reply_panic),
        )
        .await;
    assert!(matches!(admitted_first, Ok(())));
    let panicked = answer_panic.answer::<Never>().await;
    assert!(matches!(
        panicked,
        Ok(Answer::Interrupted(Interruption::BeforeSubmission(
            InterruptedBy::Panic(_)
        )))
    ));

    // Immediately after receiving the panic reply, admitting key 2 into a 1-slot
    // family must evict/replace the draining slot rather than failing capacity.
    let (reply_next, answer_next) = correlate();
    let admitted_second = family
        .entities()
        .entity(2)
        .admit_from(
            ORIGIN,
            DurableCall::new(UnsettledMode::ReturnUnsettled, reply_next),
        )
        .await;
    assert!(
        matches!(admitted_second, Ok(())),
        "newcomer after durable panic must not fail capacity"
    );
    let second = answer_next.answer::<Never>().await;
    assert!(matches!(
        second,
        Ok(Answer::Interrupted(Interruption::BeforeSubmission(
            InterruptedBy::ReturnedWithoutOutcome
        )))
    ));
    assert_eq!(family.metrics.snapshot().capacity_refusals, 0);
}

struct GatedRetireInn {
    retired_key_one: Arc<Notify>,
    release_key_one: Mutex<Option<std_mpsc::Receiver<()>>>,
}

impl EntityDefinition for GatedRetireInn {
    type Id = u64;
    type Behavior = StopOnShutdown<EchoGuest>;
    type HydrationError = Never;

    fn hydrate(&self, _: EntityId<u64>) -> impl Future<Output = Result<Self::Behavior, Never>> {
        ready(Ok(EchoGuest.stop_on_shutdown()))
    }

    fn retired(
        &self,
        id: &EntityId<u64>,
        _: ActivationId,
        _: Result<(), JoinError>,
        _: ActorRetirementReport,
    ) {
        if *id.get() == 1 {
            let rx = self
                .release_key_one
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            self.retired_key_one.notify_one();
            if let Some(rx) = rx {
                let _released = rx.recv();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slow_gated_retirement_does_not_starve_newcomer_when_idle_sibling_exists() {
    let retired_key_one = Arc::new(Notify::new());
    let (release_tx, release_rx) = std_mpsc::sync_channel::<()>(1);
    let family = install(
        GatedRetireInn {
            retired_key_one: Arc::clone(&retired_key_one),
            release_key_one: Mutex::new(Some(release_rx)),
        },
        rooms(2).with_eviction_wait(Duration::MAX),
    );

    for key in [1_u64, 2_u64] {
        let (reply, answer) = correlate();
        let admitted = family
            .entities()
            .entity(key)
            .admit_from(ORIGIN, EchoCall { value: key, reply })
            .await;
        assert!(matches!(admitted, Ok(())));
        let settled = answer.answer::<Never>().await;
        assert!(matches!(settled, Ok(out) if out == key * 10));
    }

    // Passivate key 1 and wait until it enters `Retiring` with its `retired()` hook held open.
    let begun = family.runtime.passivate(&EntityId::new(1));
    assert_eq!(begun, crate::entity::Passivation::Begun);
    retired_key_one.notified().await;

    // Key 1 is stuck in `Retiring` (`LeavingPrompt`) while key 2 is `Idle`. Even
    // under `Duration::MAX`, newcomer key 3 must unshield after `PROMPT_DEPARTURE_GRACE`
    // (`100ms`), evict idle sibling key 2, and succeed well within 1s.
    let (reply_three, answer_three) = correlate();
    let admitted_three = timeout(
        Duration::from_secs(1),
        family.entities().entity(3).admit_from(
            ORIGIN,
            EchoCall {
                value: 3,
                reply: reply_three,
            },
        ),
    )
    .await
    .expect("newcomer must evict idle sibling 2 instead of hanging behind slow retirement of 1");
    assert!(
        matches!(admitted_three, Ok(())),
        "newcomer 3 must succeed by evicting idle sibling 2"
    );
    let settled_three = answer_three.answer::<Never>().await;
    assert!(matches!(settled_three, Ok(30)));
    assert_eq!(family.metrics.snapshot().capacity_refusals, 0);
    assert_eq!(family.metrics.snapshot().evicted_idle, 1);

    let _released = release_tx.send(());
    let _retired = family.retire(Instant::now() + Duration::from_secs(2)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn self_evicted_slow_gated_retirement_cascades_to_idle_sibling() {
    let retired_key_one = Arc::new(Notify::new());
    let (release_tx, release_rx) = std_mpsc::sync_channel::<()>(1);
    let family = install(
        GatedRetireInn {
            retired_key_one: Arc::clone(&retired_key_one),
            release_key_one: Mutex::new(Some(release_rx)),
        },
        rooms(2).with_eviction_wait(Duration::MAX),
    );

    for key in [1_u64, 2_u64] {
        let (reply, answer) = correlate();
        let admitted = family
            .entities()
            .entity(key)
            .admit_from(ORIGIN, EchoCall { value: key, reply })
            .await;
        assert!(matches!(admitted, Ok(())));
        let settled = answer.answer::<Never>().await;
        assert!(matches!(settled, Ok(out) if out == key * 10));
        // Ensure key 1 is strictly older than key 2 so newcomer 3 chooses key 1 first (`Eviction::Begun`).
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Without pre-passivating key 1, newcomer key 3 itself evicts key 1 (`Eviction::Begun`),
    // arms the `PROMPT_DEPARTURE_GRACE` timer on `Eviction::Begun`, cascades after 100ms
    // to evict idle sibling key 2, and succeeds under `Duration::MAX`.
    let (reply_three, answer_three) = correlate();
    let admitted_three = timeout(
        Duration::from_secs(1),
        family.entities().entity(3).admit_from(
            ORIGIN,
            EchoCall {
                value: 3,
                reply: reply_three,
            },
        ),
    )
    .await
    .expect("self-evicted slow retirement of key 1 must cascade to idle sibling key 2");
    assert!(
        matches!(admitted_three, Ok(())),
        "newcomer 3 must succeed after cascading to key 2"
    );
    let settled_three = answer_three.answer::<Never>().await;
    assert!(matches!(settled_three, Ok(30)));
    assert_eq!(family.metrics.snapshot().capacity_refusals, 0);
    assert_eq!(family.metrics.snapshot().evicted_idle, 2);

    let _released = release_tx.send(());
    let _retired = family.retire(Instant::now() + Duration::from_secs(2)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multithread_epilogue_turnover_never_spurious_refuses() {
    let family = Arc::new(install(DurableEntity::new(ReadyDurablePort), rooms(2)));
    let mut tasks = Vec::new();
    for worker in 0..2_u64 {
        let entities = family.entities();
        tasks.push(tokio::spawn(async move {
            for step in 0..60_u64 {
                let key = (worker * 60) + step + 1;
                let (reply, answer) = correlate();
                let admitted = entities
                    .entity(key)
                    .admit_from(ORIGIN, DurableCall::new(key, reply))
                    .await;
                assert!(
                    matches!(admitted, Ok(())),
                    "multi-thread epilogue turnover refused key {key}"
                );
                let settled = answer.answer::<Never>().await;
                assert!(matches!(settled, Ok(Answer::Outcome(out)) if out == key + 1));
            }
        }));
    }
    for task in tasks {
        timeout(PATIENCE, task)
            .await
            .expect("worker completes within deadline")
            .expect("worker does not panic");
    }
    let metrics = family.metrics.snapshot();
    assert_eq!(metrics.capacity_refusals, 0);

    let echo_family = Arc::new(install(EchoInn, rooms(2)));
    let mut echo_tasks = Vec::new();
    for worker in 0..2_u64 {
        let entities = echo_family.entities();
        echo_tasks.push(tokio::spawn(async move {
            for step in 0..60_u64 {
                let key = (worker * 60) + step + 1;
                let (reply, answer) = correlate();
                let admitted = entities
                    .entity(key)
                    .admit_from(ORIGIN, EchoCall { value: key, reply })
                    .await;
                assert!(
                    matches!(admitted, Ok(())),
                    "multi-thread actor reply epilogue turnover refused key {key}"
                );
                let settled = answer.answer::<Never>().await;
                assert!(matches!(settled, Ok(out) if out == key * 10));
            }
        }));
    }
    for task in echo_tasks {
        timeout(PATIENCE, task)
            .await
            .expect("echo worker completes within deadline")
            .expect("echo worker does not panic");
    }
    let echo_metrics = echo_family.metrics.snapshot();
    assert_eq!(echo_metrics.capacity_refusals, 0);
}
