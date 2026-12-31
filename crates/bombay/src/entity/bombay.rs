//! Native binding from Entity lifecycle effects to Bombay incarnations.

use core::future::{Future, IntoFuture, pending, poll_fn};
use core::pin::{Pin, pin};
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::task::Poll;
use core::time::Duration;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, OnceLock, Weak};

#[cfg(feature = "durable")]
use crate::observe::{Observation, Publisher, pair};
use behavior::{
    Behavior, BehaviorBase, BehaviorMessage, BehaviorSettlements, BirthMode, ClassifySettlement,
    Here, Ingress, InjectEvent, Never, Protocol,
};
use behavior_actors::ShutdownRequested;
use communication::UserPriority;
use tokio::runtime::Handle;
use tokio::sync::{AcquireError, Notify, OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tokio::task::unconstrained;
use tokio::time::sleep_until;

use crate::ActorRetirementReport;
use crate::address::{ApplicationAddresses, MailAddr};
use crate::capabilities::children::{BindActor, ChildBindings, ChildBindingsIn, RetireChildTasks};
use crate::capabilities::interpreters::{NativeCapabilities, NativeConstruction, NativeHost};
use crate::capabilities::{ActionInterpreter, ApplicationCapabilityInputs, NoParent};
use crate::launch::{OwnedActor, SpawnError, residual_mut, spawn_owned_entity_with};
use crate::local::endpoint::{ActorRef, request_actor_shutdown};
use crate::local::environment::LocalResidual;
use crate::local::ingress::ResidentActivity;
use crate::local::mailbox::MailboxCapacity;
use crate::local::settlement::{ActionSettlementOf, CommitActions};
use crate::topology::{AppSpaces, Hosts};

#[cfg(feature = "durable")]
use super::HydrationTiming;
use super::family::{
    Entities, EntityCapacity, EntityDefinition, EntityMetricState, EntityRetirementFailure,
    ResidentRetention,
};
use super::runtime::{DepartureShield, Eviction};
#[cfg(feature = "durable")]
use super::runtime::{DrainRequest, DurableFamilyControl, FamilyJobs};
use super::{
    Activated, ActivationId, EntityActivationError, EntityId, FenceFailure, LocalEntityRuntime,
    Residency, RetirementMode,
};

type NativeEntityActor<B> = OwnedActor<B, ()>;
type NativeLaunch<B> = Result<NativeEntityActor<B>, SpawnError<B, ()>>;

pub(crate) struct EntityLaunch<B> {
    address: MailAddr,
    allocations: ApplicationAddresses,
    behavior: B,
    mailbox_capacity: MailboxCapacity,
    activity: Arc<ResidentActivity>,
    #[cfg(feature = "durable")]
    work: Option<WorkLaunch>,
}

/// Who sent one command, and the lane it takes once its incarnation is active.
///
/// Commands waiting for an activation are delivered in arrival order: the lane
/// matters from the mailbox on.
#[derive(Clone, Copy, Debug)]
pub(crate) struct CommandOrigin {
    pub(crate) address: MailAddr,
    pub(crate) priority: UserPriority,
}

impl From<MailAddr> for CommandOrigin {
    fn from(address: MailAddr) -> Self {
        Self {
            address,
            priority: UserPriority::Normal,
        }
    }
}

/// A behavior stack the application runtime can launch as one Entity incarnation.
#[diagnostic::on_unimplemented(
    message = "the application runtime cannot execute Entity behavior `{Self}`",
    label = "missing a typed effect interpreter or a `Send + 'static` bound"
)]
pub(crate) trait NativeEntity:
    BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never> + Sized
{
    fn launch_entity(
        spaces: Arc<AppSpaces>,
        launch: EntityLaunch<Self>,
    ) -> impl Future<Output = NativeLaunch<Self>> + Send;
}

impl<B> NativeEntity for B
where
    B: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>
        + BehaviorBase
        + BindActor
        + Send
        + 'static,
    B::Error: Send + 'static,
    B::InterpretationCustody: Send + 'static,
    B::SourceCustody: Send + 'static,
    B::Event: InjectEvent<ShutdownRequested, Here> + Send + 'static,
    B::Sends: Send + 'static,
    BehaviorMessage<B>: Send + 'static,
    <B::Birth as BirthMode>::Child: Send + 'static,
    ChildBindings<B>: ChildBindingsIn<B, AppSpaces> + RetireChildTasks + Send + 'static,
    ActionInterpreter<NativeCapabilities<B, AppSpaces, NoParent, ChildBindings<B>>>:
        CommitActions<B, Retired = ()> + Send + 'static,
    ActionSettlementOf<B>: ClassifySettlement + Send + 'static,
    AppSpaces: Hosts<B::Protocol>,
{
    async fn launch_entity(spaces: Arc<AppSpaces>, launch: EntityLaunch<B>) -> NativeLaunch<B> {
        let EntityLaunch {
            address,
            allocations,
            behavior,
            mailbox_capacity,
            activity,
            #[cfg(feature = "durable")]
            work,
        } = launch;
        #[cfg(feature = "durable")]
        let (work, cancellation) = match work {
            Some(launch) => (Some(launch.work), Some(launch.cancellation)),
            None => (None, None),
        };
        let actor = spawn_owned_entity_with(
            Hosts::<B::Protocol>::space(spaces.as_ref()),
            mailbox_capacity.config(),
            address,
            behavior,
            move |control, terminal_reports, timers, observations| {
                let bindings = ChildBindings::<B>::new_in(spaces.as_ref());
                let capabilities =
                    <<AppSpaces as NativeHost>::Runtime as NativeConstruction>::capabilities::<
                        B,
                        AppSpaces,
                        ChildBindings<B>,
                    >(
                        ApplicationCapabilityInputs {
                            address,
                            actor_spaces: spaces,
                            allocations,
                            mailbox_capacity,
                            control,
                            timers,
                            observations,
                            terminal_reports,
                        },
                        bindings,
                    )
                    .with_resident(activity);
                #[cfg(feature = "durable")]
                let capabilities = capabilities.with_entity_work(work);
                ActionInterpreter::new(capabilities)
            },
        )
        .await?;
        #[cfg(feature = "durable")]
        let actor = actor.with_retirement_observation(cancellation);
        Ok(actor)
    }
}

struct HydrationMeasurement {
    metrics: Arc<EntityMetricState>,
}

impl HydrationMeasurement {
    fn begin(metrics: Arc<EntityMetricState>) -> Self {
        metrics.hydration_started();
        Self { metrics }
    }
}

impl Drop for HydrationMeasurement {
    fn drop(&mut self) {
        self.metrics.hydration_finished();
    }
}

pub(crate) struct Hydration {
    _measurement: HydrationMeasurement,
    _permit: OwnedSemaphorePermit,
}

impl Hydration {
    async fn acquire(permits: &Arc<Semaphore>, metrics: &Arc<EntityMetricState>) -> Self {
        let permit = Arc::clone(permits)
            .acquire_owned()
            .await
            .expect("the family hydration semaphore remains open");
        Self {
            _measurement: HydrationMeasurement::begin(Arc::clone(metrics)),
            _permit: permit,
        }
    }
}

#[cfg(feature = "durable")]
struct WorkLaunch {
    work: EntityWork,
    cancellation: Publisher<()>,
}

/// The runtime alone selects native hydration accounting.
#[cfg(feature = "durable")]
pub struct HydrationHost(());

#[derive(Clone)]
pub(crate) struct EntityHost {
    pub(crate) allocations: ApplicationAddresses,
    pub(crate) executor: Handle,
    pub(crate) mailbox_capacity: MailboxCapacity,
}

#[cfg(feature = "durable")]
pub(crate) struct EntityWork {
    pub(super) activation: ActivationId,
    pub(crate) retirement: Observation<()>,
    drain: DrainRequest,
    executor: Handle,
    jobs: Arc<FamilyJobs>,
    activity: Arc<ResidentActivity>,
    pub(super) scans: Scans,
}

#[cfg(feature = "durable")]
#[derive(Clone)]
pub(crate) struct Scans {
    permits: Arc<Semaphore>,
    metrics: Arc<EntityMetricState>,
}

#[cfg(feature = "durable")]
impl Scans {
    pub(crate) async fn acquire(&self) -> Hydration {
        Hydration::acquire(&self.permits, &self.metrics).await
    }

    pub(crate) fn failed(&self) {
        self.metrics.hydration_failed();
    }
}

#[cfg(feature = "durable")]
impl EntityWork {
    pub(super) fn reserve(&self) -> Option<OwnedSemaphorePermit> {
        if self.retirement.try_get().is_some() {
            return None;
        }
        self.jobs.reserve()
    }

    pub(super) fn spawn(&self, operation: impl Future<Output = ()> + Send + 'static) {
        self.jobs.track(self.executor.spawn(operation));
    }

    /// Close this activation to further commands.
    pub(super) async fn drain(&self) {
        self.drain.settled().await;
    }

    pub(super) fn begin_in_flight_work(&self) -> crate::local::ingress::InFlightWorkGuard {
        ResidentActivity::begin_work(Some(&self.activity))
    }

    pub(super) fn activity_clone(&self) -> Arc<ResidentActivity> {
        Arc::clone(&self.activity)
    }
}

pub(crate) struct NativeEntityLease<D>
where
    D: EntityDefinition,
{
    actor: NativeEntityActor<D::Behavior>,
    resident: OwnedSemaphorePermit,
    retiring: Arc<AtomicBool>,
    activity: Arc<ResidentActivity>,
}

/// One command an incarnation still held when it ended.
struct UnreadCommand<Command> {
    origin: CommandOrigin,
    command: Command,
}

struct ResidentWatch<Id> {
    watch_id: EntityId<Id>,
    activation: ActivationId,
    termination: crate::observe::Observation<crate::termination::Termination<MailAddr>>,
    retiring: Arc<AtomicBool>,
    idle_after: Option<Duration>,
    activity: Arc<ResidentActivity>,
}

pub(crate) struct BombayEntityRuntime<D>
where
    D: EntityDefinition,
{
    definition: Arc<D>,
    actors: Arc<AppSpaces>,
    allocations: ApplicationAddresses,
    hydrations: Arc<Semaphore>,
    residents: Arc<Semaphore>,
    retention: ResidentRetention,
    eviction_wait: Duration,
    metrics: Arc<EntityMetricState>,
    executor: Handle,
    mailbox_capacity: MailboxCapacity,
    became_idle: Arc<Notify>,
    waiting_activations: Arc<AtomicUsize>,
    self_exit_target: Option<Arc<OnceLock<Weak<Entities<D>>>>>,
    #[cfg(feature = "durable")]
    family: Option<Weak<dyn DurableFamilyControl<D::Id>>>,
}

impl<D> Clone for BombayEntityRuntime<D>
where
    D: EntityDefinition,
{
    fn clone(&self) -> Self {
        Self {
            definition: Arc::clone(&self.definition),
            actors: Arc::clone(&self.actors),
            allocations: self.allocations.clone(),
            hydrations: Arc::clone(&self.hydrations),
            residents: Arc::clone(&self.residents),
            retention: self.retention,
            eviction_wait: self.eviction_wait,
            metrics: Arc::clone(&self.metrics),
            executor: self.executor.clone(),
            mailbox_capacity: self.mailbox_capacity,
            became_idle: Arc::clone(&self.became_idle),
            waiting_activations: Arc::clone(&self.waiting_activations),
            self_exit_target: self.self_exit_target.clone(),
            #[cfg(feature = "durable")]
            family: self.family.clone(),
        }
    }
}

struct QueuedActivation<'a> {
    counter: &'a AtomicUsize,
    notify: &'a Notify,
}

impl<'a> QueuedActivation<'a> {
    fn enter(counter: &'a AtomicUsize, notify: &'a Notify) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        Self { counter, notify }
    }

    fn current(&self) -> usize {
        self.counter.load(Ordering::SeqCst).max(1)
    }
}

impl Drop for QueuedActivation<'_> {
    fn drop(&mut self) {
        let previous = self.counter.fetch_sub(1, Ordering::SeqCst);
        if previous > 1 {
            self.notify.notify_waiters();
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EvictionProgress {
    NotYet,
    InFlight,
}

/// Maximum grace window during which an already-departing prompt slot shields
/// idle siblings from redundant eviction; past this bound an idle sibling is
/// evicted so a slow `retired()` hook never starves newcomers.
const PROMPT_DEPARTURE_GRACE: Duration = Duration::from_millis(100);

fn next_shield_deadline(grace: Duration) -> Option<tokio::time::Instant> {
    (!grace.is_zero())
        .then(|| tokio::time::Instant::now().checked_add(grace))
        .flatten()
}

async fn sleep_until_optional(at: Option<tokio::time::Instant>) {
    match at {
        Some(instant) => sleep_until(instant).await,
        None => pending().await,
    }
}

async fn poll_ready_permit<F, E>(
    mut permit: Pin<&mut F>,
    on_closed: fn() -> E,
) -> Option<Result<OwnedSemaphorePermit, E>>
where
    F: Future<Output = Result<OwnedSemaphorePermit, AcquireError>>,
{
    match poll_fn(|cx| Poll::Ready(permit.as_mut().poll(cx))).await {
        Poll::Ready(acquired) => Some(acquired.map_err(|_closed| on_closed())),
        Poll::Pending => None,
    }
}

pub(crate) fn bombay_entity_runtime<D>(
    definition: Arc<D>,
    actors: Arc<AppSpaces>,
    allocations: ApplicationAddresses,
    capacity: EntityCapacity,
    metrics: Arc<EntityMetricState>,
    executor: Handle,
    mailbox_capacity: MailboxCapacity,
) -> BombayEntityRuntime<D>
where
    D: EntityDefinition,
{
    BombayEntityRuntime {
        definition,
        actors,
        allocations,
        hydrations: Arc::new(Semaphore::new(capacity.concurrent_hydrations().get())),
        residents: Arc::new(Semaphore::new(capacity.residents().get())),
        retention: capacity.retention(),
        eviction_wait: capacity.eviction_wait(),
        metrics,
        executor,
        mailbox_capacity,
        became_idle: Arc::new(Notify::new()),
        waiting_activations: Arc::new(AtomicUsize::new(0)),
        self_exit_target: None,
        #[cfg(feature = "durable")]
        family: None,
    }
}

impl<D> BombayEntityRuntime<D>
where
    D: EntityDefinition,
{
    pub(super) fn with_self_exit_target(
        mut self,
        target: Arc<OnceLock<Weak<Entities<D>>>>,
    ) -> Self {
        self.self_exit_target = Some(target);
        self
    }
    #[cfg(feature = "durable")]
    pub(super) fn bind_family(mut self, family: Weak<dyn DurableFamilyControl<D::Id>>) -> Self {
        self.family = Some(family);
        self
    }

    async fn hydrate_permit(&self) -> Hydration {
        Hydration::acquire(&self.hydrations, &self.metrics).await
    }

    /// Take a resident slot for `newcomer`, evicting an idle resident if need be.
    async fn resident_permit(
        &self,
        newcomer: &EntityId<D::Id>,
    ) -> Result<OwnedSemaphorePermit, EntityActivationError<D::HydrationError, D::Behavior>> {
        match Arc::clone(&self.residents).try_acquire_owned() {
            Ok(permit) => return Ok(permit),
            Err(TryAcquireError::Closed) => return Err(EntityActivationError::FamilyStopped),
            Err(TryAcquireError::NoPermits) => {}
        }
        let family = match self.retention {
            ResidentRetention::EvictIdle => self
                .self_exit_target
                .as_ref()
                .and_then(|target| target.get().and_then(Weak::upgrade)),
            ResidentRetention::RefuseWhenFull => None,
        };
        let Some(family) = family else {
            return Err(self.resident_capacity());
        };
        // Register in `waiting_activations` before joining the semaphore's FIFO
        // queue so any concurrent newcomer arriving after this task queues sees
        // our pending slot demand immediately.
        let waiter = QueuedActivation::enter(&self.waiting_activations, &self.became_idle);
        let mut permit = pin!(unconstrained(Arc::clone(&self.residents).acquire_owned()));
        let closed = || EntityActivationError::FamilyStopped;
        if let Some(ready) = poll_ready_permit(permit.as_mut(), closed).await {
            return ready;
        }
        drop(family);
        let deadline = tokio::time::Instant::now().checked_add(self.eviction_wait);
        let shield_grace = PROMPT_DEPARTURE_GRACE.min(self.eviction_wait / 4);
        let mut shield_until = next_shield_deadline(shield_grace);
        let mut progress = EvictionProgress::NotYet;
        loop {
            let notified = self.became_idle.notified();
            let mut notified = pin!(notified);
            notified.as_mut().enable();

            if let Some(ready) = poll_ready_permit(permit.as_mut(), closed).await {
                return ready;
            }
            let Some(family) = self
                .self_exit_target
                .as_ref()
                .and_then(|target| target.get().and_then(Weak::upgrade))
            else {
                return Err(EntityActivationError::FamilyStopped);
            };
            let shield = match shield_until {
                Some(until) if tokio::time::Instant::now() < until => DepartureShield::ShieldPrompt,
                _ => {
                    shield_until = None;
                    DepartureShield::EvictUnshielded
                }
            };
            let step = family.evict_idle_for_waiters(newcomer, waiter.current(), shield);
            drop(family);
            match step {
                Eviction::ShuttingDown => return Err(EntityActivationError::FamilyStopped),
                Eviction::Begun => {
                    progress = EvictionProgress::InFlight;
                    shield_until = next_shield_deadline(shield_grace);
                }
                Eviction::Underway => {
                    progress = EvictionProgress::InFlight;
                }
                Eviction::NoneIdle => {
                    if let Some(ready) = poll_ready_permit(permit.as_mut(), closed).await {
                        return ready;
                    }
                    if progress == EvictionProgress::NotYet {
                        return Err(self.resident_capacity());
                    }
                }
            }
            if deadline.is_some_and(|at| tokio::time::Instant::now() >= at) {
                if let Some(ready) = poll_ready_permit(permit.as_mut(), closed).await {
                    return ready;
                }
                return Err(self.resident_capacity());
            }
            let grace_wake = matches!(step, Eviction::Begun | Eviction::Underway)
                .then_some(shield_until)
                .flatten();
            tokio::select! {
                biased;
                acquired = permit.as_mut() => {
                    return acquired.map_err(|_closed| EntityActivationError::FamilyStopped);
                }
                () = &mut notified => {}
                () = sleep_until_optional(grace_wake) => {}
                () = sleep_until_optional(deadline) => {
                    if let Some(ready) = poll_ready_permit(permit.as_mut(), closed).await {
                        return ready;
                    }
                    return Err(self.resident_capacity());
                }
            }
        }
    }

    #[cfg(all(test, feature = "durable", not(bombay_layer_check)))]
    pub(super) const fn resident_permits(&self) -> &Arc<Semaphore> {
        &self.residents
    }

    fn resident_capacity(&self) -> EntityActivationError<D::HydrationError, D::Behavior> {
        self.metrics.capacity_refused();
        EntityActivationError::ResidentCapacity
    }

    fn spawn_resident_watcher(&self, watch: ResidentWatch<D::Id>) {
        let Some(target_cell) = &self.self_exit_target else {
            return;
        };
        let target_cell = Arc::clone(target_cell);
        let termination = watch.termination.into_future();
        self.executor.spawn(async move {
            tokio::pin!(termination);
            let act = watch.activity;
            if let Some(after) = watch.idle_after {
                loop {
                    let idle = async {
                        match act.deadline(after) {
                            Some(deadline) => tokio::time::sleep_until(deadline).await,
                            None => pending().await,
                        }
                    };
                    tokio::select! {
                        _ended = &mut termination => break,
                        () = idle => {
                            if act.has_in_flight_work() {
                                act.touch();
                                continue;
                            }
                            if act
                                .deadline(after)
                                .is_some_and(|deadline| tokio::time::Instant::now() >= deadline)
                            {
                                break;
                            }
                        }
                    }
                }
            } else {
                let _ended = termination.await;
            }
            if !watch.retiring.load(Ordering::Acquire)
                && let Some(entities) = target_cell.get().and_then(Weak::upgrade)
            {
                // By now the entity may have a new incarnation, which has its own watcher.
                let _passivation = entities.passivate_activation(&watch.watch_id, watch.activation);
            }
        });
    }

    /// Give the commands an ended incarnation never read to the next one.
    fn move_unread(
        &self,
        id: &EntityId<D::Id>,
        unread: Vec<UnreadCommand<BehaviorMessage<D::Behavior>>>,
    ) {
        let Some(entities) = self
            .self_exit_target
            .as_ref()
            .and_then(|target| target.get().and_then(Weak::upgrade))
        else {
            return;
        };
        if unread.is_empty() {
            return;
        }
        let entity = entities.entity(id.get().clone());
        drop(self.spawn(async move {
            for UnreadCommand { origin, command } in unread {
                // A command that nobody takes any more is dropped and declines its reply.
                drop(
                    entity
                        .admit_live(origin.priority, origin.address, command)
                        .await,
                );
            }
        }));
    }

    #[cfg(feature = "durable")]
    fn entity_work(
        &self,
        id: EntityId<D::Id>,
        activation: ActivationId,
        activity: Arc<ResidentActivity>,
    ) -> Option<WorkLaunch> {
        let family = self.family.as_ref()?.upgrade()?;
        let binding = family.bind_work(id, activation)?;
        let (cancellation, retirement) = pair();
        Some(WorkLaunch {
            cancellation,
            work: EntityWork {
                activation,
                retirement,
                drain: binding.drain,
                executor: self.executor.clone(),
                jobs: binding.jobs,
                activity,
                scans: Scans {
                    permits: Arc::clone(&self.hydrations),
                    metrics: Arc::clone(&self.metrics),
                },
            },
        })
    }
}

impl<D> LocalEntityRuntime<D::Id, BehaviorMessage<D::Behavior>> for BombayEntityRuntime<D>
where
    D: EntityDefinition,
{
    type Origin = CommandOrigin;
    type Endpoint = ActorRef<<D::Behavior as Behavior>::Protocol>;
    type Lease = NativeEntityLease<D>;
    type ActivationError = EntityActivationError<D::HydrationError, D::Behavior>;
    type Task = tokio::task::JoinHandle<()>;
    type TaskFailure = tokio::task::JoinError;
    type RetirementFailure = EntityRetirementFailure;

    fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) -> Self::Task {
        self.executor.spawn(task)
    }

    async fn join(task: &mut Self::Task) -> Result<(), Self::TaskFailure> {
        task.await
    }

    fn abort(task: &Self::Task) {
        task.abort();
    }

    fn residency(lease: &Self::Lease) -> Residency {
        if lease.activity.is_completing_last_turn() {
            return Residency::CompletingTurn;
        }
        if lease.activity.has_in_flight_work() {
            return Residency::Busy;
        }
        lease
            .activity
            .deadline(Duration::ZERO)
            .map_or(Residency::Busy, |since| Residency::Idle { since })
    }

    fn residency_changed(&self) {
        if self.waiting_activations.load(Ordering::SeqCst) > 0 {
            self.became_idle.notify_waiters();
        }
    }

    async fn activate(
        &self,
        entity_id: EntityId<D::Id>,
        activation: ActivationId,
    ) -> Result<Activated<Self::Endpoint, Self::Lease>, Self::ActivationError> {
        let resident = self.resident_permit(&entity_id).await?;
        let activity = Arc::new(ResidentActivity::with_idle_wakeup(
            crate::local::ingress::IdleWakeup::new(
                Arc::clone(&self.waiting_activations),
                Arc::clone(&self.became_idle),
            ),
        ));
        #[cfg(feature = "durable")]
        let work = match self.definition.hydration_timing(HydrationHost(())) {
            HydrationTiming::Activation => None,
            HydrationTiming::Replay => Some(
                self.entity_work(entity_id.clone(), activation, Arc::clone(&activity))
                    .ok_or(EntityActivationError::ActivationEnded)?,
            ),
        };
        #[cfg(feature = "durable")]
        let hydration = if work.is_some() {
            None
        } else {
            Some(self.hydrate_permit().await)
        };
        #[cfg(not(feature = "durable"))]
        let hydration = Some(self.hydrate_permit().await);
        let watch_id = entity_id.clone();
        let behavior = self.definition.hydrate(entity_id).await.map_err(|error| {
            if hydration.is_some() {
                self.metrics.hydration_failed();
            }
            EntityActivationError::Hydration(error)
        })?;
        drop(hydration);
        let address = match self.allocations.allocate() {
            Ok(address) => address,
            Err(reason) => {
                self.metrics.launch_failed();
                return Err(EntityActivationError::from_launch(
                    SpawnError::AllocationRejected { behavior, reason },
                ));
            }
        };
        let mut actor = <D::Behavior as NativeEntity>::launch_entity(
            Arc::clone(&self.actors),
            EntityLaunch {
                address,
                allocations: self.allocations.clone(),
                behavior,
                mailbox_capacity: self.definition.mailbox(self.mailbox_capacity),
                activity: Arc::clone(&activity),
                #[cfg(feature = "durable")]
                work,
            },
        )
        .await
        .map_err(|failure| {
            self.metrics.launch_failed();
            EntityActivationError::from_launch(failure)
        })?;
        actor.acknowledge_binding();
        self.metrics.activation_succeeded();
        let retiring = Arc::new(AtomicBool::new(false));
        self.spawn_resident_watcher(ResidentWatch {
            watch_id,
            activation,
            termination: actor.actor.termination_observation(),
            retiring: Arc::clone(&retiring),
            idle_after: self.definition.idle_timeout(),
            activity: Arc::clone(&activity),
        });
        Ok(Activated {
            endpoint: actor
                .actor
                .clone()
                .with_entity_activity(Some(Arc::clone(&activity))),
            lease: NativeEntityLease {
                actor,
                resident,
                retiring,
                activity,
            },
        })
    }

    fn activation_failed(
        &self,
        entity_id: EntityId<D::Id>,
        activation_id: ActivationId,
        error: Self::ActivationError,
    ) {
        self.definition
            .activation_failed(entity_id, activation_id, error);
    }

    async fn deliver(
        &self,
        endpoint: Self::Endpoint,
        origin: Self::Origin,
        command: BehaviorMessage<D::Behavior>,
    ) -> Result<(), BehaviorMessage<D::Behavior>> {
        endpoint
            .send_at(origin.priority, origin.address, command)
            .await
            .map_err(crate::SendError::into_message)
    }

    async fn fence(&self, endpoint: Self::Endpoint) -> Result<(), FenceFailure> {
        #[cfg(all(test, feature = "durable", not(bombay_layer_check)))]
        if self.definition.interrupt_fence().is_some() {
            return endpoint.interrupted_fence::<D::Behavior>().await;
        }
        endpoint.fence().await
    }

    async fn retire(
        &self,
        entity_id: &EntityId<D::Id>,
        activation_id: ActivationId,
        lease: Self::Lease,
        retirement: RetirementMode,
    ) -> Result<(), Self::RetirementFailure> {
        lease.retiring.store(true, Ordering::Release);
        // Preserve the existing forced notification before shutdown/join. The
        // original lease and identity remain owned outside this user call.
        let forced = match retirement {
            RetirementMode::Graceful => None,
            RetirementMode::Forced(failure) => {
                self.metrics.forced_retirement();
                catch_unwind(AssertUnwindSafe(|| {
                    self.definition
                        .forced_retirement(entity_id, activation_id, failure);
                }))
                .err()
            }
        };
        let actor = lease.actor.actor.clone();
        let requested = catch_unwind(AssertUnwindSafe(|| {
            request_actor_shutdown(&actor, &lease.actor.control, Ingress::new())
        }));
        let shutdown_request = requested.err();
        // Graceful names the successful fence, not guaranteed actor stopping.
        // The same lease owns cancellation and join even when the actor ignores
        // ShutdownRequested. Its factual cause and queued inputs are returned.
        let (joined, termination_notification) = lease.actor.task.retire().await;
        let retirement_report =
            ActorRetirementReport::from_joined(&joined, &termination_notification);
        // The retained actor state is destroyed beside the final notification,
        // so a panicking user destructor is caught with it. The original key
        // and resident permit remain owned outside that user call.

        let failure = match joined {
            Ok(mut outcome) => {
                let retired = catch_unwind(AssertUnwindSafe(|| {
                    let unread = residual_mut(&mut outcome)
                        .map(LocalResidual::take_unread)
                        .unwrap_or_default();
                    let moved = unread
                        .into_iter()
                        .filter_map(|unread| {
                            let priority = self.definition.moves_unread(&unread.message)?;
                            Some(UnreadCommand {
                                origin: CommandOrigin {
                                    address: unread.from,
                                    priority,
                                },
                                command: unread.message,
                            })
                        })
                        .collect();
                    self.move_unread(entity_id, moved);
                    drop(outcome);
                    self.definition
                        .retired(entity_id, activation_id, Ok(()), retirement_report);
                }))
                .err();
                match (shutdown_request, forced, retired) {
                    (None, None, None) => termination_notification.map_err(|error| {
                        EntityRetirementFailure::TerminationNotificationFailed { error }
                    }),
                    (Some(shutdown_request), forced, retired) => {
                        Err(EntityRetirementFailure::ShutdownRequestPanicked {
                            termination_notification,
                            shutdown_request,
                            forced,
                            retired,
                        })
                    }
                    (None, Some(forced), retired) => {
                        Err(EntityRetirementFailure::ForcedRetirementPanicked {
                            termination_notification,
                            forced,
                            retired,
                        })
                    }
                    (None, None, Some(retired)) => {
                        Err(EntityRetirementFailure::RetirementPanicked {
                            termination_notification,
                            retired,
                        })
                    }
                }
            }
            Err(failure) => {
                let retired = catch_unwind(AssertUnwindSafe(|| {
                    self.definition.retired(
                        entity_id,
                        activation_id,
                        Err(failure),
                        retirement_report,
                    );
                }))
                .err();
                Err(EntityRetirementFailure::ActorRetirementUnavailable {
                    termination_notification,
                    shutdown_request,
                    forced,
                    retired,
                })
            }
        };
        // Preserve the original successful final-notification -> metrics ->
        // resident-release ordering. Caught failures also complete this release.
        self.metrics.retired();
        drop(lease.resident);
        failure
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ActorExecutionOutcome;
    use crate::local::environment::{LocalResidual, RetirementResources};
    use crate::local::execution::{LocalRetirementRequest, OwnerCancellation};
    use crate::termination::Termination;
    use crate::{ActorFailureAssessment, RetirementAssessment, RetirementNotificationError};
    use behavior::{
        Actions, ActiveTurn, AllocationRejection, BehaviorActed, NoBirths, NoSends, User, UserEvent,
    };
    use behavior_actors::{Crash, Exit, StopOnShutdown};
    use bombay_engine::Completion;
    use communication::Drained;
    use core::mem;
    use core::num::{NonZeroU64, NonZeroUsize};
    use core::pin::pin;
    use core::task::{Context, Poll, Waker};
    use std::any::Any;
    use std::panic::resume_unwind;
    use std::ptr;
    use std::sync::Mutex;
    use std::task::Wake;
    use tokio::runtime::Builder;
    use tokio::sync::oneshot;
    use tokio::task::{JoinError, spawn_blocking};

    use crate::actors::ActorExt;
    use crate::entity::family::assert_activation_metrics;
    use crate::entity::{DrainFailure, DrainStage, EntityMetrics};
    use crate::interface::ExternalActor;

    type Deliveries = Vec<User<MailAddr, Vec<u64>>>;

    #[derive(Default)]
    struct DeliveryLedger {
        received: Deliveries,
        destroyed: Option<oneshot::Sender<Deliveries>>,
    }

    impl Drop for DeliveryLedger {
        fn drop(&mut self) {
            if let Some(destroyed) = self.destroyed.take() {
                let published = destroyed.send(mem::take(&mut self.received));
                assert!(published.is_ok());
            }
        }
    }

    #[crate::actor]
    impl DeliveryLedger {
        fn receive(&mut self, from: MailAddr, values: Vec<u64>) -> BehaviorActed<Self> {
            self.received.push(User::new(from, values));
            Ok(Actions::cont())
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_entity_mailbox_limit_keeps_rejection_and_cancelled_prefix_custody() {
        let addresses = ApplicationAddresses::new();
        let origin = MailAddr(97);
        let address = addresses.allocate().expect("fresh Entity address");
        let original = <StopOnShutdown<DeliveryLedger> as NativeEntity>::launch_entity(
            Arc::new(AppSpaces::default()),
            EntityLaunch {
                address,
                allocations: addresses,
                behavior: DeliveryLedger::default().stop_on_shutdown(),
                mailbox_capacity: MailboxCapacity::new(2).expect("two native Entity slots"),
                activity: Arc::new(ResidentActivity::new()),
                #[cfg(feature = "durable")]
                work: None,
            },
        )
        .await;
        let Ok(mut original) = original else {
            panic!("the actual Entity host commits its original actor");
        };
        original.acknowledge_binding();
        let mut identities = Vec::new();
        for value in 0..2 {
            let values = vec![value];
            identities.push(values.as_ptr());
            let admission = original.actor.try_send_from(origin, values);
            assert!(admission.is_ok());
        }
        let values = vec![2];
        let identity = values.as_ptr();
        let admission = original.actor.try_send_from(origin, values);
        let Err(communication::TrySendError::Full(values)) = admission else {
            panic!("the native Entity mailbox must return its complete third input");
        };
        assert!(ptr::eq(identity, values.as_ptr()));
        let (joined, notification) = original.task.retire().await;
        assert!(notification.is_ok());
        let Ok(ActorExecutionOutcome::Completed {
            behavior,
            residual:
                LocalResidual::Retired {
                    resources:
                        RetirementResources {
                            ingress: Drained { high, normal, .. },
                            descendant_report,
                            capability_failures,
                            retirement_failures,
                            ..
                        },
                    ..
                },
            additional_failures,
            retirement_panics,
            ..
        }) = joined
        else {
            panic!("the original native task returns complete custody");
        };
        assert!(retirement_panics.is_empty());
        assert!(high.is_empty(), "this mailbox has no high lane");
        let accepted: Vec<_> = behavior
            .base()
            .received
            .iter()
            .chain(normal.iter())
            .collect();
        assert_eq!(accepted.len(), identities.len());
        for (index, (delivery, identity)) in accepted.iter().zip(identities).enumerate() {
            assert_eq!(delivery.from, origin);
            assert!(ptr::eq(delivery.message.as_ptr(), identity));
            assert_eq!(
                delivery.message,
                [u64::try_from(index).expect("two inputs fit")]
            );
        }
        assert_eq!(
            descendant_report,
            ActorRetirementReport::new(
                RetirementAssessment::Established,
                ActorFailureAssessment::NoFailuresFound,
            )
        );
        assert!(capability_failures.is_empty());
        assert!(additional_failures.is_empty());
        assert!(retirement_failures.is_empty());
        assert!(ptr::eq(values.as_ptr(), identity));
    }

    /// What one retired notification says about its actor task.
    struct JoinedTask {
        joined: Result<(), JoinError>,
        report: ActorRetirementReport,
    }

    struct LedgerDefinition {
        retired: Mutex<Option<oneshot::Sender<JoinedTask>>>,
        destroyed: Mutex<Option<oneshot::Sender<Deliveries>>>,
    }

    impl EntityDefinition for LedgerDefinition {
        type Id = u64;
        type Behavior = StopOnShutdown<DeliveryLedger>;
        type HydrationError = Never;

        #[expect(
            clippy::unused_async_trait_impl,
            reason = "Hydration retains its cold future boundary."
        )]
        async fn hydrate(&self, id: EntityId<u64>) -> Result<Self::Behavior, Never> {
            assert_eq!(id.into_inner(), 73);
            let destroyed = self.destroyed.lock().expect("destruction custody").take();
            assert!(destroyed.is_some(), "one native hydration");
            Ok(DeliveryLedger {
                received: Vec::new(),
                destroyed,
            }
            .stop_on_shutdown())
        }

        fn activation_failed(
            &self,
            _: EntityId<u64>,
            _: ActivationId,
            _: EntityActivationError<Never, Self::Behavior>,
        ) {
            panic!("the native ledger activation must succeed")
        }

        fn forced_retirement(&self, _: &EntityId<u64>, _: ActivationId, _: DrainFailure) {
            panic!("the native ledger must drain gracefully")
        }

        fn retired(
            &self,
            id: &EntityId<u64>,
            activation: ActivationId,
            joined: Result<(), JoinError>,
            retirement_report: ActorRetirementReport,
        ) {
            assert_eq!((*id).into_inner(), 73);
            assert_eq!(activation.get().get(), 83);
            let sender = self
                .retired
                .lock()
                .expect("retirement custody")
                .take()
                .expect("one native retirement");
            let published = sender.send(JoinedTask {
                joined,
                report: retirement_report,
            });
            assert!(published.is_ok());
        }
    }

    #[tokio::test]
    async fn native_entity_wrapper_and_direct_hosts_retain_exact_actor_retirement() {
        native_entity_retirement_trace(None).await;
    }

    #[tokio::test]
    async fn termination_notification_fault_keeps_completed_native_entity_retirement() {
        native_entity_retirement_trace(Some(Arc::new(vec![131, 137]))).await;
    }

    #[expect(
        clippy::too_many_lines,
        reason = "Keep original deliveries, full native retirement and independent notification custody in one trace."
    )]
    #[allow(
        clippy::cognitive_complexity,
        reason = "keep the complete test scenario and its assertions together"
    )]
    async fn native_entity_retirement_trace(notification_fault: Option<Arc<Vec<u64>>>) {
        let hosts = Arc::new(AppSpaces::default());
        let native_space = Hosts::<DeliveryLedger>::space(&hosts);
        let direct_space = hosts.of::<DeliveryLedger>();
        let (retired_sender, retired_receiver) = oneshot::channel();
        let (destroyed_sender, destroyed_receiver) = oneshot::channel();
        let definition = Arc::new(LedgerDefinition {
            retired: Mutex::new(Some(retired_sender)),
            destroyed: Mutex::new(Some(destroyed_sender)),
        });
        let metrics = Arc::new(EntityMetricState::default());
        let runtime = bombay_entity_runtime(
            Arc::clone(&definition),
            Arc::clone(&hosts),
            ApplicationAddresses::new(),
            EntityCapacity::new(
                NonZeroUsize::new(1).expect("hydration capacity"),
                NonZeroUsize::new(1).expect("resident capacity"),
            )
            .expect("valid entity capacity"),
            Arc::clone(&metrics),
            Handle::current(),
            MailboxCapacity::default(),
        );
        let activation = ActivationId::new(NonZeroU64::new(83).expect("activation"));
        let activated = runtime.activate(EntityId::new(73), activation).await;
        let Ok(Activated { endpoint, lease }) = activated else {
            panic!("real native activation must establish an actor")
        };
        let committed = runtime.fence(endpoint.clone()).await;
        assert!(committed.is_ok());
        let address = endpoint.address();
        let native_endpoint = native_space
            .resolve(&address)
            .map(|actor| actor.as_ref().clone())
            .expect("native endpoint");
        let direct_endpoint = direct_space
            .resolve(&address)
            .expect("direct native endpoint")
            .as_ref()
            .clone();
        assert_eq!(endpoint, native_endpoint);
        assert_eq!(endpoint, direct_endpoint);
        let from = MailAddr(97);
        let native_values = vec![101, 103];
        let native_allocation = native_values.as_ptr();
        let native_delivery = runtime
            .deliver(native_endpoint.clone(), from.into(), native_values)
            .await;
        assert!(native_delivery.is_ok());
        let direct_values = vec![107, 109];
        let direct_allocation = direct_values.as_ptr();
        let direct_delivery = direct_endpoint.send_from(from, direct_values).await;
        assert!(direct_delivery.is_ok());
        let fenced = runtime.fence(endpoint.clone()).await;
        assert!(fenced.is_ok());
        let (waiter, expected_notification) = match notification_fault {
            Some(cause) => {
                let original = Arc::downgrade(&cause);
                let payload: Box<dyn Any + Send> = Box::new(cause);
                let allocation = ptr::from_ref(payload.as_ref()).cast::<()>();
                (
                    Waker::from(Arc::new(TerminationWaiter {
                        cause: Mutex::new(Some(payload)),
                    })),
                    Some((original, allocation)),
                )
            }
            None => (Waker::noop().clone(), None),
        };
        let mut notification = pin!(endpoint.termination());
        let before_shutdown = notification
            .as_mut()
            .poll(&mut Context::from_waker(&waiter));
        assert!(before_shutdown.is_pending());
        // Keep this registered waiter unpolled until its actual producer completes.
        // The independent observer below preserves the complete selected stop fact.
        let requested = request_actor_shutdown(&endpoint, &lease.actor.control, Ingress::new());
        assert_eq!(requested, Ok(()));
        let actual_stopped = endpoint.termination().await;
        assert_eq!(actual_stopped, Ok(Exit::Normal));
        let retired = runtime
            .retire(
                &EntityId::new(73),
                activation,
                lease,
                RetirementMode::Graceful,
            )
            .await;
        let notified = notification.await;
        assert_eq!(notified, Ok(Exit::Normal));
        assert_eq!(runtime.residents.available_permits(), 1);
        assert_eq!(runtime.hydrations.available_permits(), 1);
        let JoinedTask {
            joined,
            report: retirement_report,
        } = retired_receiver
            .await
            .expect("original native join result and its assessment");
        assert_eq!(
            retirement_report.retirement(),
            RetirementAssessment::Established
        );
        let expected_failures = match &expected_notification {
            Some(_) => ActorFailureAssessment::FailuresFound,
            None => ActorFailureAssessment::NoFailuresFound,
        };
        assert_eq!(retirement_report.failures(), expected_failures);
        assert!(
            matches!(joined, Ok(())),
            "native shutdown must join its completed actor task"
        );
        let stopped = endpoint.termination().await;
        assert_eq!(stopped, Ok(Exit::Normal));
        let received = destroyed_receiver
            .await
            .expect("the runtime destroys the retained ledger before its notification");
        assert_eq!(received.len(), 2);
        assert_eq!(received[0], User::new(from, vec![101, 103]));
        assert_eq!(received[0].message.as_ptr(), native_allocation);
        assert_eq!(received[1], User::new(from, vec![107, 109]));
        assert_eq!(received[1].message.as_ptr(), direct_allocation);
        let absent_native = native_space.resolve(&address);
        let absent_direct = direct_space.resolve(&address);
        assert!(absent_native.is_none());
        assert!(absent_direct.is_none());
        assert_eq!(endpoint, native_endpoint);
        assert_eq!(endpoint, direct_endpoint);
        for captured in [native_endpoint, direct_endpoint, endpoint] {
            let values = vec![113, 127];
            let allocation = values.as_ptr();
            let rejected = captured.send_from(from, values).await;
            let original = rejected
                .expect_err("retired native endpoint stays closed")
                .into_message();
            assert_eq!(original, [113, 127]);
            assert_eq!(original.as_ptr(), allocation);
        }
        match (retired, expected_notification) {
            (Ok(()), None) => {}
            (
                Err(EntityRetirementFailure::TerminationNotificationFailed {
                    error: RetirementNotificationError::Panicked { payload },
                }),
                Some((original, allocation)),
            ) => {
                assert_eq!(original.strong_count(), 1);
                assert_eq!(ptr::from_ref(payload.as_ref()).cast::<()>(), allocation);
                let cause = payload
                    .downcast::<Arc<Vec<u64>>>()
                    .expect("original waiter cause");
                assert_eq!(cause.as_slice(), [131, 137]);
            }
            _ => panic!(
                "the real sole notification fault remains distinct from clean native retirement"
            ),
        }
    }

    #[tokio::test]
    async fn fresh_native_endpoints_distinguish_equal_addresses_and_mailbox_kinds() {
        let standard = ExternalActor::<DeliveryLedger>::establish(
            &ApplicationAddresses::new(),
            MailboxCapacity::default(),
        )
        .expect("real standard endpoint");
        let mut previous = None;
        for (values, expected) in [(vec![131, 137], [131, 137]), (vec![149, 151], [149, 151])] {
            let allocation = values.as_ptr();
            let hosts = Arc::new(AppSpaces::default());
            let (retired_sender, retired_receiver) = oneshot::channel();
            let (destroyed_sender, destroyed_receiver) = oneshot::channel();
            let definition = Arc::new(LedgerDefinition {
                retired: Mutex::new(Some(retired_sender)),
                destroyed: Mutex::new(Some(destroyed_sender)),
            });
            let runtime = bombay_entity_runtime(
                definition,
                Arc::clone(&hosts),
                ApplicationAddresses::new(),
                EntityCapacity::new(NonZeroUsize::MIN, NonZeroUsize::MIN)
                    .expect("valid entity capacity"),
                Arc::new(EntityMetricState::default()),
                Handle::current(),
                MailboxCapacity::default(),
            );
            let activation = ActivationId::new(NonZeroU64::new(83).expect("activation"));
            let activated = runtime.activate(EntityId::new(73), activation).await;
            let Ok(Activated { endpoint, lease }) = activated else {
                panic!("fresh native endpoint must be established");
            };
            assert_eq!(endpoint.address(), standard.address());
            assert_ne!(endpoint.established_recipient(), standard.recipient());
            if let Some(old) = &previous {
                assert_ne!(&endpoint, old);
            }
            let admitted = runtime
                .deliver(endpoint.clone(), standard.address().into(), values)
                .await;
            assert!(admitted.is_ok());
            let fenced = runtime.fence(endpoint.clone()).await;
            assert!(fenced.is_ok());
            let requested = request_actor_shutdown(&endpoint, &lease.actor.control, Ingress::new());
            assert_eq!(requested, Ok(()));
            let stopped = endpoint.termination().await;
            assert_eq!(stopped, Ok(Exit::Normal));
            let retired = runtime
                .retire(
                    &EntityId::new(73),
                    activation,
                    lease,
                    RetirementMode::Graceful,
                )
                .await;
            let JoinedTask {
                joined,
                report: retirement_report,
            } = retired_receiver
                .await
                .expect("original native join result and report");
            assert!(retired.is_ok());
            assert_eq!(
                retirement_report.retirement(),
                RetirementAssessment::Established
            );
            assert_eq!(
                retirement_report.failures(),
                ActorFailureAssessment::NoFailuresFound
            );
            joined.expect("actual joined actor");
            let received = destroyed_receiver
                .await
                .expect("the runtime destroys the retained ledger before its notification");
            assert_eq!(received.len(), 1);
            assert_eq!(received[0].from, standard.address());
            assert_eq!(received[0].message, expected);
            assert_eq!(received[0].message.as_ptr(), allocation);
            assert!(
                hosts
                    .of::<DeliveryLedger>()
                    .resolve(&endpoint.address())
                    .is_none()
            );
            previous = Some(endpoint);
        }
    }

    struct ShutdownConversionActor {
        entries: Arc<Vec<u64>>,
    }

    struct ShutdownConversionEvent(User<MailAddr, Never>);

    impl UserEvent for ShutdownConversionEvent {
        type Addr = MailAddr;
        type Message = Never;
        fn user(from: MailAddr, message: Never) -> Self {
            Self(User::new(from, message))
        }
        fn into_user(self) -> Result<User<MailAddr, Never>, Self> {
            Ok(self.0)
        }
    }

    impl InjectEvent<ShutdownRequested, Here> for ShutdownConversionEvent {
        fn inject_at(_: ShutdownRequested) -> Self {
            panic!("original application shutdown conversion panic");
        }
    }

    impl Protocol for ShutdownConversionActor {
        type Addr = MailAddr;
        type Msg = Never;
    }

    impl Behavior for ShutdownConversionActor {
        type Protocol = Self;
        type Event = ShutdownConversionEvent;
        type Sends = NoSends;
        type Ph = Never;
        type Error = Never;
        type Birth = NoBirths;
        fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
            match event.0.message {}
        }
    }

    impl BehaviorBase for ShutdownConversionActor {
        type Base = Self;
        fn base(&self) -> &Self {
            self
        }
    }

    struct TerminationWaiter {
        cause: Mutex<Option<Box<dyn Any + Send>>>,
    }

    impl Wake for TerminationWaiter {
        fn wake(self: Arc<Self>) {
            let cause = self.cause.lock().expect("one actual waiter cause").take();
            if let Some(cause) = cause {
                resume_unwind(cause);
            }
        }
    }

    /// One forced notification, with the termination seen while it ran.
    struct ForcedNotice {
        id: EntityId<u64>,
        activation: ActivationId,
        reason: DrainFailure,
        endpoint: ActorRef<ShutdownConversionActor>,
        termination: Poll<Termination<MailAddr>>,
    }

    /// One retired notification.
    struct RetiredNotice {
        id: EntityId<u64>,
        activation: ActivationId,
        actor: JoinedTask,
    }

    struct ShutdownConversionDefinition {
        retirement_fault: Mutex<Option<Box<dyn Any + Send>>>,
        entries: Arc<Vec<u64>>,
        endpoint: Mutex<Option<ActorRef<ShutdownConversionActor>>>,
        forced: Mutex<Vec<ForcedNotice>>,
        retirement: Mutex<Option<RetiredNotice>>,
    }

    impl EntityDefinition for ShutdownConversionDefinition {
        type Id = u64;
        type Behavior = ShutdownConversionActor;
        type HydrationError = Never;
        fn hydrate(
            &self,
            _: EntityId<u64>,
        ) -> impl Future<Output = Result<Self::Behavior, Never>> + Send {
            let entries = Arc::clone(&self.entries);
            async move { Ok(ShutdownConversionActor { entries }) }
        }
        fn activation_failed(
            &self,
            _: EntityId<u64>,
            _: ActivationId,
            _: EntityActivationError<Never, Self::Behavior>,
        ) {
            panic!("the real native activation must succeed");
        }
        fn forced_retirement(
            &self,
            id: &EntityId<u64>,
            activation: ActivationId,
            reason: DrainFailure,
        ) {
            let endpoint = self
                .endpoint
                .lock()
                .expect("outside callback input owner")
                .take()
                .expect("original actual activated endpoint");
            let observation = {
                let mut termination = pin!(endpoint.termination());
                let mut context = Context::from_waker(Waker::noop());
                termination.as_mut().poll(&mut context)
            };
            self.forced
                .lock()
                .expect("outside callback observation owner")
                .push(ForcedNotice {
                    id: *id,
                    activation,
                    reason,
                    endpoint,
                    termination: observation,
                });
        }
        fn retired(
            &self,
            id: &EntityId<u64>,
            activation: ActivationId,
            joined: Result<(), JoinError>,
            retirement_report: ActorRetirementReport,
        ) {
            let prior = self
                .retirement
                .lock()
                .expect("outside application callback owner")
                .replace(RetiredNotice {
                    id: *id,
                    activation,
                    actor: JoinedTask {
                        joined,
                        report: retirement_report,
                    },
                });
            assert!(prior.is_none());
            let fault = self
                .retirement_fault
                .lock()
                .expect("one original callback fault")
                .take();
            if let Some(fault) = fault {
                resume_unwind(fault);
            }
        }
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "The complete original and native conversion traces join their actor owners before the custody oracles."
    )]
    async fn shutdown_conversion_fault_keeps_the_same_actor_owner_until_join() {
        let executor = Handle::current();
        let inputs = Arc::new(vec![17_u64, 43]);
        let allocation = inputs.as_ptr();
        let addresses = ApplicationAddresses::new();
        let address = addresses.allocate().expect("real original actor address");
        let spaces = Arc::new(AppSpaces::default());
        let original = <ShutdownConversionActor as NativeEntity>::launch_entity(
            Arc::clone(&spaces),
            EntityLaunch {
                address,
                allocations: addresses.clone(),
                behavior: ShutdownConversionActor {
                    entries: Arc::clone(&inputs),
                },
                mailbox_capacity: MailboxCapacity::default(),
                activity: Arc::new(ResidentActivity::new()),
                #[cfg(feature = "durable")]
                work: None,
            },
        )
        .await;
        let Ok(mut original) = original else {
            panic!("real original actor is privately committed")
        };
        original.acknowledge_binding();
        // The original production conversion, while its exact actor owner remains
        // outside this narrowly caught application call. No fabricated JoinError.
        let rejected_conversion = catch_unwind(AssertUnwindSafe(|| {
            request_actor_shutdown(&original.actor, &original.control, Ingress::new())
        }));
        let (original, termination_notification) = original.task.retire().await;
        let original_report =
            ActorRetirementReport::from_joined(&original, &termination_notification);
        assert_eq!(
            original_report.retirement(),
            RetirementAssessment::Established
        );
        assert_eq!(
            original_report.failures(),
            ActorFailureAssessment::NoFailuresFound
        );
        assert!(termination_notification.is_ok());
        let Ok(ActorExecutionOutcome::Completed {
            behavior,
            residual:
                LocalResidual::Retired {
                    interpretation,
                    source,
                    settlements,
                    received_interpretation,
                    received_source,
                    source_index,
                    acquired_ingress,
                    resources:
                        RetirementResources {
                            ingress:
                                Drained {
                                    control,
                                    high,
                                    normal,
                                },
                            descendants: (),
                            descendant_report,
                            capability_failures,
                            terminal_report,
                            retirement_failures,
                            unread_owner_cancellation,
                            ..
                        },
                },
            additional_failures,
            retirement_panics,
            completion:
                Completion::RetirementRequested(LocalRetirementRequest::OwnerCancellation(
                    OwnerCancellation,
                )),
        }) = original
        else {
            panic!("the surviving original affine owner joins its exact actor")
        };
        assert!(interpretation.is_none());
        assert!(source.is_none());
        assert!(additional_failures.is_empty());
        assert!(received_interpretation.is_none());
        assert!(received_source.is_none());
        assert!(source_index.is_none());
        assert!(acquired_ingress.is_none());
        assert!(retirement_failures.is_empty());
        assert!(terminal_report.is_none());
        assert!(rejected_conversion.is_err());
        assert_eq!(behavior.entries.as_ptr(), allocation);
        assert_eq!(behavior.entries.as_slice(), [17, 43]);
        assert!(retirement_panics.is_empty());
        assert!(settlements.is_empty() && control.is_empty());
        assert!(high.is_empty() && normal.is_empty());
        assert_eq!(
            descendant_report,
            ActorRetirementReport::new(
                RetirementAssessment::Established,
                ActorFailureAssessment::NoFailuresFound,
            )
        );
        assert!(capability_failures.is_empty() && unread_owner_cancellation.is_none());
        drop(behavior);

        let notification_values = Arc::new(vec![67_u64, 71]);
        let notification_owner = Arc::downgrade(&notification_values);
        let notification_fault: Box<dyn Any + Send> = Box::new(notification_values);
        let notification_allocation = ptr::from_ref(notification_fault.as_ref()).cast::<()>();
        let retirement_fault: Box<dyn Any + Send> = Box::new(Arc::new(vec![73_u64, 79]));
        let retirement_allocation = ptr::from_ref(retirement_fault.as_ref()).cast::<()>();
        let waiter = Waker::from(Arc::new(TerminationWaiter {
            cause: Mutex::new(Some(notification_fault)),
        }));
        let definition = Arc::new(ShutdownConversionDefinition {
            retirement_fault: Mutex::new(Some(retirement_fault)),
            entries: Arc::clone(&inputs),
            endpoint: Mutex::new(None),
            forced: Mutex::new(Vec::new()),
            retirement: Mutex::new(None),
        });
        let capacity = EntityCapacity::new(NonZeroUsize::MIN, NonZeroUsize::MIN)
            .expect("valid entity capacity");
        let runtime = bombay_entity_runtime(
            Arc::clone(&definition),
            spaces,
            addresses,
            capacity,
            Arc::new(EntityMetricState::default()),
            executor,
            MailboxCapacity::default(),
        );
        let id = EntityId::new(59);
        let activation = ActivationId::new(NonZeroU64::MIN);
        let activated = runtime.activate(id, activation).await;
        let Ok(activated) = activated else {
            panic!("actual native lease is acquired")
        };
        let address = activated.endpoint.address();
        let mut termination = pin!(activated.endpoint.termination());
        let before_retirement = termination.as_mut().poll(&mut Context::from_waker(&waiter));
        assert!(before_retirement.is_pending());
        let prior = definition
            .endpoint
            .lock()
            .expect("actual external callback input")
            .replace(activated.endpoint);
        assert!(prior.is_none());
        let reason = DrainFailure {
            stage: DrainStage::Retirement,
            outstanding_reservations: 0,
        };
        let retired = runtime
            .retire(
                &id,
                activation,
                activated.lease,
                RetirementMode::Forced(reason),
            )
            .await;
        let observed = termination.await;
        let acquired = definition
            .retirement
            .lock()
            .expect("callback follows exact actor join")
            .take();
        // Every lease/actor operation is settled before the final failure oracle.
        let Some(RetiredNotice {
            id: returned_id,
            activation: returned_activation,
            actor:
                JoinedTask {
                    joined: Ok(()),
                    report: retirement_report,
                },
        }) = acquired
        else {
            panic!("actual native callback receives its original join result")
        };
        assert_eq!(
            retirement_report.retirement(),
            RetirementAssessment::Established
        );
        assert_eq!(
            retirement_report.failures(),
            ActorFailureAssessment::FailuresFound
        );
        assert_eq!(returned_id, id);
        assert_eq!(returned_activation, activation);
        assert_eq!(
            Arc::strong_count(&inputs),
            2,
            "only the test and its definition still own the entries of the destroyed actor"
        );
        assert_eq!(runtime.residents.available_permits(), 1);
        assert_eq!(runtime.hydrations.available_permits(), 1);
        assert_eq!(
            notification_owner.strong_count(),
            1,
            "the runtime retains the first original after the consuming callback panic"
        );
        let Err(EntityRetirementFailure::ShutdownRequestPanicked {
            termination_notification: Err(RetirementNotificationError::Panicked { payload }),
            shutdown_request,
            forced: None,
            retired: Some(retired_fault),
        }) = retired
        else {
            panic!("conversion, termination notification and consuming callback faults coexist")
        };
        assert_eq!(observed, Err(Crash::Cancelled));
        let shutdown_cause = shutdown_request
            .downcast::<&str>()
            .expect("original shutdown conversion cause");
        assert_eq!(
            *shutdown_cause,
            "original application shutdown conversion panic"
        );
        assert_eq!(
            ptr::from_ref(payload.as_ref()).cast::<()>(),
            notification_allocation
        );
        assert_eq!(
            ptr::from_ref(retired_fault.as_ref()).cast::<()>(),
            retirement_allocation
        );
        let first_cause = payload
            .downcast::<Arc<Vec<u64>>>()
            .expect("original waiter payload");
        let later_cause = retired_fault
            .downcast::<Arc<Vec<u64>>>()
            .expect("original callback payload");
        assert_eq!(first_cause.as_slice(), [67, 71]);
        assert_eq!(later_cause.as_slice(), [73, 79]);
        let forced = definition
            .forced
            .lock()
            .expect("callback and join are complete");
        let [
            ForcedNotice {
                id: forced_id,
                activation: forced_activation,
                reason: forced_reason,
                endpoint,
                termination: Poll::Pending,
            },
        ] = forced.as_slice()
        else {
            panic!("the forced notification observes the actual live actor before shutdown/join");
        };
        assert_eq!(forced_id, &id);
        assert_eq!(*forced_activation, activation);
        assert_eq!(*forced_reason, reason);
        assert_eq!(endpoint.address(), address);
    }

    #[tokio::test]
    async fn exhausted_entity_allocation_retains_unstarted_state_and_releases_permits() {
        let entries = Arc::new(vec![83_u64, 89]);
        let definition = Arc::new(ShutdownConversionDefinition {
            retirement_fault: Mutex::new(None),
            entries: Arc::clone(&entries),
            endpoint: Mutex::new(None),
            forced: Mutex::new(Vec::new()),
            retirement: Mutex::new(None),
        });
        let spaces = Arc::new(AppSpaces::default());
        let allocations = ApplicationAddresses::from_next(u64::MAX);
        let metrics = Arc::new(EntityMetricState::default());
        let runtime = bombay_entity_runtime(
            definition,
            Arc::clone(&spaces),
            allocations.clone(),
            EntityCapacity::new(NonZeroUsize::MIN, NonZeroUsize::MIN)
                .expect("valid entity capacity"),
            Arc::clone(&metrics),
            Handle::current(),
            MailboxCapacity::default(),
        );
        for generation in [1, 2] {
            let activation =
                ActivationId::new(NonZeroU64::new(generation).expect("actual activation"));
            let refused = runtime.activate(EntityId::new(97), activation).await;
            let Err(EntityActivationError::AllocationRejected { behavior, reason }) = refused
            else {
                panic!(
                    "exhaustion refuses before actor launch, including after permits are returned"
                );
            };
            assert!(Arc::ptr_eq(&entries, &behavior.entries));
            assert_eq!(behavior.entries.as_slice(), [83, 89]);
            assert_eq!(reason, AllocationRejection::Exhausted);
            assert_eq!(runtime.residents.available_permits(), 1);
            assert_eq!(runtime.hydrations.available_permits(), 1);
        }
        assert!(
            spaces
                .of::<ShutdownConversionActor>()
                .resolve(&MailAddr(u64::MAX))
                .is_none()
        );
        let still_exhausted = allocations.allocate();
        assert_eq!(still_exhausted, Err(AllocationRejection::Exhausted));
        assert_activation_metrics(
            &metrics,
            EntityMetrics {
                activations: 0,
                hydration_failures: 0,
                launch_failures: 2,
                capacity_refusals: 0,
                evicted_idle: 0,
                forced_retirements: 0,
                peak_hydrations: 1,
                residents: 0,
            },
        );
    }

    struct JoinedActor;

    #[crate::actor(message = Never)]
    impl JoinedActor {}

    struct JoinDefinition;

    impl EntityDefinition for JoinDefinition {
        type Id = u64;
        type Behavior = StopOnShutdown<JoinedActor>;
        type HydrationError = Never;

        #[expect(
            clippy::unused_async_trait_impl,
            reason = "Defer trait-port work and owned inputs until the future is polled."
        )]
        async fn hydrate(
            &self,
            _: EntityId<Self::Id>,
        ) -> Result<Self::Behavior, Self::HydrationError> {
            Ok(JoinedActor.stop_on_shutdown())
        }

        fn activation_failed(
            &self,
            _: EntityId<Self::Id>,
            _: ActivationId,
            _: EntityActivationError<Self::HydrationError, Self::Behavior>,
        ) {
            unreachable!("the join regression never activates an entity")
        }

        fn forced_retirement(&self, _: &EntityId<Self::Id>, _: ActivationId, _: DrainFailure) {
            unreachable!("the join regression never retires an entity")
        }

        fn retired(
            &self,
            _: &EntityId<Self::Id>,
            _: ActivationId,
            _: Result<(), JoinError>,
            _: ActorRetirementReport,
        ) {
            unreachable!("the join regression never retires an entity")
        }
    }

    #[tokio::test]
    async fn native_join_preserves_a_panicked_task_failure() {
        let mut task = tokio::spawn(async {
            panic!("the native lifecycle task fails");
        });
        let outcome =
            <BombayEntityRuntime<JoinDefinition> as LocalEntityRuntime<u64, Never>>::join(
                &mut task,
            )
            .await;

        let Err(failure) = outcome else {
            panic!("the native join must preserve the failed task")
        };
        assert!(failure.is_panic());
    }

    #[tokio::test]
    async fn native_entity_port_spawns_on_its_selected_host_from_distinct_caller() {
        let caller = Handle::current().id();
        let selected_runtime = Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("real independent selected Entity host");
        let executor = selected_runtime.handle().clone();
        let selected = executor.id();
        let native_runtime = bombay_entity_runtime(
            Arc::new(JoinDefinition),
            Arc::new(AppSpaces::default()),
            ApplicationAddresses::new(),
            EntityCapacity::new(NonZeroUsize::MIN, NonZeroUsize::MIN)
                .expect("valid entity capacity"),
            Arc::new(EntityMetricState::default()),
            executor,
            MailboxCapacity::default(),
        );
        let (task_host, received_host) = oneshot::channel();
        let mut task = native_runtime.spawn(async move {
            let actual_host = Handle::current().id();
            task_host
                .send(actual_host)
                .expect("actual task observation receiver remains owned");
        });
        let actual_host = received_host.await;
        let joined = <BombayEntityRuntime<JoinDefinition> as LocalEntityRuntime<u64, Never>>::join(
            &mut task,
        )
        .await;
        drop(task);
        drop(native_runtime);
        let released_host = spawn_blocking(move || drop(selected_runtime)).await;

        let Ok(()) = released_host else {
            panic!("the selected host is disposed after its native task joins")
        };
        let Ok(()) = joined else {
            panic!("the actual owning native Entity port joins its task")
        };
        let Ok(actual_host) = actual_host else {
            panic!("the actual task returns its observed runtime identity")
        };
        assert_ne!(selected, caller);
        assert_eq!(
            actual_host, selected,
            "native Entity lifecycle task must use its selected host"
        );
    }
}
