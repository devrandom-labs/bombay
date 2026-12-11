//! Nominal native Entity definitions, stable references, and family products.

use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::num::NonZeroUsize;
use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Semaphore;
use tokio::task::JoinError;

use behavior::{
    ActionItem, AllocationRejection, Behavior, BehaviorBase, BehaviorMessage, BehaviorSettlements,
    BirthMode, ClassifySettlement, Here, InjectEvent, InterpretItem, InterpretationProgress,
    InterpreterRequest, ItemSettlement, Never, NoBirthProtocols, NoReturnToEmitter, Protocol,
    finish_item, prepare_item,
};
use behavior_actors::ShutdownRequested;

use crate::address::MailAddr;
use crate::capabilities::ApplicationCapabilities;
use crate::launch::{LaunchPhase, LaunchRefusal, SpawnError};
use crate::local::endpoint::ActorRef;
use crate::terminal::RetirementNotificationError;
use crate::termination::ActorRetirementReport;
use crate::topology::AppSpaces;

#[cfg(feature = "durable")]
use super::bombay::HydrationHost;
use super::bombay::{
    BombayEntityRuntime, EntityHost, NativeEntity, NativeEntityLease, bombay_entity_runtime,
};
#[cfg(all(feature = "durable", feature = "remote"))]
use super::runtime::DispatchWait;
use super::runtime::EntityReceptionist;
#[cfg(all(test, feature = "durable", not(bombay_layer_check)))]
use super::runtime::EntityShutdown;
use super::{
    ActivationId, AdmissionFailure, DirectoryConfig, DrainFailure, EntityId, EntityRetirementError,
    EntityRuntime, FamilyRetirement, Passivation, RetirementMode,
};

/// One nominal, asynchronously hydrated native Entity family.
#[cfg_attr(
    all(feature = "durable", not(bombay_layer_check)),
    doc = r"

Only the native durable host can select separate replay accounting. An ordinary
downstream definition implements `hydrate` and keeps the normal family limit.

```compile_fail,E0050
use bombay::behavior::Never;
use bombay::entity::{EntityDefinition, EntityId, HydrationTiming};
use bombay::prelude::*;

struct Ordinary;
#[bombay::actor(message = Never)]
impl Ordinary {}

struct Family;
impl EntityDefinition for Family {
    type Id = u64;
    type Behavior = StopOnShutdown<Ordinary>;
    type HydrationError = Never;

    async fn hydrate(&self, _: EntityId<u64>) -> Result<Self::Behavior, Never> {
        Ok(Ordinary.stop_on_shutdown())
    }

    fn hydration_timing(&self) -> HydrationTiming {
        HydrationTiming::Replay
    }
}
```
"
)]
pub trait EntityDefinition: Send + Sync + 'static {
    /// Stable domain identity stored by one Entity reference.
    type Id: Clone + Eq + Hash + Send + Sync + 'static;
    /// Complete authored actor stack for one live incarnation.
    #[allow(
        private_bounds,
        reason = "only the application runtime launches Entity incarnations"
    )]
    type Behavior: BehaviorSettlements<
            Protocol: Protocol<Addr = MailAddr, Msg: Send + 'static>,
            Event: InjectEvent<ShutdownRequested, Here> + Send + 'static,
            Sends: Send + 'static,
            Error: Send + 'static,
            Birth: BirthMode<Child: Send + 'static>,
            Settlements: ClassifySettlement + Send + 'static,
            InterpretationCustody: Send + 'static,
            SourceCustody: Send + 'static,
            Ph = Never,
        > + BehaviorBase
        + NativeEntity
        + Send
        + 'static;
    /// Exact failure returned while reconstructing domain state.
    type HydrationError: Send + 'static;

    /// Reconstruct the authored actor state before it becomes routable.
    fn hydrate(
        &self,
        id: EntityId<Self::Id>,
    ) -> impl Future<Output = Result<Self::Behavior, Self::HydrationError>> + Send;

    /// Native hydration accounting for this definition.
    #[doc(hidden)]
    #[cfg(feature = "durable")]
    fn hydration_timing(&self, _host: HydrationHost) -> HydrationTiming {
        HydrationTiming::Activation
    }

    #[cfg(all(test, feature = "durable", not(bombay_layer_check)))]
    fn interrupt_fence(&self) -> Option<()> {
        None
    }

    /// Consume one exact activation failure.
    ///
    /// The default drops the identity, activation and failure without storing
    /// them. The family metrics and any error returned to the caller remain.
    fn activation_failed(
        &self,
        _id: EntityId<Self::Id>,
        _activation: ActivationId,
        _failure: EntityActivationError<Self::HydrationError, Self::Behavior>,
    ) {
    }

    /// Consume one exact actor-originated admission refusal.
    ///
    /// The default drops the identity and the refusal, including its original
    /// message, without storing them.
    fn admission_refused(
        &self,
        _id: EntityId<Self::Id>,
        _failure: AdmissionFailure<BehaviorMessage<Self::Behavior>>,
    ) {
    }

    /// Observe the original identity and consume the exact forced-drain reason.
    /// Invoked before shutdown conversion and actor join, with the original lease
    /// held outside the user call. Any key clone performed here is application policy.
    ///
    /// The default drops the drain reason without storing it; the family
    /// metrics still count the forced retirement.
    fn forced_retirement(
        &self,
        _id: &EntityId<Self::Id>,
        _activation: ActivationId,
        _failure: DrainFailure,
    ) {
    }

    /// Observe one joined incarnation and its runtime assessment while borrowing identity.
    /// `joined` is the original task join result; the assessment covers the
    /// actor-owned subtree. The runtime destroys the retained actor state
    /// before this notification, which runs before any later reactivation.
    /// Outside keys, modes, prior results and original callback panics survive
    /// a panicking callback.
    ///
    /// The default drops the join result and its assessment without storing
    /// them; family shutdown and metrics are unaffected.
    fn retired(
        &self,
        _id: &EntityId<Self::Id>,
        _activation: ActivationId,
        _joined: Result<(), JoinError>,
        _retirement_report: ActorRetirementReport,
    ) {
    }
}

/// When the native family spends a hydration permit.
#[doc(hidden)]
#[cfg(feature = "durable")]
pub enum HydrationTiming {
    /// Hydrate before publishing the actor.
    Activation,
    /// Hydrate separately for a durable writer after publishing its lookup shell.
    Replay,
}

/// Available failures after a native actor task has finished and its original
/// result has been handed to the consuming application retirement notification.
/// Payloads are original opaque panics from shutdown conversion and independent user callbacks.
/// A task-unavailable row never claims that descendant cleanup was acquired.
#[derive(thiserror::Error)]
pub enum EntityRetirementFailure {
    /// The raw actor task ended without an acquired full actor retirement.
    #[error("actor retirement unavailable after actor task join")]
    ActorRetirementUnavailable {
        termination_notification: Result<(), RetirementNotificationError>,
        shutdown_request: Option<Box<dyn Any + Send>>,
        forced: Option<Box<dyn Any + Send>>,
        retired: Option<Box<dyn Any + Send>>,
    },
    /// Original consuming shutdown conversion panicked; later failures coexist.
    #[error("application shutdown conversion panicked during native retirement")]
    ShutdownRequestPanicked {
        termination_notification: Result<(), RetirementNotificationError>,
        shutdown_request: Box<dyn Any + Send>,
        forced: Option<Box<dyn Any + Send>>,
        retired: Option<Box<dyn Any + Send>>,
    },
    /// The forced-retirement notification panicked; its final notification still ran.
    #[error("application forced retirement notification panicked")]
    ForcedRetirementPanicked {
        termination_notification: Result<(), RetirementNotificationError>,
        forced: Box<dyn Any + Send>,
        retired: Option<Box<dyn Any + Send>>,
    },
    /// The final consuming retirement notification panicked.
    #[error("application retirement notification panicked")]
    RetirementPanicked {
        termination_notification: Result<(), RetirementNotificationError>,
        retired: Box<dyn Any + Send>,
    },
    /// Native join and application callbacks succeeded, but termination notification failed.
    #[error("actor termination notification failed")]
    TerminationNotificationFailed { error: RetirementNotificationError },
}

impl fmt::Debug for EntityRetirementFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ActorRetirementUnavailable { .. } => formatter
                .debug_struct("ActorRetirementUnavailable")
                .finish_non_exhaustive(),
            Self::ShutdownRequestPanicked { .. } => formatter
                .debug_struct("ShutdownRequestPanicked")
                .finish_non_exhaustive(),
            Self::ForcedRetirementPanicked { .. } => formatter
                .debug_struct("ForcedRetirementPanicked")
                .finish_non_exhaustive(),
            Self::TerminationNotificationFailed { .. } => formatter
                .debug_struct("TerminationNotificationFailed")
                .finish_non_exhaustive(),
            Self::RetirementPanicked { .. } => formatter
                .debug_struct("RetirementPanicked")
                .finish_non_exhaustive(),
        }
    }
}

/// Validated native hydration and resident limits for one family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntityCapacity {
    concurrent_hydrations: NonZeroUsize,
    residents: NonZeroUsize,
}

impl EntityCapacity {
    /// Largest supported value for either limit.
    pub const MAX_PERMITS: usize = Semaphore::MAX_PERMITS;

    /// Bind independent hydration-work and active-or-activating limits.
    ///
    /// # Errors
    /// Returns the bound and original value if either limit exceeds
    /// [`Self::MAX_PERMITS`]. Hydrations are checked first.
    pub const fn new(
        concurrent_hydrations: NonZeroUsize,
        residents: NonZeroUsize,
    ) -> Result<Self, EntityCapacityError> {
        if concurrent_hydrations.get() > Self::MAX_PERMITS {
            return Err(EntityCapacityError::HydrationsAboveMaximum {
                value: concurrent_hydrations,
            });
        }
        if residents.get() > Self::MAX_PERMITS {
            return Err(EntityCapacityError::ResidentsAboveMaximum { value: residents });
        }
        Ok(Self {
            concurrent_hydrations,
            residents,
        })
    }

    /// Limits for a small family with two concurrent hydrations and 32 residents.
    #[must_use]
    pub const fn standard() -> Self {
        const {
            let hydrations = NonZeroUsize::new(2).expect("positive hydration limit");
            let residents = NonZeroUsize::new(32).expect("positive resident limit");
            match Self::new(hydrations, residents) {
                Ok(capacity) => capacity,
                Err(_) => panic!("standard Entity capacity must fit the native limit"),
            }
        }
    }

    pub(crate) const fn concurrent_hydrations(self) -> NonZeroUsize {
        self.concurrent_hydrations
    }

    pub(crate) const fn residents(self) -> NonZeroUsize {
        self.residents
    }
}

impl Default for EntityCapacity {
    fn default() -> Self {
        Self::standard()
    }
}

/// A rejected family capacity limit with its original value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum EntityCapacityError {
    /// The concurrent hydration limit exceeds the native maximum.
    #[error(
        "concurrent hydration limit {value} exceeds {}",
        EntityCapacity::MAX_PERMITS
    )]
    HydrationsAboveMaximum {
        /// The requested hydration limit.
        value: NonZeroUsize,
    },
    /// The resident limit exceeds the native maximum.
    #[error("resident limit {value} exceeds {}", EntityCapacity::MAX_PERMITS)]
    ResidentsAboveMaximum {
        /// The requested resident limit.
        value: NonZeroUsize,
    },
}

/// Exact phase and fact that prevented native activation.
pub enum EntityActivationError<Hydration, B> {
    /// The exact directory activation ended before native launch.
    #[cfg(feature = "durable")]
    ActivationEnded,
    /// The explicit active-or-activating family bound was full.
    ResidentCapacity,
    /// Domain reconstruction failed before address allocation.
    Hydration(Hydration),
    /// Address allocation refused before an actor task existed.
    AllocationRejected {
        behavior: B,
        reason: AllocationRejection,
    },
    /// Actor launch failed; the runtime joined and assessed the failed actor.
    Launch {
        phase: LaunchPhase,
        retirement_report: ActorRetirementReport,
        termination_notification: Result<(), RetirementNotificationError>,
    },
}

impl<Hydration, B> EntityActivationError<Hydration, B>
where
    B: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>>,
{
    pub(crate) fn from_launch(failure: SpawnError<B, ()>) -> Self {
        match failure.into_refusal() {
            LaunchRefusal::Unallocated { behavior, reason } => {
                Self::AllocationRejected { behavior, reason }
            }
            LaunchRefusal::Retired {
                phase,
                retirement_report,
                termination_notification,
            } => Self::Launch {
                phase,
                retirement_report,
                termination_notification,
            },
        }
    }
}

/// Fixed-cardinality observations for one native family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntityMetrics {
    pub activations: usize,
    pub hydration_failures: usize,
    pub launch_failures: usize,
    pub capacity_refusals: usize,
    pub forced_retirements: usize,
    pub peak_hydrations: usize,
    pub residents: usize,
}

#[derive(Default)]
pub(crate) struct EntityMetricState {
    activations: AtomicUsize,
    hydration_failures: AtomicUsize,
    launch_failures: AtomicUsize,
    capacity_refusals: AtomicUsize,
    forced_retirements: AtomicUsize,
    active_hydrations: AtomicUsize,
    peak_hydrations: AtomicUsize,
    residents: AtomicUsize,
}

impl EntityMetricState {
    pub(crate) fn activation_succeeded(&self) {
        self.activations.fetch_add(1, Ordering::Relaxed);
        self.residents.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn hydration_started(&self) {
        let active = self.active_hydrations.fetch_add(1, Ordering::Relaxed) + 1;
        self.peak_hydrations.fetch_max(active, Ordering::Relaxed);
    }

    pub(crate) fn hydration_finished(&self) {
        self.active_hydrations.fetch_sub(1, Ordering::Relaxed);
    }

    pub(crate) fn hydration_failed(&self) {
        self.hydration_failures.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn launch_failed(&self) {
        self.launch_failures.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn capacity_refused(&self) {
        self.capacity_refusals.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn forced_retirement(&self) {
        self.forced_retirements.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn retired(&self) {
        self.residents.fetch_sub(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> EntityMetrics {
        EntityMetrics {
            activations: self.activations.load(Ordering::Relaxed),
            hydration_failures: self.hydration_failures.load(Ordering::Relaxed),
            launch_failures: self.launch_failures.load(Ordering::Relaxed),
            capacity_refusals: self.capacity_refusals.load(Ordering::Relaxed),
            forced_retirements: self.forced_retirements.load(Ordering::Relaxed),
            peak_hydrations: self.peak_hydrations.load(Ordering::Relaxed),
            residents: self.residents.load(Ordering::Relaxed),
        }
    }
}

impl<C, N, P, Bindings, D, Path, Services> InterpretItem<EntityAdmission<D>, C::Event, Path>
    for ApplicationCapabilities<C, N, P, Bindings, Services>
where
    C: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    D: EntityDefinition,
    Self: Send,
{
    #[expect(
        clippy::manual_async_fn,
        reason = "retain the original receiving-loan opaque future; an async function captures unused route tags and would require new lifetime bounds"
    )]
    fn interpret_item<'a>(
        &'a mut self,
        input: <EntityAdmission<D> as ActionItem>::Input<'a>,
        received: &'a mut Option<<EntityAdmission<D> as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        EntityAdmission<D>: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            if input.is_none() {
                return;
            }
            EntityAdmission::interpret(input, self.address()).await;
            *received = Some(ItemSettlement::Accepted(()));
        }
    }
}

#[cfg(test)]
pub(super) fn assert_activation_metrics(metrics: &EntityMetricState, expected: EntityMetrics) {
    assert_eq!(metrics.snapshot(), expected);
}

type InstalledRuntimeFor<D> = EntityRuntime<
    <D as EntityDefinition>::Id,
    BehaviorMessage<<D as EntityDefinition>::Behavior>,
    BombayEntityRuntime<D>,
>;
#[cfg(all(feature = "durable", feature = "remote"))]
pub(crate) type EntityDispatch<D> = DispatchWait<
    <D as EntityDefinition>::Id,
    BehaviorMessage<<D as EntityDefinition>::Behavior>,
    BombayEntityRuntime<D>,
>;
type ReceptionistFor<D> = EntityReceptionist<
    <D as EntityDefinition>::Id,
    BehaviorMessage<<D as EntityDefinition>::Behavior>,
    BombayEntityRuntime<D>,
    MailAddr,
    ActorRef<<<D as EntityDefinition>::Behavior as Behavior>::Protocol>,
    NativeEntityLease<D>,
    tokio::task::JoinHandle<()>,
    JoinError,
    EntityRetirementFailure,
>;

/// Cloneable receptionist for one application-installed native family.
pub struct Entities<D>
where
    D: EntityDefinition,
{
    receptionist: ReceptionistFor<D>,
    definition: Arc<D>,
}

impl<D> Clone for Entities<D>
where
    D: EntityDefinition,
{
    fn clone(&self) -> Self {
        Self {
            receptionist: self.receptionist.clone(),
            definition: Arc::clone(&self.definition),
        }
    }
}

impl<D> Entities<D>
where
    D: EntityDefinition,
{
    #[cfg(feature = "durable")]
    pub(crate) fn definition(&self) -> &D {
        &self.definition
    }

    #[cfg(all(test, feature = "durable", not(bombay_layer_check)))]
    pub(crate) async fn shutdown_for_test(
        &self,
    ) -> EntityShutdown<JoinError, EntityRetirementFailure, D::Id> {
        self.receptionist.shutdown_for_test().await
    }

    fn from_runtime(runtime: &InstalledRuntimeFor<D>, definition: Arc<D>) -> Self {
        Self {
            receptionist: runtime.receptionist(),
            definition,
        }
    }

    /// Bind one domain identity into a stable family-specific reference.
    #[must_use]
    pub fn entity(&self, id: D::Id) -> EntityRef<D> {
        EntityRef {
            entities: self.clone(),
            id: EntityId::new(id),
        }
    }

    /// Retire the live incarnation of `id` through its processing fence.
    ///
    /// Completion is published after the captured incarnation's routing entry
    /// is removed. The mode reports graceful fencing or the original forced
    /// reason, not error-free cleanup; native and callback failures remain in
    /// the family's shutdown evidence.
    ///
    /// # Errors
    /// Returns the exact early refusal without affecting another incarnation.
    pub async fn retire_entity(&self, id: &D::Id) -> Result<RetirementMode, EntityRetirementError> {
        self.receptionist
            .retire_entity(&EntityId::new(id.clone()))
            .await
    }

    /// Begin passivation of the live incarnation of `id`.
    #[must_use]
    pub fn passivate(&self, id: &D::Id) -> Passivation {
        self.receptionist.passivate(&EntityId::new(id.clone()))
    }
}

/// Stable identity reference to one native Entity definition.
pub struct EntityRef<D>
where
    D: EntityDefinition,
{
    entities: Entities<D>,
    id: EntityId<D::Id>,
}

impl<D> Clone for EntityRef<D>
where
    D: EntityDefinition,
{
    fn clone(&self) -> Self {
        Self {
            entities: self.entities.clone(),
            id: self.id.clone(),
        }
    }
}

impl<D> EntityRef<D>
where
    D: EntityDefinition,
{
    /// Borrow the stable domain identity.
    #[must_use]
    pub const fn id(&self) -> &D::Id {
        self.id.get()
    }

    pub(crate) async fn admit_from(
        &self,
        origin: MailAddr,
        command: BehaviorMessage<D::Behavior>,
    ) -> Result<(), AdmissionFailure<BehaviorMessage<D::Behavior>>> {
        self.entities
            .receptionist
            .admit(origin, self.id.clone(), command)
            .await
    }

    #[cfg(all(feature = "durable", feature = "remote"))]
    pub(crate) fn dispatch_from(
        &self,
        origin: MailAddr,
        command: BehaviorMessage<D::Behavior>,
    ) -> Result<EntityDispatch<D>, AdmissionFailure<BehaviorMessage<D::Behavior>>> {
        self.entities
            .receptionist
            .dispatch(origin, self.id.clone(), command)
    }

    /// Form one typed request for the emitting actor's interpreter.
    #[must_use]
    pub fn request(&self, command: BehaviorMessage<D::Behavior>) -> EntityAdmission<D> {
        EntityAdmission {
            entity: self.clone(),
            command,
        }
    }
}

/// One actor-originated command admitted by the emitting actor's interpreter.
pub struct EntityAdmission<D>
where
    D: EntityDefinition,
{
    pub(crate) entity: EntityRef<D>,
    pub(crate) command: BehaviorMessage<D::Behavior>,
}

impl<D> InterpreterRequest for EntityAdmission<D>
where
    D: EntityDefinition,
{
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

impl<D> ActionItem for EntityAdmission<D>
where
    D: EntityDefinition,
{
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
    type Custody = (Option<Self>, Option<Self::Reply>);
    type Input<'a>
        = &'a mut Option<Self>
    where
        Self: 'a;
    type Reply = ItemSettlement<Self, (), Never, Never>;

    fn prepare_interpretation(
        progress: &mut Option<InterpretationProgress<Self, Self::Custody, Self::Reply>>,
    ) {
        prepare_item::<Self>(progress);
    }

    fn interpretation_input<'a>(
        custody: &'a mut Self::Custody,
    ) -> Option<(Self::Input<'a>, &'a mut Option<Self::Reply>)>
    where
        Self: 'a,
    {
        let (input, received) = custody;
        if input.is_some() && received.is_none() {
            Some((input, received))
        } else {
            None
        }
    }

    fn finish_interpretation(
        progress: &mut Option<InterpretationProgress<Self, Self::Custody, Self::Reply>>,
    ) {
        finish_item::<Self>(progress);
    }
}

impl<D> EntityAdmission<D>
where
    D: EntityDefinition,
{
    pub(crate) async fn interpret(input: &mut Option<Self>, origin: MailAddr) {
        let Some(admission) = input.as_ref() else {
            return;
        };
        let notification_id = admission.entity.id.clone();
        let admission_id = admission.entity.id.clone();
        let Some(Self { entity, command }) = input.take() else {
            return;
        };
        if let Err(failure) = entity
            .entities
            .receptionist
            .admit(origin, admission_id, command)
            .await
        {
            entity
                .entities
                .definition
                .admission_refused(notification_id, failure);
        }
    }
}

/// One installed native family: its runtime, receptionist and metrics.
pub(crate) struct InstalledEntityFamily<D>
where
    D: EntityDefinition,
{
    runtime: InstalledRuntimeFor<D>,
    entities: Entities<D>,
    metrics: Arc<EntityMetricState>,
}

impl<D> InstalledEntityFamily<D>
where
    D: EntityDefinition,
{
    pub(crate) fn install(
        definition: D,
        directory: DirectoryConfig,
        capacity: EntityCapacity,
        spaces: Arc<AppSpaces>,
        host: &EntityHost,
    ) -> Self {
        let definition = Arc::new(definition);
        let metrics = Arc::new(EntityMetricState::default());
        let runtime = bombay_entity_runtime(
            Arc::clone(&definition),
            spaces,
            host.allocations.clone(),
            capacity,
            Arc::clone(&metrics),
            host.executor.clone(),
            host.mailbox_capacity,
        );
        #[cfg(feature = "durable")]
        let runtime = EntityRuntime::new_cyclic(directory, capacity.residents(), |family| {
            runtime
                .with_identity(host.identity.clone())
                .bind_family(family)
        });
        #[cfg(not(feature = "durable"))]
        let runtime = EntityRuntime::new(directory, runtime);
        let entities = Entities::from_runtime(&runtime, definition);
        Self {
            runtime,
            entities,
            metrics,
        }
    }

    pub(crate) fn entities(&self) -> Entities<D> {
        self.entities.clone()
    }

    /// Shut the family down and join every owned incarnation.
    pub(crate) async fn retire(self) -> FamilyRetirement<D::Id> {
        let shutdown = self.runtime.shutdown().await;
        let metrics = self.metrics.snapshot();
        let disposal_failure = catch_unwind(AssertUnwindSafe(|| drop(self))).err();
        FamilyRetirement::new(shutdown, metrics, disposal_failure)
    }
}
