//! Nominal native Entity definitions, stable references, and family products.

use crate::terminal::RetirementSchema;
use core::fmt;
use core::future::{Future, ready};
use core::hash::Hash;
use core::num::NonZeroUsize;
use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Semaphore;
use tokio::sync::oneshot::{self, error::RecvError};
use tokio::task::JoinError;
#[cfg(not(bombay_layer_check))]
#[cfg(feature = "axum")]
use tokio::task::JoinHandle;

use behavior::{
    ActionItem, AllocationRejection, Behavior, BehaviorBase, BehaviorMessage, BehaviorSettlements,
    BirthMode, ClassifySettlement, Here, InjectEvent, Inside, InterpretItem,
    InterpretationProgress, InterpreterRequest, ItemSettlement, Never, NoBirthProtocols,
    NoReturnToEmitter, Protocol, finish_item, prepare_item,
};
use behavior_actors::ShutdownRequested;
#[cfg(not(bombay_layer_check))]
#[cfg(feature = "axum")]
use tokio::runtime::Handle;

#[cfg(not(bombay_layer_check))]
#[cfg(feature = "axum")]
use crate::address::ApplicationAddresses;
use crate::address::MailAddr;
use crate::capabilities::ApplicationCapabilities;
use crate::launch::SpawnError;
use crate::local::endpoint::ActorRef;
#[cfg(not(bombay_layer_check))]
#[cfg(feature = "axum")]
use crate::local::mailbox::MailboxCapacity;
use crate::local::reply::{ApplicationCallResult, Reply};
use crate::topology::Hosts as LocalHosts;
use crate::{ActorRetirement, ActorRetirementReport, RetirementNotificationError};
use crate::{ApplicationHandle, ExternalTarget};

#[cfg(feature = "durable")]
use super::bombay::HydrationHost;
use super::bombay::{
    BombayEntityRuntime, EntityHost, NativeEntityHost, NativeEntityLease, bombay_entity_runtime,
};
#[cfg(all(feature = "durable", feature = "remote"))]
use super::runtime::DispatchWait;
use super::runtime::EntityReceptionist;
use super::{
    ActivationId, AdmissionFailure, DirectoryConfig, DrainFailure, EntityId, EntityRetirementError,
    EntityRuntime, EntityShutdown, FamilyRetirement, Passivation, RetirementMode,
};

/// Complete result of joining one native Entity incarnation.
///
/// The definition supplies the actor and descendant payload types. Definitions
/// with the same payload types share this existing result type; no wrapper or
/// conversion is introduced. The original task join error and ordered child
/// failures are retained. The independent [`ActorRetirementReport`] travels
/// separately and does not replace this custody.
pub type EntityRetirement<D> = Result<
    ActorRetirement<
        <D as EntityDefinition>::Behavior,
        <D as EntityDefinition>::Terminal,
        Vec<<<D as EntityDefinition>::Terminal as RetirementSchema>::Failure>,
    >,
    JoinError,
>;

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
use bombay::ActorSpace;

struct Ordinary;
#[bombay::actor(message = Never)]
impl Ordinary {}

struct Family;
impl EntityDefinition for Family {
    type Id = u64;
    type Behavior = StopOnShutdown<Ordinary>;
    type Hosts = ActorSpace<Ordinary>;
    type HydrationError = Never;
    type Terminal = Never;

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
    /// Interpretation and source custody survive in the native task retirement result.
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
        + Send
        + 'static;
    /// Concrete application host product used by this native definition.
    /// Launch separately proves every typed effect and descendant interpreter;
    /// authoring does not require a recursively enumerated host inventory.
    type Hosts: LocalHosts<<Self::Behavior as Behavior>::Protocol> + Send + Sync + 'static;
    /// Exact failure returned while reconstructing domain state.
    type HydrationError: Send + 'static;
    /// Application terminal sum used by children of the incarnation.
    /// Native child bindings retain its failures in an ordered owned vector.
    type Terminal: RetirementSchema<Failure: Send + 'static> + Send + 'static;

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
        _failure: EntityActivationError<Self::HydrationError, Self::Behavior, Self::Terminal>,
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

    /// Consume the original acquired actor result and its runtime assessment while borrowing identity.
    /// The assessment covers the actor-owned subtree before this application conversion.
    /// Separate family conversion failures cannot rewrite that snapshot.
    /// Normal live retirement invokes this notification before later reactivation.
    /// Values consumed and destroyed inside a panicking callback are unavailable;
    /// outside keys, modes, prior results and original callback panics survive.
    ///
    /// The default drops the acquired actor result and its assessment without
    /// storing them; family shutdown and metrics are unaffected.
    fn retired(
        &self,
        _id: &EntityId<Self::Id>,
        _activation: ActivationId,
        _retirement: EntityRetirement<Self>,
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

    // Trigger the native panic in the Axum unwind test after public validation.
    #[cfg(all(test, not(bombay_layer_check)))]
    #[cfg(feature = "axum")]
    pub(crate) const OVERFLOWING_HYDRATIONS: Self = Self {
        concurrent_hydrations: NonZeroUsize::MAX,
        residents: NonZeroUsize::MIN,
    };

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
#[expect(
    clippy::large_enum_variant,
    reason = "launch refusal retains the original unboxed actor retirement; adding a Box would add an allocation and disposal owner to the actual failure"
)]
pub enum EntityActivationError<Hydration, B, Terminal>
where
    B: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
    Terminal: RetirementSchema,
{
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
    /// Actor launch failed with exact native state and its acquired notification.
    Launch {
        retirement: ActorRetirement<B, Terminal, Vec<Terminal::Failure>>,
        retirement_report: ActorRetirementReport,
        termination_notification: Result<(), RetirementNotificationError>,
    },
}

impl<Hydration, B, Terminal> EntityActivationError<Hydration, B, Terminal>
where
    B: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
    Terminal: RetirementSchema,
{
    pub(crate) fn from_launch(
        failure: SpawnError<B, (Vec<Terminal>, Vec<Terminal::Failure>)>,
    ) -> Self {
        match failure.into_retirement() {
            Ok((retirement, retirement_report, termination_notification)) => Self::Launch {
                retirement,
                retirement_report,
                termination_notification,
            },
            Err((behavior, reason)) => Self::AllocationRejected { behavior, reason },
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

impl<C, N, P, Bindings, Origins, D, Path, Services>
    InterpretItem<EntityAdmission<D>, C::Event, Path>
    for ApplicationCapabilities<C, N, P, Bindings, Origins, Services>
where
    C: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    D: EntityDefinition,
    D::Hosts: NativeEntityHost<D::Behavior, D::Terminal>,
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
    ) -> EntityShutdown<JoinError, EntityRetirementFailure, D::Id>
    where
        D::Hosts: NativeEntityHost<D::Behavior, D::Terminal>,
    {
        self.receptionist.shutdown_for_test().await
    }

    fn from_runtime(runtime: &InstalledRuntimeFor<D>, definition: Arc<D>) -> Self
    where
        D::Hosts: NativeEntityHost<D::Behavior, D::Terminal>,
    {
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

    pub(crate) async fn retire_entity(
        &self,
        id: &D::Id,
    ) -> Result<RetirementMode, EntityRetirementError>
    where
        D::Hosts: NativeEntityHost<D::Behavior, D::Terminal>,
    {
        self.receptionist
            .retire_entity(&EntityId::new(id.clone()))
            .await
    }

    pub(crate) fn passivate(&self, id: &D::Id) -> Passivation
    where
        D::Hosts: NativeEntityHost<D::Behavior, D::Terminal>,
    {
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
    ) -> Result<(), AdmissionFailure<BehaviorMessage<D::Behavior>>>
    where
        D::Hosts: NativeEntityHost<D::Behavior, D::Terminal>,
    {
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
    ) -> Result<EntityDispatch<D>, AdmissionFailure<BehaviorMessage<D::Behavior>>>
    where
        D::Hosts: NativeEntityHost<D::Behavior, D::Terminal>,
    {
        self.entities
            .receptionist
            .dispatch(origin, self.id.clone(), command)
    }

    /// Call this Entity from outside the application's actors and wait for its
    /// correlated answer.
    ///
    /// The handle's allocator supplies one fresh caller identity through the
    /// normal family admission path, following the external caller provenance
    /// contract of [`ApplicationHandle::call_to`]. Dropping the future while
    /// activation is pending may remove its still-linked waiter; after mailbox
    /// admission it surrenders only reply observation. The call stays pending
    /// while the incarnation retains, forwards or discards its token, including
    /// across retirement; select a deadline with `tokio::time::timeout`, whose
    /// expiry proves nothing about execution. Actor-originated one-way commands
    /// use [`Self::request`].
    ///
    /// # Errors
    /// Returns the uninvoked builder on allocation exhaustion, the native
    /// admission refusal with the complete original command, or
    /// [`crate::CallError::Declined`].
    pub fn call<'call, Root: Protocol, Event, Families, Value, Build>(
        &'call self,
        application: &'call ApplicationHandle<Root, Event, Families>,
        build: Build,
    ) -> impl Future<Output = ApplicationCallResult<Value, Build, <Self as ExternalTarget>::Error>>
    + Send
    + use<'call, D, Root, Event, Families, Value, Build>
    where
        Self: ExternalTarget + Sync,
        Value: Send,
        Build: FnOnce(Reply<Value>) -> <Self as ExternalTarget>::Message + Send,
    {
        application.call_to(self, build)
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

#[expect(
    private_bounds,
    reason = "native admission is constructed only by Bombay's private application host proof"
)]
impl<D> EntityAdmission<D>
where
    D: EntityDefinition,
    D::Hosts: NativeEntityHost<D::Behavior, D::Terminal>,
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

mod application_families_sealed {
    pub trait Sealed {}
}

/// Static application family product and its live/shutdown projections.
pub trait EntityApplicationFamilies<Hosts>: application_families_sealed::Sealed {
    /// Host custody retained before native startup.
    type PreparedHosts: From<Hosts> + Send + Sync + 'static;
    type Receptionists: Clone + Send + 'static;
    /// Original role-indexed shutdown receiving results, including exact receiving failures.
    /// An unfinished tail is a receiving failure, never a fabricated completed report.
    type Shutdowns: Send + 'static;
}

impl application_families_sealed::Sealed for () {}

impl<Hosts> EntityApplicationFamilies<Hosts> for ()
where
    Hosts: Send + Sync + 'static,
{
    type PreparedHosts = Hosts;
    type Receptionists = ();
    type Shutdowns = ();
}

impl<Role, D, Tail> application_families_sealed::Sealed
    for (Role, D, DirectoryConfig, EntityCapacity, Tail)
where
    D: EntityDefinition,
{
}

impl<Hosts, Role, D, Tail> EntityApplicationFamilies<Hosts>
    for (Role, D, DirectoryConfig, EntityCapacity, Tail)
where
    Hosts: Send + Sync + 'static,
    Role: Clone + Send + 'static,
    D: EntityDefinition<Hosts = Hosts>,
    Hosts: NativeEntityHost<D::Behavior, D::Terminal>,
    Tail: EntityApplicationFamilies<Hosts>,
{
    type PreparedHosts = Arc<Hosts>;
    type Receptionists = (Role, Entities<D>, Tail::Receptionists);
    type Shutdowns = (
        Result<(Role, FamilyRetirement<D::Id>), RecvError>,
        Tail::Shutdowns,
    );
}

mod family_at_sealed {
    pub trait Sealed<Role, Position> {}
}

/// Compile-time selection of one application-declared Entity family role.
pub trait EntityFamilyAt<Role, Position>: family_at_sealed::Sealed<Role, Position> {
    type Definition: EntityDefinition;

    #[doc(hidden)]
    fn select_family(&self) -> Entities<Self::Definition>;
}

impl<Role, D, Tail> family_at_sealed::Sealed<Role, Here> for (Role, Entities<D>, Tail) where
    D: EntityDefinition
{
}

impl<Role, D, Tail> EntityFamilyAt<Role, Here> for (Role, Entities<D>, Tail)
where
    D: EntityDefinition,
{
    type Definition = D;

    fn select_family(&self) -> Entities<Self::Definition> {
        self.1.clone()
    }
}

impl<Role, HeadRole, HeadDefinition, Tail, Position>
    family_at_sealed::Sealed<Role, Inside<Position>> for (HeadRole, Entities<HeadDefinition>, Tail)
where
    HeadDefinition: EntityDefinition,
    Tail: family_at_sealed::Sealed<Role, Position>,
{
}

impl<Role, HeadRole, HeadDefinition, Tail, Position> EntityFamilyAt<Role, Inside<Position>>
    for (HeadRole, Entities<HeadDefinition>, Tail)
where
    HeadDefinition: EntityDefinition,
    Tail: EntityFamilyAt<Role, Position>,
{
    type Definition = Tail::Definition;

    fn select_family(&self) -> Entities<Self::Definition> {
        self.2.select_family()
    }
}

pub(crate) struct InstalledEntityFamily<D>
where
    D: EntityDefinition,
    D::Hosts: NativeEntityHost<D::Behavior, D::Terminal>,
{
    runtime: InstalledRuntimeFor<D>,
    entities: Entities<D>,
    metrics: Arc<EntityMetricState>,
}

impl<D> InstalledEntityFamily<D>
where
    D: EntityDefinition,
    D::Hosts: NativeEntityHost<D::Behavior, D::Terminal>,
{
    async fn shutdown(
        &self,
    ) -> (
        EntityShutdown<JoinError, EntityRetirementFailure, D::Id>,
        EntityMetrics,
    ) {
        let directory = self.runtime.shutdown().await;
        (directory, self.metrics.snapshot())
    }
}

pub(crate) trait InstallEntityFamilies<Hosts>: EntityApplicationFamilies<Hosts> {
    type Installed: InstalledEntityFamilies<Receptionists = Self::Receptionists, Shutdowns = Self::Shutdowns>
        + Send;

    fn install(self, hosts: Arc<Hosts>, host: EntityHost) -> Self::Installed;

    #[cfg(not(bombay_layer_check))]
    #[cfg(feature = "axum")]
    fn install_prepared(
        self,
        hosts: &Self::PreparedHosts,
        allocations: ApplicationAddresses,
        executor: Handle,
        mailbox_capacity: MailboxCapacity,
    ) -> Self::Installed;
}

impl<Hosts> InstallEntityFamilies<Hosts> for ()
where
    Hosts: Send + Sync + 'static,
{
    type Installed = ();

    fn install(self, _: Arc<Hosts>, _: EntityHost) -> Self::Installed {}

    #[cfg(not(bombay_layer_check))]
    #[cfg(feature = "axum")]
    fn install_prepared(
        self,
        _: &Self::PreparedHosts,
        _: ApplicationAddresses,
        _: Handle,
        _: MailboxCapacity,
    ) -> Self::Installed {
    }
}

impl<Hosts, Role, D, Tail> InstallEntityFamilies<Hosts>
    for (Role, D, DirectoryConfig, EntityCapacity, Tail)
where
    Hosts: Send + Sync + 'static,
    Role: Clone + Send + 'static,
    D: EntityDefinition<Hosts = Hosts>,
    Hosts: NativeEntityHost<D::Behavior, D::Terminal>,
    Tail: InstallEntityFamilies<Hosts>,
{
    type Installed = (Role, InstalledEntityFamily<D>, Tail::Installed);

    fn install(self, hosts: Arc<Hosts>, host: EntityHost) -> Self::Installed {
        let (role, definition, directory, capacity, tail) = self;
        let definition = Arc::new(definition);
        let metrics = Arc::new(EntityMetricState::default());
        let runtime = bombay_entity_runtime(
            Arc::clone(&definition),
            Arc::clone(&hosts),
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
        let family = InstalledEntityFamily {
            runtime,
            entities,
            metrics,
        };
        let tail = tail.install(hosts, host);
        (role, family, tail)
    }

    #[cfg(not(bombay_layer_check))]
    #[cfg(feature = "axum")]
    fn install_prepared(
        self,
        hosts: &Self::PreparedHosts,
        allocations: ApplicationAddresses,
        executor: Handle,
        mailbox_capacity: MailboxCapacity,
    ) -> Self::Installed {
        self.install(
            Arc::clone(hosts),
            EntityHost {
                allocations,
                executor,
                mailbox_capacity,
                #[cfg(feature = "durable")]
                identity: None,
            },
        )
    }
}

pub(crate) trait InstalledEntityFamilies {
    type Receptionists: Clone + Send + 'static;
    type Shutdowns: Send + 'static;
    type ShutdownPublications: Send + 'static;

    fn receptionists(&self) -> Self::Receptionists;

    fn shutdown_receiving() -> (
        Self::ShutdownPublications,
        impl Future<Output = Self::Shutdowns> + Send,
    );

    fn shutdown(self, publications: Self::ShutdownPublications) -> impl Future<Output = ()> + Send;

    #[cfg(not(bombay_layer_check))]
    #[cfg(feature = "axum")]
    fn retire_unstarted(
        executor: Handle,
        installed: Self,
        publications: Self::ShutdownPublications,
    ) -> Option<JoinHandle<()>>
    where
        Self: Sized + 'static;
}

impl InstalledEntityFamilies for () {
    type Receptionists = ();
    type Shutdowns = ();
    type ShutdownPublications = ();

    fn receptionists(&self) -> Self::Receptionists {}

    fn shutdown_receiving() -> (
        Self::ShutdownPublications,
        impl Future<Output = Self::Shutdowns> + Send,
    ) {
        ((), ready(()))
    }

    async fn shutdown(self, (): Self::ShutdownPublications) {}

    #[cfg(not(bombay_layer_check))]
    #[cfg(feature = "axum")]
    fn retire_unstarted(
        _: Handle,
        _installed: Self,
        _publications: Self::ShutdownPublications,
    ) -> Option<JoinHandle<()>> {
        None
    }
}

impl<Role, D, Tail> InstalledEntityFamilies for (Role, InstalledEntityFamily<D>, Tail)
where
    Role: Clone + Send + 'static,
    D: EntityDefinition,
    D::Hosts: NativeEntityHost<D::Behavior, D::Terminal>,
    Tail: InstalledEntityFamilies + Send,
{
    type Receptionists = (Role, Entities<D>, Tail::Receptionists);
    type Shutdowns = (
        Result<(Role, FamilyRetirement<D::Id>), RecvError>,
        Tail::Shutdowns,
    );

    type ShutdownPublications = (
        oneshot::Sender<(Role, FamilyRetirement<D::Id>)>,
        Tail::ShutdownPublications,
    );

    fn receptionists(&self) -> Self::Receptionists {
        (
            self.0.clone(),
            self.1.entities.clone(),
            self.2.receptionists(),
        )
    }

    fn shutdown_receiving() -> (
        Self::ShutdownPublications,
        impl Future<Output = Self::Shutdowns> + Send,
    ) {
        let (head_publication, received_head) = oneshot::channel();
        let (tail_publications, received_tail) = Tail::shutdown_receiving();
        let receiving = async move {
            let head = received_head.await;
            let tail = received_tail.await;
            (head, tail)
        };
        ((head_publication, tail_publications), receiving)
    }

    async fn shutdown(self, publications: Self::ShutdownPublications) {
        let (role, family, tail) = self;
        let (head_publication, tail_publications) = publications;
        let (shutdown, metrics) = family.shutdown().await;
        let family_disposal_failure = catch_unwind(AssertUnwindSafe(|| drop(family))).err();
        match head_publication.send((
            role,
            FamilyRetirement::new(shutdown, metrics, family_disposal_failure),
        )) {
            Ok(()) => {}
            // Only the final receiver's surrender permits this exact one-time discharge.
            Err(head) => drop(head),
        }
        tail.shutdown(tail_publications).await;
    }

    #[cfg(not(bombay_layer_check))]
    #[cfg(feature = "axum")]
    fn retire_unstarted(
        executor: Handle,
        installed: Self,
        publications: Self::ShutdownPublications,
    ) -> Option<JoinHandle<()>>
    where
        Self: 'static,
    {
        Some(executor.spawn(installed.shutdown(publications)))
    }
}
