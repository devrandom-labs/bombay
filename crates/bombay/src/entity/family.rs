//! Nominal native Entity definitions, stable references, and family products.

use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use tokio::sync::Semaphore;
use tokio::task::JoinError;
use tokio::time::{Instant, timeout_at};

use behavior::{
    AllocationRejection, BehaviorBase, BehaviorMessage, BehaviorSettlements, BirthMode,
    ClassifySettlement, Here, InjectEvent, Never, Protocol,
};
use behavior_actors::ShutdownRequested;
use communication::UserPriority;

use crate::address::MailAddr;
use crate::launch::{LaunchPhase, LaunchRefusal, SpawnError};
use crate::local::mailbox::MailboxCapacity;
use crate::terminal::RetirementNotificationError;
use crate::termination::ActorRetirementReport;
use crate::topology::AppSpaces;

#[cfg(all(test, feature = "durable", not(bombay_layer_check)))]
use super::EntityShutdown;
#[cfg(feature = "durable")]
use super::bombay::HydrationHost;
use super::bombay::{
    BombayEntityRuntime, CommandOrigin, EntityHost, NativeEntity, bombay_entity_runtime,
};
#[cfg(feature = "durable")]
use super::durable::BarrierPending;
#[cfg(feature = "durable")]
use super::runtime::EntityReceptionist;
use super::runtime::{EntityStanding, Eviction};
use super::{
    ActivationId, AdmissionFailure, DirectoryConfig, DrainFailure, EntityId, EntityRuntime,
    FamilyRetirement, Passivation, Refusal,
};
#[cfg(feature = "durable")]
use super::{EntityRetirementError, RetirementMode};

/// One nominal, asynchronously hydrated native Entity family.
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

    /// Optional quiescent residency TTL after which the directory fences and
    /// passivates the resident incarnation (`B14`, `B15`).
    fn idle_timeout(&self) -> Option<Duration> {
        None
    }

    /// The mailbox of one incarnation, given the capacity the host configured.
    fn mailbox(&self, configured: MailboxCapacity) -> MailboxCapacity {
        configured
    }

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

    /// The lane on which the next incarnation takes a command that an ended one
    /// never read. The default takes none, and the command is dropped.
    #[doc(hidden)]
    fn moves_unread(&self, _command: &BehaviorMessage<Self::Behavior>) -> Option<UserPriority> {
        None
    }
}

/// Whether a command may still move to the incarnation that replaces one that ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Replacement {
    Available,
    Used,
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

/// What a family does when a new entity needs a resident slot and none is free.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ResidentRetention {
    /// Passivate a resident with no queued or running work, and refuse only when
    /// every resident has some.
    ///
    /// The victim is the longest idle resident of the first directory shard that
    /// has an idle one, which is not always the longest idle of the family.
    #[default]
    EvictIdle,
    /// Refuse with [`EntityActivationError::ResidentCapacity`].
    RefuseWhenFull,
}

/// Validated native hydration and resident limits for one family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntityCapacity {
    concurrent_hydrations: NonZeroUsize,
    residents: NonZeroUsize,
    retention: ResidentRetention,
    eviction_wait: Duration,
}

impl EntityCapacity {
    /// Largest supported value for either limit.
    pub const MAX_PERMITS: usize = Semaphore::MAX_PERMITS;

    /// How long an activation waits for the slot of an evicted resident by default.
    pub const DEFAULT_EVICTION_WAIT: Duration = Duration::from_secs(5);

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
            retention: ResidentRetention::EvictIdle,
            eviction_wait: Self::DEFAULT_EVICTION_WAIT,
        })
    }

    /// Choose what happens when a new entity finds every resident slot taken.
    #[must_use]
    pub const fn with_retention(self, retention: ResidentRetention) -> Self {
        Self { retention, ..self }
    }

    /// Bound how long an activation waits for an evicted, departing, or
    /// turn-completing resident to free a slot.
    ///
    /// On expiry it is refused with [`EntityActivationError::ResidentCapacity`].
    #[must_use]
    pub const fn with_eviction_wait(self, eviction_wait: Duration) -> Self {
        Self {
            eviction_wait,
            ..self
        }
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

    pub(super) const fn retention(self) -> ResidentRetention {
        self.retention
    }

    pub(super) const fn eviction_wait(self) -> Duration {
        self.eviction_wait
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
    /// The active-or-activating family bound was full, and no idle resident
    /// left in time to make room.
    ResidentCapacity,
    /// The family stopped handing out resident slots before this activation got one.
    FamilyStopped,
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
    /// Idle residents passivated to make room for a new entity.
    pub evicted_idle: usize,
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
    evicted_idle: AtomicUsize,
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

    pub(crate) fn evicted_idle(&self) {
        self.evicted_idle.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn forced_retirement(&self) {
        self.forced_retirements.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn retired(&self) {
        self.residents.fetch_sub(1, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self) -> EntityMetrics {
        EntityMetrics {
            activations: self.activations.load(Ordering::Relaxed),
            hydration_failures: self.hydration_failures.load(Ordering::Relaxed),
            launch_failures: self.launch_failures.load(Ordering::Relaxed),
            capacity_refusals: self.capacity_refusals.load(Ordering::Relaxed),
            evicted_idle: self.evicted_idle.load(Ordering::Relaxed),
            forced_retirements: self.forced_retirements.load(Ordering::Relaxed),
            peak_hydrations: self.peak_hydrations.load(Ordering::Relaxed),
            residents: self.residents.load(Ordering::Relaxed),
        }
    }
}

#[cfg(all(test, feature = "durable", not(bombay_layer_check)))]
#[path = "../../tests/entity_whitebox/family.rs"]
mod tests;

#[cfg(test)]
pub(super) fn assert_activation_metrics(metrics: &EntityMetricState, expected: EntityMetrics) {
    assert_eq!(metrics.snapshot(), expected);
}

type InstalledRuntimeFor<D> = EntityRuntime<
    <D as EntityDefinition>::Id,
    BehaviorMessage<<D as EntityDefinition>::Behavior>,
    BombayEntityRuntime<D>,
>;
#[cfg(feature = "durable")]
type ReceptionistFor<D> = EntityReceptionist<
    <D as EntityDefinition>::Id,
    BehaviorMessage<<D as EntityDefinition>::Behavior>,
    BombayEntityRuntime<D>,
>;
#[cfg(not(feature = "durable"))]
type ReceptionistFor<D> = InstalledRuntimeFor<D>;

/// Cloneable receptionist for one application-installed native family.
pub struct Entities<D>
where
    D: EntityDefinition,
{
    receptionist: ReceptionistFor<D>,
    definition: Arc<D>,
    metrics: Arc<EntityMetricState>,
}

impl<D> Clone for Entities<D>
where
    D: EntityDefinition,
{
    fn clone(&self) -> Self {
        Self {
            receptionist: self.receptionist.clone(),
            definition: Arc::clone(&self.definition),
            metrics: Arc::clone(&self.metrics),
        }
    }
}

impl<D> Entities<D>
where
    D: EntityDefinition,
{
    #[cfg(all(test, feature = "durable", not(bombay_layer_check)))]
    pub(crate) async fn shutdown_for_test(
        &self,
    ) -> EntityShutdown<JoinError, EntityRetirementFailure, D::Id> {
        self.receptionist.shutdown_for_test().await
    }

    fn from_runtime(
        runtime: &InstalledRuntimeFor<D>,
        definition: Arc<D>,
        metrics: Arc<EntityMetricState>,
    ) -> Self {
        #[cfg(feature = "durable")]
        let receptionist = runtime.receptionist();
        #[cfg(not(feature = "durable"))]
        let receptionist = runtime.clone();
        Self {
            receptionist,
            definition,
            metrics,
        }
    }

    /// Number of currently resident (activated and not yet retired) entities in this family.
    #[must_use]
    pub(crate) fn active_residents(&self) -> usize {
        self.metrics.snapshot().residents
    }

    /// The live counters this family records every activation into.
    #[must_use]
    pub(crate) fn metric_state(&self) -> Arc<EntityMetricState> {
        Arc::clone(&self.metrics)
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
    #[cfg(feature = "durable")]
    pub(crate) async fn retire_entity(
        &self,
        id: &D::Id,
    ) -> Result<RetirementMode, EntityRetirementError> {
        self.receptionist
            .retire_entity(&EntityId::new(id.clone()))
            .await
    }

    /// Retire any active resident other than `keep`, returning whether one retired.
    #[cfg(feature = "durable")]
    pub(crate) async fn retire_any_except(&self, keep: &D::Id) -> bool {
        self.receptionist
            .retire_any_except(&EntityId::new(keep.clone()))
            .await
    }

    /// Begin passivation of the live incarnation of `id`.
    #[must_use]
    pub(crate) fn passivate(&self, id: &D::Id) -> Passivation {
        self.receptionist.passivate(&EntityId::new(id.clone()))
    }

    /// Begin passivation of `id` if its live incarnation is still `activation`.
    pub(crate) fn passivate_activation(
        &self,
        id: &EntityId<D::Id>,
        activation: ActivationId,
    ) -> Passivation {
        self.receptionist.passivate_activation(id, activation)
    }

    /// Passivate an idle resident when fewer than `waiters` slots are departing,
    /// or directly when `shield` no longer shields idle siblings behind a slow departure.
    pub(super) fn evict_idle_for_waiters(
        &self,
        newcomer: &EntityId<D::Id>,
        waiters: usize,
        shield: super::runtime::DepartureShield,
    ) -> Eviction {
        let eviction = self
            .receptionist
            .evict_idle_for_waiters(newcomer, waiters, shield);
        if eviction == Eviction::Begun {
            self.metrics.evicted_idle();
        }
        eviction
    }

    /// Settle every turn of `id` admitted before this call, without retiring or activating it.
    ///
    /// # Errors
    /// Returns the exact [`BarrierPending`] stage that has not settled.
    #[cfg(feature = "durable")]
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "the ordered processing barrier has no production caller since planned migration left (#1070); the entity whitebox suites settle residents through it"
        )
    )]
    pub(crate) async fn barrier(&self, id: &EntityId<D::Id>) -> Result<(), BarrierPending> {
        self.receptionist.barrier(id).await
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
    #[cfg(all(test, feature = "durable"))]
    pub(crate) const fn id(&self) -> &D::Id {
        self.id.get()
    }

    #[cfg(feature = "durable")]
    pub(crate) async fn admit_from(
        &self,
        origin: MailAddr,
        command: BehaviorMessage<D::Behavior>,
    ) -> Result<(), AdmissionFailure<BehaviorMessage<D::Behavior>>> {
        self.admit_at(UserPriority::Normal, origin, command).await
    }

    /// Admit `command` on the lane `priority` of the incarnation's mailbox. An
    /// incarnation without a high lane takes it on the normal one.
    pub(crate) async fn admit_at(
        &self,
        priority: UserPriority,
        address: MailAddr,
        command: BehaviorMessage<D::Behavior>,
    ) -> Result<(), AdmissionFailure<BehaviorMessage<D::Behavior>>> {
        self.entities
            .receptionist
            .admit(
                CommandOrigin { address, priority },
                self.id.clone(),
                command,
            )
            .await
    }

    /// [`Self::admit_at`], past an incarnation that is on its way out.
    ///
    /// An incarnation that ended by itself is replaced once. An activation that
    /// failed is not repeated.
    pub(crate) async fn admit_live(
        &self,
        priority: UserPriority,
        address: MailAddr,
        mut command: BehaviorMessage<D::Behavior>,
    ) -> Result<(), AdmissionFailure<BehaviorMessage<D::Behavior>>> {
        let mut replacement = Replacement::Available;
        loop {
            let found = match self.standing() {
                EntityStanding::Retiring(retirement) => {
                    self.entities.receptionist.retired(retirement).await;
                    continue;
                }
                EntityStanding::Active(activation) => Some(activation),
                EntityStanding::Dormant => None,
            };
            let refused = match self.admit_at(priority, address, command).await {
                Ok(()) => return Ok(()),
                Err(refused) => refused,
            };
            command = match (refused, found) {
                (
                    AdmissionFailure::Refused {
                        command,
                        reason: Refusal::Draining,
                    },
                    _,
                ) => command,
                (
                    AdmissionFailure::Refused {
                        command,
                        reason: Refusal::Unavailable,
                    },
                    Some(ended),
                ) if replacement == Replacement::Available => {
                    let _passivation = self.passivate_activation(ended);
                    replacement = Replacement::Used;
                    command
                }
                (refused, _) => return Err(refused),
            };
        }
    }

    /// What a command admitted now would find.
    pub(crate) fn standing(&self) -> EntityStanding {
        self.entities.receptionist.standing(&self.id)
    }

    /// Begin passivation if the live incarnation is still `activation`.
    pub(crate) fn passivate_activation(&self, activation: ActivationId) -> Passivation {
        self.entities.passivate_activation(&self.id, activation)
    }

    /// [`Self::admit_at`] without waiting for an outcome.
    pub(crate) fn try_admit_at(
        &self,
        priority: UserPriority,
        address: MailAddr,
        command: BehaviorMessage<D::Behavior>,
    ) -> Result<(), AdmissionFailure<BehaviorMessage<D::Behavior>>> {
        self.entities.receptionist.offer(
            CommandOrigin { address, priority },
            self.id.clone(),
            command,
        )
    }
}

/// One installed native family: its runtime, receptionist and metrics.
pub(crate) struct InstalledEntityFamily<D>
where
    D: EntityDefinition,
{
    runtime: InstalledRuntimeFor<D>,
    entities: Arc<Entities<D>>,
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
        let self_exit_target: Arc<OnceLock<Weak<Entities<D>>>> = Arc::new(OnceLock::new());
        let runtime = bombay_entity_runtime(
            Arc::clone(&definition),
            spaces,
            host.allocations.clone(),
            capacity,
            Arc::clone(&metrics),
            host.executor.clone(),
            host.mailbox_capacity,
        )
        .with_self_exit_target(Arc::clone(&self_exit_target));
        #[cfg(feature = "durable")]
        let runtime = EntityRuntime::new_cyclic(directory, capacity.residents(), |family| {
            runtime.bind_family(family)
        });
        #[cfg(not(feature = "durable"))]
        let runtime = EntityRuntime::new(directory, runtime);
        let entities = Arc::new(Entities::from_runtime(
            &runtime,
            definition,
            Arc::clone(&metrics),
        ));
        drop(self_exit_target.set(Arc::downgrade(&entities)));
        Self {
            runtime,
            entities,
            metrics,
        }
    }

    pub(crate) fn entities(&self) -> Entities<D> {
        (*self.entities).clone()
    }

    /// Shut the family down and join every owned incarnation, or abandon what is
    /// left at `deadline`.
    ///
    /// The deadline belongs in here: dropping this future instead would hand the
    /// unjoined tasks back still running, and lose the metrics and the disposal.
    pub(crate) async fn retire(self, deadline: Instant) -> FamilyRetirement<D::Id> {
        let shutdown = match timeout_at(deadline, self.runtime.shutdown()).await {
            Ok(shutdown) => shutdown,
            Err(_elapsed) => self.runtime.abandon(),
        };
        let metrics = self.metrics.snapshot();
        let disposal_failure = catch_unwind(AssertUnwindSafe(|| drop(self))).err();
        FamilyRetirement::new(shutdown, metrics, disposal_failure)
    }
}
