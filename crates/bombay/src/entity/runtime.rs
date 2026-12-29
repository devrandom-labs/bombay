//! Concise asynchronous API over the local entity directory.

use core::future::Future;
use core::hash::Hash;
#[cfg(feature = "durable")]
use core::num::NonZeroUsize;
use futures_util::FutureExt;
#[cfg(bombay_entity_loom)]
use loom::sync::Arc as DirectoryArc;
use std::panic::{AssertUnwindSafe, resume_unwind};
#[cfg(not(bombay_entity_loom))]
use std::sync::Arc as DirectoryArc;
#[cfg(feature = "durable")]
use std::sync::Weak;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::task::unconstrained;
use tokio::time::Instant;

use crate::observe::{Observation, Publisher, affine_pair};

use super::directory::{
    InstalledEffectSource, InstalledSlotDecision, Slot, SlotRow, SlotSettlement,
};
#[cfg(feature = "durable")]
use super::durable::BarrierPending;
use super::task_group::EntityTaskGroup;
use super::{
    ActivationId, DirectoryConfig, DirectoryError, DispatchId, DrainFailure, DrainStage, EntityId,
    FailedDelivery, LifecycleEdge, LifecyclePhase, LocalDirectory, Refusal, RetirementMode,
    SlotEffect, SlotEvent, TransitionEvidence,
};

mod dispatch;
#[cfg(feature = "durable")]
mod durable_work;
mod eviction;
#[cfg(feature = "durable")]
mod receptionist;
mod shutdown;
use dispatch::DispatchWait;
#[cfg(feature = "durable")]
pub(super) use durable_work::{DrainRequest, DurableFamilyControl, FamilyJobs};
pub(super) use eviction::Eviction;
#[cfg(feature = "durable")]
pub(crate) use receptionist::EntityReceptionist;

/// Exact-incarnation capabilities returned by transactional activation.
pub struct Activated<E, L> {
    /// Delivery-only capability.
    pub endpoint: E,
    /// Affine retirement capability.
    pub lease: L,
}

pub use crate::local::ingress::FenceFailure;

/// Refusal before an exact Entity retirement can be observed.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum EntityRetirementError {
    /// The captured slot has no active incarnation to retire.
    #[error("the entity has no active incarnation to retire")]
    NotActive,
    /// Family shutdown already owns retirement.
    #[error("family shutdown already owns entity retirement")]
    ShuttingDown,
}

/// Outcome of one [`EntityRuntime::passivate`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Passivation {
    /// Admission was closed at this call's lifecycle linearization point.
    Begun,
    /// No active incarnation exists to passivate.
    NotActive,
    /// A passivation was already in progress for the exact incarnation.
    AlreadyPassivating,
    /// The observed incarnation was superseded before the drain linearized.
    Superseded,
    /// Family shutdown already owns draining and retirement.
    ShuttingDown,
    /// The incarnation has work in flight. Nothing changed.
    Busy,
}

/// What a command for one entity would find.
pub(crate) enum EntityStanding {
    /// No incarnation, or one that is being activated.
    Dormant,
    /// This incarnation, which may have ended without the directory knowing yet.
    Active(ActivationId),
    /// An incarnation that admits nothing more. The next one follows its end.
    Retiring(Observation<RetirementMode>),
}

/// Whether one active incarnation is waiting for work, as its runtime port sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Residency {
    /// Work is queued or running, or the port does not measure activity.
    Busy,
    /// Nothing is queued or running.
    Idle {
        /// When the last work ended.
        since: Instant,
    },
}

/// Outcome of retiring one exact incarnation after its ownership ended (`FAIL-02`).
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Revocation {
    /// Admission closed for the exact incarnation at this call's linearization point.
    Begun,
    /// The exact incarnation was already draining or retiring.
    AlreadyRetiring,
    /// The exact activation is still in flight and cannot be retired yet.
    Activating,
    /// The exact incarnation no longer exists; a replacement may be in flight.
    Gone,
    /// Family shutdown already owns draining and retirement.
    ShuttingDown,
}

/// Runtime port implemented once by an actor runtime integration.
///
/// Bombay implements this port without exposing its addresses or
/// provisional activation types through the stable entity API.
pub trait LocalEntityRuntime<I, C>: Send + Sync + 'static {
    /// Caller provenance carried to exact mailbox admission.
    type Origin: Clone + Send + 'static;
    /// Cloneable exact-incarnation delivery capability.
    type Endpoint: Clone + Send + Sync + 'static;
    /// Affine exact-incarnation retirement capability.
    type Lease: Send + 'static;
    /// Transactional activation failure.
    type ActivationError: Send + 'static;
    /// Owned handle returned by one scheduled lifecycle task.
    type Task: Send + 'static;
    /// Exact failure returned when the owned task is joined.
    type TaskFailure: Send + 'static;
    /// Available failures after the exact actor task has been joined, including
    /// unavailable actor retirement or independently panicking application consumers.
    type RetirementFailure: Send + 'static;

    /// Schedule work owned by the entity directory and return its join handle.
    ///
    /// Scheduling is infallible at this port boundary: dropping the future
    /// instead strands its required lifecycle fact. A task panic or cancel is
    /// retained by the join result and returned from family shutdown.
    fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) -> Self::Task;

    /// Join one exact task and preserve its concrete failure on panic or cancel.
    /// Dropping the returned future before it resolves must leave `task`
    /// joinable by a later family shutdown claimant.
    fn join(task: &mut Self::Task) -> impl Future<Output = Result<(), Self::TaskFailure>> + Send;

    /// Ask the executor to stop one lifecycle task at its next suspension point.
    ///
    /// Does not wait. Aborting a finished task does nothing.
    fn abort(task: &Self::Task);

    /// Whether the incarnation behind `lease` can be evicted for a new entity.
    ///
    /// Called with directory synchronization held: it must not block or reenter
    /// the family. A port that does not measure activity keeps the default, and
    /// its incarnations are never evicted.
    fn residency(_lease: &Self::Lease) -> Residency {
        Residency::Busy
    }

    /// Prepare and transactionally activate an exact incarnation.
    fn activate(
        &self,
        entity_id: EntityId<I>,
        activation_id: ActivationId,
    ) -> impl Future<Output = Result<Activated<Self::Endpoint, Self::Lease>, Self::ActivationError>> + Send;

    /// Consume the exact failure from one activation attempt.
    ///
    /// The lifecycle directory separately returns each waiting command with
    /// [`Refusal::Unavailable`]. This callback preserves the authoritative
    /// runtime diagnostic without cloning it across those independent command
    /// owners or erasing it inside the coordinator.
    fn activation_failed(
        &self,
        entity_id: EntityId<I>,
        activation_id: ActivationId,
        error: Self::ActivationError,
    );

    /// Enqueue a command, returning ownership on failure.
    fn deliver(
        &self,
        endpoint: Self::Endpoint,
        origin: Self::Origin,
        command: C,
    ) -> impl Future<Output = Result<(), C>> + Send;

    /// Enqueue and await acknowledgement of an ordered processing fence.
    fn fence(
        &self,
        endpoint: Self::Endpoint,
    ) -> impl Future<Output = Result<(), FenceFailure>> + Send;

    /// Retire and await exact termination of one incarnation.
    /// Resolving this future proves the exact incarnation task has ended and its
    /// lease is no longer actionable. An error may still report unavailable full
    /// actor retirement or application conversion/notification failures. Neither
    /// result alone asserts that otherwise unavailable descendants were joined.
    fn retire(
        &self,
        entity_id: &EntityId<I>,
        activation_id: ActivationId,
        lease: Self::Lease,
        retirement: RetirementMode,
    ) -> impl Future<Output = Result<(), Self::RetirementFailure>> + Send;
}

/// Failure from [`EntityRuntime::admit`] with command ownership preserved.
#[derive(Debug, thiserror::Error)]
pub enum AdmissionFailure<C> {
    /// Lifecycle admission or delivery refused the command.
    #[error("lifecycle admission or delivery refused the command")]
    Refused {
        /// Original command.
        command: C,
        /// Exact refusal classification.
        reason: Refusal,
    },
    /// The non-reusable activation identity namespace is exhausted.
    #[error("activation identity namespace is exhausted")]
    ActivationIdsExhausted(C),
    /// The non-reusable dispatch identity namespace is exhausted.
    #[error("dispatch identity namespace is exhausted")]
    DispatchIdsExhausted(C),
    /// The family gave up on the task that owned the command, so the outcome is
    /// unknown: the entity may or may not have received it.
    #[error("the family was abandoned before the command's outcome was known")]
    Abandoned,
}

struct PendingCommand<O, C> {
    origin: O,
    command: C,
    notice: AdmissionNotice<C>,
}

/// The caller's answer. Dropping it unsettled reports [`AdmissionFailure::Abandoned`],
/// because an observation whose publisher disappears never completes.
struct AdmissionNotice<C>(Option<Publisher<Result<(), AdmissionFailure<C>>>>);

impl<C> AdmissionNotice<C> {
    fn settle(mut self, outcome: Result<(), AdmissionFailure<C>>) {
        if let Some(publisher) = self.0.take() {
            publisher.complete(outcome);
        }
    }
}

impl<C> Drop for AdmissionNotice<C> {
    fn drop(&mut self) {
        if let Some(publisher) = self.0.take() {
            publisher.complete(Err(AdmissionFailure::Abandoned));
        }
    }
}

/// Local stable-routing facade used by applications.
pub struct EntityRuntime<Id, Command, Port>
where
    Port: LocalEntityRuntime<Id, Command>,
{
    inner: Arc<Runtime<Id, Command, Port>>,
}

pub(super) struct Runtime<Id, Command, Port>
where
    Port: LocalEntityRuntime<Id, Command>,
{
    directory:
        LocalDirectory<Id, PendingCommand<Port::Origin, Command>, Port::Endpoint, Port::Lease>,
    port: Port,
    admission: Mutex<EntityAdmission>,
    tasks: RuntimeTasks<Id, Command, Port>,
}

type RuntimeTasks<Id, Command, Port> = Arc<
    EntityTaskGroup<
        <Port as LocalEntityRuntime<Id, Command>>::Task,
        <Port as LocalEntityRuntime<Id, Command>>::TaskFailure,
        SlotRow<Id, RuntimeSlot<Id, Command, Port>>,
        RetirementRecord<
            Id,
            RuntimeSlot<Id, Command, Port>,
            <Port as LocalEntityRuntime<Id, Command>>::RetirementFailure,
        >,
    >,
>;

type RuntimeSlot<Id, Command, Port> = Slot<
    PendingCommand<<Port as LocalEntityRuntime<Id, Command>>::Origin, Command>,
    <Port as LocalEntityRuntime<Id, Command>>::Endpoint,
    <Port as LocalEntityRuntime<Id, Command>>::Lease,
>;

/// Classify one installed drain or revoke decision for the exact `requested` incarnation.
///
/// `Activating` and `AlreadyRetiring` name the requested incarnation only; a
/// replacement installed under another activation reads as `Gone`.
fn revocation(
    evidence: TransitionEvidence,
    phase: LifecyclePhase,
    installed: Option<ActivationId>,
    requested: ActivationId,
) -> Revocation {
    if let TransitionEvidence::Traversed(LifecycleEdge::BeginDrain | LifecycleEdge::Revoke) =
        evidence
    {
        return Revocation::Begun;
    }
    if installed != Some(requested) {
        return Revocation::Gone;
    }
    match phase {
        LifecyclePhase::Activating => Revocation::Activating,
        LifecyclePhase::Draining | LifecyclePhase::Retiring => Revocation::AlreadyRetiring,
        LifecyclePhase::Inactive | LifecyclePhase::Active => Revocation::Gone,
    }
}

#[derive(Clone, Copy)]
enum RetirementRequest {
    Drain,
    Revoke,
}

enum EntityAdmission {
    Open,
    Closed,
}

struct RetirementRecord<Id, DirectorySlot, Failure> {
    id: DirectoryArc<EntityId<Id>>,
    slot: Option<DirectoryArc<DirectorySlot>>,
    activation: ActivationId,
    mode: RetirementMode,
    failure: Failure,
}

impl<Id, Command, Port> Clone for EntityRuntime<Id, Command, Port>
where
    Port: LocalEntityRuntime<Id, Command>,
{
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

#[cfg(feature = "durable")]
impl<Id, Command, Port> EntityRuntime<Id, Command, Port>
where
    Id: Clone + Eq + Hash + Send + Sync + 'static,
    Command: Send + 'static,
    Port: LocalEntityRuntime<
            Id,
            Command,
            Task = tokio::task::JoinHandle<()>,
            TaskFailure = tokio::task::JoinError,
        >,
{
    pub(super) fn new_cyclic(
        config: DirectoryConfig,
        capacity: NonZeroUsize,
        port: impl FnOnce(Weak<dyn DurableFamilyControl<Id>>) -> Port,
    ) -> Self {
        Self {
            inner: Arc::new_cyclic(|family: &Weak<Runtime<Id, Command, Port>>| {
                let control: Weak<dyn DurableFamilyControl<Id>> = family.clone();
                Runtime::new(config, port(control), Some(capacity))
            }),
        }
    }
}

impl<Id, Command, Port> EntityRuntime<Id, Command, Port>
where
    Id: Clone + Eq + Hash + Send + Sync + 'static,
    Command: Send + 'static,
    Port: LocalEntityRuntime<Id, Command>,
{
    /// Construct stable local entity routing over an actor-runtime port.
    ///
    /// Directory sizing has already been validated before the port transfers.
    #[must_use]
    pub fn new(config: DirectoryConfig, runtime_port: Port) -> Self {
        Self {
            inner: Arc::new(Runtime::new(
                config,
                runtime_port,
                #[cfg(feature = "durable")]
                None,
            )),
        }
    }

    pub(super) const fn runtime(&self) -> &Arc<Runtime<Id, Command, Port>> {
        &self.inner
    }

    #[cfg(feature = "durable")]
    pub(crate) fn receptionist(&self) -> EntityReceptionist<Id, Command, Port> {
        EntityReceptionist {
            inner: Arc::clone(&self.inner),
        }
    }

    /// Deliver a command through stable entity routing.
    ///
    /// Dropping this future cancels its command only while it remains a bounded
    /// activation waiter. The shared activation task remains directory-owned,
    /// and a command already moved into active delivery is not retracted.
    ///
    /// # Errors
    ///
    /// Returns a typed refusal or exhausted identity namespace with the
    /// original command.
    ///
    /// # Panics
    ///
    /// Panics after synchronization poison or violation of an internal
    /// directory identity invariant.
    pub async fn admit(
        &self,
        origin: Port::Origin,
        entity_id: EntityId<Id>,
        command: Command,
    ) -> Result<(), AdmissionFailure<Command>> {
        self.dispatch(origin, entity_id, command)?.await
    }

    fn dispatch(
        &self,
        origin: Port::Origin,
        entity_id: EntityId<Id>,
        command: Command,
    ) -> Result<DispatchWait<Id, Command, Port>, AdmissionFailure<Command>> {
        let admission = self
            .inner
            .admission
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.dispatch_under(&admission, origin, entity_id, command)
    }

    /// Dispatch while the caller holds the family's admission lock. Every
    /// activation starts under it, so a slot the caller just found settled still is.
    fn dispatch_under(
        &self,
        admission: &MutexGuard<'_, EntityAdmission>,
        origin: Port::Origin,
        entity_id: EntityId<Id>,
        command: Command,
    ) -> Result<DispatchWait<Id, Command, Port>, AdmissionFailure<Command>> {
        match **admission {
            EntityAdmission::Open => {}
            EntityAdmission::Closed => {
                return Err(AdmissionFailure::Refused {
                    command,
                    reason: Refusal::Shutdown,
                });
            }
        }
        let (publisher, observation) = affine_pair();
        let pending = PendingCommand {
            origin,
            command,
            notice: AdmissionNotice(Some(publisher)),
        };
        let dispatched = self
            .inner
            .directory
            .dispatch(entity_id.clone(), pending)
            .map_err(|error| match error {
                DirectoryError::ActivationIdsExhausted(pending) => {
                    AdmissionFailure::ActivationIdsExhausted(pending.command)
                }
                DirectoryError::DispatchIdsExhausted(pending) => {
                    AdmissionFailure::DispatchIdsExhausted(pending.command)
                }
            })?;
        let dispatch_id = dispatched.dispatch_id;
        let activation_id = dispatched.decision.activation_id;
        self.inner.interpret(dispatched.decision);
        Ok(DispatchWait {
            observation,
            entity_id,
            activation_id,
            dispatch_id,
            runtime: Arc::downgrade(&self.inner),
        })
    }

    /// Begin retirement and observe completion of the captured incarnation.
    /// Native errors remain independently owned by the family shutdown result.
    #[cfg_attr(
        not(feature = "durable"),
        expect(
            dead_code,
            reason = "only aggregate hosting reaches this, and aggregate hosting needs the durable feature"
        )
    )]
    pub(crate) async fn retire_entity(
        &self,
        entity_id: &EntityId<Id>,
    ) -> Result<RetirementMode, EntityRetirementError> {
        let observation = {
            let admission = self
                .inner
                .admission
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if matches!(*admission, EntityAdmission::Closed) {
                return Err(EntityRetirementError::ShuttingDown);
            }
            let started = self.inner.directory.begin_retirement(entity_id)?;
            self.inner.interpret(started.decision);
            started.observation
        };
        tokio::select! {
            biased;
            mode = observation.into_future() => Ok(mode),
            () = self.inner.tasks.abandoned().into_future() => {
                Err(EntityRetirementError::ShuttingDown)
            }
        }
    }

    /// What a command for `entity_id` would find now.
    pub(crate) fn standing(&self, entity_id: &EntityId<Id>) -> EntityStanding {
        let _admission = self
            .inner
            .admission
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match self.inner.directory.settlement(entity_id) {
            SlotSettlement::Settled | SlotSettlement::Activating => EntityStanding::Dormant,
            SlotSettlement::Fence(_) | SlotSettlement::Delivering(_) => self
                .inner
                .directory
                .current_activation(entity_id)
                .map_or(EntityStanding::Dormant, EntityStanding::Active),
            SlotSettlement::Retirement(retirement) => EntityStanding::Retiring(retirement),
        }
    }

    /// Wait until the incarnation behind `retirement` has ended, or its family gave up on it.
    pub(crate) async fn retired(&self, retirement: Observation<RetirementMode>) {
        tokio::select! {
            biased;
            _mode = retirement.into_future() => {}
            () = self.inner.tasks.abandoned().into_future() => {}
        }
    }

    /// Settle every turn admitted before this call without changing lifecycle state
    /// (`FAIL-07`): fence an active incarnation, wait out a retiring one, and report an
    /// activation in flight or a family shutdown. An absent or inactive slot is settled.
    ///
    /// # Errors
    /// Returns the exact [`BarrierPending`] stage that has not settled.
    #[cfg(feature = "durable")]
    pub(crate) async fn barrier(&self, entity_id: &EntityId<Id>) -> Result<(), BarrierPending> {
        let settlement = {
            let admission = self
                .inner
                .admission
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            // Shutdown closes admission before it takes the slots, so an empty directory
            // would otherwise read as settled while an admitted turn still runs.
            if matches!(*admission, EntityAdmission::Closed) {
                return Err(BarrierPending::ShuttingDown);
            }
            self.inner.directory.settlement(entity_id)
        };
        match settlement {
            SlotSettlement::Settled => Ok(()),
            SlotSettlement::Activating => Err(BarrierPending::Activating),
            SlotSettlement::Fence(endpoint) | SlotSettlement::Delivering(endpoint) => self
                .inner
                .port
                .fence(endpoint)
                .await
                .map_err(BarrierPending::from),
            SlotSettlement::Retirement(retirement) => {
                // A forced retirement may leave a detached durable job; its write stays
                // covered by the lower-bound rule (Decision 3).
                tokio::select! {
                    biased;
                    _mode = retirement.into_future() => Ok(()),
                    () = self.inner.tasks.abandoned().into_future() => {
                        Err(BarrierPending::ShuttingDown)
                    }
                }
            }
        }
    }
}

impl<Id, Command, Port> Runtime<Id, Command, Port>
where
    Id: Clone + Eq + Hash + Send + Sync + 'static,
    Command: Send + 'static,
    Port: LocalEntityRuntime<Id, Command>,
{
    fn new(
        config: DirectoryConfig,
        port: Port,
        #[cfg(feature = "durable")] jobs: Option<NonZeroUsize>,
    ) -> Self {
        Self {
            directory: LocalDirectory::new(config),
            port,
            admission: Mutex::new(EntityAdmission::Open),
            tasks: Arc::new(EntityTaskGroup::new(
                #[cfg(feature = "durable")]
                jobs,
            )),
        }
    }

    pub(super) const fn port(&self) -> &Port {
        &self.port
    }

    pub(super) fn drain_activation(
        self: &Arc<Self>,
        id: &EntityId<Id>,
        activation: ActivationId,
    ) -> Revocation {
        self.retire_activation(id, activation, RetirementRequest::Drain)
    }

    pub(super) fn revoke_activation(
        self: &Arc<Self>,
        id: &EntityId<Id>,
        activation: ActivationId,
    ) -> Revocation {
        self.retire_activation(id, activation, RetirementRequest::Revoke)
    }

    fn retire_activation(
        self: &Arc<Self>,
        id: &EntityId<Id>,
        activation: ActivationId,
        request: RetirementRequest,
    ) -> Revocation {
        let admission = self
            .admission
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if matches!(*admission, EntityAdmission::Closed) {
            return Revocation::ShuttingDown;
        }
        let decision = match request {
            RetirementRequest::Drain => self.directory.begin_drain(id, activation),
            RetirementRequest::Revoke => self.directory.revoke(id, activation),
        };
        let revocation = revocation(
            decision.evidence,
            decision.phase,
            decision.activation_id,
            activation,
        );
        self.interpret(decision);
        revocation
    }

    fn interpret(
        self: &Arc<Self>,
        decision: InstalledSlotDecision<
            Id,
            PendingCommand<Port::Origin, Command>,
            Port::Endpoint,
            Port::Lease,
        >,
    ) {
        let InstalledSlotDecision {
            entity_id, target, ..
        } = decision;
        let id = DirectoryArc::new(entity_id);
        match target {
            InstalledEffectSource::Mapped(slot) => self.interpret_slot(id, slot),
            InstalledEffectSource::Transient(effects) => {
                for effect in effects {
                    self.interpret_effect(DirectoryArc::clone(&id), None, effect);
                }
            }
        }
    }

    fn interpret_slot(
        self: &Arc<Self>,
        id: DirectoryArc<EntityId<Id>>,
        slot: DirectoryArc<RuntimeSlot<Id, Command, Port>>,
    ) {
        slot.dispatch_pending(&|effect| {
            self.interpret_effect(
                DirectoryArc::clone(&id),
                Some(DirectoryArc::clone(&slot)),
                effect,
            );
        });
        drop(slot);
        drop(id);
    }

    fn interpret_closed_slot(
        self: &Arc<Self>,
        id: DirectoryArc<EntityId<Id>>,
        slot: DirectoryArc<RuntimeSlot<Id, Command, Port>>,
    ) {
        slot.dispatch_pending(&|effect| {
            match effect {
                SlotEffect::StartActivation { .. } => {
                    // close_family explicitly returned all original unstarted waiters.
                }
                effect => self.interpret_effect(
                    DirectoryArc::clone(&id),
                    Some(DirectoryArc::clone(&slot)),
                    effect,
                ),
            }
        });
        drop(slot);
        drop(id);
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one exhaustive slot effect interpretation preserves each original command, lease and task owner"
    )]
    fn interpret_effect(
        self: &Arc<Self>,
        id: DirectoryArc<EntityId<Id>>,
        slot: Option<DirectoryArc<RuntimeSlot<Id, Command, Port>>>,
        effect: SlotEffect<PendingCommand<Port::Origin, Command>, Port::Endpoint, Port::Lease>,
    ) {
        match effect {
            SlotEffect::StartActivation { activation_id } => {
                let runtime = Arc::clone(self);
                self.spawn_owned(async move {
                    let activation = runtime.port.activate((*id).clone(), activation_id);
                    let result = AssertUnwindSafe(activation).catch_unwind().await;
                    let Some(slot) = slot else {
                        panic!("activation without installed slot")
                    };
                    match result {
                        Ok(Ok(activated)) => {
                            slot.submit_owned(SlotEvent::ActivationSucceeded {
                                activation_id,
                                endpoint: activated.endpoint,
                                lease: activated.lease,
                            });
                            runtime.interpret_slot(id, slot);
                        }
                        Ok(Err(error)) => {
                            // Install all original command returns before a consuming
                            // user diagnostic callback can fail.
                            slot.submit_owned(SlotEvent::ActivationFailed { activation_id });
                            runtime.interpret_slot(DirectoryArc::clone(&id), slot);
                            runtime
                                .port
                                .activation_failed((*id).clone(), activation_id, error);
                        }
                        Err(payload) => {
                            // The entity stays usable, and the task still fails with the
                            // panic, which family shutdown reports.
                            slot.submit_owned(SlotEvent::ActivationFailed { activation_id });
                            runtime.interpret_slot(id, slot);
                            resume_unwind(payload);
                        }
                    }
                });
            }
            SlotEffect::Deliver {
                activation_id,
                dispatch_id,
                endpoint,
                command: pending,
            } => {
                let runtime = Arc::clone(self);
                self.spawn_owned(async move {
                    let PendingCommand {
                        origin,
                        command,
                        notice,
                    } = pending;
                    let failure = match runtime
                        .port
                        .deliver(endpoint, origin.clone(), command)
                        .await
                    {
                        Ok(()) => {
                            notice.settle(Ok(()));
                            None
                        }
                        Err(command) => Some(FailedDelivery {
                            dispatch_id,
                            command: PendingCommand {
                                origin,
                                command,
                                notice,
                            },
                        }),
                    };
                    if let Some(slot) = slot {
                        slot.submit_owned(SlotEvent::DeliveryResolved {
                            activation_id,
                            failure,
                        });
                        runtime.interpret_slot(id, slot);
                    } else if let Some(FailedDelivery {
                        dispatch_id,
                        command: pending,
                    }) = failure
                    {
                        Self::reject(dispatch_id, pending, Refusal::Unavailable);
                    }
                });
            }
            SlotEffect::Reject {
                dispatch_id,
                command,
                reason,
            } => Self::reject(dispatch_id, command, reason),
            SlotEffect::EnqueueFence {
                activation_id,
                endpoint,
            } => {
                let runtime = Arc::clone(self);
                self.spawn_owned(async move {
                    let event = match runtime.port.fence(endpoint).await {
                        Ok(()) => SlotEvent::FenceAcknowledged { activation_id },
                        Err(failure) => SlotEvent::ForceDrain {
                            activation_id,
                            failure: DrainFailure {
                                stage: match failure {
                                    FenceFailure::Enqueue => DrainStage::FenceEnqueue,
                                    FenceFailure::Acknowledgement => {
                                        DrainStage::FenceAcknowledgement
                                    }
                                },
                                outstanding_reservations: 0,
                            },
                        },
                    };
                    if let Some(slot) = slot {
                        slot.submit_owned(event);
                        runtime.interpret_slot(id, slot);
                    }
                });
            }
            SlotEffect::Retire {
                activation_id,
                lease,
                retirement,
            } => {
                let runtime = Arc::clone(self);
                self.spawn_owned(async move {
                    if let Some(slot) = slot {
                        runtime
                            .retire_owned(SlotRow { id, slot }, activation_id, lease, retirement)
                            .await;
                    } else {
                        let result = runtime
                            .port
                            .retire(&id, activation_id, lease, retirement)
                            .await;
                        if let Err(failure) = result {
                            runtime.tasks.retirement_failed(RetirementRecord {
                                id,
                                slot: None,
                                activation: activation_id,
                                mode: retirement,
                                failure,
                            });
                        }
                    }
                });
            }
            SlotEffect::Remove { .. } => {
                if let Some(slot) = slot
                    && let Some(row) = self.directory.take_slot(&slot)
                {
                    self.tasks.retain_retired(row, |record| {
                        record
                            .slot
                            .as_ref()
                            .is_some_and(|original| DirectoryArc::ptr_eq(original, &slot))
                    });
                }
            }
        }
    }

    fn reject(_: DispatchId, pending: PendingCommand<Port::Origin, Command>, reason: Refusal) {
        pending.notice.settle(Err(AdmissionFailure::Refused {
            command: pending.command,
            reason,
        }));
    }

    async fn retire_owned(
        self: &Arc<Self>,
        row: SlotRow<Id, RuntimeSlot<Id, Command, Port>>,
        activation: ActivationId,
        lease: Port::Lease,
        mode: RetirementMode,
    ) {
        let SlotRow { id, slot } = row;
        let result = self.port.retire(&id, activation, lease, mode).await;
        if let Err(failure) = result {
            self.tasks.retirement_failed(RetirementRecord {
                id: DirectoryArc::clone(&id),
                slot: Some(DirectoryArc::clone(&slot)),
                activation,
                mode,
                failure,
            });
        }
        slot.submit_owned(SlotEvent::Terminated {
            activation_id: activation,
        });
        slot.complete_retirement(mode);
        self.interpret_slot(id, slot);
    }

    fn spawn_owned(self: &Arc<Self>, task: impl Future<Output = ()> + Send + 'static) {
        let guard = self.tasks.begin();
        let scheduled = self.port.spawn(async move {
            let _guard = guard;
            task.await;
        });
        // Outside the cooperative budget a finished task always yields its result.
        self.tasks
            .reap(|task| unconstrained(Port::join(task)).now_or_never());
        self.tasks.track(scheduled, Port::abort);
    }
}

#[cfg(all(test, feature = "durable", not(bombay_entity_loom)))]
mod tests {
    use super::{
        Activated, EntityRetirementError, EntityRuntime, FenceFailure, LocalEntityRuntime,
    };
    use crate::ActorRetirementReport;
    use crate::MailboxCapacity;
    use crate::actors::ActorExt;
    use crate::address::{ApplicationAddresses, MailAddr};
    use crate::entity::bombay::{BombayEntityRuntime, bombay_entity_runtime};
    use crate::entity::family::EntityMetricState;
    use crate::entity::{
        ActivationId, DirectoryConfig, EntityCapacity, EntityDefinition, EntityId, EntityShutdown,
        EntityShutdownDisposition, RetirementMode,
    };
    use crate::interface::ActorInterface;
    use crate::topology::AppSpaces;
    use behavior::{Actions, BehaviorActed, MessageProtocol, Never};
    use behavior_actors::StopOnShutdown;
    use core::future::{Future, poll_fn};
    use core::num::NonZeroUsize;
    use core::pin::pin;
    use core::task::Poll;
    use std::panic::resume_unwind;
    use std::ptr;
    use std::sync::{Arc, Mutex, PoisonError};
    use tokio::runtime::Handle;
    use tokio::task::JoinError;

    struct Balance {
        value: u64,
    }

    #[crate::actor]
    impl Balance {
        fn receive(&mut self, value: u64) -> BehaviorActed<Self> {
            self.value = value;
            Ok(Actions::cont())
        }
    }

    #[derive(Default)]
    struct Balances {
        retired: Mutex<Vec<Result<(), JoinError>>>,
    }

    impl EntityDefinition for Balances {
        type Id = u64;
        type Behavior = StopOnShutdown<Balance>;
        type HydrationError = Never;

        #[expect(
            clippy::unused_async_trait_impl,
            reason = "the actual hydration port is cold until polled"
        )]
        async fn hydrate(&self, _: EntityId<u64>) -> Result<Self::Behavior, Never> {
            Ok(Balance { value: 0 }.stop_on_shutdown())
        }

        fn retired(
            &self,
            _id: &EntityId<u64>,
            _activation: ActivationId,
            joined: Result<(), JoinError>,
            _report: ActorRetirementReport,
        ) {
            self.retired
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(joined);
        }
    }

    type BalanceRuntime = BombayEntityRuntime<Balances>;

    struct FailedRetirement {
        native: BalanceRuntime,
        cause: Mutex<Option<Box<u64>>>,
    }

    impl LocalEntityRuntime<u64, u64> for FailedRetirement {
        type Origin = <BalanceRuntime as LocalEntityRuntime<u64, u64>>::Origin;
        type Endpoint = <BalanceRuntime as LocalEntityRuntime<u64, u64>>::Endpoint;
        type Lease = <BalanceRuntime as LocalEntityRuntime<u64, u64>>::Lease;
        type ActivationError = <BalanceRuntime as LocalEntityRuntime<u64, u64>>::ActivationError;
        type Task = <BalanceRuntime as LocalEntityRuntime<u64, u64>>::Task;
        type TaskFailure = <BalanceRuntime as LocalEntityRuntime<u64, u64>>::TaskFailure;
        type RetirementFailure =
            <BalanceRuntime as LocalEntityRuntime<u64, u64>>::RetirementFailure;

        fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) -> Self::Task {
            self.native.spawn(task)
        }
        fn join(
            task: &mut Self::Task,
        ) -> impl Future<Output = Result<(), Self::TaskFailure>> + Send {
            BalanceRuntime::join(task)
        }
        fn abort(task: &Self::Task) {
            BalanceRuntime::abort(task);
        }
        fn activate(
            &self,
            id: EntityId<u64>,
            activation: ActivationId,
        ) -> impl Future<
            Output = Result<Activated<Self::Endpoint, Self::Lease>, Self::ActivationError>,
        > + Send {
            self.native.activate(id, activation)
        }
        fn activation_failed(
            &self,
            id: EntityId<u64>,
            activation: ActivationId,
            failure: Self::ActivationError,
        ) {
            self.native.activation_failed(id, activation, failure);
        }
        fn deliver(
            &self,
            endpoint: Self::Endpoint,
            origin: Self::Origin,
            command: u64,
        ) -> impl Future<Output = Result<(), u64>> + Send {
            self.native.deliver(endpoint, origin, command)
        }
        fn fence(
            &self,
            endpoint: Self::Endpoint,
        ) -> impl Future<Output = Result<(), FenceFailure>> + Send {
            self.native.fence(endpoint)
        }
        async fn retire(
            &self,
            id: &EntityId<u64>,
            activation: ActivationId,
            lease: Self::Lease,
            mode: RetirementMode,
        ) -> Result<(), Self::RetirementFailure> {
            self.native.retire(id, activation, lease, mode).await?;
            let cause = self
                .cause
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
                .expect("the test owns one exact interpreter failure");
            resume_unwind(cause);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn missing_retirement_completion_stays_pending_and_retains_the_original_task_failure() {
        let addresses = ApplicationAddresses::new();
        let caller = ActorInterface::new((), addresses.clone(), crate::MailboxCapacity::default())
            .external::<MessageProtocol<MailAddr, Never>>()
            .expect("the actual external origin is established");
        let records = Arc::new(Balances::default());
        let cause = Box::new(743_u64);
        let allocation = ptr::from_ref(cause.as_ref()).cast::<()>();
        let native = bombay_entity_runtime(
            Arc::clone(&records),
            Arc::new(AppSpaces::default()),
            addresses,
            EntityCapacity::new(
                NonZeroUsize::new(1).expect("one"),
                NonZeroUsize::new(2).expect("two"),
            )
            .expect("valid entity capacity"),
            Arc::new(EntityMetricState::default()),
            Handle::current(),
            MailboxCapacity::default(),
        );
        let runtime = EntityRuntime::new(
            DirectoryConfig::default(),
            FailedRetirement {
                native,
                cause: Mutex::new(Some(cause)),
            },
        );
        let admitted = runtime
            .admit(caller.address().into(), EntityId::new(7), 29)
            .await;
        assert!(matches!(admitted, Ok(())));
        {
            let id = EntityId::new(7);
            let mut waiting = pin!(runtime.retire_entity(&id));
            poll_fn(|cx| {
                let status = waiting.as_mut().poll(cx);
                assert!(matches!(status, Poll::Pending));
                Poll::Ready(())
            })
            .await;
            runtime.inner.tasks.wait_idle().await;
            poll_fn(|cx| {
                let status = waiting.as_mut().poll(cx);
                assert!(matches!(status, Poll::Pending));
                Poll::Ready(())
            })
            .await;
        }
        let shutdown = runtime.shutdown().await;
        let EntityShutdown::Unsettled {
            represented,
            entities,
            mut failures,
        } = shutdown
        else {
            panic!("a missing completion cannot fabricate successful family shutdown");
        };
        assert_eq!(represented, 1);
        assert_eq!(entities.len(), 1);
        assert!(matches!(
            entities[0].disposition,
            EntityShutdownDisposition::Unretired(_)
        ));
        assert!(entities[0].retirement_failures.is_empty());
        assert_eq!(failures.len(), 1);
        let cause = failures
            .pop()
            .expect("the exact task failure is retained")
            .into_panic();
        assert_eq!(ptr::from_ref(cause.as_ref()).cast::<()>(), allocation);
        let absent = runtime.retire_entity(&EntityId::new(7)).await;
        assert_eq!(absent, Err(EntityRetirementError::ShuttingDown));
        let records = records
            .retired
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        assert_eq!(records.len(), 1);
        assert!(records[0].is_ok());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn abandoning_the_family_ends_a_wait_for_a_retirement_that_never_completes() {
        let addresses = ApplicationAddresses::new();
        let native = bombay_entity_runtime(
            Arc::new(Balances::default()),
            Arc::new(AppSpaces::default()),
            addresses.clone(),
            EntityCapacity::new(NonZeroUsize::MIN, NonZeroUsize::MIN)
                .expect("valid entity capacity"),
            Arc::new(EntityMetricState::default()),
            Handle::current(),
            MailboxCapacity::default(),
        );
        let runtime = EntityRuntime::new(
            DirectoryConfig::default(),
            FailedRetirement {
                native,
                cause: Mutex::new(Some(Box::new(743_u64))),
            },
        );
        let caller = addresses.allocate().expect("one caller address");
        let admitted = runtime.admit(caller.into(), EntityId::new(7), 29).await;
        assert!(matches!(admitted, Ok(())));
        let id = EntityId::new(7);
        let mut waiting = pin!(runtime.retire_entity(&id));
        poll_fn(|cx| {
            assert!(matches!(waiting.as_mut().poll(cx), Poll::Pending));
            Poll::Ready(())
        })
        .await;
        runtime.inner.tasks.wait_idle().await;

        let shutdown = runtime.abandon();

        assert!(matches!(shutdown, EntityShutdown::Abandoned { .. }));
        assert_eq!(waiting.await, Err(EntityRetirementError::ShuttingDown));
    }

    #[path = "../../../../tests/entity_whitebox/runtime_eviction.rs"]
    mod eviction;
    mod revocation;
}
