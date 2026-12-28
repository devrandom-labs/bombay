//! Concurrent storage for local entity lifecycle machines.

use core::mem;
#[cfg(bombay_entity_loom)]
use loom::sync::atomic::{AtomicU64, Ordering};
#[cfg(bombay_entity_loom)]
use loom::sync::{Arc, Mutex};
use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher, Hash, RandomState};
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::PoisonError;
#[cfg(not(bombay_entity_loom))]
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(not(bombay_entity_loom))]
use std::sync::{Arc, Mutex};

use crate::observe::{Observation, Publisher, pair};

use super::lifecycle::{ClosedSlot, PendingSlotRetirement, ReservationCount};
use super::{
    ActivationId, DispatchId, DrainFailure, EntityId, EntityRetirementError,
    EntityShutdownDisposition, EntitySlot, FailedDelivery, LifecyclePhase, Refusal, RetirementMode,
    SlotEffect, SlotEvent, TransitionEvidence,
};

mod residency;
pub(super) use residency::SlotResidency;

/// Validated fixed sizing and admission limits for a local directory.
///
/// The shard count is a power of two with a mask representable by the
/// directory's 64-bit hash. Both limits are positive and immutable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DirectoryConfig {
    shards: NonZeroUsize,
    activation_waiters: NonZeroUsize,
}

impl DirectoryConfig {
    /// Validate sizing before transferring an application or runtime port.
    ///
    /// # Errors
    /// Returns both original limits when the shard count cannot index the
    /// directory's hash space with a power-of-two mask.
    pub fn new(
        shards: NonZeroUsize,
        activation_waiters: NonZeroUsize,
    ) -> Result<Self, DirectoryConfigError> {
        if !shards.get().is_power_of_two() || u64::try_from(shards.get() - 1).is_err() {
            return Err(DirectoryConfigError::InvalidShardCount {
                shards,
                activation_waiters,
            });
        }
        Ok(Self {
            shards,
            activation_waiters,
        })
    }

    /// Number of independently locked map shards.
    #[must_use]
    pub const fn shards(&self) -> NonZeroUsize {
        self.shards
    }

    /// Maximum commands retained by one in-flight activation.
    #[must_use]
    pub const fn activation_waiters(&self) -> NonZeroUsize {
        self.activation_waiters
    }
}

/// Rejected directory sizing, retaining both original limits.
#[derive(Debug, thiserror::Error)]
pub enum DirectoryConfigError {
    /// The original shard count does not fit a power-of-two directory hash mask.
    #[error("shard count must be a power of two with a u64-representable mask")]
    InvalidShardCount {
        shards: NonZeroUsize,
        activation_waiters: NonZeroUsize,
    },
}

impl Default for DirectoryConfig {
    fn default() -> Self {
        Self {
            shards: NonZeroUsize::new(64).expect("64 is non-zero"),
            activation_waiters: NonZeroUsize::new(64).expect("64 is non-zero"),
        }
    }
}

/// Failure before a command can be submitted to a lifecycle machine.
#[derive(Debug, thiserror::Error)]
pub enum DirectoryError<C> {
    /// The monotonically increasing activation namespace is exhausted.
    #[error("activation identity namespace is exhausted")]
    ActivationIdsExhausted(C),
    /// The monotonically increasing dispatch namespace is exhausted.
    #[error("dispatch identity namespace is exhausted")]
    DispatchIdsExhausted(C),
}

/// Runtime capabilities used to interpret lifecycle effects.
///
/// Methods run without directory or slot synchronization held. Asynchronous
/// implementations should schedule owned work and later submit its typed fact
/// through the directory. Calls for one slot occur in declared effect order.
pub trait EffectInterpreter<I, C, E, L> {
    /// Start one directory-owned activation attempt.
    fn start_activation(&self, entity_id: EntityId<I>, activation_id: ActivationId);
    /// Start delivery to one exact-incarnation endpoint.
    fn deliver(
        &self,
        entity_id: EntityId<I>,
        activation_id: ActivationId,
        dispatch_id: DispatchId,
        endpoint: E,
        command: C,
    );
    /// Return a command that was not admitted or delivered.
    fn reject(&self, dispatch_id: DispatchId, command: C, reason: Refusal);
    /// Enqueue an ordered processing fence for one exact incarnation.
    fn enqueue_fence(&self, entity_id: EntityId<I>, activation_id: ActivationId, endpoint: E);
    /// Exercise exact-incarnation retirement authority.
    fn retire(
        &self,
        entity_id: EntityId<I>,
        activation_id: ActivationId,
        lease: L,
        retirement: RetirementMode,
    );
}

/// One installed lifecycle decision awaiting effect interpretation.
#[must_use = "installed lifecycle decision awaits effect interpretation via LocalDirectory::interpret"]
pub struct InstalledSlotDecision<I, C, E, L> {
    /// Disposition selected by the installed lifecycle decision.
    pub evidence: TransitionEvidence,
    /// Phase installed by the decision.
    pub phase: LifecyclePhase,
    pub(crate) activation_id: Option<ActivationId>,
    pub(super) entity_id: EntityId<I>,
    pub(super) target: InstalledEffectSource<C, E, L>,
}

/// Where an installed decision's effects await interpretation.
pub(super) enum InstalledEffectSource<C, E, L> {
    /// A directory-mapped slot with queued effects.
    Mapped(Arc<Slot<C, E, L>>),
    /// Concrete ordered effects for an event addressed to an absent entry.
    /// Empty batches retain no allocation; owned stale payloads allocate only
    /// on this cold path and remain statically typed.
    Transient(Vec<SlotEffect<C, E, L>>),
}

/// The installed decision for one dispatched command, with its guaranteed
/// correlation identity.
#[must_use = "installed lifecycle decision awaits effect interpretation via LocalDirectory::interpret"]
pub struct InstalledDispatch<I, C, E, L> {
    /// Correlation identity allocated for the dispatched command.
    pub dispatch_id: DispatchId,
    /// Installed slot decision awaiting effect interpretation.
    pub decision: InstalledSlotDecision<I, C, E, L>,
}

pub(super) struct Slot<C, E, L> {
    execution: Mutex<SlotExecution<C, E, L>>,
}

pub(super) struct SlotRow<Id, DirectorySlot> {
    pub(super) id: Arc<EntityId<Id>>,
    pub(super) slot: Arc<DirectorySlot>,
}

struct RetirementNotice {
    publication: Publisher<RetirementMode>,
    observation: Observation<RetirementMode>,
}

struct SlotExecution<Command, Endpoint, Lease> {
    state: SlotState<Command, Endpoint, Lease>,
    pending: VecDeque<SlotRequest<Command, Endpoint, Lease>>,
    dispatch: SlotDispatchPhase,
    retirement: Option<RetirementNotice>,
}

enum SlotRequest<C, E, L> {
    Effect(SlotEffect<C, E, L>),
    Retirement {
        publication: Publisher<RetirementMode>,
        mode: RetirementMode,
    },
}

enum SlotState<C, E, L> {
    Ready(EntitySlot<C, E, L>),
    Poisoned,
}

enum SlotDispatchPhase {
    Idle,
    Dispatching,
}

struct SlotDispatch<'a, C, E, L> {
    execution: Option<&'a Mutex<SlotExecution<C, E, L>>>,
}

#[derive(Clone, Copy)]
struct InstalledSlotEvidence {
    evidence: TransitionEvidence,
    phase: LifecyclePhase,
    activation_id: Option<ActivationId>,
}

/// What an ordered processing barrier must still wait for on one slot (`FAIL-07`),
/// and where a command that cannot wait may go.
pub(super) enum SlotSettlement<Endpoint> {
    /// No incarnation can run a turn.
    Settled,
    /// An activation is in flight; the caller retries.
    Activating,
    /// An active incarnation: its fence acknowledgement settles every admitted turn.
    Fence(Endpoint),
    /// An active incarnation whose earlier dispatched deliveries still wait for its mailbox.
    Delivering(Endpoint),
    /// Admission is closed and retirement is in progress. A forced retirement may leave a
    /// detached durable job, whose write the lower-bound rule covers (Decision 3).
    Retirement(
        #[cfg_attr(
            not(any(feature = "durable", test, bombay_layer_check)),
            expect(dead_code, reason = "only the durable barrier awaits a retirement")
        )]
        Observation<RetirementMode>,
    ),
}

pub(super) struct RetirementStart<Id, Command, HydrationErr, Joined> {
    pub(super) decision: InstalledSlotDecision<Id, Command, HydrationErr, Joined>,
    pub(super) observation: Observation<RetirementMode>,
}

impl<C, E: Clone, L> SlotExecution<C, E, L> {
    fn retirement_observation(&mut self) -> Observation<RetirementMode> {
        if let Some(notice) = &self.retirement {
            return notice.observation.clone();
        }
        let (publication, observation) = pair();
        self.retirement = Some(RetirementNotice {
            publication,
            observation: observation.clone(),
        });
        observation
    }

    fn submit(&mut self, event: SlotEvent<C, E, L>) -> InstalledSlotEvidence {
        let SlotState::Ready(state) = mem::replace(&mut self.state, SlotState::Poisoned) else {
            panic!("entity slot transition poisoned");
        };
        let decision = state.decide(event);
        let installed = InstalledSlotEvidence {
            evidence: decision.evidence,
            phase: decision.state.phase(),
            activation_id: decision.state.activation_id(),
        };
        self.state = SlotState::Ready(decision.state);
        decision
            .effects
            .for_each(|effect| self.pending.push_back(SlotRequest::Effect(effect)));
        installed
    }
}

impl<C, E: Clone, L> Slot<C, E, L> {
    fn new() -> Self {
        Self {
            execution: Mutex::new(SlotExecution {
                state: SlotState::Ready(EntitySlot::Inactive),
                pending: VecDeque::new(),
                dispatch: SlotDispatchPhase::Idle,
                retirement: None,
            }),
        }
    }

    fn submit(&self, event: SlotEvent<C, E, L>) -> InstalledSlotEvidence {
        let mut execution = self
            .execution
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        execution.submit(event)
    }

    #[cfg_attr(
        not(any(feature = "durable", test)),
        expect(
            dead_code,
            reason = "only aggregate hosting reaches this, and aggregate hosting needs the durable feature"
        )
    )]
    fn begin_retirement(
        &self,
    ) -> Result<(InstalledSlotEvidence, Observation<RetirementMode>), EntityRetirementError> {
        let mut execution = self
            .execution
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let activation = match &execution.state {
            SlotState::Ready(state) => match state.phase() {
                LifecyclePhase::Inactive | LifecyclePhase::Activating => {
                    return Err(EntityRetirementError::NotActive);
                }
                LifecyclePhase::Active | LifecyclePhase::Draining | LifecyclePhase::Retiring => {
                    state
                        .activation_id()
                        .ok_or(EntityRetirementError::NotActive)?
                }
            },
            SlotState::Poisoned => panic!("entity slot transition poisoned"),
        };
        let observation = execution.retirement_observation();
        let installed = execution.submit(SlotEvent::BeginDrain {
            activation_id: activation,
        });
        Ok((installed, observation))
    }

    /// Classify this slot for an ordered barrier without changing its lifecycle state.
    ///
    /// A retirement observer registered here is published by the same
    /// [`Self::complete_retirement`] that follows `Terminated` under this lock.
    fn settlement(&self) -> SlotSettlement<E> {
        let mut execution = self
            .execution
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let SlotState::Ready(state) = &execution.state else {
            panic!("entity slot transition poisoned");
        };
        match state {
            EntitySlot::Inactive => SlotSettlement::Settled,
            EntitySlot::Activating(_) => SlotSettlement::Activating,
            EntitySlot::Active(active) => match active.reservations() {
                ReservationCount::Drained => SlotSettlement::Fence(active.endpoint().clone()),
                ReservationCount::Pending(_) => {
                    SlotSettlement::Delivering(active.endpoint().clone())
                }
            },
            EntitySlot::Draining(_) | EntitySlot::Retiring { .. } => {
                SlotSettlement::Retirement(execution.retirement_observation())
            }
        }
    }

    pub(super) fn complete_retirement(&self, mode: RetirementMode) {
        let mut execution = self
            .execution
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(RetirementNotice { publication, .. }) = execution.retirement.take() {
            // Completion follows all earlier effects, including exact-slot removal,
            // even when another interpreter currently owns this queue.
            execution
                .pending
                .push_back(SlotRequest::Retirement { publication, mode });
        }
    }

    fn activation_id(&self) -> Option<ActivationId> {
        let execution = self
            .execution
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match &execution.state {
            SlotState::Ready(state) => state.activation_id(),
            SlotState::Poisoned => panic!("entity slot transition poisoned"),
        }
    }

    pub(super) fn dispatch_pending(&self, interpret: &impl Fn(SlotEffect<C, E, L>)) {
        let Some(mut dispatch) = SlotDispatch::acquire(&self.execution) else {
            return;
        };
        while let Some(request) = dispatch.next() {
            match request {
                SlotRequest::Effect(effect) => interpret(effect),
                SlotRequest::Retirement { publication, mode } => publication.complete(mode),
            }
        }
    }
}

impl<C, E: Clone, L> Slot<C, E, L> {
    pub(super) fn submit_owned(&self, event: SlotEvent<C, E, L>) {
        let _installed = self.submit(event);
    }

    pub(super) fn has_pending(&self) -> bool {
        !self
            .execution
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pending
            .is_empty()
    }

    pub(super) fn shutdown_disposition(&self) -> EntityShutdownDisposition {
        let execution = self
            .execution
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match &execution.state {
            SlotState::Ready(state) => state.shutdown_disposition(),
            SlotState::Poisoned => EntityShutdownDisposition::Poisoned,
        }
    }

    // Only the admission-closed, task-idle family owner calls this. The pure
    // state owns every lease still available; unavailable values are not invented.
    pub(super) fn close_family(&self) -> Option<PendingSlotRetirement<E, L>> {
        let mut execution = self
            .execution
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let state = mem::replace(&mut execution.state, SlotState::Poisoned);
        let SlotState::Ready(state) = state else {
            return None;
        };
        let ClosedSlot {
            state,
            effects,
            retirement,
        } = state.close_family();
        execution.state = SlotState::Ready(state);
        effects.for_each(|effect| execution.pending.push_back(SlotRequest::Effect(effect)));
        retirement
    }
}

impl<'a, C, E, L> SlotDispatch<'a, C, E, L> {
    fn acquire(execution: &'a Mutex<SlotExecution<C, E, L>>) -> Option<Self> {
        let mut slot = execution.lock().unwrap_or_else(PoisonError::into_inner);
        match slot.dispatch {
            SlotDispatchPhase::Idle => {
                slot.dispatch = SlotDispatchPhase::Dispatching;
                Some(Self {
                    execution: Some(execution),
                })
            }
            SlotDispatchPhase::Dispatching => None,
        }
    }

    fn next(&mut self) -> Option<SlotRequest<C, E, L>> {
        let execution = self.execution?;
        let mut slot = execution.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(request) = slot.pending.pop_front() {
            Some(request)
        } else {
            slot.dispatch = SlotDispatchPhase::Idle;
            self.execution = None;
            None
        }
    }
}

impl<C, E, L> Drop for SlotDispatch<'_, C, E, L> {
    fn drop(&mut self) {
        if let Some(execution) = self.execution {
            execution
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .dispatch = SlotDispatchPhase::Idle;
        }
    }
}

type Shard<I, C, E, L> = Mutex<HashMap<EntityId<I>, Arc<Slot<C, E, L>>>>;

/// Sharded local storage for authoritative per-entity lifecycle machines.
///
/// Hashing first selects a shard before locking; [`Hash`] and [`Eq`] for `I`
/// then run during table operations while that shard lock is held and therefore
/// must not reenter this directory. Lifecycle effect callbacks run only after
/// directory synchronization is released.
pub struct LocalDirectory<Id, Command, Endpoint, Lease, Hasher = RandomState> {
    pub(super) shards: Vec<Shard<Id, Command, Endpoint, Lease>>,
    mask: u64,
    hash_builder: Hasher,
    waiter_limit: NonZeroUsize,
    next_activation: AtomicU64,
    next_dispatch: AtomicU64,
}

impl<I, C, E, L> LocalDirectory<I, C, E, L>
where
    I: Eq + Hash + Clone,
    E: Clone,
{
    /// Construct a directory using the standard randomized hash builder.
    ///
    /// Sizing is already validated by [`DirectoryConfig`].
    #[must_use]
    pub fn new(config: DirectoryConfig) -> Self {
        Self::with_hasher(config, RandomState::new())
    }
}

impl<I, C, E, L, S> LocalDirectory<I, C, E, L, S>
where
    I: Eq + Hash + Clone,
    E: Clone,
    S: BuildHasher,
{
    /// Construct a directory with an explicit hash builder.
    ///
    /// Sizing is already validated by [`DirectoryConfig`].
    ///
    /// # Panics
    /// Panics only if the owning configuration invariant has been violated.
    #[must_use]
    pub fn with_hasher(config: DirectoryConfig, hash_builder: S) -> Self {
        let mask = u64::try_from(config.shards.get() - 1)
            .expect("DirectoryConfig validates the complete shard hash mask");
        let shards = (0..config.shards.get())
            .map(|_| Mutex::new(HashMap::new()))
            .collect();
        Self {
            shards,
            mask,
            hash_builder,
            waiter_limit: config.activation_waiters,
            next_activation: AtomicU64::new(1),
            next_dispatch: AtomicU64::new(1),
        }
    }

    /// Dispatch a command through the stable slot for `entity_id`.
    ///
    /// The first caller atomically installs an activating machine. Concurrent
    /// callers use that same slot and bounded activation attempt.
    ///
    /// # Errors
    ///
    /// Returns the original command if either identity namespace is exhausted.
    ///
    /// # Panics
    ///
    /// Panics after a synchronization poison, which cannot be recovered without
    /// risking lifecycle corruption.
    pub fn dispatch(
        &self,
        entity_id: EntityId<I>,
        command: C,
    ) -> Result<InstalledDispatch<I, C, E, L>, DirectoryError<C>> {
        let Some(dispatch_sequence) = allocate(&self.next_dispatch) else {
            return Err(DirectoryError::DispatchIdsExhausted(command));
        };
        let dispatch_id = DispatchId::new(dispatch_sequence);
        let shard = &self.shards[self.shard_index(&entity_id)];
        let mut entries = shard.lock().expect("directory shard lock poisoned");
        if let Some(slot) = entries.get(&entity_id) {
            let slot = Arc::clone(slot);
            drop(entries);
            let installed = slot.submit(SlotEvent::Dispatch {
                dispatch_id,
                command,
            });
            return Ok(InstalledDispatch {
                dispatch_id,
                decision: installed_slot_decision(
                    entity_id,
                    installed,
                    InstalledEffectSource::Mapped(slot),
                ),
            });
        }
        let Some(activation_sequence) = allocate(&self.next_activation) else {
            return Err(DirectoryError::ActivationIdsExhausted(command));
        };
        let activation_id = ActivationId::new(activation_sequence);
        let slot = Arc::new(Slot::new());
        let installed = slot.submit(SlotEvent::ClaimActivation {
            activation_id,
            dispatch_id,
            command,
            waiter_limit: self.waiter_limit,
        });
        entries.insert(entity_id.clone(), Arc::clone(&slot));
        drop(entries);
        Ok(InstalledDispatch {
            dispatch_id,
            decision: installed_slot_decision(
                entity_id,
                installed,
                InstalledEffectSource::Mapped(slot),
            ),
        })
    }

    /// Submit successful exact-incarnation activation to the represented slot.
    pub fn activation_succeeded(
        &self,
        entity_id: &EntityId<I>,
        activation_id: ActivationId,
        endpoint: E,
        lease: L,
    ) -> InstalledSlotDecision<I, C, E, L> {
        let event = SlotEvent::ActivationSucceeded {
            activation_id,
            endpoint,
            lease,
        };
        self.submit_or_inactive(entity_id, event)
    }

    /// Submit a failed activation attempt to the represented slot.
    pub fn activation_failed(
        &self,
        entity_id: &EntityId<I>,
        activation_id: ActivationId,
    ) -> InstalledSlotDecision<I, C, E, L> {
        self.submit_or_inactive(entity_id, SlotEvent::ActivationFailed { activation_id })
    }

    /// Cancel one bounded activation waiter.
    pub fn cancel_waiter(
        &self,
        entity_id: &EntityId<I>,
        activation_id: ActivationId,
        dispatch_id: DispatchId,
    ) -> InstalledSlotDecision<I, C, E, L> {
        self.submit_or_inactive(
            entity_id,
            SlotEvent::CancelWaiter {
                activation_id,
                dispatch_id,
            },
        )
    }

    /// Resolve one previously admitted exact-incarnation delivery.
    pub fn delivery_resolved(
        &self,
        entity_id: &EntityId<I>,
        activation_id: ActivationId,
        failure: Option<FailedDelivery<C>>,
    ) -> InstalledSlotDecision<I, C, E, L> {
        self.submit_or_inactive(
            entity_id,
            SlotEvent::DeliveryResolved {
                activation_id,
                failure,
            },
        )
    }

    /// Atomically close admission for an exact active incarnation.
    pub fn begin_drain(
        &self,
        entity_id: &EntityId<I>,
        activation_id: ActivationId,
    ) -> InstalledSlotDecision<I, C, E, L> {
        self.submit_or_inactive(entity_id, SlotEvent::BeginDrain { activation_id })
    }

    /// Submit acknowledgement of the ordered processing fence.
    pub fn fence_acknowledged(
        &self,
        entity_id: &EntityId<I>,
        activation_id: ActivationId,
    ) -> InstalledSlotDecision<I, C, E, L> {
        self.submit_or_inactive(entity_id, SlotEvent::FenceAcknowledged { activation_id })
    }

    /// Force a bounded drain to retirement with its exact failure stage.
    pub fn force_drain(
        &self,
        entity_id: &EntityId<I>,
        activation_id: ActivationId,
        failure: DrainFailure,
    ) -> InstalledSlotDecision<I, C, E, L> {
        self.submit_or_inactive(
            entity_id,
            SlotEvent::ForceDrain {
                activation_id,
                failure,
            },
        )
    }

    /// Retire an exact incarnation whose ownership ended, skipping the processing fence (`FAIL-02`).
    pub fn revoke(
        &self,
        entity_id: &EntityId<I>,
        activation_id: ActivationId,
    ) -> InstalledSlotDecision<I, C, E, L> {
        self.submit_or_inactive(entity_id, SlotEvent::Revoke { activation_id })
    }

    /// Submit an exact-incarnation termination observation.
    pub fn terminated(
        &self,
        entity_id: &EntityId<I>,
        activation_id: ActivationId,
    ) -> InstalledSlotDecision<I, C, E, L> {
        self.submit_or_inactive(entity_id, SlotEvent::Terminated { activation_id })
    }

    /// Return the number of represented stable routing slots.
    ///
    /// # Panics
    ///
    /// Panics if a directory shard lock was poisoned.
    #[must_use]
    pub fn len(&self) -> usize {
        // The sum cannot overflow: every counted entry is a live heap
        // allocation, so the total is bounded far below usize::MAX.
        self.shards
            .iter()
            .map(|shard| shard.lock().expect("directory shard lock poisoned").len())
            .sum()
    }

    /// Return whether no stable routing slots are represented.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Install a drain request for every currently represented incarnation.
    ///
    /// The owning [`super::EntityRuntime`] closes family admission and settles
    /// activation and delivery tasks before calling this operation. Snapshot
    /// entries are addressed by their exact activation identity, so a stale
    /// decision cannot drain a replacement incarnation.
    pub(super) fn take_family(&self) -> Vec<SlotRow<I, Slot<C, E, L>>> {
        self.shards
            .iter()
            .flat_map(|shard| {
                let mut entries = shard.lock().unwrap_or_else(PoisonError::into_inner);
                entries
                    .drain()
                    .map(|(id, slot)| SlotRow {
                        id: Arc::new(id),
                        slot,
                    })
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    pub(super) fn take_slot(
        &self,
        selected: &Arc<Slot<C, E, L>>,
    ) -> Option<SlotRow<I, Slot<C, E, L>>> {
        for shard in &self.shards {
            let mut entries = shard.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some((id, slot)) = entries
                .extract_if(|_, slot| Arc::ptr_eq(slot, selected))
                .next()
            {
                return Some(SlotRow {
                    id: Arc::new(id),
                    slot,
                });
            }
        }
        None
    }

    #[cfg_attr(
        not(feature = "durable"),
        expect(
            dead_code,
            reason = "only aggregate hosting reaches this, and aggregate hosting needs the durable feature"
        )
    )]
    pub(super) fn begin_retirement(
        &self,
        entity_id: &EntityId<I>,
    ) -> Result<RetirementStart<I, C, E, L>, EntityRetirementError> {
        let slot = self.shards[self.shard_index(entity_id)]
            .lock()
            .expect("directory shard lock poisoned")
            .get(entity_id)
            .cloned()
            .ok_or(EntityRetirementError::NotActive)?;
        let (installed, observation) = slot.begin_retirement()?;
        let decision = installed_slot_decision(
            entity_id.clone(),
            installed,
            InstalledEffectSource::Mapped(slot),
        );
        Ok(RetirementStart {
            decision,
            observation,
        })
    }

    /// Classify the slot of `entity_id` for an ordered barrier; an absent slot is settled.
    pub(super) fn settlement(&self, entity_id: &EntityId<I>) -> SlotSettlement<E> {
        let slot = self.shards[self.shard_index(entity_id)]
            .lock()
            .expect("directory shard lock poisoned")
            .get(entity_id)
            .cloned();
        slot.map_or(SlotSettlement::Settled, |slot| slot.settlement())
    }

    pub(crate) fn current_activation(&self, entity_id: &EntityId<I>) -> Option<ActivationId> {
        self.shards[self.shard_index(entity_id)]
            .lock()
            .expect("directory shard lock poisoned")
            .get(entity_id)
            .cloned()
            .and_then(|slot| slot.activation_id())
    }

    fn submit_or_inactive(
        &self,
        entity_id: &EntityId<I>,
        event: SlotEvent<C, E, L>,
    ) -> InstalledSlotDecision<I, C, E, L> {
        let slot = self.shards[self.shard_index(entity_id)]
            .lock()
            .expect("directory shard lock poisoned")
            .get(entity_id)
            .cloned();
        if let Some(slot) = slot {
            let installed = slot.submit(event);
            return installed_slot_decision(
                entity_id.clone(),
                installed,
                InstalledEffectSource::Mapped(slot),
            );
        }
        // No entry: reduce the event on a stack-resident machine instead of
        // allocating a slot that would be discarded after interpretation.
        submit_absent(entity_id.clone(), event)
    }

    /// Interpret all effects queued for the decision's stable slot.
    ///
    /// A concurrent or reentrant call only contributes its already-queued
    /// effects; the current interpreter retains ownership until the queue is
    /// empty. Runtime callbacks execute without directory synchronization held.
    pub fn interpret<R>(&self, decision: InstalledSlotDecision<I, C, E, L>, runtime: &R)
    where
        R: EffectInterpreter<I, C, E, L>,
    {
        let InstalledSlotDecision {
            entity_id, target, ..
        } = decision;
        match target {
            InstalledEffectSource::Mapped(slot) => {
                slot.dispatch_pending(&|effect| {
                    self.apply_effect(&entity_id, Some(&slot), effect, runtime);
                });
            }
            InstalledEffectSource::Transient(effects) => {
                for effect in effects {
                    self.apply_effect(&entity_id, None, effect, runtime);
                }
            }
        }
    }

    #[inline]
    fn apply_effect<R>(
        &self,
        entity_id: &EntityId<I>,
        slot: Option<&Arc<Slot<C, E, L>>>,
        effect: SlotEffect<C, E, L>,
        runtime: &R,
    ) where
        R: EffectInterpreter<I, C, E, L>,
    {
        match effect {
            SlotEffect::StartActivation { activation_id } => {
                runtime.start_activation(entity_id.clone(), activation_id);
            }
            SlotEffect::Deliver {
                activation_id,
                dispatch_id,
                endpoint,
                command,
            } => runtime.deliver(
                entity_id.clone(),
                activation_id,
                dispatch_id,
                endpoint,
                command,
            ),
            SlotEffect::Reject {
                dispatch_id,
                command,
                reason,
            } => runtime.reject(dispatch_id, command, reason),
            SlotEffect::EnqueueFence {
                activation_id,
                endpoint,
            } => runtime.enqueue_fence(entity_id.clone(), activation_id, endpoint),
            SlotEffect::Retire {
                activation_id,
                lease,
                retirement,
            } => runtime.retire(entity_id.clone(), activation_id, lease, retirement),
            // A mapped slot never acquires a second activation, so pointer
            // identity is the exact removal authority. A transient decision
            // belongs to no mapped slot, so its Remove cannot match anything.
            SlotEffect::Remove { .. } => {
                if let Some(slot) = slot {
                    self.remove_matching(entity_id, slot);
                }
            }
        }
    }

    fn remove_matching(&self, entity_id: &EntityId<I>, slot: &Arc<Slot<C, E, L>>) {
        let mut entries = self.shards[self.shard_index(entity_id)]
            .lock()
            .expect("directory shard lock poisoned");
        if entries
            .get(entity_id)
            .is_some_and(|stored| Arc::ptr_eq(stored, slot))
        {
            entries.remove(entity_id);
        }
    }

    fn shard_index(&self, entity_id: &EntityId<I>) -> usize {
        // The mask derives from the shard count, so the masked hash always
        // fits the pointer width that allocated the shards.
        usize::try_from(self.hash_builder.hash_one(entity_id) & self.mask)
            .expect("masked hash fits usize")
    }
}

/// Allocate the next non-zero identity from a monotonic sequence.
///
/// `Relaxed` suffices by structural argument: the only requirement is
/// uniqueness, which the atomic read-modify-write modification order already
/// guarantees for any ordering. No non-atomic state is published through these
/// counters — every identity is an opaque token, and all slot state it later
/// names is synchronized by the shard and executor mutexes instead.
fn allocate(sequence: &AtomicU64) -> Option<NonZeroU64> {
    #[cfg(bombay_entity_loom)]
    let advance_sequence = AtomicU64::fetch_update;
    #[cfg(not(bombay_entity_loom))]
    let advance_sequence = AtomicU64::try_update;

    advance_sequence(
        sequence,
        Ordering::Relaxed,
        Ordering::Relaxed,
        |current: u64| current.checked_add(1),
    )
    .ok()
    .and_then(NonZeroU64::new)
}

/// Reduce an event addressed to an absent entry on an unallocated slot.
#[cold]
#[inline(never)]
fn submit_absent<I, C, E: Clone, L>(
    entity_id: EntityId<I>,
    event: SlotEvent<C, E, L>,
) -> InstalledSlotDecision<I, C, E, L> {
    let decision = EntitySlot::<C, E, L>::Inactive.decide(event);
    installed_slot_decision(
        entity_id,
        InstalledSlotEvidence {
            evidence: decision.evidence,
            phase: decision.state.phase(),
            activation_id: decision.state.activation_id(),
        },
        InstalledEffectSource::Transient(decision.effects.into_vec()),
    )
}

fn installed_slot_decision<I, C, E, L>(
    entity_id: EntityId<I>,
    installed: InstalledSlotEvidence,
    target: InstalledEffectSource<C, E, L>,
) -> InstalledSlotDecision<I, C, E, L> {
    InstalledSlotDecision {
        evidence: installed.evidence,
        phase: installed.phase,
        activation_id: installed.activation_id,
        entity_id,
        target,
    }
}

#[cfg(test)]
mod tests {
    use core::num::{NonZeroU64, NonZeroUsize};
    use core::{mem, ptr};
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Mutex;

    use super::{
        ActivationId, DispatchId, DrainFailure, RetirementMode, Slot, SlotDispatch, SlotEffect,
        SlotEvent, SlotSettlement,
    };
    use crate::entity::DrainStage;

    #[allow(
        clippy::cognitive_complexity,
        reason = "keep the complete test scenario and its assertions together"
    )]
    fn retirement_waits_for_queued_removal(mode: RetirementMode) {
        let activation_id = ActivationId::new(NonZeroU64::MIN);
        let dispatch_id = DispatchId::new(NonZeroU64::MIN);
        let command = Box::new(11_u64);
        let command_allocation = ptr::from_ref(command.as_ref());
        let lease = Box::new(13_u64);
        let lease_allocation = ptr::from_ref(lease.as_ref());
        let slot = Slot::<Box<u64>, u64, Box<u64>>::new();
        let effects = Mutex::new(Vec::new());
        let record = |effect| effects.lock().unwrap().push(effect);

        slot.submit_owned(SlotEvent::ClaimActivation {
            activation_id,
            dispatch_id,
            command,
            waiter_limit: NonZeroUsize::MIN,
        });
        slot.dispatch_pending(&record);
        slot.submit_owned(SlotEvent::ActivationSucceeded {
            activation_id,
            endpoint: 7,
            lease,
        });
        slot.dispatch_pending(&record);
        slot.submit_owned(SlotEvent::DeliveryResolved {
            activation_id,
            failure: None,
        });
        let (_, observation) = slot.begin_retirement().unwrap();
        slot.dispatch_pending(&record);
        let completed_fence = match mode {
            RetirementMode::Graceful => SlotEvent::FenceAcknowledged { activation_id },
            RetirementMode::Forced(failure) => SlotEvent::ForceDrain {
                activation_id,
                failure,
            },
        };
        slot.submit_owned(completed_fence);
        slot.dispatch_pending(&record);
        let interpreted = mem::take(&mut *effects.lock().unwrap());
        let [
            SlotEffect::StartActivation {
                activation_id: started,
            },
            SlotEffect::Deliver {
                activation_id: delivered,
                dispatch_id: dispatched,
                endpoint,
                command,
            },
            SlotEffect::EnqueueFence {
                activation_id: fenced,
                endpoint: fence_endpoint,
            },
            SlotEffect::Retire {
                activation_id: retired,
                lease,
                retirement,
            },
        ] = interpreted.as_slice()
        else {
            panic!("the complete activation, delivery, fence and retirement prefix is retained");
        };
        assert_eq!(
            (*started, *delivered, *fenced, *retired),
            (activation_id, activation_id, activation_id, activation_id)
        );
        assert_eq!(*dispatched, dispatch_id);
        assert_eq!((*endpoint, *fence_endpoint), (7, 7));
        assert_eq!(ptr::from_ref(command.as_ref()), command_allocation);
        assert_eq!(ptr::from_ref(lease.as_ref()), lease_allocation);
        assert_eq!((**command, **lease, *retirement), (11, 13, mode));
        drop(interpreted);

        let slot_consumer = SlotDispatch::acquire(&slot.execution).unwrap();
        slot.submit_owned(SlotEvent::Terminated { activation_id });
        slot.dispatch_pending(&record);
        assert!(effects.lock().unwrap().is_empty());
        slot.complete_retirement(mode);
        assert_eq!(
            observation.try_get(),
            None,
            "queued removal still owns completion"
        );
        drop(slot_consumer);

        slot.dispatch_pending(&|effect| {
            assert_eq!(observation.try_get(), None, "removal precedes publication");
            record(effect);
        });
        let removed = mem::take(&mut *effects.lock().unwrap());
        assert!(
            matches!(removed.as_slice(), [SlotEffect::Remove { activation_id: removed }] if *removed == activation_id)
        );
        assert_eq!(observation.try_get(), Some(mode));

        slot.submit_owned(SlotEvent::Terminated { activation_id });
        slot.complete_retirement(mode);
        slot.dispatch_pending(&record);
        let replayed = mem::take(&mut *effects.lock().unwrap());
        assert!(replayed.is_empty(), "termination replay has no effects");
        assert_eq!(observation.try_get(), Some(mode));
    }

    /// The barrier reads each lifecycle phase without changing it; a draining or retiring slot
    /// settles at the retirement completion that follows `Terminated` (`FAIL-07`).
    #[test]
    fn barrier_settlement_follows_the_slot_without_changing_it() {
        let activation_id = ActivationId::new(NonZeroU64::MIN);
        let slot = Slot::<u64, u64, u64>::new();
        let drop_effect = |_: SlotEffect<u64, u64, u64>| {};
        assert!(matches!(slot.settlement(), SlotSettlement::Settled));

        slot.submit_owned(SlotEvent::ClaimActivation {
            activation_id,
            dispatch_id: DispatchId::new(NonZeroU64::MIN),
            command: 11,
            waiter_limit: NonZeroUsize::MIN,
        });
        slot.dispatch_pending(&drop_effect);
        assert!(matches!(slot.settlement(), SlotSettlement::Activating));
        slot.submit_owned(SlotEvent::ActivationSucceeded {
            activation_id,
            endpoint: 7,
            lease: 13,
        });
        slot.dispatch_pending(&drop_effect);
        assert!(
            matches!(slot.settlement(), SlotSettlement::Delivering(7)),
            "the waiter's delivery has not reached the mailbox"
        );
        slot.submit_owned(SlotEvent::DeliveryResolved {
            activation_id,
            failure: None,
        });
        slot.dispatch_pending(&drop_effect);
        assert!(matches!(slot.settlement(), SlotSettlement::Fence(7)));
        assert!(
            matches!(slot.settlement(), SlotSettlement::Fence(7)),
            "the barrier leaves the active incarnation admitting"
        );

        slot.submit_owned(SlotEvent::BeginDrain { activation_id });
        slot.dispatch_pending(&drop_effect);
        let SlotSettlement::Retirement(draining) = slot.settlement() else {
            panic!("a draining slot settles at retirement");
        };
        slot.submit_owned(SlotEvent::FenceAcknowledged { activation_id });
        slot.dispatch_pending(&drop_effect);
        let SlotSettlement::Retirement(retiring) = slot.settlement() else {
            panic!("a retiring slot settles at retirement");
        };
        assert_eq!((draining.try_get(), retiring.try_get()), (None, None));

        slot.submit_owned(SlotEvent::Terminated { activation_id });
        slot.complete_retirement(RetirementMode::Graceful);
        slot.dispatch_pending(&drop_effect);
        assert_eq!(
            (draining.try_get(), retiring.try_get()),
            (
                Some(RetirementMode::Graceful),
                Some(RetirementMode::Graceful)
            )
        );
        assert!(matches!(slot.settlement(), SlotSettlement::Settled));
    }

    #[test]
    fn graceful_retirement_waits_for_queued_removal() {
        retirement_waits_for_queued_removal(RetirementMode::Graceful);
    }

    #[test]
    fn forced_retirement_waits_for_queued_removal() {
        retirement_waits_for_queued_removal(RetirementMode::Forced(DrainFailure {
            stage: DrainStage::FenceAcknowledgement,
            outstanding_reservations: 0,
        }));
    }

    struct PanickingEndpoint;

    impl Clone for PanickingEndpoint {
        fn clone(&self) -> Self {
            panic!("endpoint clone aborted the pure transition");
        }
    }

    #[test]
    fn panicking_transition_poisoned_its_slot() {
        let activation_id = ActivationId::new(NonZeroU64::MIN);
        let slot = Slot::<u8, PanickingEndpoint, u8>::new();
        let claimed = slot.submit(SlotEvent::ClaimActivation {
            activation_id,
            dispatch_id: DispatchId::new(NonZeroU64::MIN),
            command: 1,
            waiter_limit: NonZeroUsize::MIN,
        });
        assert_eq!(claimed.activation_id, Some(activation_id));

        let transition_panicked = catch_unwind(AssertUnwindSafe(|| {
            slot.submit(SlotEvent::ActivationSucceeded {
                activation_id,
                endpoint: PanickingEndpoint,
                lease: 2,
            });
        }))
        .is_err();
        assert!(transition_panicked);

        let replay_panicked = catch_unwind(AssertUnwindSafe(|| {
            slot.submit(SlotEvent::Terminated { activation_id });
        }))
        .is_err();
        assert!(replay_panicked);
    }
}
