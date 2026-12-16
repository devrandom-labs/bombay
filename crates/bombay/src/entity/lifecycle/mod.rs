//! Pure lifecycle algebra for one stable entity routing slot.

use core::cmp::Ordering;
use core::num::{NonZeroU64, NonZeroUsize};
use core::ops::Add;

mod inactive;
mod retiring;
#[cfg(test)]
mod tests;
mod transition;

use super::EntityShutdownDisposition;
use inactive::decide_inactive;
use retiring::decide_retiring;

pub use transition::{LifecycleEdge, LifecyclePhase, TransitionEvidence};

/// Globally unique identity of one activation attempt and incarnation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ActivationId(NonZeroU64);

impl ActivationId {
    /// Construct an activation identity from a non-zero directory sequence.
    #[must_use]
    pub const fn new(value: NonZeroU64) -> Self {
        Self(value)
    }

    /// Return the directory sequence value.
    #[must_use]
    pub const fn get(self) -> NonZeroU64 {
        self.0
    }

    fn classify<T>(self, observed: Self, value: T) -> Generation<T> {
        match self.cmp(&observed) {
            Ordering::Equal => Generation::Current(value),
            Ordering::Less | Ordering::Greater => Generation::Stale(value),
        }
    }
}

enum Generation<T> {
    Current(T),
    Stale(T),
}

/// Identity of one dispatch operation within a slot.
///
/// The field is crate-internal and non-zero, so the unallocated zero sentinel
/// is unrepresentable. Correlation is meaningful only for identities allocated
/// by the directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DispatchId(pub(crate) NonZeroU64);

impl DispatchId {
    /// Construct a dispatch identity from a non-zero directory sequence.
    #[must_use]
    pub const fn new(value: NonZeroU64) -> Self {
        Self(value)
    }

    /// Return the directory sequence value.
    #[must_use]
    pub const fn get(self) -> NonZeroU64 {
        self.0
    }
}

/// Typed reason why a command was not admitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// The bounded activation waiter set is full.
    Busy,
    /// Passivation has closed admission.
    Draining,
    /// Activation failed without installing an incarnation.
    Unavailable,
    /// Family shutdown closed admission before this command was installed.
    Shutdown,
}

/// Stage at which a bounded drain failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainStage {
    /// Reserved dispatches had not resolved.
    Reservations,
    /// The fence was being enqueued.
    FenceEnqueue,
    /// The runtime was awaiting fence acknowledgement.
    FenceAcknowledgement,
    /// The runtime was awaiting exact termination.
    Retirement,
}

/// Classification attached to forced retirement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DrainFailure {
    /// Stage at which graceful draining stopped.
    pub stage: DrainStage,
    /// Reservations still outstanding at that point.
    pub outstanding_reservations: usize,
}

/// Retirement mode granted to the slot interpreter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetirementMode {
    /// Processing was proven by a successful fence acknowledgement.
    Graceful,
    /// Graceful draining failed and command completion is unknown.
    Forced(DrainFailure),
}

/// Command retained while a shared activation is in flight.
#[derive(Debug)]
pub struct ActivationWaiter<C> {
    /// Correlation identity of the waiting dispatch.
    pub dispatch_id: DispatchId,
    /// Command retained on behalf of its caller.
    pub command: C,
}

/// Opaque state of one directory-owned activation and its bounded waiters.
#[derive(Debug)]
pub struct ActivatingSlot<C> {
    activation_id: ActivationId,
    waiters: Vec<ActivationWaiter<C>>,
    waiter_limit: NonZeroUsize,
}

/// Opaque state of one committed and admitting incarnation.
#[derive(Debug)]
pub struct ActiveSlot<E, L> {
    activation_id: ActivationId,
    endpoint: E,
    lease: L,
    reservations: ReservationCount,
}

/// Opaque state of one incarnation whose admission is closed.
#[derive(Debug)]
pub struct DrainingSlot<E, L> {
    activation_id: ActivationId,
    endpoint: E,
    lease: L,
    progress: DrainProgress,
}

/// Number of delivery operations that reserved admission but have not resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReservationCount {
    /// Every reserved delivery has either enqueued or recovered its command.
    Drained,
    /// One or more delivery operations remain unresolved.
    Pending(NonZeroUsize),
}

impl ReservationCount {
    fn from_len(value: usize) -> Self {
        match NonZeroUsize::new(value) {
            Some(pending) => Self::Pending(pending),
            None => Self::Drained,
        }
    }

    fn reserve(self) -> Self {
        match self {
            Self::Drained => Self::Pending(NonZeroUsize::MIN),
            // Overflow is structurally unreachable: every reservation is held by
            // one live dispatch operation, and that many live operations cannot
            // fit in the address space.
            Self::Pending(value) => Self::Pending(
                NonZeroUsize::new(
                    value
                        .get()
                        .checked_add(1)
                        .expect("reservations bounded by live dispatches"),
                )
                .expect("non-zero count remains non-zero"),
            ),
        }
    }

    fn resolve(self) -> ReservationResolution {
        match self {
            Self::Drained => ReservationResolution::Unexpected,
            Self::Pending(value) => match value.get().checked_sub(1).and_then(NonZeroUsize::new) {
                Some(remaining) => ReservationResolution::Pending(Self::Pending(remaining)),
                None => ReservationResolution::Drained,
            },
        }
    }
}

enum ReservationResolution {
    Unexpected,
    Pending(ReservationCount),
    Drained,
}

/// Progress of the ordered processing-fence protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainProgress {
    /// Admission is closed but earlier reserved sends remain unresolved.
    Reservations(NonZeroUsize),
    /// Every reservation resolved and the fence has been requested.
    FenceAcknowledgement,
}

/// Pure state of one stable entity routing slot.
#[derive(Debug)]
pub enum EntitySlot<C, E, L> {
    /// No activation or incarnation exists. Directories normally remove this state.
    Inactive,
    /// Exactly one directory-owned activation is in flight.
    Activating(ActivatingSlot<C>),
    /// An incarnation is committed and accepting dispatch reservations.
    Active(ActiveSlot<E, L>),
    /// Admission is closed while reservations and the processing fence drain.
    Draining(DrainingSlot<E, L>),
    /// Retirement authority has moved to the interpreter.
    Retiring {
        /// Exact incarnation whose termination is awaited.
        activation_id: ActivationId,
    },
}

/// Command and correlation identity returned after a failed mailbox delivery attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FailedDelivery<Command> {
    /// Dispatch correlation identity assigned at admission.
    pub dispatch_id: DispatchId,
    /// Original command returned without cloning.
    pub command: Command,
}

/// External event submitted to one entity slot.
#[derive(Debug)]
pub enum SlotEvent<Command, Endpoint, Lease> {
    /// Address an inactive slot and claim a new activation.
    ClaimActivation {
        /// Fresh identity allocated by the directory.
        activation_id: ActivationId,
        /// First dispatch correlation identity.
        dispatch_id: DispatchId,
        /// First command retained for activation.
        command: Command,
        /// Non-zero bound for activation waiters.
        waiter_limit: NonZeroUsize,
    },
    /// Address an already represented slot.
    Dispatch {
        /// Dispatch correlation identity.
        dispatch_id: DispatchId,
        /// Command whose ownership must be delivered or returned.
        command: Command,
    },
    /// Remove one canceled caller from an in-flight activation.
    CancelWaiter {
        /// Activation whose waiter set owns the command.
        activation_id: ActivationId,
        /// Dispatch correlation identity to remove.
        dispatch_id: DispatchId,
    },
    /// Transactional incarnation activation succeeded.
    ActivationSucceeded {
        /// Identity carried by the asynchronous activation result.
        activation_id: ActivationId,
        /// Private exact-incarnation delivery capability.
        endpoint: Endpoint,
        /// Affine exact-incarnation retirement capability.
        lease: Lease,
    },
    /// Preparation or transactional incarnation activation failed.
    ActivationFailed {
        /// Identity carried by the asynchronous activation result.
        activation_id: ActivationId,
    },
    /// A reserved dispatch resolved its mailbox enqueue attempt.
    DeliveryResolved {
        /// Identity carried by the asynchronous delivery result.
        activation_id: ActivationId,
        /// Failed delivery payload, or `None` after successful enqueue.
        failure: Option<FailedDelivery<Command>>,
    },
    /// Atomically close admission for an active incarnation.
    BeginDrain {
        /// Incarnation requested for passivation.
        activation_id: ActivationId,
    },
    /// The ordered processing fence was acknowledged.
    FenceAcknowledged {
        /// Incarnation whose fence completed.
        activation_id: ActivationId,
    },
    /// Ownership of this incarnation ended; retire it without a processing fence (`FAIL-02`).
    Revoke {
        /// Incarnation whose ownership ended.
        activation_id: ActivationId,
    },
    /// Graceful draining failed and policy requires forced retirement.
    ForceDrain {
        /// Incarnation being drained.
        activation_id: ActivationId,
        /// Honest failure classification.
        failure: DrainFailure,
    },
    /// Exact incarnation termination was observed.
    Terminated {
        /// Identity of the terminated incarnation.
        activation_id: ActivationId,
    },
}

/// Request emitted by the pure entity-slot state machine.
#[derive(Debug)]
pub enum SlotEffect<C, E, L> {
    /// Run preparation and transactional activation in a directory-owned task.
    StartActivation {
        /// Fresh identity claimed by the slot.
        activation_id: ActivationId,
    },
    /// Deliver one reserved command without holding the slot lock.
    Deliver {
        /// Exact incarnation to which delivery is bound.
        activation_id: ActivationId,
        /// Dispatch correlation identity.
        dispatch_id: DispatchId,
        /// Clone of the delivery-only capability.
        endpoint: E,
        /// Owned command transferred to the delivery future.
        command: C,
    },
    /// Return a command with a typed admission refusal.
    Reject {
        /// Dispatch correlation identity.
        dispatch_id: DispatchId,
        /// Original command returned without cloning.
        command: C,
        /// Typed reason for refusal.
        reason: Refusal,
    },
    /// Enqueue the ordered user-lane fence after all reservations resolve.
    EnqueueFence {
        /// Exact incarnation whose user lane must be fenced.
        activation_id: ActivationId,
        /// Delivery capability for the fence protocol.
        endpoint: E,
    },
    /// Exercise the affine retirement capability and await exact termination.
    Retire {
        /// Exact incarnation being retired.
        activation_id: ActivationId,
        /// Unique retirement authority.
        lease: L,
        /// Graceful or explicitly forced classification.
        retirement: RetirementMode,
    },
    /// Remove the directory entry; slot pointer identity is the exact removal
    /// authority because one slot allocation never serves a second activation.
    Remove {
        /// Identity of the incarnation whose lifecycle produced this removal.
        activation_id: ActivationId,
    },
}

/// Ordered monoidal collection of slot effects.
#[derive(Debug)]
pub struct SlotEffectBatch<C, E, L>(EffectStorage<C, E, L>);

#[derive(Debug)]
enum EffectStorage<C, E, L> {
    Empty,
    One(SlotEffect<C, E, L>),
    Many(Vec<SlotEffect<C, E, L>>),
}

impl<C, E, L> SlotEffectBatch<C, E, L> {
    fn one(effect: SlotEffect<C, E, L>) -> Self {
        Self(EffectStorage::One(effect))
    }

    /// Borrow the ordered effects.
    #[must_use]
    pub fn as_slice(&self) -> &[SlotEffect<C, E, L>] {
        match &self.0 {
            EffectStorage::Empty => &[],
            EffectStorage::One(effect) => core::slice::from_ref(effect),
            EffectStorage::Many(effects) => effects,
        }
    }

    /// Consume the batch and return its ordered effects.
    #[must_use]
    pub fn into_vec(self) -> Vec<SlotEffect<C, E, L>> {
        match self.0 {
            EffectStorage::Empty => Vec::new(),
            EffectStorage::One(effect) => vec![effect],
            EffectStorage::Many(effects) => effects,
        }
    }

    /// Consume effects in declaration order without allocating for zero or one effect.
    pub fn for_each(self, mut interpret: impl FnMut(SlotEffect<C, E, L>)) {
        match self.0 {
            EffectStorage::Empty => {}
            EffectStorage::One(effect) => interpret(effect),
            EffectStorage::Many(effects) => effects.into_iter().for_each(interpret),
        }
    }

    fn push(&mut self, effect: SlotEffect<C, E, L>) {
        match core::mem::replace(&mut self.0, EffectStorage::Empty) {
            EffectStorage::Empty => self.0 = EffectStorage::One(effect),
            EffectStorage::One(first) => self.0 = EffectStorage::Many(vec![first, effect]),
            EffectStorage::Many(mut effects) => {
                effects.push(effect);
                self.0 = EffectStorage::Many(effects);
            }
        }
    }
}

impl<C, E, L> Extend<SlotEffect<C, E, L>> for SlotEffectBatch<C, E, L> {
    fn extend<T: IntoIterator<Item = SlotEffect<C, E, L>>>(&mut self, effects: T) {
        effects.into_iter().for_each(|effect| self.push(effect));
    }
}

impl<C, E, L> FromIterator<SlotEffect<C, E, L>> for SlotEffectBatch<C, E, L> {
    fn from_iter<T: IntoIterator<Item = SlotEffect<C, E, L>>>(effects: T) -> Self {
        let mut batch = Self::default();
        batch.extend(effects);
        batch
    }
}

impl<C, E, L> Default for SlotEffectBatch<C, E, L> {
    fn default() -> Self {
        Self(EffectStorage::Empty)
    }
}

impl<C, E, L> Add for SlotEffectBatch<C, E, L> {
    type Output = Self;

    fn add(mut self, rhs: Self) -> Self::Output {
        rhs.for_each(|effect| self.push(effect));
        self
    }
}

/// Complete result of one deterministic entity-slot transition.
#[must_use = "the successor, effects, and disposition must be retained"]
#[derive(Debug)]
pub struct SlotDecision<C, E, L> {
    /// Successor slot state.
    pub state: EntitySlot<C, E, L>,
    /// Ordered effects, including exact returned commands and leases.
    pub effects: SlotEffectBatch<C, E, L>,
    /// Classification selected by the executable transition branch.
    pub evidence: TransitionEvidence,
}

impl<C, E, L> SlotDecision<C, E, L> {
    fn with_evidence(mut self, evidence: TransitionEvidence) -> Self {
        self.evidence = evidence;
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SlotDrainDisposition {
    /// Reservations already drained; an ordered fence is still required before retirement.
    FenceRequired,
    /// Graceful draining failed or reservations remained pending; forced retirement applies.
    Forced(DrainFailure),
}

#[derive(Debug)]
pub(super) struct PendingSlotRetirement<Endpoint, Lease> {
    pub(super) activation_id: ActivationId,
    pub(super) endpoint: Endpoint,
    pub(super) lease: Lease,
    pub(super) drain: SlotDrainDisposition,
}

#[must_use = "the successor slot, pending effects, and retirement lease must be retained"]
#[derive(Debug)]
pub(super) struct ClosedSlot<Command, Endpoint, Lease> {
    pub(super) state: EntitySlot<Command, Endpoint, Lease>,
    pub(super) effects: SlotEffectBatch<Command, Endpoint, Lease>,
    pub(super) retirement: Option<PendingSlotRetirement<Endpoint, Lease>>,
}

impl<Command, Endpoint, Lease> EntitySlot<Command, Endpoint, Lease> {
    pub(super) const fn shutdown_disposition(&self) -> EntityShutdownDisposition {
        match self {
            Self::Inactive => EntityShutdownDisposition::Inactive,
            Self::Activating(state) => EntityShutdownDisposition::Unretired(state.activation_id),
            Self::Active(state) => EntityShutdownDisposition::Unretired(state.activation_id),
            Self::Draining(state) => EntityShutdownDisposition::Unretired(state.activation_id),
            Self::Retiring { activation_id } => {
                EntityShutdownDisposition::Unretired(*activation_id)
            }
        }
    }

    pub(super) fn close_family(self) -> ClosedSlot<Command, Endpoint, Lease> {
        match self {
            Self::Inactive => ClosedSlot {
                state: Self::Inactive,
                effects: SlotEffectBatch::default(),
                retirement: None,
            },
            Self::Activating(state) => {
                let mut effects: SlotEffectBatch<_, _, _> = state
                    .waiters
                    .into_iter()
                    .map(|waiter| SlotEffect::Reject {
                        dispatch_id: waiter.dispatch_id,
                        command: waiter.command,
                        reason: Refusal::Shutdown,
                    })
                    .collect();
                effects.push(SlotEffect::Remove {
                    activation_id: state.activation_id,
                });
                ClosedSlot {
                    state: Self::Inactive,
                    effects,
                    retirement: None,
                }
            }
            Self::Active(state) => {
                let drain = match state.reservations {
                    ReservationCount::Drained => SlotDrainDisposition::FenceRequired,
                    ReservationCount::Pending(count) => {
                        SlotDrainDisposition::Forced(DrainFailure {
                            stage: DrainStage::Reservations,
                            outstanding_reservations: count.get(),
                        })
                    }
                };
                ClosedSlot {
                    state: Self::Retiring {
                        activation_id: state.activation_id,
                    },
                    effects: SlotEffectBatch::default(),
                    retirement: Some(PendingSlotRetirement {
                        activation_id: state.activation_id,
                        endpoint: state.endpoint,
                        lease: state.lease,
                        drain,
                    }),
                }
            }
            Self::Draining(state) => {
                let failure = drain_failure(state.progress);
                ClosedSlot {
                    state: Self::Retiring {
                        activation_id: state.activation_id,
                    },
                    effects: SlotEffectBatch::default(),
                    retirement: Some(PendingSlotRetirement {
                        activation_id: state.activation_id,
                        endpoint: state.endpoint,
                        lease: state.lease,
                        drain: SlotDrainDisposition::Forced(failure),
                    }),
                }
            }
            state @ Self::Retiring { .. } => ClosedSlot {
                state,
                effects: SlotEffectBatch::default(),
                retirement: None,
            },
        }
    }
}

impl<C, E: Clone, L> EntitySlot<C, E, L> {
    /// Return the compact lifecycle phase represented by this state.
    #[must_use]
    pub const fn phase(&self) -> LifecyclePhase {
        match self {
            Self::Inactive => LifecyclePhase::Inactive,
            Self::Activating(_) => LifecyclePhase::Activating,
            Self::Active(_) => LifecyclePhase::Active,
            Self::Draining(_) => LifecyclePhase::Draining,
            Self::Retiring { .. } => LifecyclePhase::Retiring,
        }
    }

    /// Return the activation represented by this slot, when one exists.
    #[must_use]
    pub const fn activation_id(&self) -> Option<ActivationId> {
        match self {
            Self::Inactive => None,
            Self::Activating(state) => Some(state.activation_id),
            Self::Active(state) => Some(state.activation_id),
            Self::Draining(state) => Some(state.activation_id),
            Self::Retiring { activation_id } => Some(*activation_id),
        }
    }

    /// The delivery endpoint of an active incarnation, which still admits dispatch.
    #[cfg(feature = "durable")]
    pub(crate) const fn active_endpoint(&self) -> Option<&E> {
        match self {
            Self::Active(state) => Some(&state.endpoint),
            Self::Inactive | Self::Activating(_) | Self::Draining(_) | Self::Retiring { .. } => {
                None
            }
        }
    }

    /// Consume one fact and return the next state plus an effect batch.
    pub fn decide(self, event: SlotEvent<C, E, L>) -> SlotDecision<C, E, L> {
        match (self, event) {
            (EntitySlot::Inactive, event) => decide_inactive(event),
            (EntitySlot::Activating(state), event) => decide_activating(state, event),
            (EntitySlot::Active(state), event) => decide_active(state, event),
            (EntitySlot::Draining(state), event) => decide_draining(state, event),
            (EntitySlot::Retiring { activation_id }, event) => {
                decide_retiring(activation_id, event)
            }
        }
    }

    /// Fold an ordered stream of facts through this slot.
    ///
    /// This is primarily useful to deterministic simulations and reference
    /// models. A concurrent directory normally installs each individual
    /// decision at its own linearization point.
    pub fn decide_all<I>(self, events: I) -> SlotDecision<C, E, L>
    where
        I: IntoIterator<Item = SlotEvent<C, E, L>>,
    {
        events.into_iter().fold(
            decision(self, SlotEffectBatch::default()),
            |accumulated, event| {
                let next = accumulated.state.decide(event);
                SlotDecision {
                    state: next.state,
                    effects: accumulated.effects + next.effects,
                    evidence: next.evidence,
                }
            },
        )
    }
}

fn decision<C, E, L>(
    state: EntitySlot<C, E, L>,
    effects: SlotEffectBatch<C, E, L>,
) -> SlotDecision<C, E, L> {
    SlotDecision {
        state,
        effects,
        evidence: TransitionEvidence::Ignored,
    }
}

fn handled<C, E, L>(
    state: EntitySlot<C, E, L>,
    effects: SlotEffectBatch<C, E, L>,
) -> SlotDecision<C, E, L> {
    SlotDecision {
        state,
        effects,
        evidence: TransitionEvidence::SelfLoop,
    }
}

fn traversed<C, E, L>(
    state: EntitySlot<C, E, L>,
    effects: SlotEffectBatch<C, E, L>,
    edge: LifecycleEdge,
) -> SlotDecision<C, E, L> {
    SlotDecision {
        state,
        effects,
        evidence: TransitionEvidence::Traversed(edge),
    }
}

fn reject<C, E, L>(
    state: EntitySlot<C, E, L>,
    dispatch_id: DispatchId,
    command: C,
    reason: Refusal,
) -> SlotDecision<C, E, L> {
    handled(
        state,
        SlotEffectBatch::one(SlotEffect::Reject {
            dispatch_id,
            command,
            reason,
        }),
    )
}

fn decide_activating<C, E: Clone, L>(
    mut state: ActivatingSlot<C>,
    event: SlotEvent<C, E, L>,
) -> SlotDecision<C, E, L> {
    match event {
        SlotEvent::Dispatch {
            dispatch_id,
            command,
        } => match state.waiters.len().cmp(&state.waiter_limit.get()) {
            Ordering::Less => {
                state.waiters.push(ActivationWaiter {
                    dispatch_id,
                    command,
                });
                handled(EntitySlot::Activating(state), SlotEffectBatch::default())
            }
            Ordering::Equal | Ordering::Greater => reject(
                EntitySlot::Activating(state),
                dispatch_id,
                command,
                Refusal::Busy,
            ),
        },
        SlotEvent::CancelWaiter {
            activation_id,
            dispatch_id,
        } => match state.activation_id.classify(activation_id, dispatch_id) {
            Generation::Current(dispatch_id) => {
                let prior_waiters = state.waiters.len();
                state
                    .waiters
                    .retain(|waiter| waiter.dispatch_id != dispatch_id);
                if state.waiters.len() < prior_waiters {
                    handled(EntitySlot::Activating(state), SlotEffectBatch::default())
                } else {
                    decision(EntitySlot::Activating(state), SlotEffectBatch::default())
                }
            }
            Generation::Stale(_) => {
                decision(EntitySlot::Activating(state), SlotEffectBatch::default())
            }
        },
        SlotEvent::ActivationSucceeded {
            activation_id,
            endpoint,
            lease,
        } => finish_activation(state, activation_id, endpoint, lease),
        SlotEvent::ActivationFailed { activation_id } => fail_activation(state, activation_id),
        SlotEvent::ClaimActivation {
            dispatch_id,
            command,
            ..
        } => reject(
            EntitySlot::Activating(state),
            dispatch_id,
            command,
            Refusal::Busy,
        ),
        // A late failed delivery from a previous incarnation still owns its
        // command; the command returns as unavailable.
        SlotEvent::DeliveryResolved { failure, .. } => {
            reject_failed_delivery(EntitySlot::Activating(state), failure, Refusal::Unavailable)
        }
        _ => decision(EntitySlot::Activating(state), SlotEffectBatch::default()),
    }
}

fn finish_activation<C, E: Clone, L>(
    state: ActivatingSlot<C>,
    activation_id: ActivationId,
    endpoint: E,
    lease: L,
) -> SlotDecision<C, E, L> {
    match state
        .activation_id
        .classify(activation_id, (endpoint, lease))
    {
        Generation::Current((endpoint, lease)) => {
            let reservations = ReservationCount::from_len(state.waiters.len());
            let effects = state
                .waiters
                .into_iter()
                .map(|waiter| SlotEffect::Deliver {
                    activation_id,
                    dispatch_id: waiter.dispatch_id,
                    endpoint: endpoint.clone(),
                    command: waiter.command,
                })
                .collect();
            traversed(
                EntitySlot::Active(ActiveSlot {
                    activation_id,
                    endpoint,
                    lease,
                    reservations,
                }),
                effects,
                LifecycleEdge::ActivationSucceeded,
            )
        }
        Generation::Stale((_, lease)) => {
            retire_stale(EntitySlot::Activating(state), activation_id, lease)
        }
    }
}

fn fail_activation<C, E, L>(
    state: ActivatingSlot<C>,
    activation_id: ActivationId,
) -> SlotDecision<C, E, L> {
    match state.activation_id.classify(activation_id, ()) {
        Generation::Current(()) => {
            let effects = state
                .waiters
                .into_iter()
                .map(|waiter| SlotEffect::Reject {
                    dispatch_id: waiter.dispatch_id,
                    command: waiter.command,
                    reason: Refusal::Unavailable,
                })
                .chain(core::iter::once(SlotEffect::Remove { activation_id }))
                .collect();
            traversed(
                EntitySlot::Inactive,
                effects,
                LifecycleEdge::ActivationFailed,
            )
        }
        Generation::Stale(()) => {
            decision(EntitySlot::Activating(state), SlotEffectBatch::default())
        }
    }
}

fn decide_active<Command, Endpoint: Clone, Lease>(
    state: ActiveSlot<Endpoint, Lease>,
    event: SlotEvent<Command, Endpoint, Lease>,
) -> SlotDecision<Command, Endpoint, Lease> {
    match event {
        SlotEvent::Dispatch {
            dispatch_id,
            command,
        } => {
            let activation_id = state.activation_id;
            let endpoint = state.endpoint.clone();
            handled(
                EntitySlot::Active(ActiveSlot {
                    reservations: state.reservations.reserve(),
                    ..state
                }),
                SlotEffectBatch::one(SlotEffect::Deliver {
                    activation_id,
                    dispatch_id,
                    endpoint,
                    command,
                }),
            )
        }
        SlotEvent::DeliveryResolved {
            activation_id,
            failure,
        } => match state.activation_id.classify(activation_id, failure) {
            Generation::Current(failure) => resolve_active_delivery(state, failure),
            Generation::Stale(failure) => {
                reject_failed_delivery(EntitySlot::Active(state), failure, Refusal::Unavailable)
            }
        },
        SlotEvent::BeginDrain { activation_id } => {
            match state.activation_id.classify(activation_id, ()) {
                Generation::Current(()) => begin_drain(state),
                Generation::Stale(()) => {
                    decision(EntitySlot::Active(state), SlotEffectBatch::default())
                }
            }
        }
        SlotEvent::Revoke { activation_id } => {
            match state.activation_id.classify(activation_id, ()) {
                Generation::Current(()) => revoke_active(state),
                Generation::Stale(()) => {
                    decision(EntitySlot::Active(state), SlotEffectBatch::default())
                }
            }
        }
        SlotEvent::ActivationSucceeded {
            activation_id,
            lease,
            ..
        } => retire_stale(EntitySlot::Active(state), activation_id, lease),
        SlotEvent::ClaimActivation {
            dispatch_id,
            command,
            ..
        } => reject(
            EntitySlot::Active(state),
            dispatch_id,
            command,
            Refusal::Busy,
        ),
        _ => decision(EntitySlot::Active(state), SlotEffectBatch::default()),
    }
}

fn resolve_active_delivery<Command, Endpoint, Lease>(
    state: ActiveSlot<Endpoint, Lease>,
    failure: Option<FailedDelivery<Command>>,
) -> SlotDecision<Command, Endpoint, Lease> {
    match state.reservations.resolve() {
        ReservationResolution::Unexpected => {
            reject_failed_delivery(EntitySlot::Active(state), failure, Refusal::Unavailable)
        }
        ReservationResolution::Pending(reservations) => reject_failed_delivery(
            EntitySlot::Active(ActiveSlot {
                reservations,
                ..state
            }),
            failure,
            Refusal::Unavailable,
        )
        .with_evidence(TransitionEvidence::SelfLoop),
        ReservationResolution::Drained => reject_failed_delivery(
            EntitySlot::Active(ActiveSlot {
                reservations: ReservationCount::Drained,
                ..state
            }),
            failure,
            Refusal::Unavailable,
        )
        .with_evidence(TransitionEvidence::SelfLoop),
    }
}

fn begin_drain<C, E: Clone, L>(state: ActiveSlot<E, L>) -> SlotDecision<C, E, L> {
    match state.reservations {
        ReservationCount::Drained => {
            let activation_id = state.activation_id;
            let endpoint = state.endpoint.clone();
            traversed(
                EntitySlot::Draining(DrainingSlot {
                    activation_id,
                    endpoint: state.endpoint,
                    lease: state.lease,
                    progress: DrainProgress::FenceAcknowledgement,
                }),
                SlotEffectBatch::one(SlotEffect::EnqueueFence {
                    activation_id,
                    endpoint,
                }),
                LifecycleEdge::BeginDrain,
            )
        }
        ReservationCount::Pending(pending) => traversed(
            EntitySlot::Draining(DrainingSlot {
                activation_id: state.activation_id,
                endpoint: state.endpoint,
                lease: state.lease,
                progress: DrainProgress::Reservations(pending),
            }),
            SlotEffectBatch::default(),
            LifecycleEdge::BeginDrain,
        ),
    }
}

fn decide_draining<Command, Endpoint: Clone, Lease>(
    state: DrainingSlot<Endpoint, Lease>,
    event: SlotEvent<Command, Endpoint, Lease>,
) -> SlotDecision<Command, Endpoint, Lease> {
    match event {
        SlotEvent::Dispatch {
            dispatch_id,
            command,
        }
        | SlotEvent::ClaimActivation {
            dispatch_id,
            command,
            ..
        } => reject(
            EntitySlot::Draining(state),
            dispatch_id,
            command,
            Refusal::Draining,
        ),
        SlotEvent::DeliveryResolved {
            activation_id,
            failure,
        } => match state.activation_id.classify(activation_id, failure) {
            Generation::Current(failure) => resolve_draining_delivery(state, failure),
            Generation::Stale(failure) => {
                reject_failed_delivery(EntitySlot::Draining(state), failure, Refusal::Unavailable)
            }
        },
        SlotEvent::FenceAcknowledged { activation_id } => {
            match state.activation_id.classify(activation_id, ()) {
                Generation::Current(()) => acknowledge_fence(state),
                Generation::Stale(()) => {
                    decision(EntitySlot::Draining(state), SlotEffectBatch::default())
                }
            }
        }
        SlotEvent::ForceDrain {
            activation_id,
            failure,
        } => match state.activation_id.classify(activation_id, failure) {
            Generation::Current(failure) => force_drain(state, failure, LifecycleEdge::ForceDrain),
            Generation::Stale(_) => {
                decision(EntitySlot::Draining(state), SlotEffectBatch::default())
            }
        },
        SlotEvent::Revoke { activation_id } => {
            match state.activation_id.classify(activation_id, ()) {
                Generation::Current(()) => {
                    let failure = drain_failure(state.progress);
                    force_drain(state, failure, LifecycleEdge::Revoke)
                }
                Generation::Stale(()) => {
                    decision(EntitySlot::Draining(state), SlotEffectBatch::default())
                }
            }
        }
        SlotEvent::ActivationSucceeded {
            activation_id,
            lease,
            ..
        } => retire_stale(EntitySlot::Draining(state), activation_id, lease),
        _ => decision(EntitySlot::Draining(state), SlotEffectBatch::default()),
    }
}

fn resolve_draining_delivery<Command, Endpoint: Clone, Lease>(
    state: DrainingSlot<Endpoint, Lease>,
    failure: Option<FailedDelivery<Command>>,
) -> SlotDecision<Command, Endpoint, Lease> {
    match state.progress {
        DrainProgress::FenceAcknowledgement => {
            reject_failed_delivery(EntitySlot::Draining(state), failure, Refusal::Unavailable)
        }
        // The count is non-zero by construction, so subtraction cannot
        // underflow; reaching zero means the last reservation resolved.
        DrainProgress::Reservations(pending) => {
            if let Some(remaining) = pending.get().checked_sub(1).and_then(NonZeroUsize::new) {
                reject_failed_delivery(
                    EntitySlot::Draining(DrainingSlot {
                        progress: DrainProgress::Reservations(remaining),
                        ..state
                    }),
                    failure,
                    Refusal::Unavailable,
                )
                .with_evidence(TransitionEvidence::SelfLoop)
            } else {
                let activation_id = state.activation_id;
                let endpoint = state.endpoint.clone();
                let next = EntitySlot::Draining(DrainingSlot {
                    progress: DrainProgress::FenceAcknowledgement,
                    ..state
                });
                with_effect(
                    reject_failed_delivery(next, failure, Refusal::Unavailable),
                    SlotEffect::EnqueueFence {
                        activation_id,
                        endpoint,
                    },
                )
                .with_evidence(TransitionEvidence::SelfLoop)
            }
        }
    }
}

fn acknowledge_fence<C, E, L>(state: DrainingSlot<E, L>) -> SlotDecision<C, E, L> {
    match state.progress {
        DrainProgress::Reservations(_) => {
            decision(EntitySlot::Draining(state), SlotEffectBatch::default())
        }
        DrainProgress::FenceAcknowledgement => traversed(
            EntitySlot::Retiring {
                activation_id: state.activation_id,
            },
            SlotEffectBatch::one(SlotEffect::Retire {
                activation_id: state.activation_id,
                lease: state.lease,
                retirement: RetirementMode::Graceful,
            }),
            LifecycleEdge::FenceAcknowledged,
        ),
    }
}

fn force_drain<Command, Endpoint, Lease>(
    state: DrainingSlot<Endpoint, Lease>,
    failure: DrainFailure,
    edge: LifecycleEdge,
) -> SlotDecision<Command, Endpoint, Lease> {
    retire_forced(state.activation_id, state.lease, failure, edge)
}

fn revoke_active<Command, Endpoint, Lease>(
    state: ActiveSlot<Endpoint, Lease>,
) -> SlotDecision<Command, Endpoint, Lease> {
    let failure = match state.reservations {
        ReservationCount::Pending(count) => DrainFailure {
            stage: DrainStage::Reservations,
            outstanding_reservations: count.get(),
        },
        ReservationCount::Drained => DrainFailure {
            stage: DrainStage::FenceEnqueue,
            outstanding_reservations: 0,
        },
    };
    retire_forced(
        state.activation_id,
        state.lease,
        failure,
        LifecycleEdge::Revoke,
    )
}

fn retire_forced<Command, Endpoint, Lease>(
    activation_id: ActivationId,
    lease: Lease,
    failure: DrainFailure,
    edge: LifecycleEdge,
) -> SlotDecision<Command, Endpoint, Lease> {
    traversed(
        EntitySlot::Retiring { activation_id },
        SlotEffectBatch::one(SlotEffect::Retire {
            activation_id,
            lease,
            retirement: RetirementMode::Forced(failure),
        }),
        edge,
    )
}

const fn drain_failure(progress: DrainProgress) -> DrainFailure {
    match progress {
        DrainProgress::Reservations(count) => DrainFailure {
            stage: DrainStage::Reservations,
            outstanding_reservations: count.get(),
        },
        DrainProgress::FenceAcknowledgement => DrainFailure {
            stage: DrainStage::FenceAcknowledgement,
            outstanding_reservations: 0,
        },
    }
}

fn reject_failed_delivery<Command, Endpoint, Lease>(
    state: EntitySlot<Command, Endpoint, Lease>,
    failure: Option<FailedDelivery<Command>>,
    reason: Refusal,
) -> SlotDecision<Command, Endpoint, Lease> {
    match failure {
        Some(FailedDelivery {
            dispatch_id,
            command,
        }) => decision(
            state,
            SlotEffectBatch::one(SlotEffect::Reject {
                dispatch_id,
                command,
                reason,
            }),
        ),
        None => decision(state, SlotEffectBatch::default()),
    }
}

fn retire_stale<C, E, L>(
    state: EntitySlot<C, E, L>,
    activation_id: ActivationId,
    lease: L,
) -> SlotDecision<C, E, L> {
    decision(
        state,
        SlotEffectBatch::one(SlotEffect::Retire {
            activation_id,
            lease,
            retirement: RetirementMode::Forced(DrainFailure {
                stage: DrainStage::Retirement,
                outstanding_reservations: 0,
            }),
        }),
    )
}

fn with_effect<C, E, L>(
    decision: SlotDecision<C, E, L>,
    effect: SlotEffect<C, E, L>,
) -> SlotDecision<C, E, L> {
    SlotDecision {
        state: decision.state,
        effects: decision.effects + SlotEffectBatch::one(effect),
        evidence: decision.evidence,
    }
}
