//! Single-flight circuit-breaker hosting for [`OpenApp::circuit_breaker`](super::OpenApp::circuit_breaker).
//!
//! Layer 1 [`CircuitBreaker`] requires a cloneable [`DeliveryRoute`](behavior_actors::DeliveryRoute)
//! because it emits up to two multi-turn [`BreakerOutcome`]s per admitted attempt on that route:
//! first the admission verdict (`Admitted`, `ProbeAdmitted`, or `Rejected`), and later the
//! terminal state transition (`Succeeded`, `FailureRecorded`, or `Opened`) when the attempt
//! settles or its lease elapses. Layer 4 [`HostedCircuitBreaker`] bridges that pure state machine
//! to external `App` and `#[bombay::actor]` callers via affine one-shot [`Reply`] tokens and RAII
//! [`BreakerPermit`] handles (matching `rate_limited` and `batch_pool`), conserving every
//! admission, cancellation, and completion fact without allocating a permanent outcome mailbox per
//! call.

use core::fmt;
use core::num::NonZeroU32;
use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;
use std::sync::Arc;
use std::time::Instant;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EventLayer, InterpreterRequests,
    MessageProtocol, Never, NoBirths, Recipient, SendEffects, User, delegate_transition,
};
use behavior_actors::routing::{
    BreakerAttempt, BreakerConfigError, BreakerError, BreakerMessage, BreakerOutcome,
    BreakerRejection, BreakerSends, CircuitBreaker,
};
use behavior_actors::{ScheduleAfter, StopOnShutdown, TimedEvent, TimerId};
use communication::{TrySendError, UserPriority};
use hashlink::LinkedHashMap;

use super::actor::CallLanes;
use super::custody::NodeVitalSigns;
use super::identity::AppIdentity;
use super::inspect::ActorNodeKind;
use super::registration::{EntryKey, Registration, StartEntry, StartupRefusal};
use super::root::{LaunchError, Outermost, start_root_with_host};
use super::{Custody, actor_name};
use crate::address::MailAddr;
use crate::launch::dispose_unread;
use crate::local::endpoint::ActorRef as Endpoint;
use crate::local::reply::{AwaitedReply, CallError, Reply, ReplyToCaller, correlate};

/// Upper bound on `reset_after` and `attempt_lease` durations (365 days) so relative
/// [`ScheduleAfter`] deadlines never overflow the host monotonic clock (`LocalTimers`).
pub const MAX_BREAKER_DURATION: Duration = Duration::from_hours(8_760);

type OutcomeSink = MessageProtocol<MailAddr, BreakerOutcome>;
type UpstreamBreaker = CircuitBreaker<MailAddr, Recipient<OutcomeSink>>;
type BreakerProtocol = MessageProtocol<MailAddr, BreakerCommand>;
type HostedBreakerSends = BreakerSends<
    InterpreterRequests<ReplyToCaller<BreakerReply>>,
    InterpreterRequests<ScheduleAfter>,
>;

/// Why [`BreakerHosting::new`] or [`BreakerHosting::with_attempt_lease`] rejected a configuration.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum BreakerHostingError {
    /// Reset delay must be non-zero.
    #[error("circuit-breaker reset delay must be non-zero")]
    ZeroResetDelay,
    /// Attempt lease must be non-zero.
    #[error("circuit-breaker attempt lease must be non-zero")]
    ZeroAttemptLease,
    /// Reset delay exceeds [`MAX_BREAKER_DURATION`] or overflows the host monotonic clock.
    #[error("circuit-breaker reset delay exceeds the representable timer ceiling")]
    ResetDelayTooLong,
    /// Attempt lease exceeds [`MAX_BREAKER_DURATION`] or overflows the host monotonic clock.
    #[error("circuit-breaker attempt lease exceeds the representable timer ceiling")]
    AttemptLeaseTooLong,
}

impl From<BreakerConfigError> for BreakerHostingError {
    fn from(error: BreakerConfigError) -> Self {
        match error {
            BreakerConfigError::ZeroResetDelay => Self::ZeroResetDelay,
            BreakerConfigError::ZeroAttemptLease => Self::ZeroAttemptLease,
        }
    }
}

fn exceeds_timer_ceiling(duration: Duration) -> bool {
    duration > MAX_BREAKER_DURATION || Instant::now().checked_add(duration).is_none()
}

/// Hosting configuration for one single-flight [`CircuitBreaker`] started by
/// [`OpenApp::circuit_breaker`](super::OpenApp::circuit_breaker).
#[must_use]
pub struct BreakerHosting {
    threshold: NonZeroU32,
    reset_after: Duration,
    attempt_lease: Option<Duration>,
    breaker: UpstreamBreaker,
}

impl fmt::Debug for BreakerHosting {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BreakerHosting")
            .field("threshold", &self.threshold)
            .field("reset_after", &self.reset_after)
            .field("attempt_lease", &self.attempt_lease)
            .finish_non_exhaustive()
    }
}

impl PartialEq for BreakerHosting {
    fn eq(&self, other: &Self) -> bool {
        self.threshold == other.threshold
            && self.reset_after == other.reset_after
            && self.attempt_lease == other.attempt_lease
    }
}

impl Eq for BreakerHosting {}

impl BreakerHosting {
    /// Open the circuit after `threshold` consecutive failed attempts, then admit one recovery
    /// probe after `reset_after`.
    ///
    /// Admitted attempts hold a 30-second backstop lease unless [`Self::with_attempt_lease`]
    /// selects another bound; dropping an unreported [`BreakerPermit`] also releases the lease
    /// immediately as a failure.
    ///
    /// # Errors
    /// Returns [`BreakerHostingError::ZeroResetDelay`] when `reset_after` is zero, or
    /// [`BreakerHostingError::ResetDelayTooLong`] when `reset_after` exceeds
    /// [`MAX_BREAKER_DURATION`].
    pub fn new(threshold: NonZeroU32, reset_after: Duration) -> Result<Self, BreakerHostingError> {
        if exceeds_timer_ceiling(reset_after) {
            return Err(BreakerHostingError::ResetDelayTooLong);
        }
        let breaker = UpstreamBreaker::new(threshold, reset_after, TimerId(0))?;
        Ok(Self {
            threshold,
            reset_after,
            attempt_lease: None,
            breaker,
        })
    }

    /// Bound how long one admitted attempt may run before the breaker counts it as failed if the
    /// caller stalls without dropping its [`BreakerPermit`].
    ///
    /// # Errors
    /// Returns [`BreakerHostingError::ZeroAttemptLease`] when `lease` is zero, or
    /// [`BreakerHostingError::AttemptLeaseTooLong`] when `lease` exceeds
    /// [`MAX_BREAKER_DURATION`].
    pub fn with_attempt_lease(mut self, lease: Duration) -> Result<Self, BreakerHostingError> {
        if exceeds_timer_ceiling(lease) {
            return Err(BreakerHostingError::AttemptLeaseTooLong);
        }
        self.breaker = self.breaker.with_attempt_lease(lease)?;
        self.attempt_lease = Some(lease);
        Ok(self)
    }

    /// Consecutive failures that open the circuit.
    #[must_use]
    pub const fn threshold(&self) -> NonZeroU32 {
        self.threshold
    }

    /// Cool-down delay before an open circuit admits one recovery probe.
    #[must_use]
    pub const fn reset_after(&self) -> Duration {
        self.reset_after
    }

    /// Custom attempt lease duration, if overridden from the 30-second default.
    #[must_use]
    pub const fn attempt_lease(&self) -> Option<Duration> {
        self.attempt_lease
    }
}

/// Why [`BreakerRef::admit`] did not issue a [`BreakerPermit`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum BreakerAdmitError {
    /// The circuit breaker declined admission (`Busy`, `Open`, or `Exhausted`).
    #[error("the circuit breaker rejected admission: {0:?}")]
    Rejected(BreakerRejection),
    /// The circuit-breaker actor retired before answering.
    #[error("the circuit breaker has stopped")]
    Stopped,
}

/// Why non-waiting [`BreakerPermit::succeeded`] or [`BreakerPermit::failed`] could not queue its
/// completion on the high-priority completion lane.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum BreakerSendError {
    /// The circuit-breaker actor retired before the completion could be queued.
    #[error("the circuit breaker has stopped")]
    Stopped,
    /// The high-priority completion lane is currently full; `attempt_lease` remains the backstop.
    #[error("the circuit breaker completion mailbox is full")]
    MailboxFull,
}

/// Why value-consuming [`BreakerPermit::try_succeeded`] or [`BreakerPermit::try_failed`] could not
/// queue its completion without waiting.
#[derive(Debug, thiserror::Error)]
pub enum BreakerTrySendError {
    /// The circuit-breaker actor retired before the completion could be queued.
    #[error("the circuit breaker has stopped")]
    Stopped,
    /// The high-priority completion lane is currently full; returns the still-active
    /// [`BreakerPermit`] so the caller can fall back to [`BreakerPermit::report_succeeded`] or
    /// [`BreakerPermit::report_failed`].
    #[error("the circuit breaker completion mailbox is full")]
    MailboxFull(BreakerPermit),
}

/// Authoritative state transition produced by [`BreakerPermit::report_succeeded`] or
/// [`BreakerPermit::report_failed`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BreakerCompletion {
    /// The admitted operation succeeded and closed the circuit.
    Closed { attempt: BreakerAttempt },
    /// The failure was recorded while the circuit remained closed below threshold.
    FailureRecorded {
        attempt: BreakerAttempt,
        consecutive_failures: u32,
    },
    /// The failure reached threshold (or failed a recovery probe) and opened the circuit.
    Opened { attempt: BreakerAttempt },
}

/// Why [`BreakerPermit::report_succeeded`] or [`BreakerPermit::report_failed`] could not observe a
/// live state transition for its attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum BreakerReportError {
    /// The circuit-breaker actor retired before settling the completion.
    #[error("the circuit breaker has stopped")]
    Stopped,
    /// The attempt's lease had already elapsed and recorded a failure before this report arrived.
    #[error("the circuit-breaker attempt lease already expired")]
    StaleAttempt,
}

enum BreakerReply {
    Admission(Result<BreakerPermit, BreakerRejection>),
    Completion(Option<BreakerCompletion>),
}

enum BreakerCommand {
    Admit {
        claim_id: u64,
        breaker: Endpoint<BreakerProtocol>,
        reply: Reply<BreakerReply>,
    },
    CancelAdmit {
        claim_id: u64,
    },
    Succeeded {
        attempt: BreakerAttempt,
        reply: Option<Reply<BreakerReply>>,
    },
    Failed {
        attempt: BreakerAttempt,
        reply: Option<Reply<BreakerReply>>,
    },
}

/// Layer 4 composition actor hosting one Layer 1 [`CircuitBreaker`].
///
/// Upstream [`CircuitBreaker`] requires a cloneable [`Recipient`] route because one admitted
/// attempt produces two distinct deliveries across turns (admission now, completion or lease-expiry
/// transition later). [`HostedCircuitBreaker`] folds those immediate decisions straight into
/// affine one-shot [`Reply`] slots for [`BreakerRef::admit`], [`BreakerPermit::report_succeeded`],
/// and [`BreakerPermit::report_failed`]. Admitted replies carry the RAII [`BreakerPermit`] itself
/// so post-grant drops release the lease via `BreakerPermit::drop`; pure High-lane
/// [`BreakerCommand::CancelAdmit`] messages cancel still-queued Normal-lane `Admit` calls within a
/// strictly bounded `normal_capacity` FIFO window.
struct HostedCircuitBreaker {
    breaker: UpstreamBreaker,
    normal_capacity: usize,
    normal_pops: u64,
    cancelled_claims: LinkedHashMap<u64, u64>,
}

impl BehaviorBase for HostedCircuitBreaker {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl HostedCircuitBreaker {
    fn prune_expired_cancellations(&mut self) {
        let window = self.normal_capacity as u64;
        while let Some((_, &pop_at_cancel)) = self.cancelled_claims.front() {
            if self.normal_pops.wrapping_sub(pop_at_cancel) > window {
                self.cancelled_claims.pop_front();
            } else {
                break;
            }
        }
    }

    fn fold_completion(
        &mut self,
        from: MailAddr,
        message: BreakerMessage<Recipient<OutcomeSink>>,
        reply: Option<Reply<BreakerReply>>,
    ) -> BehaviorActed<Self> {
        let sends = delegate_transition(
            &mut self.breaker,
            EventLayer::Inner(User::new(from, message)),
        )?
        .sends;
        let completion = sends
            .replies
            .into_iter()
            .find_map(|delivery| match delivery.message {
                BreakerOutcome::Succeeded { attempt } => {
                    Some(BreakerCompletion::Closed { attempt })
                }
                BreakerOutcome::FailureRecorded {
                    attempt,
                    consecutive_failures,
                } => Some(BreakerCompletion::FailureRecorded {
                    attempt,
                    consecutive_failures,
                }),
                BreakerOutcome::Opened { attempt, .. } => {
                    Some(BreakerCompletion::Opened { attempt })
                }
                BreakerOutcome::Admitted { .. }
                | BreakerOutcome::ProbeAdmitted { .. }
                | BreakerOutcome::Rejected(_) => None,
            });
        let replies = match reply {
            Some(token) => {
                InterpreterRequests::one(token.respond(BreakerReply::Completion(completion)))
            }
            None => InterpreterRequests::empty(),
        };
        Ok(Actions::send(BreakerSends {
            replies,
            schedules: sends.schedules,
            attempt_leases: sends.attempt_leases,
        }))
    }
}

impl Behavior for HostedCircuitBreaker {
    type Protocol = BreakerProtocol;
    type Event = TimedEvent<User<MailAddr, BreakerCommand>>;
    type Sends = HostedBreakerSends;
    type Ph = Never;
    type Error = BreakerError;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Inner(User { from, message }) => match message {
                BreakerCommand::Admit {
                    claim_id,
                    breaker,
                    reply,
                } => {
                    self.normal_pops = self.normal_pops.wrapping_add(1);
                    self.prune_expired_cancellations();
                    if self.cancelled_claims.remove(&claim_id).is_some() {
                        return Ok(Actions::send(BreakerSends {
                            replies: InterpreterRequests::one(reply.decline()),
                            schedules: InterpreterRequests::empty(),
                            attempt_leases: InterpreterRequests::empty(),
                        }));
                    }
                    // The placeholder route is never delivered to: every upstream outcome is
                    // folded directly into `reply` (or discarded on background lease expiry).
                    let upstream = EventLayer::Inner(User::new(
                        from,
                        BreakerMessage::Admit {
                            reply_to: Recipient::global(MailAddr::APPLICATION_ROOT),
                        },
                    ));
                    let BreakerSends {
                        replies,
                        schedules,
                        attempt_leases,
                    } = delegate_transition(&mut self.breaker, upstream)?.sends;
                    let answer = replies
                        .into_iter()
                        .find_map(|delivery| match delivery.message {
                            BreakerOutcome::Admitted { attempt }
                            | BreakerOutcome::ProbeAdmitted { attempt } => Some(Ok(attempt)),
                            BreakerOutcome::Rejected(rejection) => Some(Err(rejection)),
                            BreakerOutcome::Succeeded { .. }
                            | BreakerOutcome::FailureRecorded { .. }
                            | BreakerOutcome::Opened { .. } => None,
                        });
                    let replies = match answer {
                        Some(Ok(attempt)) => {
                            let permit = BreakerPermit {
                                breaker,
                                address: from,
                                attempt,
                                state: PermitState::Active,
                            };
                            InterpreterRequests::one(
                                reply.respond(BreakerReply::Admission(Ok(permit))),
                            )
                        }
                        Some(Err(rejection)) => InterpreterRequests::one(
                            reply.respond(BreakerReply::Admission(Err(rejection))),
                        ),
                        None => InterpreterRequests::one(reply.decline()),
                    };
                    Ok(Actions::send(BreakerSends {
                        replies,
                        schedules,
                        attempt_leases,
                    }))
                }
                BreakerCommand::CancelAdmit { claim_id } => {
                    self.prune_expired_cancellations();
                    if self.cancelled_claims.len() >= self.normal_capacity {
                        self.cancelled_claims.pop_front();
                    }
                    self.cancelled_claims.insert(claim_id, self.normal_pops);
                    Ok(Actions::send(BreakerSends {
                        replies: InterpreterRequests::empty(),
                        schedules: InterpreterRequests::empty(),
                        attempt_leases: InterpreterRequests::empty(),
                    }))
                }
                BreakerCommand::Succeeded { attempt, reply } => {
                    self.fold_completion(from, BreakerMessage::Succeeded { attempt }, reply)
                }
                BreakerCommand::Failed { attempt, reply } => {
                    self.fold_completion(from, BreakerMessage::Failed { attempt }, reply)
                }
            },
            EventLayer::Owned(elapsed) => {
                let sends =
                    delegate_transition(&mut self.breaker, EventLayer::Owned(elapsed))?.sends;
                Ok(Actions::send(BreakerSends {
                    replies: InterpreterRequests::empty(),
                    schedules: sends.schedules,
                    attempt_leases: sends.attempt_leases,
                }))
            }
        }
    }
}

pub(crate) struct HostedBreaker {
    hosting: BreakerHosting,
}

impl HostedBreaker {
    pub(crate) const fn new(hosting: BreakerHosting) -> Self {
        Self { hosting }
    }
}

impl<Identity: AppIdentity> Registration<Identity> for HostedBreaker {
    type Started = BreakerRef;
}

impl<Identity: AppIdentity> StartEntry<Identity> for HostedBreaker {
    fn keys() -> Vec<EntryKey> {
        // An application may host one circuit breaker per independent dependency.
        vec![]
    }

    async fn start(
        self,
        custody: &mut Custody,
        _identity: &mut Identity::Opened,
    ) -> Result<Self::Started, StartupRefusal> {
        let name = actor_name::<CircuitBreaker<MailAddr, Recipient<OutcomeSink>>>();
        let kind = ActorNodeKind::CircuitBreaker {
            threshold: self.hosting.threshold.get(),
            reset_after: self.hosting.reset_after,
        };
        let breaker = self.hosting.breaker;
        let address = custody
            .host()
            .allocations
            .allocate()
            .map_err(|rejection| LaunchError::Allocation(rejection).of(name))?;
        let host = Arc::clone(&custody.host().spaces);
        let root_host = custody.host().with_lanes(CallLanes::Prioritized);
        let normal_capacity = root_host.mailbox_capacity.get();
        let root = start_root_with_host::<_, _, Outermost>(
            name,
            StopOnShutdown::new(HostedCircuitBreaker {
                breaker,
                normal_capacity,
                normal_pops: 0,
                cancelled_claims: LinkedHashMap::new(),
            }),
            host,
            dispose_unread,
            &root_host,
        )
        .await
        .map_err(|refusal| refusal.of(name))?;
        custody.track(root.running.reported_as(NodeVitalSigns::Plain(kind)));
        Ok(BreakerRef {
            breaker: root.endpoint,
            address,
            next_claim: Arc::new(AtomicU64::new(0)),
        })
    }
}

/// Disarmed once [`BreakerRef::admit`] consumes its reply; if dropped while armed, inspects
/// `answered` first (disposing an already-published [`BreakerPermit`] via `Failed` or ignoring an
/// already-published rejection without queueing a cancellation) and otherwise sends
/// [`BreakerCommand::CancelAdmit`] on `UserPriority::High`.
struct AdmitCancelGuard<'a> {
    breaker: &'a Endpoint<BreakerProtocol>,
    address: MailAddr,
    claim_id: u64,
    answered: Option<AwaitedReply<BreakerReply>>,
}

impl AdmitCancelGuard<'_> {
    fn disarm(&mut self) {
        self.answered = None;
    }

    async fn answer_mut(&mut self) -> Result<BreakerReply, CallError<Never>> {
        self.answered
            .as_mut()
            .expect("armed admit guard holds its awaited reply")
            .answer_mut::<Never>()
            .await
    }
}

impl Drop for AdmitCancelGuard<'_> {
    fn drop(&mut self) {
        let Some(mut answered) = self.answered.take() else {
            return;
        };
        if let Some(published) = answered.try_take::<Never>() {
            drop(published);
            return;
        }
        let _cancelled = self.breaker.try_send_at(
            UserPriority::High,
            self.address,
            BreakerCommand::CancelAdmit {
                claim_id: self.claim_id,
            },
        );
    }
}

/// Cloneable handle to a hosted single-flight [`CircuitBreaker`].
#[derive(Clone)]
pub struct BreakerRef {
    breaker: Endpoint<BreakerProtocol>,
    address: MailAddr,
    next_claim: Arc<AtomicU64>,
}

impl fmt::Debug for BreakerRef {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BreakerRef")
            .field("breaker", &self.breaker.address())
            .finish_non_exhaustive()
    }
}

impl BreakerRef {
    /// Request admission for one single-flight operation.
    ///
    /// Dropping the returned future before it resolves cancels a still-queued request on a
    /// best-effort basis without counting a failure when the high-priority completion lane has
    /// capacity, or immediately releases an already-granted permit via `Failed` (`attempt_lease`
    /// remains the backstop under high-lane saturation).
    ///
    /// # Errors
    /// Returns [`BreakerAdmitError::Rejected`] when the circuit is busy, open, or exhausted,
    /// or [`BreakerAdmitError::Stopped`] when the circuit-breaker actor has retired.
    pub async fn admit(&self) -> Result<BreakerPermit, BreakerAdmitError> {
        // `AtomicU64::fetch_add` wraps modulo 2^64; `cancelled_claims` compares relative pop counts
        // within `normal_capacity`, so 64-bit wraparound preserves uniqueness across active slots.
        let claim_id = self.next_claim.fetch_add(1, Ordering::Relaxed);
        let (reply, answered) = correlate();
        self.breaker
            .send_from(
                self.address,
                BreakerCommand::Admit {
                    claim_id,
                    breaker: self.breaker.clone(),
                    reply,
                },
            )
            .await
            .map_err(|returned| {
                drop(returned);
                BreakerAdmitError::Stopped
            })?;
        let mut guard = AdmitCancelGuard {
            breaker: &self.breaker,
            address: self.address,
            claim_id,
            answered: Some(answered),
        };
        let decision = tokio::select! {
            biased;
            answer = guard.answer_mut() => match answer {
                Ok(BreakerReply::Admission(decision)) => decision,
                Ok(BreakerReply::Completion(_)) | Err(CallError::Declined) => {
                    guard.disarm();
                    return Err(BreakerAdmitError::Stopped);
                }
                Err(CallError::Refused(never)) => match never {},
                Err(CallError::Uncertain(never)) => match never {},
            },
            _ended = self.breaker.termination() => {
                guard.disarm();
                return Err(BreakerAdmitError::Stopped);
            }
        };
        guard.disarm();
        decision.map_err(BreakerAdmitError::Rejected)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PermitState {
    Active,
    Settled,
}

/// Single-flight execution lease issued by [`BreakerRef::admit`].
///
/// Call [`Self::try_succeeded`], [`Self::try_failed`], [`Self::succeeded`], [`Self::failed`],
/// [`Self::report_succeeded`], or [`Self::report_failed`] when the guarded operation finishes.
/// Dropping an unreported permit immediately sends a failure on the high-priority completion lane
/// (`attempt_lease` remains the backstop if the caller stalls without dropping or if the high lane
/// is full).
#[must_use = "report `succeeded()` or `failed()`; dropping an unreported permit immediately records a failure"]
#[derive(Debug)]
pub struct BreakerPermit {
    breaker: Endpoint<BreakerProtocol>,
    address: MailAddr,
    attempt: BreakerAttempt,
    state: PermitState,
}

impl BreakerPermit {
    /// The unique attempt identity this permit owns.
    #[must_use]
    pub const fn attempt(&self) -> BreakerAttempt {
        self.attempt
    }

    /// Consume this permit to queue successful completion on the high-priority completion lane
    /// without waiting, returning the still-active permit inside
    /// [`BreakerTrySendError::MailboxFull`] if the high lane is full so the caller can fall back to
    /// [`Self::report_succeeded`].
    ///
    /// # Errors
    /// Returns [`BreakerTrySendError::Stopped`] when the circuit-breaker actor has retired, or
    /// [`BreakerTrySendError::MailboxFull`] carrying this unconsumed [`BreakerPermit`] when the
    /// high-priority lane is full.
    pub fn try_succeeded(mut self) -> Result<(), BreakerTrySendError> {
        match self.try_send_command(BreakerCommand::Succeeded {
            attempt: self.attempt,
            reply: None,
        }) {
            Ok(()) => {
                self.state = PermitState::Settled;
                Ok(())
            }
            Err(BreakerSendError::Stopped) => {
                self.state = PermitState::Settled;
                Err(BreakerTrySendError::Stopped)
            }
            Err(BreakerSendError::MailboxFull) => Err(BreakerTrySendError::MailboxFull(self)),
        }
    }

    /// Consume this permit to queue failed completion on the high-priority completion lane without
    /// waiting, returning the still-active permit inside [`BreakerTrySendError::MailboxFull`] if
    /// the high lane is full so the caller can fall back to [`Self::report_failed`].
    ///
    /// # Errors
    /// Returns [`BreakerTrySendError::Stopped`] when the circuit-breaker actor has retired, or
    /// [`BreakerTrySendError::MailboxFull`] carrying this unconsumed [`BreakerPermit`] when the
    /// high-priority lane is full.
    pub fn try_failed(mut self) -> Result<(), BreakerTrySendError> {
        match self.try_send_command(BreakerCommand::Failed {
            attempt: self.attempt,
            reply: None,
        }) {
            Ok(()) => {
                self.state = PermitState::Settled;
                Ok(())
            }
            Err(BreakerSendError::Stopped) => {
                self.state = PermitState::Settled;
                Err(BreakerTrySendError::Stopped)
            }
            Err(BreakerSendError::MailboxFull) => Err(BreakerTrySendError::MailboxFull(self)),
        }
    }

    /// Queue successful completion on the high-priority completion lane without waiting.
    ///
    /// Prefer [`Self::try_succeeded`] followed by [`Self::report_succeeded`] if the high lane may
    /// be saturated and losing a success outcome to the `attempt_lease` backstop on
    /// [`BreakerSendError::MailboxFull`] is undesirable.
    ///
    /// # Errors
    /// Returns [`BreakerSendError::Stopped`] when the circuit-breaker actor has retired, or
    /// [`BreakerSendError::MailboxFull`] when the high-priority lane is full (`attempt_lease`
    /// remains the backstop).
    pub fn succeeded(self) -> Result<(), BreakerSendError> {
        match self.try_succeeded() {
            Ok(()) => Ok(()),
            Err(BreakerTrySendError::Stopped) => Err(BreakerSendError::Stopped),
            Err(BreakerTrySendError::MailboxFull(mut permit)) => {
                permit.state = PermitState::Settled;
                Err(BreakerSendError::MailboxFull)
            }
        }
    }

    /// Queue failed completion on the high-priority completion lane without waiting.
    ///
    /// # Errors
    /// Returns [`BreakerSendError::Stopped`] when the circuit-breaker actor has retired, or
    /// [`BreakerSendError::MailboxFull`] when the high-priority lane is full (`attempt_lease`
    /// remains the backstop).
    pub fn failed(self) -> Result<(), BreakerSendError> {
        match self.try_failed() {
            Ok(()) => Ok(()),
            Err(BreakerTrySendError::Stopped) => Err(BreakerSendError::Stopped),
            Err(BreakerTrySendError::MailboxFull(mut permit)) => {
                permit.state = PermitState::Settled;
                Err(BreakerSendError::MailboxFull)
            }
        }
    }

    /// Deliver successful completion on the high-priority completion lane and await the
    /// circuit-breaker's authoritative [`BreakerCompletion`] transition.
    ///
    /// # Errors
    /// Returns [`BreakerReportError::StaleAttempt`] if `attempt_lease` already elapsed first, or
    /// [`BreakerReportError::Stopped`] if the circuit-breaker actor retired.
    pub async fn report_succeeded(mut self) -> Result<BreakerCompletion, BreakerReportError> {
        let (reply, answered) = correlate();
        let command = BreakerCommand::Succeeded {
            attempt: self.attempt,
            reply: Some(reply),
        };
        self.settle_and_await(command, answered).await
    }

    /// Deliver failed completion on the high-priority completion lane and await the
    /// circuit-breaker's authoritative [`BreakerCompletion`] transition (`FailureRecorded` or
    /// `Opened`).
    ///
    /// # Errors
    /// Returns [`BreakerReportError::StaleAttempt`] if `attempt_lease` already elapsed first, or
    /// [`BreakerReportError::Stopped`] if the circuit-breaker actor retired.
    pub async fn report_failed(mut self) -> Result<BreakerCompletion, BreakerReportError> {
        let (reply, answered) = correlate();
        let command = BreakerCommand::Failed {
            attempt: self.attempt,
            reply: Some(reply),
        };
        self.settle_and_await(command, answered).await
    }

    fn try_send_command(&self, command: BreakerCommand) -> Result<(), BreakerSendError> {
        self.breaker
            .try_send_at(UserPriority::High, self.address, command)
            .map_err(|rejected| match rejected {
                TrySendError::Closed(_) => BreakerSendError::Stopped,
                TrySendError::Full(_) => BreakerSendError::MailboxFull,
            })
    }

    async fn settle_and_await(
        &mut self,
        command: BreakerCommand,
        answered: AwaitedReply<BreakerReply>,
    ) -> Result<BreakerCompletion, BreakerReportError> {
        if let Err(returned) = self
            .breaker
            .send_at(UserPriority::High, self.address, command)
            .await
        {
            drop(returned);
            self.state = PermitState::Settled;
            return Err(BreakerReportError::Stopped);
        }
        self.state = PermitState::Settled;
        tokio::select! {
            biased;
            answer = answered.answer::<Never>() => match answer {
                Ok(BreakerReply::Completion(Some(completion))) => Ok(completion),
                Ok(BreakerReply::Completion(None)) => Err(BreakerReportError::StaleAttempt),
                Ok(BreakerReply::Admission(_)) | Err(CallError::Declined) => {
                    Err(BreakerReportError::Stopped)
                }
                Err(CallError::Refused(never)) => match never {},
                Err(CallError::Uncertain(never)) => match never {},
            },
            _ended = self.breaker.termination() => Err(BreakerReportError::Stopped),
        }
    }
}

impl Drop for BreakerPermit {
    fn drop(&mut self) {
        if self.state == PermitState::Active {
            self.state = PermitState::Settled;
            let _released = self.breaker.try_send_at(
                UserPriority::High,
                self.address,
                BreakerCommand::Failed {
                    attempt: self.attempt,
                    reply: None,
                },
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelled_claims_stay_bounded_by_normal_capacity_and_prune_across_wraparound() {
        let mut app = crate::App::begin().open().await.expect("open");
        let handle = app
            .circuit_breaker(
                BreakerHosting::new(NonZeroU32::MIN, Duration::from_secs(5)).expect("hosting"),
            )
            .await
            .expect("breaker");
        let endpoint = handle.breaker.clone();
        let running = app.ready().await.expect("ready");

        let mut hosted = HostedCircuitBreaker {
            breaker: UpstreamBreaker::new(NonZeroU32::MIN, Duration::from_secs(5), TimerId(0))
                .expect("upstream"),
            normal_capacity: 2,
            normal_pops: u64::MAX,
            cancelled_claims: LinkedHashMap::new(),
        };

        for claim_id in 10..15 {
            let acted = delegate_transition(
                &mut hosted,
                EventLayer::Inner(User::new(
                    MailAddr::APPLICATION_ROOT,
                    BreakerCommand::CancelAdmit { claim_id },
                )),
            )
            .expect("cancel transition");
            assert!(acted.sends.replies.is_empty());
            assert!(hosted.cancelled_claims.len() <= 2);
        }
        assert_eq!(hosted.cancelled_claims.len(), 2);
        assert!(hosted.cancelled_claims.contains_key(&13));
        assert!(hosted.cancelled_claims.contains_key(&14));

        // First two Normal pops (`normal_pops` = 0, 1 -> deltas 1, 2 <= 2) retain both active
        // cancellations; the third pop (`normal_pops` = 2 -> delta 3 > 2) prunes them.
        for (claim_id, expected_remaining) in [(90, 2), (91, 2), (92, 0)] {
            let (reply, mut answered) = correlate();
            let sends = delegate_transition(
                &mut hosted,
                EventLayer::Inner(User::new(
                    MailAddr(1),
                    BreakerCommand::Admit {
                        claim_id,
                        breaker: endpoint.clone(),
                        reply,
                    },
                )),
            )
            .expect("admit transition")
            .sends;
            for item in sends.replies {
                item.publish();
            }
            if let Some(Ok(BreakerReply::Admission(Ok(mut permit)))) = answered.try_take::<Never>()
            {
                permit.state = PermitState::Settled;
            }
            assert_eq!(hosted.cancelled_claims.len(), expected_remaining);
        }

        running.shutdown().await.expect("clean shutdown");
    }
}
