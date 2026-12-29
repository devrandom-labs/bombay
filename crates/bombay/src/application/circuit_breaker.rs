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
use core::sync::atomic::{AtomicU8, AtomicU64, Ordering};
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
use crate::local::reply::{CallError, Reply, ReplyToCaller, correlate};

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

const ADMIT_PENDING: u8 = 0;
const ADMIT_CANCELLED: u8 = 1;
const ADMIT_GRANTED: u8 = 2;
const ADMIT_TAKEN: u8 = 3;

/// Shared lock-free handoff coordinating caller cancellation with [`HostedCircuitBreaker`].
struct AdmitClaim {
    state: AtomicU8,
    attempt: AtomicU64,
}

impl AdmitClaim {
    const fn new() -> Self {
        Self {
            state: AtomicU8::new(ADMIT_PENDING),
            attempt: AtomicU64::new(0),
        }
    }
}

enum BreakerReply {
    Admission(Result<BreakerAttempt, BreakerRejection>),
    Completion(Option<BreakerCompletion>),
}

enum BreakerCommand {
    Admit {
        claim: Arc<AdmitClaim>,
        reply: Reply<BreakerReply>,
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
/// and [`BreakerPermit::report_failed`], while honoring pre-fold cancellation without advancing the
/// failure counter.
struct HostedCircuitBreaker {
    breaker: UpstreamBreaker,
}

impl BehaviorBase for HostedCircuitBreaker {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl HostedCircuitBreaker {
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
                BreakerCommand::Admit { claim, reply } => {
                    if claim.state.load(Ordering::Acquire) == ADMIT_CANCELLED {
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
                        mut schedules,
                        mut attempt_leases,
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
                            claim.attempt.store(attempt.0, Ordering::Relaxed);
                            if claim
                                .state
                                .compare_exchange(
                                    ADMIT_PENDING,
                                    ADMIT_GRANTED,
                                    Ordering::AcqRel,
                                    Ordering::Acquire,
                                )
                                .is_ok()
                            {
                                InterpreterRequests::one(
                                    reply.respond(BreakerReply::Admission(Ok(attempt))),
                                )
                            } else {
                                // Caller cancelled during this turn: release the freshly granted
                                // lease immediately so the breaker cannot stay wedged `Busy`.
                                let release = delegate_transition(
                                    &mut self.breaker,
                                    EventLayer::Inner(User::new(
                                        from,
                                        BreakerMessage::Failed { attempt },
                                    )),
                                )?
                                .sends;
                                let mut combined_schedules = schedules.into_requests();
                                combined_schedules.extend(release.schedules.into_requests());
                                schedules = InterpreterRequests::new(combined_schedules);
                                let mut combined_leases = attempt_leases.into_requests();
                                combined_leases.extend(release.attempt_leases.into_requests());
                                attempt_leases = InterpreterRequests::new(combined_leases);
                                InterpreterRequests::one(reply.decline())
                            }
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
        let root = start_root_with_host::<_, _, Outermost>(
            name,
            StopOnShutdown::new(HostedCircuitBreaker { breaker }),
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
        })
    }
}

/// Disarmed once [`BreakerRef::admit`] hands ownership to [`BreakerPermit`]; if dropped earlier,
/// cancels a queued `Admit` or releases an already-granted attempt on `UserPriority::High`.
struct AdmitCancelGuard<'a> {
    breaker: &'a Endpoint<BreakerProtocol>,
    address: MailAddr,
    claim: Arc<AdmitClaim>,
}

impl AdmitCancelGuard<'_> {
    fn take_permit(&self) {
        self.claim.state.store(ADMIT_TAKEN, Ordering::Release);
    }
}

impl Drop for AdmitCancelGuard<'_> {
    fn drop(&mut self) {
        if self.claim.state.load(Ordering::Acquire) == ADMIT_TAKEN {
            return;
        }
        let prior = self.claim.state.swap(ADMIT_CANCELLED, Ordering::AcqRel);
        if prior == ADMIT_GRANTED {
            let attempt = BreakerAttempt(self.claim.attempt.load(Ordering::Relaxed));
            let _released = self.breaker.try_send_at(
                UserPriority::High,
                self.address,
                BreakerCommand::Failed {
                    attempt,
                    reply: None,
                },
            );
        }
    }
}

/// Cloneable handle to a hosted single-flight [`CircuitBreaker`].
#[derive(Clone)]
pub struct BreakerRef {
    breaker: Endpoint<BreakerProtocol>,
    address: MailAddr,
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
    /// Dropping the returned future before it resolves cancels a still-queued request without
    /// counting a failure, or immediately releases a just-granted attempt on the high-priority
    /// completion lane.
    ///
    /// # Errors
    /// Returns [`BreakerAdmitError::Rejected`] when the circuit is busy, open, or exhausted,
    /// or [`BreakerAdmitError::Stopped`] when the circuit-breaker actor has retired.
    pub async fn admit(&self) -> Result<BreakerPermit, BreakerAdmitError> {
        let claim = Arc::new(AdmitClaim::new());
        let guard = AdmitCancelGuard {
            breaker: &self.breaker,
            address: self.address,
            claim: Arc::clone(&claim),
        };
        let (reply, answered) = correlate();
        self.breaker
            .send_from(self.address, BreakerCommand::Admit { claim, reply })
            .await
            .map_err(|returned| {
                drop(returned);
                BreakerAdmitError::Stopped
            })?;
        let decision = tokio::select! {
            biased;
            answer = answered.answer::<Never>() => match answer {
                Ok(BreakerReply::Admission(decision)) => decision,
                Ok(BreakerReply::Completion(_)) | Err(CallError::Declined) => {
                    return Err(BreakerAdmitError::Stopped);
                }
                Err(CallError::Refused(never)) => match never {},
                Err(CallError::Uncertain(never)) => match never {},
            },
            _ended = self.breaker.termination() => return Err(BreakerAdmitError::Stopped),
        };
        match decision {
            Ok(attempt) => {
                guard.take_permit();
                Ok(BreakerPermit {
                    breaker: self.breaker.clone(),
                    address: self.address,
                    attempt,
                    settled: false,
                })
            }
            Err(rejection) => Err(BreakerAdmitError::Rejected(rejection)),
        }
    }
}

/// Single-flight execution lease issued by [`BreakerRef::admit`].
///
/// Call [`Self::succeeded`], [`Self::failed`], [`Self::report_succeeded`], or
/// [`Self::report_failed`] when the guarded operation finishes. Dropping an unreported permit
/// immediately sends a failure on the high-priority completion lane (`attempt_lease` remains the
/// backstop if the caller stalls without dropping or if the high lane is full).
#[must_use = "report `succeeded()` or `failed()`; dropping an unreported permit immediately records a failure"]
#[derive(Debug)]
pub struct BreakerPermit {
    breaker: Endpoint<BreakerProtocol>,
    address: MailAddr,
    attempt: BreakerAttempt,
    settled: bool,
}

impl BreakerPermit {
    /// The unique attempt identity this permit owns.
    #[must_use]
    pub const fn attempt(&self) -> BreakerAttempt {
        self.attempt
    }

    /// Queue successful completion on the high-priority completion lane without waiting.
    ///
    /// # Errors
    /// Returns [`BreakerSendError::Stopped`] when the circuit-breaker actor has retired, or
    /// [`BreakerSendError::MailboxFull`] when the high-priority lane is full.
    pub fn succeeded(mut self) -> Result<(), BreakerSendError> {
        self.settled = true;
        self.try_send_command(BreakerCommand::Succeeded {
            attempt: self.attempt,
            reply: None,
        })
    }

    /// Queue failed completion on the high-priority completion lane without waiting.
    ///
    /// # Errors
    /// Returns [`BreakerSendError::Stopped`] when the circuit-breaker actor has retired, or
    /// [`BreakerSendError::MailboxFull`] when the high-priority lane is full.
    pub fn failed(mut self) -> Result<(), BreakerSendError> {
        self.settled = true;
        self.try_send_command(BreakerCommand::Failed {
            attempt: self.attempt,
            reply: None,
        })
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
        answered: crate::local::reply::AwaitedReply<BreakerReply>,
    ) -> Result<BreakerCompletion, BreakerReportError> {
        if let Err(returned) = self
            .breaker
            .send_at(UserPriority::High, self.address, command)
            .await
        {
            drop(returned);
            self.settled = true;
            return Err(BreakerReportError::Stopped);
        }
        self.settled = true;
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
        if !self.settled {
            self.settled = true;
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
