//! Several copies of one method actor behind a bounded FIFO queue.

use core::convert::Infallible;
use core::fmt;
use core::marker::PhantomData;
use core::time::Duration;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EstablishedRecipient, EventLayer,
    InterpreterRequests, MessageProtocol, Never, NoBirths, Protocol, ReportToParent, SendLayer,
    User,
};
use behavior_actors::StopOnShutdown;
use behavior_actors::composition::replies::ExactReplies;
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::queue::{self, FifoCommand, FifoOutcome, FifoOutcomeKind, FifoPool};
use behavior_actors::pool::{
    Assignment, BacklogCapacity, Completion, Interruption, PoolFailureReaction, PoolRecovery,
    RecoveryPolicy, SubmissionId,
};
use behavior_actors::worker::{
    ImmediateStartup, OrderedRoles, RestartLimit, RestartRelease, StartupLimit, WorkerSource,
    WorkerSubmission,
};
use communication::TrySendError;

use super::actor::{
    LocalCallError, LocalClient, LocalTrySendError, MethodCalls, ProtocolOf, RegisteredActor,
    closed,
};
use super::answer::{ActorAnswer, ActorContinuation, Answer, SyncPublish};
use super::custody::NodeVitalSigns;
use super::inspect::ActorNodeKind;
use super::pool_lifecycle::{RecordedPool, WorkerLifecycleRoute, unrouted_worker_lifecycle};
use super::registration::{StartRegistration, Started, StartupRefusal};
use super::root::{LaunchOn, Outermost, RootHost, ShutdownLane, start_root_with_host};
use super::supervision::{SettledSupervisor, Supervised};
use super::vital_signs::PoolVitalSigns;
use super::{Custody, actor_name};
use crate::address::MailAddr;
use crate::interface::{ExternalTarget, try_send_from};
use crate::local::mailbox::MailboxCapacity;
use crate::local::reply::Reply;
use crate::topology::AppSpaces;
use crate::worker_preparation::{WorkerPreparationSource, WorkerPreparationStart};

/// What a pooled actor does with a call it has no room for.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum OverloadPolicy {
    /// A caller waits for room in the pool's mailbox, the default. A call the
    /// backlog cannot hold is still refused.
    #[default]
    WaitForMailbox,
    /// No caller waits: a call the pool has no room for fails at once with an
    /// error whose [`LocalCallError::is_overloaded`] is true.
    Shed,
}

impl OverloadPolicy {
    /// The largest mailbox a shedding pool sizes for itself.
    const SHED_MAILBOX_CEILING: usize = 65_536;

    /// Calls that may wait in one queue serving `workers` workers.
    ///
    /// A shedding pool lets one call wait per worker unless `configured`
    /// says otherwise, so a call that arrives while a worker still starts
    /// or restarts waits for it instead of being shed.
    pub(crate) fn backlog(
        self,
        configured: Option<usize>,
        workers: usize,
        host: &RootHost,
    ) -> usize {
        configured.unwrap_or(match self {
            Self::WaitForMailbox => host.mailbox_capacity.get(),
            Self::Shed => workers,
        })
    }

    /// The host a pool's queue and its outcome settler launch on.
    ///
    /// A shedding pool never waits for mailbox room, so both mailboxes hold
    /// at least the `held` calls the pool itself can hold, up to
    /// [`Self::SHED_MAILBOX_CEILING`]: the pool, not a mailbox, sheds first.
    /// `held` is `None` when its count overflowed, which exceeds the ceiling.
    pub(crate) fn host(self, host: &RootHost, held: Option<usize>) -> RootHost {
        let mailbox_capacity = match self {
            Self::WaitForMailbox => host.mailbox_capacity,
            Self::Shed => {
                let wanted = held.map_or(Self::SHED_MAILBOX_CEILING, |held| {
                    held.min(Self::SHED_MAILBOX_CEILING)
                });
                // A size the mailbox cannot represent keeps the application's.
                MailboxCapacity::new(wanted)
                    .ok()
                    .filter(|sized| sized.get() > host.mailbox_capacity.get())
                    .unwrap_or(host.mailbox_capacity)
            }
        };
        RootHost {
            spaces: Arc::clone(&host.spaces),
            allocations: host.allocations.clone(),
            mailbox_capacity,
        }
    }
}

/// One method actor run as several workers behind one bounded FIFO queue.
///
/// Built by [`MethodCalls::workers`]. Each call waits in the queue until a
/// worker is free and runs on that worker alone. A call the queue cannot hold
/// fails with [`LocalCallError::Refused`].
///
/// Workers are supervised by default: a worker whose method panics is
/// replaced from a clone of the registered state behind the same
/// [`ActorRef`](crate::ActorRef), allowing [`Self::DEFAULT_RESTART_LIMIT`]
/// restarts. When a worker exceeds its limit the pool stops and
/// [`RunningApp::stopped`](crate::RunningApp::stopped) wakes. Tune the
/// budget with [`Self::restart_limit`], or call [`Self::unsupervised`] to let
/// a failed worker retire while the remaining workers keep serving.
///
/// The pool runs as two actors: its queue, and the actor that settles each
/// call's outcome. A shutdown report lists both.
#[derive(Clone, Debug)]
pub struct Pooled<A> {
    state: A,
    workers: usize,
    backlog: Option<usize>,
    recovery: Option<RestartLimit>,
    overload: OverloadPolicy,
}

impl<A> Pooled<A> {
    /// Default worker restart budget: identical to
    /// [`Supervised::DEFAULT_RESTART_LIMIT`].
    pub const DEFAULT_RESTART_LIMIT: RestartLimit = Supervised::<A>::DEFAULT_RESTART_LIMIT;

    pub(crate) const fn new(state: A, workers: usize) -> Self {
        Self {
            state,
            workers,
            backlog: None,
            recovery: Some(Self::DEFAULT_RESTART_LIMIT),
            overload: OverloadPolicy::WaitForMailbox,
        }
    }

    /// Bound how many calls wait for a free worker.
    ///
    /// Defaults to the application's mailbox capacity, or to one call per
    /// worker once the pool [sheds on overload](Self::shed_on_full). With no
    /// backlog, a call that arrives while every worker is busy, still
    /// starting or restarting is refused.
    #[must_use]
    pub const fn backlog(mut self, calls: usize) -> Self {
        self.backlog = Some(calls);
        self
    }

    /// Fail a call at once when the pool has no room for it, instead of
    /// making its caller wait.
    ///
    /// The call fails with an error whose
    /// [`LocalCallError::is_overloaded`] is true, proving its method never
    /// ran: [`LocalCallError::Refused`] when every worker is busy and the
    /// backlog is full, [`LocalCallError::Full`] when the pool's mailbox has
    /// no room. A peer calling this actor over the mesh receives the
    /// authenticated `RemoteCallError::Overloaded`.
    ///
    /// The pool sizes its mailboxes to the calls it can hold, and unless
    /// [`Self::backlog`] says otherwise one call may wait per worker.
    #[must_use]
    pub const fn shed_on_full(self) -> Self {
        self.overload(OverloadPolicy::Shed)
    }

    /// Choose what the pool does with a call it has no room for; see
    /// [`OverloadPolicy`].
    #[must_use]
    pub const fn overload(mut self, overload: OverloadPolicy) -> Self {
        self.overload = overload;
        self
    }

    /// Restart failed workers from a clone of the registered state using
    /// [`Self::DEFAULT_RESTART_LIMIT`], the default. If a worker exhausts its
    /// restart limit, the pool stops (`PoolFailureReaction::StopPool`) and
    /// [`RunningApp::stopped`](crate::RunningApp::stopped) wakes.
    #[must_use]
    pub const fn supervise(mut self) -> Self {
        self.recovery = Some(Self::DEFAULT_RESTART_LIMIT);
        self
    }

    /// Never restart failed workers: a worker whose method panics retires
    /// and the remaining workers keep serving.
    #[must_use]
    pub const fn unsupervised(mut self) -> Self {
        self.recovery = None;
        self
    }

    /// Restart failed workers from a clone of the registered state, allowing
    /// at most `maximum` restarts within any `window`
    /// (`PoolFailureReaction::StopPool`).
    #[must_use]
    pub const fn restart_limit(mut self, maximum: u32, window: Duration) -> Self {
        self.recovery = Some(RestartLimit::new(maximum, window));
        self
    }
}

/// One call on its way through the pool to exactly one worker.
///
/// Every copy the pool makes shares one slot, so cloning moves nothing:
/// the worker takes the call out of the slot, and whoever settles the
/// call's outcome publishes from the slot outside every transition.
pub(crate) struct PoolJob<Call> {
    slot: Arc<Mutex<PoolSlot<Call>>>,
}

/// The call and its pool-refusal token.
///
/// `refusal` is a raw [`Reply`]: dropping it publishes nothing, so no copy
/// of the job publishes when the pool drops it inside a transition.
struct PoolSlot<Call> {
    call: Option<Call>,
    refusal: Option<Reply<LocalCallError>>,
}

impl<Call> Clone for PoolJob<Call> {
    fn clone(&self) -> Self {
        Self {
            slot: Arc::clone(&self.slot),
        }
    }
}

impl<Call> fmt::Debug for PoolJob<Call> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("PoolJob").finish_non_exhaustive()
    }
}

impl<Call> PoolJob<Call> {
    pub(crate) fn new(call: Call, refusal: Reply<LocalCallError>) -> Self {
        Self {
            slot: Arc::new(Mutex::new(PoolSlot {
                call: Some(call),
                refusal: Some(refusal),
            })),
        }
    }

    // A panic never happens while the slot is held, so a poisoned slot
    // still holds consistent values.
    fn slot(&self) -> MutexGuard<'_, PoolSlot<Call>> {
        self.slot.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn take_call(&self) -> Option<Call> {
        self.slot().call.take()
    }

    /// Recover the call of a submission the pool's mailbox refused.
    ///
    /// The refused command never left the caller, so no worker or outcome
    /// can have taken its call.
    pub(crate) fn recover<Command>(
        &self,
        refused: &TrySendError<Command>,
    ) -> LocalTrySendError<Call> {
        let Some(call) = self.take_call() else {
            unreachable!("a refused submission still holds its call")
        };
        match refused {
            TrySendError::Full(_) => LocalTrySendError::Full(call),
            TrySendError::Closed(_) => LocalTrySendError::Closed(call),
        }
    }

    /// Publish the pool's refusal, then release the call it never ran.
    pub(crate) fn refuse(&self, error: LocalCallError) {
        let mut slot = self.slot();
        let refusal = slot.refusal.take();
        let call = slot.call.take();
        drop(slot);
        if let Some(refusal) = refusal {
            refusal.respond(error).publish();
        }
        drop(call);
    }

    /// Settle a call the pool returned after assigning it. A worker that
    /// stopped before taking `call` never ran it, so `LocalCallError::Unread`
    /// is published; a worker that already took `call` answers it directly
    /// through its own interpreter lane (or declines on panic).
    pub(crate) fn settle_returned_assignment(&self) {
        let mut slot = self.slot();
        let Some(call) = slot.call.take() else {
            return;
        };
        let refusal = slot.refusal.take();
        drop(slot);
        if let Some(refusal) = refusal {
            refusal.respond(LocalCallError::Unread).publish();
        }
        drop(call);
    }
}

impl<Call: Send + 'static> PoolJob<Call> {
    /// Answer a submission the pool retired without reading as unread.
    fn settle_unread<A: MethodCalls<Call = Call>>(&self) {
        if let Some(mut call) = self.take_call() {
            A::settle_unread(&mut call);
        }
    }
}

/// One pool worker: its own copy of the actor state.
///
/// Each worker publishes its method's [`ActorAnswer`] on its own interpreter
/// lane, so a call the worker ran during shutdown is always answered before
/// the worker stops.
///
/// The worker reports its assignment complete in the turn whose answer no
/// longer returns to it, ahead of that answer's publications. While any
/// continuation-producing step remains pending (an `async fn` method, an
/// [`Answer::effect`], an [`Answer::then`], or an [`Answer::pipe`]) the pool
/// counts the worker busy; a non-blocking [`Answer::pipe`] method may wake
/// its caller immediately (`-> ()` / early `ReplyHandle::respond`) while the
/// worker stays occupied until every piped continuation settles.
pub(crate) struct PoolWorker<A: MethodCalls> {
    state: A,
    in_flight: Option<Assignment<PoolJob<A::Call>>>,
    pending_continuations: usize,
}

impl<A: MethodCalls> PoolWorker<A> {
    pub(crate) const fn new(state: A) -> Self {
        Self {
            state,
            in_flight: None,
            pending_continuations: 0,
        }
    }
}

/// Rebuilds a failed pool worker from a clone of the registered initial state.
pub(crate) struct RestartPoolWorker<A> {
    state: A,
}

impl<A> RestartPoolWorker<A> {
    pub(crate) const fn new(state: A) -> Self {
        Self { state }
    }
}

impl<A: MethodCalls + Clone> RestartPoolWorker<A> {
    fn submission(&self) -> WorkerSubmission<PoolWorker<A>, ImmediateStartup> {
        WorkerSubmission::immediate(PoolWorker::new(self.state.clone()))
    }
}

impl<A: MethodCalls + Clone> WorkerSource<usize, PoolWorker<A>, ImmediateStartup>
    for RestartPoolWorker<A>
{
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

impl<A: MethodCalls + Clone> WorkerPreparationSource<usize, PoolWorker<A>, ImmediateStartup>
    for RestartPoolWorker<A>
{
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Clone the registered state only when the preparation future is polled."
    )]
    async fn prepare_first(
        &mut self,
        _role: &usize,
    ) -> WorkerPreparationStart<PoolWorker<A>, ImmediateStartup, Never, Never> {
        WorkerPreparationStart::Submitted(self.submission())
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Clone the registered state only when the preparation future is polled."
    )]
    async fn prepare_next(
        &mut self,
        _role: &usize,
    ) -> Result<WorkerSubmission<PoolWorker<A>, ImmediateStartup>, Never> {
        Ok(self.submission())
    }
}

/// What a [`PoolWorker`] sends in one turn: its answer, in front of the
/// completion report. The runtime interprets the inner lane first, so the
/// completion reaches the pool before the answer publishes.
type PoolWorkerSends<A> = SendLayer<
    InterpreterRequests<ActorAnswer<A>>,
    InterpreterRequests<ReportToParent<Completion<()>>>,
>;

impl<A: MethodCalls> BehaviorBase for PoolWorker<A> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<A: MethodCalls> Behavior for PoolWorker<A> {
    type Protocol = MessageProtocol<MailAddr, Assignment<PoolJob<A::Call>>>;
    type Event = EventLayer<ActorContinuation<A>, User<MailAddr, Assignment<PoolJob<A::Call>>>>;
    type Sends = PoolWorkerSends<A>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let answer = match event {
            EventLayer::Owned(continuation) => {
                debug_assert!(
                    self.pending_continuations > 0,
                    "pool continuation arrived with zero pending continuations"
                );
                self.pending_continuations = self.pending_continuations.saturating_sub(1);
                continuation.apply(&mut self.state)
            }
            EventLayer::Inner(assigned) => {
                debug_assert!(
                    self.in_flight.is_none(),
                    "pool worker received a new assignment while an assignment was in flight"
                );
                debug_assert_eq!(
                    self.pending_continuations, 0,
                    "pool worker received a new assignment with unfinished continuations"
                );
                let assignment = assigned.message;
                let answer = assignment
                    .payload()
                    .take_call()
                    .map_or_else(ActorAnswer::deferred, |call| self.state.answer(call));
                self.in_flight = Some(assignment);
                self.pending_continuations = 0;
                answer
            }
        };
        self.pending_continuations = self
            .pending_continuations
            .saturating_add(answer.spawned_continuations());
        let mut actions = Actions::cont();
        if self.pending_continuations == 0
            && let Some(assignment) = self.in_flight.take()
        {
            actions = actions.with_send(assignment.complete(()));
        }
        Ok(actions.with_send(answer))
    }
}

type PoolOutcome<Call> = FifoOutcome<usize, PoolJob<Call>, ()>;
type PoolCommand<Call> = FifoCommand<MailAddr, usize, PoolJob<Call>, (), ExactReplies>;
type PoolOf<A> = RecordedPool<
    FifoPool<
        usize,
        PoolWorker<A>,
        ImmediateStartup,
        RestartPoolWorker<A>,
        Infallible,
        PoolJob<<A as MethodCalls>::Call>,
        (),
        ExactReplies,
        WorkerLifecycleRoute,
    >,
>;

/// The pool's one customer: settles the call each outcome names.
///
/// One long-lived customer outlives every caller, so a caller that leaves
/// mid-call never leaves the pool an outcome it cannot deliver.
pub(crate) struct PoolOutcomes<Call> {
    signs: Arc<PoolVitalSigns>,
    calls: PhantomData<fn(Call)>,
}

impl<Call> PoolOutcomes<Call> {
    const fn new(signs: Arc<PoolVitalSigns>) -> Self {
        Self {
            signs,
            calls: PhantomData,
        }
    }
}

impl<Call: Send + 'static> BehaviorBase for PoolOutcomes<Call> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Call: Send + 'static> Behavior for PoolOutcomes<Call> {
    // The pool addresses its customer by this exact protocol.
    type Protocol = MessageProtocol<MailAddr, PoolOutcome<Call>>;
    type Event = User<MailAddr, PoolOutcome<Call>>;
    type Sends = InterpreterRequests<Answer>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::send(InterpreterRequests::one(Answer::publishing(
            Settlement {
                outcome: event.message,
                signs: Arc::clone(&self.signs),
            },
        ))))
    }
}

/// One outcome whose call the interpreter settles outside the transition.
struct Settlement<Call> {
    outcome: PoolOutcome<Call>,
    signs: Arc<PoolVitalSigns>,
}

impl<Call: Send + 'static> SyncPublish for Settlement<Call> {
    fn publish(self) {
        settle(self.outcome, &self.signs);
    }
}

/// Publish the refusal or unread release one outcome names, and count it.
fn settle<Call: Send + 'static>(outcome: PoolOutcome<Call>, signs: &PoolVitalSigns) {
    match outcome.kind() {
        // Queued: nothing to settle yet. Completed: the worker already
        // published the method's answer on its own interpreter lane.
        FifoOutcomeKind::Accepted | FifoOutcomeKind::Completed => {}
        FifoOutcomeKind::Rejected => {
            signs.rejected.record();
            if let Ok((_submission, job, reason)) = outcome.into_rejected() {
                job.refuse(LocalCallError::Refused(reason));
            }
        }
        FifoOutcomeKind::ReturnedQueued => {
            signs.returned.record();
            if let Ok((_id, job, reason)) = outcome.into_returned_queued() {
                job.refuse(LocalCallError::Returned(reason));
            }
        }
        FifoOutcomeKind::ReturnedAssigned => {
            signs.returned.record();
            if let Ok((_id, job, _reason)) = outcome.into_returned_assigned() {
                job.settle_returned_assignment();
            }
        }
    }
}

/// Settle the outcomes the customer retired without reading, so a call the
/// stopping pool returned still reports why.
fn settle_unread_outcomes<Call: Send + 'static>(
    unread: &mut Vec<User<MailAddr, PoolOutcome<Call>>>,
    signs: &PoolVitalSigns,
) {
    let mut first_panic = None;
    for outcome in unread.drain(..) {
        if let Err(panic) = catch_unwind(AssertUnwindSafe(|| settle(outcome.message, signs)))
            && first_panic.is_none()
        {
            first_panic = Some(panic);
        }
    }
    if let Some(panic) = first_panic {
        resume_unwind(panic);
    }
}

/// Answer every submission the pool retired without reading as unread.
#[expect(
    clippy::ptr_arg,
    reason = "every unread-mailbox hook shares one signature; the outcome settler drains its vector"
)]
fn settle_unread_submissions<A: MethodCalls>(
    unread: &mut Vec<User<MailAddr, PoolCommand<A::Call>>>,
) {
    for command in unread.iter() {
        if let FifoCommand::Submit { payload, .. } = &command.message {
            payload.settle_unread::<A>();
        }
    }
}

/// Where a pooled actor's client submits its calls.
pub(crate) struct PoolRoute<Call> {
    pool: EstablishedRecipient<MessageProtocol<MailAddr, PoolCommand<Call>>>,
    outcomes: EstablishedRecipient<MessageProtocol<MailAddr, PoolOutcome<Call>>>,
    overload: OverloadPolicy,
    signs: Arc<PoolVitalSigns>,
}

impl<Call> Clone for PoolRoute<Call> {
    fn clone(&self) -> Self {
        Self {
            pool: self.pool.clone(),
            outcomes: self.outcomes.clone(),
            overload: self.overload,
            signs: Arc::clone(&self.signs),
        }
    }
}

impl<Call: Send + 'static> PoolRoute<Call> {
    /// Admit `call` into the pool's mailbox, waiting for room unless the
    /// pool sheds on overload.
    ///
    /// `refusal` is answered when the pool returns the call unrun.
    pub(crate) async fn submit(
        &self,
        origin: MailAddr,
        call: Call,
        refusal: Reply<LocalCallError>,
    ) -> Result<(), LocalCallError> {
        match self.overload {
            OverloadPolicy::Shed => self
                .try_submit(origin, call, refusal)
                .map_err(LocalTrySendError::shed),
            OverloadPolicy::WaitForMailbox => {
                let job = PoolJob::new(call, refusal);
                let submission =
                    FifoCommand::submit(SubmissionId::new(0), job, self.outcomes.clone());
                self.pool
                    .send_from(origin, submission)
                    .await
                    .map_err(closed)
            }
        }
    }

    /// Admit `call` into the pool's mailbox only if it has room now.
    pub(crate) fn try_submit(
        &self,
        origin: MailAddr,
        call: Call,
        refusal: Reply<LocalCallError>,
    ) -> Result<(), LocalTrySendError<Call>> {
        let job = PoolJob::new(call, refusal);
        let submission =
            FifoCommand::submit(SubmissionId::new(0), job.clone(), self.outcomes.clone());
        try_send_from(&self.pool, origin, submission)
            .map_err(|refused| job.recover(&refused))
            .inspect_err(|refused| self.signs.count_full(refused))
    }
}

impl<A> StartRegistration for Pooled<A>
where
    A: MethodCalls + RegisteredActor + Clone,
    ProtocolOf<A>: Protocol<Msg = A::Call>,
    PoolOf<A>: LaunchOn<AppSpaces>
        + ShutdownLane<Outermost>
        + Behavior<Protocol = MessageProtocol<MailAddr, PoolCommand<A::Call>>>,
    MessageProtocol<MailAddr, PoolCommand<A::Call>>: Protocol<Msg = PoolCommand<A::Call>>,
{
    type Actor = A;

    fn check(&self) -> Result<(), StartupRefusal> {
        if self.workers == 0 {
            return Err(StartupRefusal::NoWorkers {
                actor: actor_name::<A>(),
            });
        }
        Ok(())
    }

    async fn start(self, custody: &mut Custody) -> Result<Started<A>, StartupRefusal> {
        let actor = actor_name::<A>();
        let Self {
            state,
            workers,
            backlog,
            recovery,
            overload,
        } = self;
        let startup =
            StartupLimit::new(workers).map_err(|_zero| StartupRefusal::NoWorkers { actor })?;
        let Ok(roles) = OrderedRoles::new(0, 1..workers) else {
            unreachable!("consecutive integers are distinct worker roles")
        };
        let backlog = overload.backlog(backlog, workers, custody.host());
        let host = overload.host(custody.host(), workers.checked_add(backlog));
        let recovery = match recovery {
            Some(limit) => PoolRecovery::permanent(
                RestartPoolWorker::new(state.clone()),
                RecoveryPolicy {
                    limit,
                    delay: RestartRelease::immediate(),
                    failure: PoolFailureReaction::StopPool,
                },
            ),
            None => PoolRecovery::Temporary {
                failure: PoolFailureReaction::RetireRole,
            },
        };
        let built = queue::new(
            move |_role: &usize| WorkerSubmission::immediate(PoolWorker::new(state.clone())),
            roles,
            queue::Config {
                startup,
                recovery,
                backlog: BacklogCapacity::new(backlog),
                // A call is answered at most once: never run it twice.
                interruption: Interruption::Fail,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::terminate(),
            },
        )
        .publish_lifecycle(unrouted_worker_lifecycle())
        .build();
        let signs = Arc::new(PoolVitalSigns::default());
        let pool: PoolOf<A> = match built {
            Ok(pool) => SettledSupervisor::new(pool, Arc::clone(&signs)),
            Err(rejected) => match rejected.workers.reason {},
        };
        let unread_signs = Arc::clone(&signs);
        // The customer starts first so it retires after the pool and
        // settles the calls the stopping pool returns.
        let outcomes = start_root_with_host::<_, _, Outermost>(
            actor_name::<PoolOutcomes<A::Call>>(),
            StopOnShutdown::new(PoolOutcomes::new(Arc::clone(&signs))),
            Arc::clone(&host.spaces),
            Box::new(move |unread| settle_unread_outcomes::<A::Call>(unread, &unread_signs)),
            &host,
        )
        .await
        .map_err(|refusal| refusal.of(actor))?;
        let route_outcomes = outcomes.endpoint.established_recipient();
        custody.track(
            outcomes
                .running
                .reported_as(NodeVitalSigns::Plain(ActorNodeKind::OutcomeSettler)),
        );
        let root = start_root_with_host::<_, _, Outermost>(
            actor,
            pool,
            Arc::clone(&host.spaces),
            Box::new(settle_unread_submissions::<A>),
            &host,
        )
        .await
        .map_err(|refusal| refusal.of(actor))?;
        let route = PoolRoute {
            pool: root.endpoint.established_recipient(),
            outcomes: route_outcomes,
            overload,
            signs: Arc::clone(&signs),
        };
        let client = LocalClient::<A>::pooled(route, custody.host().allocations.clone());
        let termination = root.endpoint.termination_observation();
        custody.track(root.running.reported_as(NodeVitalSigns::Pool {
            kind: ActorNodeKind::Pool { workers, backlog },
            signs,
        }));
        Ok(Started {
            client: client.into(),
            termination,
        })
    }
}
