//! Several copies of one method actor behind a bounded FIFO queue.

use core::convert::Infallible;
use core::future::Future;
use core::hash::{BuildHasher, Hash};
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::sync::Arc;
use std::time::Instant;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EstablishedRecipient,
    InterpreterRequests, MessageProtocol, Never, NoBirths, Protocol, User,
};
use behavior_actors::StopOnShutdown;
use behavior_actors::composition::replies::ExactReplies;
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::queue::{self, FifoCommand, FifoOutcome, FifoOutcomeKind, FifoPool};
use behavior_actors::pool::{
    Admission, BacklogCapacity, FailOnInterruption, FlowId, PoolFailureReaction, PoolRecovery,
    QueueDwell, RecoveryPolicy, SubmissionId, ZeroDwell,
};
use behavior_actors::routing::RatePolicy;
use behavior_actors::worker::{
    ImmediateStartup, OrderedRoles, RestartLimit, RestartRelease, StartupLimit, WorkerSubmission,
};
use communication::{TrySendError, UserPriority};
use foldhash::fast::RandomState;

use super::actor::{
    FlowCalls, LocalCallError, LocalClient, LocalTrySendError, MessageOf, MethodCalls, ProtocolOf,
    RegisteredActor, takes_single_calls,
};
use super::answer::{Answer, SyncPublish};
use super::custody::NodeVitalSigns;
use super::inspect::ActorNodeKind;
use super::pool_job::{
    PoolJob, PoolRefusal, PoolTicket, PoolWorker, RestartPoolWorker, settle_each,
};
use super::pool_lifecycle::{
    PoolObserver, RecordedPool, WorkerLifecycleRoute, unrouted_worker_lifecycle,
};
use super::rate_limited::{FlowOf, RateLimited};
use super::registration::{ActorRegistration, StartRegistration, Started, StartupRefusal};
use super::root::{LaunchOn, Outermost, RootHost, ShutdownLane, start_root_with_host};
use super::routed::{AttemptTarget, CallSubmission, RoutedSubmission, RoutedTarget};
use super::supervision::{SettledSupervisor, Supervised};
use super::vital_signs::PoolVitalSigns;
use super::{Custody, actor_name};
use crate::address::MailAddr;
use crate::interface::exact_endpoint;
use crate::local::mailbox::MailboxCapacity;
use crate::local::reply::Reply;
use crate::observe::Observation;
use crate::termination::Termination;
use crate::topology::AppSpaces;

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
    max_queue_dwell: Option<Duration>,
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
            max_queue_dwell: None,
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

    pub(crate) const fn overload_policy(&self) -> OverloadPolicy {
        self.overload
    }

    /// Return a call that waited in the pool longer than `limit` instead of
    /// running it.
    ///
    /// The wait counts from the caller's submission, so it includes the
    /// pool's own mailbox. The call fails with [`LocalCallError::Returned`]
    /// (`DwellExceeded`), which proves its method never ran and is an
    /// overload. A zero `limit` is refused when the application starts.
    #[must_use]
    pub const fn max_queue_dwell(mut self, limit: Duration) -> Self {
        self.max_queue_dwell = Some(limit);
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

type PoolOutcome<Call, Ticket> = FifoOutcome<usize, PoolJob<Call, Ticket>, ()>;
type PoolCommand<Call, Ticket> =
    FifoCommand<MailAddr, usize, PoolJob<Call, Ticket>, (), ExactReplies>;
/// The pool that runs `A`'s calls, each accompanied by a `Ticket`.
pub(crate) type PoolOf<A, Ticket> = RecordedPool<
    FifoPool<
        usize,
        PoolWorker<A, Ticket>,
        ImmediateStartup,
        RestartPoolWorker<A>,
        Infallible,
        PoolJob<<A as MethodCalls>::Call, Ticket>,
        (),
        ExactReplies,
        FailOnInterruption,
        WorkerLifecycleRoute,
    >,
>;

/// The protocol [`PoolOf`] receives.
pub(crate) type PoolProtocol<Call, Ticket> = MessageProtocol<MailAddr, PoolCommand<Call, Ticket>>;

/// The pool's one customer: settles the call each outcome names.
///
/// One long-lived customer outlives every caller, so a caller that leaves
/// mid-call never leaves the pool an outcome it cannot deliver.
pub(crate) struct PoolOutcomes<Call, Ticket> {
    signs: Arc<PoolVitalSigns>,
    calls: PhantomData<fn(Call, Ticket)>,
}

impl<Call, Ticket> PoolOutcomes<Call, Ticket> {
    const fn new(signs: Arc<PoolVitalSigns>) -> Self {
        Self {
            signs,
            calls: PhantomData,
        }
    }
}

impl<Call: Send + 'static, Ticket: PoolTicket> BehaviorBase for PoolOutcomes<Call, Ticket> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Call: Send + 'static, Ticket: PoolTicket> Behavior for PoolOutcomes<Call, Ticket> {
    // The pool addresses its customer by this exact protocol.
    type Protocol = MessageProtocol<MailAddr, PoolOutcome<Call, Ticket>>;
    type Event = User<MailAddr, PoolOutcome<Call, Ticket>>;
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
struct Settlement<Call, Ticket: PoolTicket> {
    outcome: PoolOutcome<Call, Ticket>,
    signs: Arc<PoolVitalSigns>,
}

impl<Call: Send + 'static, Ticket: PoolTicket> SyncPublish for Settlement<Call, Ticket> {
    fn publish(self) {
        settle(self.outcome, &self.signs);
    }
}

/// Publish the refusal or unread release one outcome names, and count it.
fn settle<Call: Send + 'static, Ticket: PoolTicket>(
    outcome: PoolOutcome<Call, Ticket>,
    signs: &PoolVitalSigns,
) {
    match outcome.kind() {
        // Accepted: nothing to settle yet. Completed: the worker already
        // published the method's answer on its own interpreter lane.
        // AssignedFailed: the call was in the worker's hands and dropped with
        // it, which answered its caller as unanswered.
        FifoOutcomeKind::Accepted
        | FifoOutcomeKind::Completed
        | FifoOutcomeKind::AssignedFailed => {}
        FifoOutcomeKind::Rejected => {
            signs.rejected.record();
            if let Ok((_submission, job, reason)) = outcome.into_rejected() {
                job.refuse(PoolRefusal::Refused(reason));
            }
        }
        FifoOutcomeKind::ReturnedQueued => {
            signs.returned.record();
            if let Ok((_id, job, reason)) = outcome.into_returned_queued() {
                job.refuse(PoolRefusal::Returned(reason));
            }
        }
        FifoOutcomeKind::ReturnedAssigned => {
            signs.returned.record();
            if let Ok((_id, job, _reason)) = outcome.into_returned_assigned() {
                job.refuse(PoolRefusal::Unread);
            }
        }
    }
}

/// The job of a submission the pool's mailbox gave back.
fn submitted_job<Call, Ticket: PoolTicket>(
    command: PoolCommand<Call, Ticket>,
) -> PoolJob<Call, Ticket> {
    match command {
        FifoCommand::Submit { payload, .. } => Some(payload),
        _ => None,
    }
    .expect("a mailbox returns the submission it was given")
}

/// Where a pooled actor's client submits its calls.
pub(crate) struct PoolRoute<Call, Ticket: PoolTicket = Reply<LocalCallError>> {
    pool: EstablishedRecipient<PoolProtocol<Call, Ticket>>,
    outcomes: EstablishedRecipient<MessageProtocol<MailAddr, PoolOutcome<Call, Ticket>>>,
    overload: OverloadPolicy,
    signs: Arc<PoolVitalSigns>,
}

impl<Call, Ticket: PoolTicket> Clone for PoolRoute<Call, Ticket> {
    fn clone(&self) -> Self {
        Self {
            pool: self.pool.clone(),
            outcomes: self.outcomes.clone(),
            overload: self.overload,
            signs: Arc::clone(&self.signs),
        }
    }
}

/// Where and as what one job enters the pool's mailbox.
#[derive(Clone, Copy)]
pub(crate) struct PoolEntry {
    pub(crate) origin: MailAddr,
    pub(crate) priority: UserPriority,
    /// The jobs it takes turns with; one flow keeps its own order.
    pub(crate) flow: FlowId,
}

impl<Call: Send + 'static, Ticket: PoolTicket> PoolRoute<Call, Ticket> {
    fn command(&self, job: PoolJob<Call, Ticket>, flow: FlowId) -> PoolCommand<Call, Ticket> {
        // The pool subtracts this from the clock its own reports are stamped
        // with, which is the standard monotonic clock.
        let admission = Admission {
            submitted_at: Instant::now(),
            flow,
        };
        FifoCommand::submit(SubmissionId::new(0), job, self.outcomes.clone(), admission)
    }

    /// Admit `job` into the pool's mailbox, waiting for room unless the pool
    /// sheds on overload. A job the mailbox refused is refused here.
    ///
    /// Returns why the mailbox refused the job, if it did.
    pub(crate) async fn admit(
        &self,
        entry: PoolEntry,
        job: PoolJob<Call, Ticket>,
    ) -> Result<(), PoolRefusal> {
        let command = self.command(job, entry.flow);
        let pool = exact_endpoint(&self.pool);
        let (refused, refusal) = match self.overload {
            OverloadPolicy::WaitForMailbox => {
                match pool.send_at(entry.priority, entry.origin, command).await {
                    Ok(()) => return Ok(()),
                    Err(refused) => (refused.into_message(), PoolRefusal::Closed),
                }
            }
            OverloadPolicy::Shed => match pool.try_send_at(entry.priority, entry.origin, command) {
                Ok(()) => return Ok(()),
                Err(TrySendError::Closed(refused)) => (refused, PoolRefusal::Closed),
                Err(TrySendError::Full(refused)) => {
                    self.signs.rejected.record();
                    (refused, PoolRefusal::Full)
                }
            },
        };
        submitted_job(refused).refuse(refusal);
        Err(refusal)
    }

    /// Admit `job` into the pool's mailbox only if it has room now.
    fn try_admit(
        &self,
        entry: PoolEntry,
        job: PoolJob<Call, Ticket>,
    ) -> Result<(), LocalTrySendError<Call>> {
        let command = self.command(job, entry.flow);
        exact_endpoint(&self.pool)
            .try_send_at(entry.priority, entry.origin, command)
            .map_err(|refused| {
                LocalTrySendError::from(refused)
                    .map_message(|command| submitted_job(command).into_call())
            })
            .inspect_err(|refused| self.signs.count_full(refused))
    }
}

impl<Call: Send + 'static> PoolRoute<Call> {
    /// Admit a call into the pool's mailbox, waiting for room unless the
    /// pool sheds on overload.
    pub(crate) async fn submit(
        &self,
        submission: CallSubmission<Call>,
    ) -> Result<(), LocalCallError> {
        self.submit_in(FlowId::SHARED, submission).await
    }

    /// Admit a call into the pool's mailbox only if it has room now.
    pub(crate) fn try_submit(
        &self,
        submission: CallSubmission<Call>,
    ) -> Result<(), LocalTrySendError<Call>> {
        self.try_submit_in(FlowId::SHARED, submission)
    }

    /// Submit a call that takes turns with the calls of other flows.
    async fn submit_in(
        &self,
        flow: FlowId,
        submission: CallSubmission<Call>,
    ) -> Result<(), LocalCallError> {
        let (entry, job) = enter(flow, submission);
        self.admit(entry, job).await.map_err(LocalCallError::from)
    }

    fn try_submit_in(
        &self,
        flow: FlowId,
        submission: CallSubmission<Call>,
    ) -> Result<(), LocalTrySendError<Call>> {
        let (entry, job) = enter(flow, submission);
        self.try_admit(entry, job)
    }
}

fn enter<Call>(
    flow: FlowId,
    submission: CallSubmission<Call>,
) -> (PoolEntry, PoolJob<Call, Reply<LocalCallError>>) {
    let CallSubmission {
        origin,
        priority,
        call,
        refusal,
    } = submission;
    (
        PoolEntry {
            origin,
            priority,
            flow,
        },
        PoolJob::new(call, refusal),
    )
}

/// One started pool: where its calls go and when it ends.
pub(crate) struct StartedPool<Call, Ticket: PoolTicket> {
    pub(crate) route: PoolRoute<Call, Ticket>,
    pub(crate) termination: Observation<Termination<MailAddr>>,
}

/// The pools `Ticket` can accompany `A`'s calls through.
pub(crate) trait LaunchPool<Ticket: PoolTicket>:
    MethodCalls + RegisteredActor + Clone
{
    /// Start the pool `plan` describes and the actor that settles its
    /// outcomes.
    fn launch(
        plan: Pooled<Self>,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<StartedPool<Self::Call, Ticket>, StartupRefusal>> + Send + '_;
}

impl<A, Ticket> LaunchPool<Ticket> for A
where
    A: MethodCalls + RegisteredActor + Clone,
    Ticket: PoolTicket,
    PoolOf<A, Ticket>: LaunchOn<AppSpaces>
        + ShutdownLane<Outermost>
        + Behavior<Protocol = PoolProtocol<A::Call, Ticket>>,
    PoolProtocol<A::Call, Ticket>: Protocol<Msg = PoolCommand<A::Call, Ticket>>,
{
    async fn launch(
        plan: Pooled<A>,
        custody: &mut Custody,
    ) -> Result<StartedPool<A::Call, Ticket>, StartupRefusal> {
        let actor = actor_name::<A>();
        let worker_count = plan.worker_count()?;
        let dwell = plan.dwell()?;
        let Pooled {
            state,
            workers,
            backlog,
            recovery,
            overload,
            max_queue_dwell: _,
        } = plan;
        let startup =
            StartupLimit::new(workers).map_err(|_zero| StartupRefusal::NoWorkers { actor })?;
        let backlog = overload.backlog(backlog, workers, custody.host());
        let host = overload.host(custody.host(), workers.checked_add(backlog));
        let recovery = pool_recovery(recovery, &state);
        let built = queue::new(
            move |_role: &usize| WorkerSubmission::immediate(PoolWorker::new(state.clone())),
            OrderedRoles::consecutive(worker_count),
            queue::Config {
                startup,
                recovery,
                backlog: BacklogCapacity::new(backlog),
                dwell,
                // A call is answered at most once: never run it twice.
                interruption: FailOnInterruption,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::terminate(),
            },
        )
        .publish_lifecycle(unrouted_worker_lifecycle())
        .build();
        let signs = Arc::new(PoolVitalSigns::default());
        let pool: PoolOf<A, Ticket> = match built {
            Ok(pool) => SettledSupervisor::new(pool, PoolObserver::new(Arc::clone(&signs))),
            Err(rejected) => match rejected.workers.reason {},
        };
        let unread_signs = Arc::clone(&signs);
        // The customer starts first so it retires after the pool and
        // settles the calls the stopping pool returns.
        let outcomes = start_root_with_host::<_, _, Outermost>(
            actor_name::<PoolOutcomes<A::Call, Ticket>>(),
            StopOnShutdown::new(PoolOutcomes::new(Arc::clone(&signs))),
            Arc::clone(&host.spaces),
            move |unread| {
                settle_each(unread.drain(..), |outcome| {
                    settle::<A::Call, Ticket>(outcome.message, &unread_signs);
                });
            },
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
            settle_unread_submissions::<A::Call, Ticket>,
            &host.with_lanes(A::MAILBOX_LANES),
        )
        .await
        .map_err(|refusal| refusal.of(actor))?;
        let route = PoolRoute {
            pool: root.endpoint.established_recipient(),
            outcomes: route_outcomes,
            overload,
            signs: Arc::clone(&signs),
        };
        let termination = root.endpoint.termination_observation();
        custody.track(root.running.reported_as(NodeVitalSigns::Pool {
            kind: ActorNodeKind::Pool { workers, backlog },
            signs,
        }));
        Ok(StartedPool { route, termination })
    }
}

/// Answer every submission the pool retired without reading as unread.
fn settle_unread_submissions<Call, Ticket: PoolTicket>(
    unread: &mut Vec<User<MailAddr, PoolCommand<Call, Ticket>>>,
) {
    settle_each(unread.drain(..), |command| {
        if let FifoCommand::Submit { payload, .. } = command.message {
            payload.refuse(PoolRefusal::Unread);
        }
    });
}

/// Restart workers from a clone of `state` within `limit`, or let a failed
/// worker retire.
pub(crate) fn pool_recovery<A: Clone>(
    limit: Option<RestartLimit>,
    state: &A,
) -> PoolRecovery<RestartPoolWorker<A>> {
    match limit {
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
    }
}

/// The pool's dwell limit, or the refusal of a zero one.
pub(crate) fn queue_dwell(
    limit: Option<Duration>,
    actor: &'static str,
) -> Result<Option<QueueDwell>, StartupRefusal> {
    limit
        .map(QueueDwell::new)
        .transpose()
        .map_err(|ZeroDwell| StartupRefusal::ZeroQueueDwell { actor })
}

impl<A: 'static> Pooled<A> {
    fn worker_count(&self) -> Result<NonZeroUsize, StartupRefusal> {
        NonZeroUsize::new(self.workers).ok_or_else(|| StartupRefusal::NoWorkers {
            actor: actor_name::<A>(),
        })
    }

    fn dwell(&self) -> Result<Option<QueueDwell>, StartupRefusal> {
        queue_dwell(self.max_queue_dwell, actor_name::<A>())
    }

    /// Refuse a pool that cannot start, before anything starts.
    pub(crate) fn check_startable(&self) -> Result<(), StartupRefusal> {
        self.worker_count()?;
        self.dwell().map(|_limit| ())
    }
}

impl<A> ActorRegistration for Pooled<A>
where
    A: LaunchPool<Reply<LocalCallError>>,
    ProtocolOf<A>: Protocol<Msg = A::Call>,
{
    type Actor = A;
}

impl<A> StartRegistration for Pooled<A>
where
    A: LaunchPool<Reply<LocalCallError>>,
    ProtocolOf<A>: Protocol<Msg = A::Call>,
{
    fn check(&self) -> Result<(), StartupRefusal> {
        self.check_startable()
    }

    async fn start(self, custody: &mut Custody) -> Result<Started<A>, StartupRefusal> {
        const { takes_single_calls::<A>() };
        let StartedPool { route, termination } = A::launch(self, custody).await?;
        let client = LocalClient::<A>::pooled(route, custody.host().allocations.clone());
        Ok(Started {
            client: client.into(),
            termination,
        })
    }
}

/// A [`Pooled`] actor whose waiting calls take turns by flow, built by
/// [`Pooled::fair`] and [`Pooled::fair_by`].
///
/// Calls of one flow stay in order. A flow with many waiting calls delays
/// another flow by at most one of its calls per turn.
#[derive(Clone, Debug)]
pub struct FairPooled<Actor, Select> {
    pool: Pooled<Actor>,
    flow: Select,
}

impl<Actor> Pooled<Actor> {
    /// Serve callers round-robin by flow instead of strict arrival order.
    /// Calls of one flow stay in order.
    ///
    /// `flow` names the flow of each call: a tenant, a session, a user.
    /// Two flows whose hashes collide share one turn.
    #[must_use]
    pub const fn fair_by<Flow, Select>(self, flow: Select) -> FairPooled<Actor, Select>
    where
        Actor: RegisteredActor,
        Flow: Hash + 'static,
        Select: Fn(&MessageOf<Actor>) -> Flow + Send + Sync + 'static,
    {
        FairPooled { pool: self, flow }
    }

    /// Serve callers round-robin by the flow their calls name; see
    /// [`FlowCalls`] and [`fair_by`](Self::fair_by).
    #[must_use]
    pub const fn fair(self) -> FairPooled<Actor, FlowOf<Actor>>
    where
        Actor: FlowCalls,
    {
        self.fair_by(Actor::flow)
    }

    /// Admit at most `policy` calls per partition of `partition` and refuse
    /// the rest at once; see [`RateLimited`].
    #[must_use]
    pub const fn rate_limited_by<Part, Select>(
        self,
        policy: RatePolicy,
        partition: Select,
    ) -> RateLimited<Self, Select>
    where
        Actor: RegisteredActor,
        Part: Clone + Eq + Hash + Send + 'static,
        Select: Fn(&MessageOf<Actor>) -> Part + Send + Sync + 'static,
    {
        RateLimited::new(self, policy, partition)
    }

    /// Admit at most `policy` calls per flow of the actor and refuse the rest
    /// at once; see [`FlowCalls`] and [`RateLimited`].
    #[must_use]
    pub const fn rate_limited(self, policy: RatePolicy) -> RateLimited<Self, FlowOf<Actor>>
    where
        Actor: FlowCalls,
    {
        self.rate_limited_by(policy, Actor::flow)
    }
}

impl<A, Flow, Select> ActorRegistration for FairPooled<A, Select>
where
    A: LaunchPool<Reply<LocalCallError>>,
    ProtocolOf<A>: Protocol<Msg = A::Call>,
    Flow: Hash + 'static,
    Select: Fn(&A::Call) -> Flow + Send + Sync + 'static,
{
    type Actor = A;
}

impl<A, Flow, Select> StartRegistration for FairPooled<A, Select>
where
    A: LaunchPool<Reply<LocalCallError>>,
    ProtocolOf<A>: Protocol<Msg = A::Call>,
    Flow: Hash + 'static,
    Select: Fn(&A::Call) -> Flow + Send + Sync + 'static,
{
    fn check(&self) -> Result<(), StartupRefusal> {
        self.pool.check_startable()
    }

    async fn start(self, custody: &mut Custody) -> Result<Started<A>, StartupRefusal> {
        const { takes_single_calls::<A>() };
        let Self { pool, flow } = self;
        let StartedPool { route, termination } = A::launch(pool, custody).await?;
        let route = FairRoute {
            route,
            flow,
            hasher: RandomState::default(),
        };
        let client = LocalClient::<A>::routed(route, custody.host().allocations.clone());
        Ok(Started {
            client: client.into(),
            termination,
        })
    }
}

/// A [`PoolRoute`] that names each call's flow as it submits it.
struct FairRoute<Call, Select> {
    route: PoolRoute<Call>,
    flow: Select,
    // Seeded per pool: whoever chooses flow values cannot choose collisions.
    hasher: RandomState,
}

impl<Call, Select> FairRoute<Call, Select> {
    fn flow<Flow: Hash>(&self, call: &Call) -> FlowId
    where
        Select: Fn(&Call) -> Flow,
    {
        FlowId::new(self.hasher.hash_one((self.flow)(call)))
    }
}

impl<Call, Flow, Select> RoutedTarget<Call> for FairRoute<Call, Select>
where
    Call: Send + 'static,
    Flow: Hash,
    Select: Fn(&Call) -> Flow + Send + Sync + 'static,
{
    fn submit(&self, submission: CallSubmission<Call>) -> RoutedSubmission<'_> {
        let flow = self.flow(&submission.call);
        Box::pin(self.route.submit_in(flow, submission))
    }
}

impl<Call, Flow, Select> AttemptTarget<Call> for FairRoute<Call, Select>
where
    Call: Send + 'static,
    Flow: Hash,
    Select: Fn(&Call) -> Flow + Send + Sync + 'static,
{
    fn try_submit(&self, submission: CallSubmission<Call>) -> Result<(), LocalTrySendError<Call>> {
        let flow = self.flow(&submission.call);
        self.route.try_submit_in(flow, submission)
    }
}
