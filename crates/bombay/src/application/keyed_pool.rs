//! Several copies of one method actor behind per-worker queues with
//! generation-exact affinity for a bounded keyspace.

use core::any::type_name;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::hash::{BuildHasher, Hash};
use core::marker::PhantomData;
use core::num::{NonZeroU64, NonZeroUsize};
use core::time::Duration;
use std::sync::Arc;
use std::time::Instant;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EstablishedRecipient, Here, Inside,
    InterpreterRequests, MessageProtocol, Never, NoBirths, Protocol, User,
};
use behavior_actors::StopOnShutdown;
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
pub use behavior_actors::pool::router::KeyRetentionPolicy;
use behavior_actors::pool::router::{
    self, BindingCapacity, KeyedCommand, KeyedOutcome, KeyedPool, SelectRole,
};
use behavior_actors::pool::{
    Admission, BacklogCapacity, FailOnInterruption, QueueDwell, SubmissionId,
};
use behavior_actors::routing::RatePolicy;
use behavior_actors::worker::{
    ImmediateStartup, OrderedRoles, RestartLimit, StartupLimit, WorkerSubmission,
};
use foldhash::fast::RandomState;

use super::actor::{
    ActorRef, FlowCalls, LocalCallError, LocalClient, LocalTrySendError, MessageOf, MethodCalls,
    ProtocolOf, RegisteredActor, closed,
};
use super::answer::{Answer, SyncPublish};
use super::custody::NodeVitalSigns;
use super::identity::ApplicationIdentity;
use super::inspect::ActorNodeKind;
use super::pool::{OverloadPolicy, pool_recovery, queue_dwell};
use super::pool_job::{PoolJob, PoolRefusal, PoolWorker, RestartPoolWorker, settle_each};
use super::pool_lifecycle::{RecordedPool, WorkerLifecycleRoute, unrouted_worker_lifecycle};
use super::rate_limited::{FlowOf, Gated, RateLimit, RateLimited, RateRoute};
use super::registration::{
    Registration, RegistrationSlot, Standalone, StartEntry, StartRegistrations, StartupRefusal,
};
use super::root::{LaunchError, LaunchOn, Outermost, RootHost, ShutdownLane, start_root_with_host};
use super::routed::{AttemptTarget, CallSubmission, RoutedSubmission, RoutedTarget};
use super::supervision::{SettledSupervisor, Supervised};
use super::vital_signs::PoolVitalSigns;
use super::{AppIdentity, Custody, RunningApp, actor_name};
use crate::address::{ApplicationAddresses, MailAddr};
use crate::interface::exact_endpoint;
use crate::local::reply::Reply;
use crate::topology::AppSpaces;

/// [`Registration`] kind of a keyed worker pool.
pub enum KeyedPoolRegistration {}

/// One method actor run as several workers with per-worker bounded queues and
/// generation-exact affinity for a bounded keyspace.
///
/// Built by [`MethodCalls::keyed_workers`]. Each distinct key binds to one
/// worker role selected by hashing the key; repeated calls for that key queue
/// on its bound worker in order, and the keys waiting for one worker take
/// turns, so a busy key never delays another by more than one of its calls per
/// turn. The binding table retains at most [`Self::bindings`] distinct keys. A
/// new key evicts the key that has been idle longest
/// ([`KeyRetentionPolicy::EvictIdleLru`]), unless [`Self::retention`] selects
/// [`KeyRetentionPolicy::RejectWhenFull`].
///
/// Workers are supervised by default: a worker whose method panics is
/// replaced from a clone of the registered state behind the same
/// [`KeyedPoolRef`], allowing [`Self::DEFAULT_RESTART_LIMIT`] restarts. When a
/// worker exceeds its limit the pool stops
/// (`PoolFailureReaction::StopPool`) and
/// [`RunningApp::stopped`](crate::RunningApp::stopped) wakes. Tune the budget
/// with [`Self::restart_limit`], or call [`Self::unsupervised`] so a failed
/// worker retires and future calls for keys routed to that shard fail with
/// [`LocalCallError::KeyedRefused`](crate::LocalCallError::KeyedRefused)
/// (`RoleUnavailable`).
///
/// The pool runs as two actors: its keyed router, and the actor that settles
/// each call's outcome. A shutdown report lists both.
pub struct KeyedPooled<Actor, Key> {
    state: Actor,
    workers: usize,
    backlog: Option<usize>,
    bindings: NonZeroUsize,
    retention: KeyRetentionPolicy,
    recovery: Option<RestartLimit>,
    overload: OverloadPolicy,
    max_queue_dwell: Option<Duration>,
    keys: PhantomData<fn(Key) -> Key>,
}

impl<Actor, Key> KeyedPooled<Actor, Key> {
    /// Default maximum retained key-to-worker bindings (1024).
    pub const DEFAULT_BINDING_CAPACITY: NonZeroUsize =
        NonZeroUsize::new(1024).expect("the default binding capacity is positive");

    /// Default worker restart budget: identical to
    /// [`Supervised::DEFAULT_RESTART_LIMIT`].
    pub const DEFAULT_RESTART_LIMIT: RestartLimit = Supervised::<Actor>::DEFAULT_RESTART_LIMIT;

    pub(crate) const fn new(state: Actor, workers: usize) -> Self {
        Self {
            state,
            workers,
            backlog: None,
            bindings: Self::DEFAULT_BINDING_CAPACITY,
            retention: KeyRetentionPolicy::EvictIdleLru,
            recovery: Some(Self::DEFAULT_RESTART_LIMIT),
            overload: OverloadPolicy::WaitForMailbox,
            max_queue_dwell: None,
            keys: PhantomData,
        }
    }

    /// Bound waiting calls in *each* worker role's queue.
    ///
    /// Defaults to the application's mailbox capacity, or to one call per
    /// role once the pool [sheds on overload](Self::shed_on_full). With no
    /// backlog, a call that arrives while its role's worker is busy, still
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
    /// ran: [`LocalCallError::KeyedRefused`] when its role's backlog or the
    /// binding table is full, [`LocalCallError::Full`] when the pool's
    /// mailbox has no room. A peer calling this actor over the mesh receives
    /// the authenticated `RemoteCallError::Overloaded`.
    ///
    /// The pool sizes its mailboxes to the calls it can hold, and unless
    /// [`Self::backlog`] says otherwise one call may wait per role.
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

    /// Bound the maximum number of retained key-to-worker bindings.
    ///
    /// Defaults to [`Self::DEFAULT_BINDING_CAPACITY`]; zero is unrepresentable.
    #[must_use]
    pub const fn bindings(mut self, capacity: NonZeroUsize) -> Self {
        self.bindings = capacity;
        self
    }

    /// Select the key retention and idle-LRU eviction policy (`B4`).
    #[must_use]
    pub const fn retention(mut self, retention: KeyRetentionPolicy) -> Self {
        self.retention = retention;
        self
    }

    /// Return a call that waited in the pool longer than `limit` instead of
    /// running it.
    ///
    /// The wait counts from the caller's submission, so it includes the
    /// pool's own mailbox. The call fails with
    /// [`LocalCallError::KeyedReturned`] (`DwellExceeded`), which proves its
    /// method never ran and is an overload. A zero `limit` is refused when the
    /// application starts.
    #[must_use]
    pub const fn max_queue_dwell(mut self, limit: Duration) -> Self {
        self.max_queue_dwell = Some(limit);
        self
    }

    /// Restart failed workers from a clone of the registered state using
    /// [`Self::DEFAULT_RESTART_LIMIT`], the default
    /// (`PoolFailureReaction::StopPool`).
    #[must_use]
    pub const fn supervise(mut self) -> Self {
        self.recovery = Some(Self::DEFAULT_RESTART_LIMIT);
        self
    }

    /// Never restart failed workers: a failed worker retires and future
    /// calls for keys routed to its shard fail with
    /// [`LocalCallError::KeyedRefused`](crate::LocalCallError::KeyedRefused).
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

impl<Actor: Clone, Key> Clone for KeyedPooled<Actor, Key> {
    fn clone(&self) -> Self {
        Self {
            state: self.state.clone(),
            workers: self.workers,
            backlog: self.backlog,
            bindings: self.bindings,
            retention: self.retention,
            recovery: self.recovery,
            overload: self.overload,
            max_queue_dwell: self.max_queue_dwell,
            keys: PhantomData,
        }
    }
}

impl<Actor, Key> fmt::Debug for KeyedPooled<Actor, Key> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KeyedPooled")
            .field("actor", &type_name::<Actor>())
            .field("key", &type_name::<Key>())
            .field("workers", &self.workers)
            .field("backlog", &self.backlog)
            .field("bindings", &self.bindings)
            .field("retention", &self.retention)
            .field("recovery", &self.recovery)
            .field("overload", &self.overload)
            .field("max_queue_dwell", &self.max_queue_dwell)
            .finish_non_exhaustive()
    }
}

type KeyedJob<Call> = PoolJob<Call, Reply<LocalCallError>>;
type KeyedPoolOutcome<Key, Call> = KeyedOutcome<Key, usize, KeyedJob<Call>, ()>;
type KeyedPoolCommand<Key, Call> = KeyedCommand<MailAddr, Key, usize, KeyedJob<Call>, ()>;
type KeyedPoolOf<Actor, Key> = RecordedPool<
    KeyedPool<
        usize,
        PoolWorker<Actor, Reply<LocalCallError>>,
        ImmediateStartup,
        RestartPoolWorker<Actor>,
        RoleSelector<Key>,
        Infallible,
        Key,
        KeyedJob<<Actor as MethodCalls>::Call>,
        (),
        FailOnInterruption,
        WorkerLifecycleRoute,
    >,
>;

/// Seeded role selection for one keyed pool.
///
/// The hasher is seeded per pool, so whoever chooses keys cannot choose which
/// worker every one of them lands on.
pub(crate) struct RoleSelector<Key> {
    hasher: RandomState,
    workers: NonZeroU64,
    keys: PhantomData<fn(&Key)>,
}

impl<Key> RoleSelector<Key> {
    fn new(workers: NonZeroU64) -> Self {
        Self {
            hasher: RandomState::default(),
            workers,
            keys: PhantomData,
        }
    }
}

impl<Key: Hash> SelectRole<Key, usize> for RoleSelector<Key> {
    fn select(&self, key: &Key) -> usize {
        usize::try_from(self.hasher.hash_one(key) % self.workers).unwrap_or_else(|_wide| {
            unreachable!("a remainder is below the worker count, which came from a usize")
        })
    }
}

/// Where a keyed pool's client submits calls for any key of type `Key`.
pub(crate) struct KeyedPoolRoute<Key, Call> {
    pool: EstablishedRecipient<MessageProtocol<MailAddr, KeyedPoolCommand<Key, Call>>>,
    outcomes: EstablishedRecipient<MessageProtocol<MailAddr, KeyedPoolOutcome<Key, Call>>>,
    overload: OverloadPolicy,
    signs: Arc<PoolVitalSigns>,
    #[cfg_attr(
        not(feature = "remote"),
        allow(dead_code, reason = "read by remote .expose_keyed() responders")
    )]
    allocations: ApplicationAddresses,
}

impl<Key, Call> Clone for KeyedPoolRoute<Key, Call> {
    fn clone(&self) -> Self {
        Self {
            pool: self.pool.clone(),
            outcomes: self.outcomes.clone(),
            overload: self.overload,
            signs: Arc::clone(&self.signs),
            allocations: self.allocations.clone(),
        }
    }
}

/// The call of a submission the pool's mailbox gave back.
fn submitted_call<Key, Call>(command: KeyedPoolCommand<Key, Call>) -> Call {
    let Some(job) = command.into_payload() else {
        unreachable!("a keyed route sends submissions only, and a mailbox returns them whole")
    };
    job.into_call()
}

impl<Key, Call> KeyedPoolRoute<Key, Call>
where
    Key: Send + Sync + 'static,
    Call: Send + 'static,
{
    fn command(
        &self,
        key: Key,
        call: Call,
        refusal: Reply<LocalCallError>,
    ) -> KeyedPoolCommand<Key, Call> {
        KeyedCommand::submit(
            SubmissionId::new(0),
            key,
            PoolJob::new(call, refusal),
            self.outcomes.clone(),
            // The pool subtracts this from the clock its own reports are
            // stamped with, which is the standard monotonic clock.
            Admission::at(Instant::now()),
        )
    }

    async fn submit(
        &self,
        key: Key,
        submission: CallSubmission<Call>,
    ) -> Result<(), LocalCallError> {
        if self.overload == OverloadPolicy::Shed {
            return self
                .try_submit(key, submission)
                .map_err(LocalTrySendError::shed);
        }
        let CallSubmission {
            origin,
            priority,
            call,
            refusal,
        } = submission;
        exact_endpoint(&self.pool)
            .send_at(priority, origin, self.command(key, call, refusal))
            .await
            .map_err(closed)
    }

    fn try_submit(
        &self,
        key: Key,
        submission: CallSubmission<Call>,
    ) -> Result<(), LocalTrySendError<Call>> {
        let CallSubmission {
            origin,
            priority,
            call,
            refusal,
        } = submission;
        exact_endpoint(&self.pool)
            .try_send_at(priority, origin, self.command(key, call, refusal))
            .map_err(|refused| LocalTrySendError::from(refused).map_message(submitted_call))
            .inspect_err(|refused| self.signs.count_full(refused))
    }
}

/// One key bound to a [`KeyedPoolRoute`] for projection onto [`ActorRef`].
pub(crate) struct KeyedBinding<Key, Call> {
    route: KeyedPoolRoute<Key, Call>,
    key: Key,
}

impl<Key: Clone, Call> Clone for KeyedBinding<Key, Call> {
    fn clone(&self) -> Self {
        Self {
            route: self.route.clone(),
            key: self.key.clone(),
        }
    }
}

/// Decides which calls reach a keyed pool, whatever their key.
enum KeyedGate<Key, Call> {
    Ungated,
    RateLimited(RateRoute<Call, KeyedBinding<Key, Call>>),
}

impl<Key, Call> Clone for KeyedGate<Key, Call> {
    fn clone(&self) -> Self {
        match self {
            Self::Ungated => Self::Ungated,
            Self::RateLimited(limiter) => Self::RateLimited(limiter.clone()),
        }
    }
}

impl<Key, Call> RoutedTarget<Call> for KeyedBinding<Key, Call>
where
    Key: Clone + Send + Sync + 'static,
    Call: Send + 'static,
{
    fn submit(&self, submission: CallSubmission<Call>) -> RoutedSubmission<'_> {
        Box::pin(self.route.submit(self.key.clone(), submission))
    }
}

impl<Key, Call> AttemptTarget<Call> for KeyedBinding<Key, Call>
where
    Key: Clone + Send + Sync + 'static,
    Call: Send + 'static,
{
    fn try_submit(&self, submission: CallSubmission<Call>) -> Result<(), LocalTrySendError<Call>> {
        self.route.try_submit(self.key.clone(), submission)
    }
}

/// The keyed pool's one customer: settles the call each outcome names.
pub(crate) struct KeyedPoolOutcomes<Key, Call> {
    signs: Arc<PoolVitalSigns>,
    calls: PhantomData<fn(Key, Call)>,
}

impl<Key, Call> KeyedPoolOutcomes<Key, Call> {
    const fn new(signs: Arc<PoolVitalSigns>) -> Self {
        Self {
            signs,
            calls: PhantomData,
        }
    }
}

impl<Key: Send + 'static, Call: Send + 'static> BehaviorBase for KeyedPoolOutcomes<Key, Call> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Key: Send + 'static, Call: Send + 'static> Behavior for KeyedPoolOutcomes<Key, Call> {
    type Protocol = MessageProtocol<MailAddr, KeyedPoolOutcome<Key, Call>>;
    type Event = User<MailAddr, KeyedPoolOutcome<Key, Call>>;
    type Sends = InterpreterRequests<Answer>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::send(InterpreterRequests::one(Answer::publishing(
            KeyedSettlement {
                outcome: event.message,
                signs: Arc::clone(&self.signs),
            },
        ))))
    }
}

/// One keyed outcome whose call the interpreter settles outside the transition.
struct KeyedSettlement<Key, Call> {
    outcome: KeyedPoolOutcome<Key, Call>,
    signs: Arc<PoolVitalSigns>,
}

impl<Key: Send + 'static, Call: Send + 'static> SyncPublish for KeyedSettlement<Key, Call> {
    fn publish(self) {
        settle_keyed_outcome(self.outcome, &self.signs);
    }
}

/// Publish the refusal or unread release one keyed outcome names, and count it.
fn settle_keyed_outcome<Key: Send + 'static, Call: Send + 'static>(
    outcome: KeyedPoolOutcome<Key, Call>,
    signs: &PoolVitalSigns,
) {
    match outcome {
        // AssignedFailed: the call was in the worker's hands and dropped with
        // it, which answered its caller as unanswered.
        KeyedOutcome::Accepted { .. }
        | KeyedOutcome::Completed { .. }
        | KeyedOutcome::AssignedFailed { .. } => {}
        KeyedOutcome::Rejected {
            payload, reason, ..
        } => {
            signs.rejected.record();
            payload.refuse(PoolRefusal::KeyedRefused(reason));
        }
        KeyedOutcome::ReturnedQueued {
            payload, reason, ..
        } => {
            signs.returned.record();
            payload.refuse(PoolRefusal::KeyedReturned(reason));
        }
        KeyedOutcome::ReturnedAssigned { payload, .. } => {
            signs.returned.record();
            payload.refuse(PoolRefusal::Unread);
        }
    }
}

/// Start the actor that settles the outcomes of one keyed pool.
async fn start_outcomes<Key: Send + 'static, Call: Send + 'static>(
    host: &RootHost,
    signs: &Arc<PoolVitalSigns>,
    custody: &mut Custody,
) -> Result<EstablishedRecipient<MessageProtocol<MailAddr, KeyedPoolOutcome<Key, Call>>>, LaunchError>
{
    let unread_signs = Arc::clone(signs);
    let outcomes = start_root_with_host::<_, _, Outermost>(
        actor_name::<KeyedPoolOutcomes<Key, Call>>(),
        StopOnShutdown::new(KeyedPoolOutcomes::new(Arc::clone(signs))),
        Arc::clone(&host.spaces),
        move |unread| {
            settle_each(unread.drain(..), |outcome| {
                settle_keyed_outcome::<Key, Call>(outcome.message, &unread_signs);
            });
        },
        host,
    )
    .await?;
    let customer = outcomes.endpoint.established_recipient();
    custody.track(
        outcomes
            .running
            .reported_as(NodeVitalSigns::Plain(ActorNodeKind::OutcomeSettler)),
    );
    Ok(customer)
}

/// Answer every submission the keyed pool retired without reading as unread.
fn settle_unread_submissions<Key, Call>(
    unread: &mut Vec<User<MailAddr, KeyedPoolCommand<Key, Call>>>,
) {
    settle_each(unread.drain(..), |command| {
        if let Some(job) = command.message.into_payload() {
            job.refuse(PoolRefusal::Unread);
        }
    });
}

/// Started keyed pool kept in the application's registration list.
pub(crate) struct StartedKeyedPool<Actor: RegisteredActor, Key> {
    route: KeyedPoolRoute<Key, MessageOf<Actor>>,
    gate: KeyedGate<Key, MessageOf<Actor>>,
    actor: PhantomData<fn() -> Actor>,
}

impl<Actor: RegisteredActor, Key> StartedKeyedPool<Actor, Key> {
    #[cfg(feature = "remote")]
    pub(crate) const fn allocations(&self) -> &ApplicationAddresses {
        &self.route.allocations
    }
}

impl<Actor, Key, Store, Identity> Registration<Store, Identity, KeyedPoolRegistration>
    for KeyedPooled<Actor, Key>
where
    Self: StartEntry<Identity> + RegistrationSlot<Start = Standalone>,
    Identity: ApplicationIdentity,
{
    type Entry = Self;

    fn entry(self, _store: &Store) -> Self::Entry {
        self
    }
}

/// What a [`KeyedPooled`] needs before it can start.
struct KeyedPoolLimits {
    workers: NonZeroUsize,
    /// The worker count [`RoleSelector`] reduces a hash by.
    selectable: NonZeroU64,
    dwell: Option<QueueDwell>,
}

impl<Actor: 'static, Key> KeyedPooled<Actor, Key> {
    fn limits(&self) -> Result<KeyedPoolLimits, StartupRefusal> {
        let actor = actor_name::<Actor>();
        let workers = NonZeroUsize::new(self.workers).ok_or(StartupRefusal::NoWorkers { actor })?;
        let selectable = NonZeroU64::try_from(workers)
            .map_err(|_wide| StartupRefusal::TooManyWorkers { actor, workers })?;
        Ok(KeyedPoolLimits {
            workers,
            selectable,
            dwell: queue_dwell(self.max_queue_dwell, actor)?,
        })
    }
}

impl<Actor, Key> RegistrationSlot for KeyedPooled<Actor, Key>
where
    Actor: MethodCalls + RegisteredActor + Clone,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
{
    type Key = Actor;
    type Started = StartedKeyedPool<Actor, Key>;
    type Start = Standalone;
}

/// The keyed pools the runtime can start.
pub(crate) trait LaunchKeyedPool<Key>: MethodCalls + RegisteredActor + Clone {
    /// Start the keyed pool `plan` describes and the actor that settles its
    /// outcomes.
    fn launch(
        plan: KeyedPooled<Self, Key>,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<StartedKeyedPool<Self, Key>, StartupRefusal>> + Send + '_;
}

impl<Actor, Key> LaunchKeyedPool<Key> for Actor
where
    Actor: MethodCalls + RegisteredActor + Clone,
    ProtocolOf<Actor>: Protocol<Msg = Actor::Call>,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    KeyedPoolOf<Actor, Key>: LaunchOn<AppSpaces>
        + ShutdownLane<Outermost>
        + Behavior<Protocol = MessageProtocol<MailAddr, KeyedPoolCommand<Key, Actor::Call>>>,
    MessageProtocol<MailAddr, KeyedPoolCommand<Key, Actor::Call>>:
        Protocol<Msg = KeyedPoolCommand<Key, Actor::Call>>,
{
    async fn launch(
        plan: KeyedPooled<Actor, Key>,
        custody: &mut Custody,
    ) -> Result<StartedKeyedPool<Actor, Key>, StartupRefusal> {
        let actor = actor_name::<Actor>();
        let KeyedPoolLimits {
            workers,
            selectable,
            dwell,
        } = plan.limits()?;
        let KeyedPooled {
            state,
            workers: _,
            backlog,
            bindings: raw_bindings,
            retention,
            recovery,
            overload,
            max_queue_dwell: _,
            keys: _,
        } = plan;
        let startup = StartupLimit::new(workers.get())
            .map_err(|_zero| StartupRefusal::NoWorkers { actor })?;
        let Ok(bindings) = BindingCapacity::new(raw_bindings.get()) else {
            unreachable!("NonZeroUsize guarantees a positive binding capacity")
        };
        // Each role is one worker with its own queue.
        let backlog = overload.backlog(backlog, 1, custody.host());
        let held = backlog
            .checked_add(1)
            .and_then(|role| role.checked_mul(workers.get()));
        let host = overload.host(custody.host(), held);
        let recovery = pool_recovery(recovery, &state);
        let signs = Arc::new(PoolVitalSigns::default());
        let built = router::new(
            move |_role: &usize| WorkerSubmission::immediate(PoolWorker::new(state.clone())),
            OrderedRoles::consecutive(workers),
            RoleSelector::new(selectable),
            router::Config {
                startup,
                recovery,
                backlog: BacklogCapacity::new(backlog),
                dwell,
                bindings: bindings.with_retention(retention),
                // A call is answered at most once: never run it twice.
                interruption: FailOnInterruption,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::terminate(),
            },
        );
        let pool: KeyedPoolOf<Actor, Key> = match built {
            Ok(pool) => SettledSupervisor::new(
                pool.publish_lifecycle(unrouted_worker_lifecycle()),
                Arc::clone(&signs),
            ),
            Err(rejected) => match rejected.workers.reason {},
        };
        // The customer starts first so it retires after the keyed pool and
        // settles the calls the stopping pool returns.
        let outcomes = start_outcomes::<Key, Actor::Call>(&host, &signs, custody)
            .await
            .map_err(|refusal| refusal.of(actor))?;
        let root = start_root_with_host::<_, _, Outermost>(
            actor,
            pool,
            Arc::clone(&host.spaces),
            settle_unread_submissions::<Key, Actor::Call>,
            &host.with_lanes(Actor::MAILBOX_LANES),
        )
        .await
        .map_err(|refusal| refusal.of(actor))?;
        let route = KeyedPoolRoute {
            pool: root.endpoint.established_recipient(),
            outcomes,
            overload,
            signs: Arc::clone(&signs),
            allocations: custody.host().allocations.clone(),
        };
        custody.track(root.running.reported_as(NodeVitalSigns::Pool {
            kind: ActorNodeKind::KeyedPool {
                workers: workers.get(),
                role_backlog: backlog,
                binding_capacity: raw_bindings.get(),
            },
            signs,
        }));
        Ok(StartedKeyedPool {
            route,
            gate: KeyedGate::Ungated,
            actor: PhantomData,
        })
    }
}

impl<Actor, Key, Identity> StartEntry<Identity> for KeyedPooled<Actor, Key>
where
    Actor: LaunchKeyedPool<Key>,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    Identity: AppIdentity,
{
    fn check(&self) -> Result<(), StartupRefusal> {
        self.limits().map(|_limits| ())
    }

    async fn start(
        self,
        custody: &mut Custody,
        _identity: &Identity::Running,
    ) -> Result<Self::Started, StartupRefusal> {
        Actor::launch(self, custody).await
    }
}

impl<Actor, Key> KeyedPooled<Actor, Key> {
    /// Admit at most `policy` calls per partition of `partition` and refuse
    /// the rest at once, whatever key they name; see [`RateLimited`].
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

impl<Actor, Key, Select, Store, Identity> Registration<Store, Identity, KeyedPoolRegistration>
    for RateLimited<KeyedPooled<Actor, Key>, Select>
where
    Self: StartEntry<Identity> + RegistrationSlot<Start = Standalone>,
    Identity: ApplicationIdentity,
{
    type Entry = Self;

    fn entry(self, _store: &Store) -> Self::Entry {
        self
    }
}

impl<Actor, Key, Select> RegistrationSlot for RateLimited<KeyedPooled<Actor, Key>, Select>
where
    Actor: MethodCalls + RegisteredActor + Clone,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    Select: Send + 'static,
{
    type Key = Actor;
    type Started = StartedKeyedPool<Actor, Key>;
    type Start = Standalone;
}

impl<Actor, Key, Part, Select, Identity> StartEntry<Identity>
    for RateLimited<KeyedPooled<Actor, Key>, Select>
where
    Actor: LaunchKeyedPool<Key>,
    ProtocolOf<Actor>: Protocol<Msg = Actor::Call>,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    Part: Clone + Eq + Hash + Send + 'static,
    Select: Fn(&Actor::Call) -> Part + Send + Sync + 'static,
    Identity: AppIdentity,
{
    fn check(&self) -> Result<(), StartupRefusal> {
        self.target().limits().map(|_limits| ())
    }

    async fn start(
        self,
        custody: &mut Custody,
        _identity: &Identity::Running,
    ) -> Result<Self::Started, StartupRefusal> {
        let RateLimit {
            target,
            policy,
            partition,
        } = self.into_parts();
        let started = Actor::launch(target, custody).await?;
        let limiter = RateRoute::start::<Actor, _, _>(policy, partition, custody).await?;
        Ok(StartedKeyedPool {
            gate: KeyedGate::RateLimited(limiter),
            ..started
        })
    }
}

/// Static lookup witness for a registered keyed pool on [`RunningApp`].
#[diagnostic::on_unimplemented(
    message = "keyed pool for `{Actor}` with key `{Key}` was not registered on this `App`",
    label = "no keyed pool for `{Actor}` with key `{Key}` is among these registrations",
    note = "register it with `App::new().actor(actor.keyed_workers::<Key>(count))` before `start`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime reads a started keyed pool out of the registration list"
)]
pub trait HasKeyedPool<Actor, Key, Index>: SelectKeyedPool<Actor, Key, Index>
where
    Actor: MethodCalls + RegisteredActor,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
{
}

impl<Actor, Key, Index, Actors> HasKeyedPool<Actor, Key, Index> for Actors
where
    Actor: MethodCalls + RegisteredActor,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    Actors: SelectKeyedPool<Actor, Key, Index>,
{
}

#[diagnostic::on_unimplemented(
    message = "keyed pool for `{Actor}` with key `{Key}` was not registered on this `App`",
    label = "no keyed pool for `{Actor}` with key `{Key}` is among these registrations",
    note = "register it with `App::new().actor(actor.keyed_workers::<Key>(count))` before `start`"
)]
pub(crate) trait SelectKeyedPool<Actor, Key, Index>: StartRegistrations
where
    Actor: MethodCalls + RegisteredActor,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
{
    fn started(running: &Self::Running) -> &StartedKeyedPool<Actor, Key>;
}

impl<Actor, Key, Slot, Older> SelectKeyedPool<Actor, Key, Here> for (Slot, Older)
where
    Actor: MethodCalls + RegisteredActor,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    Slot: RegistrationSlot<Key = Actor, Started = StartedKeyedPool<Actor, Key>>,
    Older: StartRegistrations,
{
    fn started(running: &Self::Running) -> &StartedKeyedPool<Actor, Key> {
        &running.0
    }
}

impl<Actor, Key, Index, Slot, Older> SelectKeyedPool<Actor, Key, Inside<Index>> for (Slot, Older)
where
    Actor: MethodCalls + RegisteredActor,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    Slot: RegistrationSlot,
    Older: SelectKeyedPool<Actor, Key, Index>,
{
    fn started(running: &Self::Running) -> &StartedKeyedPool<Actor, Key> {
        Older::started(&running.1)
    }
}

/// Live typed handle to one registered keyed worker pool.
pub struct KeyedPoolRef<Actor: RegisteredActor, Key> {
    route: KeyedPoolRoute<Key, MessageOf<Actor>>,
    gate: KeyedGate<Key, MessageOf<Actor>>,
    allocations: ApplicationAddresses,
    actor: PhantomData<fn() -> Actor>,
}

impl<Actor: RegisteredActor, Key> KeyedPoolRef<Actor, Key> {
    pub(crate) fn from_started(
        started: &StartedKeyedPool<Actor, Key>,
        allocations: ApplicationAddresses,
    ) -> Self {
        Self {
            route: started.route.clone(),
            gate: started.gate.clone(),
            allocations,
            actor: PhantomData,
        }
    }
}

impl<Actor: RegisteredActor, Key> Clone for KeyedPoolRef<Actor, Key> {
    fn clone(&self) -> Self {
        Self {
            route: self.route.clone(),
            gate: self.gate.clone(),
            allocations: self.allocations.clone(),
            actor: PhantomData,
        }
    }
}

impl<Actor: RegisteredActor, Key> fmt::Debug for KeyedPoolRef<Actor, Key> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KeyedPoolRef")
            .field("actor", &type_name::<Actor>())
            .field("key", &type_name::<Key>())
            .finish_non_exhaustive()
    }
}

impl<Actor, Key> KeyedPoolRef<Actor, Key>
where
    Actor: MethodCalls + RegisteredActor,
    ProtocolOf<Actor>: Protocol<Msg = Actor::Call>,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
{
    /// Project an [`ActorRef<Actor>`] whose calls all route under `key`,
    /// preserving worker affinity across calls.
    #[must_use]
    pub fn for_key(&self, key: impl Into<Key>) -> ActorRef<Actor> {
        let binding = KeyedBinding {
            route: self.route.clone(),
            key: key.into(),
        };
        let allocations = self.allocations.clone();
        let client = match &self.gate {
            KeyedGate::Ungated => LocalClient::<Actor>::routed(binding, allocations),
            KeyedGate::RateLimited(limiter) => {
                LocalClient::<Actor>::routed(Gated::new(limiter.clone(), binding), allocations)
            }
        };
        client.into()
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors: StartRegistrations, Store, Identity: AppIdentity> RunningApp<Actors, Store, Identity> {
    /// The typed handle of a registered keyed worker pool.
    ///
    /// Name the actor and key type in the binding and the compiler infers the
    /// rest: `let shards: KeyedPoolRef<Shard, String> = app.keyed_pool();`.
    /// Looking up an unregistered keyed pool or the wrong key type does not
    /// compile.
    #[must_use]
    pub fn keyed_pool<Actor, Key, Index>(&self) -> KeyedPoolRef<Actor, Key>
    where
        Actor: MethodCalls + RegisteredActor,
        Key: Ord + Hash + Clone + Send + Sync + 'static,
        Actors: HasKeyedPool<Actor, Key, Index>,
    {
        let started = <Actors as SelectKeyedPool<Actor, Key, Index>>::started(&self.actors);
        KeyedPoolRef::from_started(started, self.custody.host().allocations.clone())
    }
}

#[cfg(test)]
mod tests {
    use core::num::{NonZeroU64, NonZeroUsize};

    use behavior_actors::pool::router::SelectRole as _;

    use super::{KeyedPoolRef, KeyedPooled, MethodCalls, RoleSelector};
    use crate::application::actor::{LocalCallError, LocalTrySendError};
    use crate::application::calls;
    use crate::application::{App, MailboxCapacity};

    #[derive(Clone)]
    struct Sink;

    #[bombay::actor]
    impl Sink {
        fn accept(&mut self) {}

        const fn settled(&self) -> bool {
            true
        }
    }

    fn selector(workers: u64) -> RoleSelector<u64> {
        RoleSelector::new(NonZeroU64::new(workers).expect("a positive worker count"))
    }

    #[test]
    fn role_selection_is_stable_within_a_pool_and_seeded_across_pools() {
        let (first, second) = (selector(8), selector(8));
        let mut disagreements = 0_usize;
        for key in 0..1_000 {
            let role = first.select(&key);
            assert!(role < 8, "role {role} is one of the eight workers");
            assert_eq!(first.select(&key), role);
            if second.select(&key) != role {
                disagreements += 1;
            }
        }
        assert_ne!(disagreements, 0, "two pools share no seed");
    }

    #[test]
    fn one_worker_serves_every_key() {
        let selector = selector(1);
        assert!((0..100).all(|key| selector.select(&key) == 0));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_refused_attempt_returns_its_call_and_admits_later_ones() {
        let app = App::new()
            .mailbox_capacity(MailboxCapacity::new(1).expect("one slot is a valid capacity"))
            .actor(Sink.keyed_workers::<u8>(1))
            .start()
            .await
            .expect("the application starts");
        let pool: KeyedPoolRef<Sink, u8> = app.keyed_pool();
        let sink = pool.for_key(7);
        // One requested slot rounds up to the runtime minimum of two.
        for _admitted in 0..2 {
            assert!(calls::try_tell(&sink).accept().is_ok());
        }
        assert!(matches!(
            calls::try_tell(&sink).accept(),
            Err(LocalTrySendError::Full(()))
        ));
        assert!(sink.settled().await.expect("the pool drains"));
        app.shutdown()
            .await
            .expect("the application retires cleanly");
        assert!(matches!(
            calls::try_tell(&sink).accept(),
            Err(LocalTrySendError::Closed(()))
        ));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn default_retention_evicts_idle_keys() {
        let registration: KeyedPooled<Sink, u8> = Sink
            .keyed_workers::<u8>(1)
            .bindings(NonZeroUsize::new(2).expect("two bindings"));
        let app = App::new()
            .actor(registration)
            .start()
            .await
            .expect("the application starts");
        let pool: KeyedPoolRef<Sink, u8> = app.keyed_pool();
        for key in 0..3 {
            let settled: Result<bool, LocalCallError> = pool.for_key(key).settled().await;
            assert!(matches!(settled, Ok(true)), "key {key} was refused");
        }
        app.shutdown()
            .await
            .expect("the application retires cleanly");
    }
}
