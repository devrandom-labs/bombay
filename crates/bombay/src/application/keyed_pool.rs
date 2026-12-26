//! Several copies of one method actor behind per-worker queues with
//! generation-exact affinity for a bounded keyspace.

use core::any::type_name;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::hash::{Hash, Hasher};
use core::marker::PhantomData;
use core::mem;
use core::num::NonZeroUsize;
use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;
use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::Arc;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EstablishedRecipient, Here, Inside,
    InterpreterRequests, MessageProtocol, Never, NoBirths, Protocol, User,
};
use behavior_actors::StopOnShutdown;
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
pub use behavior_actors::pool::router::KeyRetentionPolicy;
use behavior_actors::pool::router::{self, BindingCapacity, KeyedCommand, KeyedOutcome, KeyedPool};
use behavior_actors::pool::{
    BacklogCapacity, Interruption, PoolFailureReaction, PoolRecovery, RecoveryPolicy, SubmissionId,
};
use behavior_actors::worker::{
    ImmediateStartup, OrderedRoles, RestartLimit, RestartRelease, StartupLimit, WorkerSubmission,
};
use parking_lot::Mutex as ParkingMutex;

use super::actor::{
    ActorRef, LocalCallError, LocalClient, LocalTrySendError, MessageOf, MethodCalls, ProtocolOf,
    RegisteredActor, closed,
};
use super::answer::{Answer, SyncPublish};
use super::custody::NodeVitalSigns;
use super::identity::ApplicationIdentity;
use super::inspect::ActorNodeKind;
use super::pool::{OverloadPolicy, PoolJob, PoolWorker, RestartPoolWorker};
use super::pool_lifecycle::{RecordedPool, WorkerLifecycleRoute, unrouted_worker_lifecycle};
use super::registration::{
    Registration, RegistrationSlot, Standalone, StartEntry, StartRegistrations, StartupRefusal,
};
use super::root::{LaunchOn, Outermost, RootHost, ShutdownLane, StartedRoot, start_root_with_host};
use super::routed::{RoutedSubmission, RoutedTarget};
use super::supervision::{SettledSupervisor, Supervised};
use super::vital_signs::PoolVitalSigns;
use super::{AppIdentity, Custody, LaunchError, RunningApp, ShutdownRequest, actor_name};
use crate::address::{ApplicationAddresses, MailAddr};
use crate::interface::{ExternalTarget, try_send_from};
use crate::local::reply::Reply;
use crate::topology::AppSpaces;

/// [`Registration`] kind of a keyed worker pool.
pub enum KeyedPoolRegistration {}

/// One method actor run as several workers with per-worker bounded queues and
/// generation-exact affinity for a bounded keyspace.
///
/// Built by [`MethodCalls::keyed_workers`]. Each distinct key binds to one
/// worker role selected by hashing the key; repeated calls for that key queue
/// on its bound worker in order. The binding table retains at most
/// [`Self::bindings`] distinct keys, defaulting to [`KeyRetentionPolicy::RejectWhenFull`]
/// and optionally reclaiming quiescent idle keys under [`KeyRetentionPolicy::EvictIdleLru`].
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
    keys: PhantomData<fn(Key) -> Key>,
}

impl<Actor, Key> KeyedPooled<Actor, Key> {
    /// Default maximum retained key-to-worker bindings (1024).
    pub const DEFAULT_BINDING_CAPACITY: NonZeroUsize = NonZeroUsize::MIN.saturating_add(1023);

    /// Default worker restart budget: identical to
    /// [`Supervised::DEFAULT_RESTART_LIMIT`].
    pub const DEFAULT_RESTART_LIMIT: RestartLimit = Supervised::<Actor>::DEFAULT_RESTART_LIMIT;

    pub(crate) const fn new(state: Actor, workers: usize) -> Self {
        Self {
            state,
            workers,
            backlog: None,
            bindings: Self::DEFAULT_BINDING_CAPACITY,
            retention: KeyRetentionPolicy::RejectWhenFull,
            recovery: Some(Self::DEFAULT_RESTART_LIMIT),
            overload: OverloadPolicy::WaitForMailbox,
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
            .finish_non_exhaustive()
    }
}

type KeyedPoolOutcome<Key, Call> = KeyedOutcome<Key, usize, PoolJob<Call>, ()>;
type KeyedPoolCommand<Key, Call> = KeyedCommand<MailAddr, Key, usize, PoolJob<Call>, ()>;
type KeyedSelector<Key> = Box<dyn Fn(&Key) -> usize + Send + Sync + 'static>;
type KeyedPoolOf<Actor, Key> = RecordedPool<
    KeyedPool<
        usize,
        PoolWorker<Actor>,
        ImmediateStartup,
        RestartPoolWorker<Actor>,
        KeyedSelector<Key>,
        Infallible,
        Key,
        PoolJob<<Actor as MethodCalls>::Call>,
        (),
        WorkerLifecycleRoute,
    >,
>;
type PendingAdmissions<Call> = Arc<ParkingMutex<HashMap<u64, PoolJob<Call>>>>;

/// Process-deterministic in-memory role selection for a bounded keyspace.
fn select_role<Key: Hash>(key: &Key, workers: NonZeroUsize) -> usize {
    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    let workers_u64 = u64::try_from(workers.get()).unwrap_or(u64::MAX);
    usize::try_from(hasher.finish() % workers_u64).unwrap_or(0)
}

/// Removes an uncommitted submission from `pending_admission` if mailbox send
/// fails or the future is cancelled before admission completes.
struct PendingSubmissionGuard<Call> {
    pending: PendingAdmissions<Call>,
    id: Option<u64>,
}

impl<Call> PendingSubmissionGuard<Call> {
    fn insert(pending: PendingAdmissions<Call>, id: u64, job: PoolJob<Call>) -> Self {
        {
            let mut table = pending.lock();
            table.insert(id, job);
        }
        Self {
            pending,
            id: Some(id),
        }
    }

    const fn disarm(&mut self) {
        self.id = None;
    }
}

impl<Call> Drop for PendingSubmissionGuard<Call> {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            let removed = {
                let mut table = self.pending.lock();
                table.remove(&id)
            };
            drop(removed);
        }
    }
}

/// Where a keyed pool's client submits calls for any key of type `Key`.
pub(crate) struct KeyedPoolRoute<Key, Call> {
    pool: EstablishedRecipient<MessageProtocol<MailAddr, KeyedPoolCommand<Key, Call>>>,
    outcomes: EstablishedRecipient<MessageProtocol<MailAddr, KeyedPoolOutcome<Key, Call>>>,
    next_submission: Arc<AtomicU64>,
    pending_admission: PendingAdmissions<Call>,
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
            next_submission: Arc::clone(&self.next_submission),
            pending_admission: Arc::clone(&self.pending_admission),
            overload: self.overload,
            signs: Arc::clone(&self.signs),
            allocations: self.allocations.clone(),
        }
    }
}

impl<Key, Call> KeyedPoolRoute<Key, Call>
where
    Key: Send + Sync + 'static,
    Call: Send + 'static,
{
    /// The next submission identity, or `None` once the namespace is exhausted.
    fn allocate_submission(&self) -> Option<u64> {
        self.next_submission
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .ok()
    }

    async fn submit(
        &self,
        origin: MailAddr,
        key: Key,
        call: Call,
        refusal: Reply<LocalCallError>,
    ) -> Result<(), LocalCallError> {
        if self.overload == OverloadPolicy::Shed {
            return self
                .try_submit(origin, key, call, refusal)
                .map_err(LocalTrySendError::shed);
        }
        let id = self.allocate_submission().ok_or(LocalCallError::Closed)?;
        let job = PoolJob::new(call, refusal);
        let mut guard =
            PendingSubmissionGuard::insert(Arc::clone(&self.pending_admission), id, job.clone());
        let submission =
            KeyedCommand::submit(SubmissionId::new(id), key, job, self.outcomes.clone());
        let sent = self
            .pool
            .send_from(origin, submission)
            .await
            .map_err(closed);
        if sent.is_ok() {
            guard.disarm();
        }
        sent
    }

    fn try_submit(
        &self,
        origin: MailAddr,
        key: Key,
        call: Call,
        refusal: Reply<LocalCallError>,
    ) -> Result<(), LocalTrySendError<Call>> {
        let Some(id) = self.allocate_submission() else {
            return Err(LocalTrySendError::Closed(call));
        };
        let job = PoolJob::new(call, refusal);
        let submission = KeyedCommand::submit(
            SubmissionId::new(id),
            key,
            job.clone(),
            self.outcomes.clone(),
        );
        // One critical section spans the attempt, so a retiring outcomes actor
        // never settles a tracked job whose call this attempt still returns.
        let admission = {
            let mut table = self.pending_admission.lock();
            table.insert(id, job.clone());
            let admission = try_send_from(&self.pool, origin, submission);
            if admission.is_err() {
                table.remove(&id);
            }
            admission
        };
        admission
            .map_err(|refused| job.recover(&refused))
            .inspect_err(|refused| self.signs.count_full(refused))
    }
}

/// One key bound to a [`KeyedPoolRoute`] for projection onto [`ActorRef`].
struct KeyedBinding<Key, Call> {
    route: KeyedPoolRoute<Key, Call>,
    key: Key,
}

impl<Key, Call> RoutedTarget<Call> for KeyedBinding<Key, Call>
where
    Key: Clone + Send + Sync + 'static,
    Call: Send + 'static,
{
    fn submit(
        &self,
        origin: MailAddr,
        call: Call,
        refusal: Reply<LocalCallError>,
    ) -> RoutedSubmission<'_> {
        Box::pin(async move {
            self.route
                .submit(origin, self.key.clone(), call, refusal)
                .await
        })
    }

    fn try_submit(
        &self,
        origin: MailAddr,
        call: Call,
        refusal: Reply<LocalCallError>,
    ) -> Result<(), LocalTrySendError<Call>> {
        self.route
            .try_submit(origin, self.key.clone(), call, refusal)
    }
}

/// The keyed pool's one customer: settles the call each outcome names and
/// retires tracked admissions once observed.
pub(crate) struct KeyedPoolOutcomes<Key, Call> {
    pending_admission: PendingAdmissions<Call>,
    signs: Arc<PoolVitalSigns>,
    keys: PhantomData<fn(Key)>,
}

impl<Key, Call> KeyedPoolOutcomes<Key, Call> {
    const fn new(pending_admission: PendingAdmissions<Call>, signs: Arc<PoolVitalSigns>) -> Self {
        Self {
            pending_admission,
            signs,
            keys: PhantomData,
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
                pending_admission: Arc::clone(&self.pending_admission),
                signs: Arc::clone(&self.signs),
            },
        ))))
    }
}

/// One keyed outcome whose call the interpreter settles outside the transition.
struct KeyedSettlement<Key, Call> {
    outcome: KeyedPoolOutcome<Key, Call>,
    pending_admission: PendingAdmissions<Call>,
    signs: Arc<PoolVitalSigns>,
}

impl<Key: Send + 'static, Call: Send + 'static> SyncPublish for KeyedSettlement<Key, Call> {
    fn publish(self) {
        settle_keyed_outcome(self.outcome, &self.pending_admission, &self.signs);
    }
}

fn remove_pending<Call>(
    pending_admission: &ParkingMutex<HashMap<u64, PoolJob<Call>>>,
    id: SubmissionId,
) {
    let removed = {
        let mut table = pending_admission.lock();
        table.remove(&id.get())
    };
    drop(removed);
}

/// Publish the refusal or unread release one keyed outcome names, count it,
/// and remove admitted/rejected submissions from `pending_admission`.
fn settle_keyed_outcome<Key: Send + 'static, Call: Send + 'static>(
    outcome: KeyedPoolOutcome<Key, Call>,
    pending_admission: &ParkingMutex<HashMap<u64, PoolJob<Call>>>,
    signs: &PoolVitalSigns,
) {
    match outcome {
        KeyedOutcome::Accepted { submission, .. } => {
            remove_pending(pending_admission, submission);
        }
        KeyedOutcome::Completed { .. } => {}
        KeyedOutcome::Rejected {
            submission,
            payload,
            reason,
            ..
        } => {
            signs.rejected.record();
            remove_pending(pending_admission, submission);
            payload.refuse(LocalCallError::KeyedRefused(reason));
        }
        KeyedOutcome::ReturnedQueued {
            payload, reason, ..
        } => {
            signs.returned.record();
            payload.refuse(LocalCallError::KeyedReturned(reason));
        }
        KeyedOutcome::ReturnedAssigned { payload, .. } => {
            signs.returned.record();
            payload.settle_returned_assignment();
        }
    }
}

/// Settle every unread keyed outcome and every still-unadmitted submission
/// once the outcomes actor retires after `KeyedPool`.
fn settle_unread_keyed_outcomes<Key: Send + 'static, Call: Send + 'static>(
    pending_admission: &ParkingMutex<HashMap<u64, PoolJob<Call>>>,
    signs: &PoolVitalSigns,
    unread: &mut Vec<User<MailAddr, KeyedPoolOutcome<Key, Call>>>,
) {
    let mut first_panic = None;
    for outcome in unread.drain(..) {
        if let Err(panic) = catch_unwind(AssertUnwindSafe(|| {
            settle_keyed_outcome(outcome.message, pending_admission, signs);
        })) && first_panic.is_none()
        {
            first_panic = Some(panic);
        }
    }
    let remaining = {
        let mut table = pending_admission.lock();
        mem::take(&mut *table)
    };
    for (_id, job) in remaining {
        if let Err(panic) = catch_unwind(AssertUnwindSafe(|| job.settle_returned_assignment()))
            && first_panic.is_none()
        {
            first_panic = Some(panic);
        }
    }
    if let Some(panic) = first_panic {
        resume_unwind(panic);
    }
}

/// Started keyed pool kept in the application's registration list.
pub(crate) struct StartedKeyedPool<Actor: RegisteredActor, Key> {
    route: KeyedPoolRoute<Key, MessageOf<Actor>>,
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

struct KeyedPoolLaunch<Actor> {
    state: Actor,
    worker_count: NonZeroUsize,
    startup: StartupLimit,
    roles: OrderedRoles<usize>,
    backlog: BacklogCapacity,
    bindings: BindingCapacity,
    recovery: PoolRecovery<RestartPoolWorker<Actor>>,
    signs: Arc<PoolVitalSigns>,
}

fn start_keyed_pool<Actor, Key>(
    launch: KeyedPoolLaunch<Actor>,
    stop_outcomes: ShutdownRequest,
    host: &RootHost,
) -> impl Future<Output = Result<StartedRoot<KeyedPoolOf<Actor, Key>>, LaunchError>> + Send + '_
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
    let KeyedPoolLaunch {
        state,
        worker_count,
        startup,
        roles,
        backlog,
        bindings,
        recovery,
        signs,
    } = launch;
    let selector: KeyedSelector<Key> = Box::new(move |key: &Key| select_role(key, worker_count));
    let built = router::new(
        move |_role: &usize| WorkerSubmission::immediate(PoolWorker::new(state.clone())),
        roles,
        selector,
        router::Config {
            startup,
            recovery,
            backlog,
            bindings,
            // A call is answered at most once: never run it twice.
            interruption: Interruption::Fail,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    );
    let pool: KeyedPoolOf<Actor, Key> = match built {
        Ok(pool) => {
            SettledSupervisor::new(pool.publish_lifecycle(unrouted_worker_lifecycle()), signs)
        }
        Err(rejected) => match rejected.workers.reason {},
    };
    start_root_with_host::<_, _, Outermost>(
        actor_name::<Actor>(),
        pool,
        Arc::clone(&host.spaces),
        Box::new(move |_unread| {
            // Trigger outcomes actor shutdown promptly if the keyed pool
            // retires early (for example after exhausting its restart limit).
            let stopped = catch_unwind(AssertUnwindSafe(|| (stop_outcomes)()));
            drop(stopped);
        }),
        host,
    )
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

impl<Actor, Key, Identity> StartEntry<Identity> for KeyedPooled<Actor, Key>
where
    Actor: MethodCalls + RegisteredActor + Clone,
    ProtocolOf<Actor>: Protocol<Msg = Actor::Call>,
    Key: Ord + Hash + Clone + Send + Sync + 'static,
    KeyedPoolOf<Actor, Key>: LaunchOn<AppSpaces>
        + ShutdownLane<Outermost>
        + Behavior<Protocol = MessageProtocol<MailAddr, KeyedPoolCommand<Key, Actor::Call>>>,
    MessageProtocol<MailAddr, KeyedPoolCommand<Key, Actor::Call>>:
        Protocol<Msg = KeyedPoolCommand<Key, Actor::Call>>,
    Identity: AppIdentity,
{
    fn check(&self) -> Result<(), StartupRefusal> {
        if self.workers == 0 {
            return Err(StartupRefusal::NoWorkers {
                actor: actor_name::<Actor>(),
            });
        }
        Ok(())
    }

    async fn start(
        self,
        custody: &mut Custody,
        _identity: &Identity::Running,
    ) -> Result<Self::Started, StartupRefusal> {
        let actor = actor_name::<Actor>();
        let Self {
            state,
            workers,
            backlog,
            bindings: raw_bindings,
            retention,
            recovery,
            overload,
            keys: _,
        } = self;
        let worker_count = NonZeroUsize::new(workers).ok_or(StartupRefusal::NoWorkers { actor })?;
        let startup = StartupLimit::new(worker_count.get())
            .map_err(|_zero| StartupRefusal::NoWorkers { actor })?;
        let Ok(roles) = OrderedRoles::new(0, 1..worker_count.get()) else {
            unreachable!("consecutive integers are distinct worker roles")
        };
        let Ok(bindings) = BindingCapacity::new(raw_bindings.get()) else {
            unreachable!("NonZeroUsize guarantees a positive binding capacity")
        };
        let bindings = bindings.with_retention(retention);
        // Each role is one worker with its own queue.
        let backlog = overload.backlog(backlog, 1, custody.host());
        let held = backlog
            .checked_add(1)
            .and_then(|role| role.checked_mul(worker_count.get()));
        let host = overload.host(custody.host(), held);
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
        let pending_admission: PendingAdmissions<Actor::Call> =
            Arc::new(ParkingMutex::new(HashMap::new()));
        let outcomes_pending = Arc::clone(&pending_admission);
        let settle_pending = Arc::clone(&pending_admission);
        let signs = Arc::new(PoolVitalSigns::default());
        let unread_signs = Arc::clone(&signs);
        // The customer starts first so it retires strictly after the keyed pool
        // joins and settles every returned or unadmitted submission.
        let outcomes = start_root_with_host::<_, _, Outermost>(
            actor_name::<KeyedPoolOutcomes<Key, Actor::Call>>(),
            StopOnShutdown::new(KeyedPoolOutcomes::new(outcomes_pending, Arc::clone(&signs))),
            Arc::clone(&host.spaces),
            Box::new(move |unread| {
                settle_unread_keyed_outcomes(&settle_pending, &unread_signs, unread);
            }),
            &host,
        )
        .await
        .map_err(|refusal| refusal.of(actor))?;
        let route_outcomes = outcomes.endpoint.established_recipient();
        let stop_outcomes = Arc::clone(&outcomes.running.request_shutdown);
        custody.track(
            outcomes
                .running
                .reported_as(NodeVitalSigns::Plain(ActorNodeKind::OutcomeSettler)),
        );
        let launch = KeyedPoolLaunch {
            state,
            worker_count,
            startup,
            roles,
            backlog: BacklogCapacity::new(backlog),
            bindings,
            recovery,
            signs: Arc::clone(&signs),
        };
        let root = start_keyed_pool::<Actor, Key>(launch, stop_outcomes, &host)
            .await
            .map_err(|refusal| refusal.of(actor))?;
        let route = KeyedPoolRoute {
            pool: root.endpoint.established_recipient(),
            outcomes: route_outcomes,
            next_submission: Arc::new(AtomicU64::new(1)),
            pending_admission,
            overload,
            signs: Arc::clone(&signs),
            allocations: custody.host().allocations.clone(),
        };
        custody.track(root.running.reported_as(NodeVitalSigns::Pool {
            kind: ActorNodeKind::KeyedPool {
                workers,
                role_backlog: backlog,
                binding_capacity: raw_bindings.get(),
            },
            signs,
        }));
        Ok(StartedKeyedPool {
            route,
            actor: PhantomData,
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
    allocations: ApplicationAddresses,
    actor: PhantomData<fn() -> Actor>,
}

impl<Actor: RegisteredActor, Key> KeyedPoolRef<Actor, Key> {
    const fn new(
        route: KeyedPoolRoute<Key, MessageOf<Actor>>,
        allocations: ApplicationAddresses,
    ) -> Self {
        Self {
            route,
            allocations,
            actor: PhantomData,
        }
    }

    pub(crate) fn from_started(
        started: &StartedKeyedPool<Actor, Key>,
        allocations: ApplicationAddresses,
    ) -> Self {
        Self::new(started.route.clone(), allocations)
    }
}

impl<Actor: RegisteredActor, Key> Clone for KeyedPoolRef<Actor, Key> {
    fn clone(&self) -> Self {
        Self {
            route: self.route.clone(),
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
        let client = LocalClient::<Actor>::routed(binding, self.allocations.clone());
        ActorRef::new(client.into())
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
        KeyedPoolRef::new(
            started.route.clone(),
            self.custody.host().allocations.clone(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::{KeyedPoolRef, MethodCalls};
    use crate::application::actor::{ActorRef, LocalTrySendError};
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

    fn tracked(pool: &KeyedPoolRef<Sink, u8>) -> usize {
        pool.route.pending_admission.lock().len()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_refused_attempt_leaves_no_tracked_submission() {
        let app = App::new()
            .mailbox_capacity(MailboxCapacity::new(1).expect("one slot is a valid capacity"))
            .actor(Sink.keyed_workers::<u8>(1))
            .start()
            .await
            .expect("the application starts");
        let pool: KeyedPoolRef<Sink, u8> = app.keyed_pool();
        let sink = pool.for_key(7);
        // One requested slot rounds up to the runtime minimum of two.
        for admitted in 1..=2 {
            assert!(ActorRef::try_tell(&sink).accept().is_ok());
            assert_eq!(tracked(&pool), admitted);
        }
        assert!(matches!(
            ActorRef::try_tell(&sink).accept(),
            Err(LocalTrySendError::Full(()))
        ));
        assert_eq!(tracked(&pool), 2, "a full mailbox tracks nothing new");

        assert!(sink.settled().await.expect("the pool drains"));
        assert_eq!(tracked(&pool), 0, "every admitted submission settled");
        app.shutdown()
            .await
            .expect("the application retires cleanly");
        assert!(matches!(
            ActorRef::try_tell(&sink).accept(),
            Err(LocalTrySendError::Closed(()))
        ));
        assert_eq!(tracked(&pool), 0, "a closed mailbox tracks nothing");
    }
}
