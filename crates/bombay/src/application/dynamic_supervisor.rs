//! Keyed supervision of children started at runtime, and its typed handle.

use core::any::type_name;
use core::fmt;
use core::future::IntoFuture;
use core::marker::PhantomData;
use core::pin::pin;
use std::collections::BTreeSet;
use std::sync::Arc;

use behavior::{
    Behavior, BirthMode, CreationRejection, Delivery, EstablishedRecipient, InterpreterRequests,
    MessageProtocol, Protocol, Recipient, SendEffects,
};
use behavior_actors::StopOnShutdown;
use behavior_actors::composition::replies::ExactReplies;
use behavior_actors::diagnostic::{DiagnosticAction, DiagnosticDisposition};
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::proxy::{InitialWorkerOutcome, ProxyDrain, StableProxy, WorkerStartResult};
use behavior_actors::supervisor::directory::{
    self, CancelAuthority, CancellationReceipt, DynamicCommand, DynamicDiagnostic,
    DynamicLifecycle, DynamicStatus, DynamicSupervisor, DynamicSupervisorRequests, EntryCapacity,
    EntryRetirement, QueryReply, ReplaceRejection, ReplacementFailure, StartRejection,
    StopRejection, UnexpectedExit, WorkerChangeInterruption, WorkerChangeReceipt,
    WorkerChangeRejection,
};
use behavior_actors::worker::{ImmediateStartup, StartupLimit, StartupPlan, WorkerSubmission};
use behavior_actors::{ChildStopped, Crash, Exit, WorkerCreationRejection};
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::{RecvError, TryRecvError};

use super::actor::{
    ActorRef, BehaviorOf, LocalCallError, LocalClient, ProtocolOf, RegisteredActor, closed,
    takes_single_calls,
};
use super::custody::NodeVitalSigns;
use super::endpoint::EndpointRef;
use super::identity::AppIdentity;
use super::inspect::ActorNodeKind;
use super::registration::{EntryKey, Registration, StartEntry, StartupRefusal};
use super::root::{LaunchOn, Outermost, ShutdownLane, start_root};
use super::supervision::{LifecycleObservation, SettleLifecycle, SettledSupervisor};
use super::vital_signs::{
    DynamicChange, DynamicObservation, DynamicRecoveryLedger, DynamicVitalSigns, ObserveLifecycle,
    ObserveSupervisorEvent, Unobserved,
};
use super::{Custody, actor_name};
use crate::address::{ApplicationAddresses, MailAddr};
use crate::interface::ExternalActor;
use crate::launch::keep_unread;
use crate::observe::Observation;
use crate::termination::Termination;
use crate::topology::AppSpaces;

/// Child changes a supervisor remembers for the callers that wait for a child. A caller that
/// falls further behind asks the supervisor again.
const CHANGE_BACKLOG: usize = 64;

/// Validated capacity, startup concurrency, and exit policy for
/// [`OpenApp::dynamic_supervisor`](super::OpenApp::dynamic_supervisor).
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DynamicSupervisorPolicy {
    entries: EntryCapacity,
    startup: StartupLimit,
    unexpected_exit: UnexpectedExit,
}

impl DynamicSupervisorPolicy {
    /// Default retained entry capacity (1,024 keys).
    pub const DEFAULT_CAPACITY: usize = 1_024;
    /// Default concurrent child startup ceiling (16 concurrent startups).
    pub const DEFAULT_STARTUP_LIMIT: usize = 16;

    /// Standard dynamic supervisor policy: 1,024 max entries, 16 concurrent
    /// startups, and [`UnexpectedExit::Retire`] so finished or crashed children
    /// automatically release their key slot.
    ///
    /// # Panics
    ///
    /// Never panics: the built-in positive capacity constants are validated statically.
    pub fn standard() -> Self {
        let entries = EntryCapacity::new(Self::DEFAULT_CAPACITY)
            .expect("default dynamic supervisor entry capacity is positive");
        let startup = StartupLimit::new(Self::DEFAULT_STARTUP_LIMIT)
            .expect("default dynamic supervisor startup limit is positive");
        Self {
            entries,
            startup,
            unexpected_exit: UnexpectedExit::Retire,
        }
    }

    /// Override the maximum number of simultaneously retained child entries.
    pub const fn capacity(mut self, entries: EntryCapacity) -> Self {
        self.entries = entries;
        self
    }

    /// Override the maximum number of children initializing concurrently.
    pub const fn startup_limit(mut self, startup: StartupLimit) -> Self {
        self.startup = startup;
        self
    }

    /// Select whether an unrequested child stop retires the key slot
    /// ([`UnexpectedExit::Retire`]) or keeps an empty stable proxy for later
    /// replacement ([`UnexpectedExit::KeepEmpty`]).
    pub const fn unexpected_exit(mut self, unexpected_exit: UnexpectedExit) -> Self {
        self.unexpected_exit = unexpected_exit;
        self
    }

    /// Configured entry capacity.
    #[must_use]
    pub const fn entry_capacity(&self) -> EntryCapacity {
        self.entries
    }

    /// Configured concurrent startup limit.
    #[must_use]
    pub const fn max_concurrent_startups(&self) -> StartupLimit {
        self.startup
    }

    /// Configured unexpected-exit policy.
    #[must_use]
    pub const fn on_unexpected_exit(&self) -> UnexpectedExit {
        self.unexpected_exit
    }
}

impl Default for DynamicSupervisorPolicy {
    fn default() -> Self {
        Self::standard()
    }
}

/// Unique deduplication key for one registered `(Child, Key)` dynamic supervisor.
pub(crate) struct DynamicSupervisorKey<Child, Key>(PhantomData<fn(Key) -> Child>);

/// The dynamic supervisor of children `Child` by `Key` an application starts.
pub(crate) struct DynamicSupervisorEntry<Child, Key> {
    policy: DynamicSupervisorPolicy,
    marker: PhantomData<fn(Key) -> Child>,
}

impl<Child, Key> DynamicSupervisorEntry<Child, Key> {
    pub(crate) const fn new(policy: DynamicSupervisorPolicy) -> Self {
        Self {
            policy,
            marker: PhantomData,
        }
    }
}

type DynamicLifecycleOf<Child, Key> = DynamicLifecycle<Key, BehaviorOf<Child>, ImmediateStartup>;
type DynamicDiagnosticOf<Child, Key> = DynamicDiagnostic<Key, BehaviorOf<Child>, ImmediateStartup>;
type DynamicLifecycleRoute<Child, Key> =
    Recipient<MessageProtocol<MailAddr, DynamicLifecycleOf<Child, Key>>>;
type DynamicDiagnosticRoute<Child, Key> =
    Recipient<MessageProtocol<MailAddr, DynamicDiagnosticOf<Child, Key>>>;
type RawDynamicSupervisor<Child, Key> = DynamicSupervisor<
    Key,
    BehaviorOf<Child>,
    ImmediateStartup,
    DynamicLifecycleRoute<Child, Key>,
    DynamicDiagnosticRoute<Child, Key>,
    ExactReplies,
>;
type SettledDynamicSupervisor<Child, Key> =
    StopOnShutdown<SettledSupervisor<RawDynamicSupervisor<Child, Key>, StartedChildren<Key>>>;

/// Why a dynamic child did not become ready.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ChildNotReady {
    /// The runtime refused to create the child.
    #[error("the child could not be created")]
    CreationRejected(#[source] CreationRejection),
    /// The child was not created, for a reason that belongs to its supervisor.
    #[error("the child was not created")]
    Uncreated,
    /// The proxy did not take the child.
    #[error("the child's proxy refused the change")]
    ProxyRefused,
    /// The child ended by itself before it was ready.
    #[error("the child ended before it was ready: {0:?}")]
    Ended(Exit<MailAddr>),
    /// The child failed or panicked before it was ready.
    #[error("the child crashed before it was ready: {0:?}")]
    Crashed(Crash),
    /// A stop, a shutdown or the end of the proxy came first.
    #[error("the change was interrupted: {0:?}")]
    Interrupted(WorkerChangeInterruption),
    /// The change was cancelled with its [`CancelAuthority`].
    #[error("the change was cancelled")]
    Cancelled,
    /// The key was released.
    #[error("the child's entry retired: {0:?}")]
    Retired(EntryRetirement),
}

impl ChildNotReady {
    fn stopped(stopped: &ChildStopped<MailAddr>) -> Self {
        match stopped.outcome {
            Ok(exit) => Self::Ended(exit),
            Err(crash) => Self::Crashed(crash),
        }
    }

    const fn uncreated<Worker: Behavior>(rejection: &WorkerCreationRejection<Worker>) -> Self {
        match rejection {
            WorkerCreationRejection::WorkerPanicked { .. } => Self::Crashed(Crash::Panicked),
            WorkerCreationRejection::WorkerRejected { .. } => Self::Crashed(Crash::Failed),
            WorkerCreationRejection::HostRejected { reason, .. }
            | WorkerCreationRejection::CreationRejected { reason, .. } => {
                Self::CreationRejected(*reason)
            }
            WorkerCreationRejection::Unavailable { .. }
            | WorkerCreationRejection::NamespaceExhausted { .. }
            | WorkerCreationRejection::InterpreterCorrupt { .. }
            | WorkerCreationRejection::InterpretationSkipped { .. } => Self::Uncreated,
        }
    }

    fn drained<Worker, Plan>(drain: &ProxyDrain<Worker, Plan>) -> Self
    where
        Worker: Behavior<Protocol: Protocol<Addr = MailAddr>>,
        Plan: StartupPlan,
    {
        match drain {
            ProxyDrain::InitializationRejected { stopped, .. }
            | ProxyDrain::InitializationStopped {
                returned: stopped, ..
            }
            | ProxyDrain::InitializationCompleted { stopped, .. }
            | ProxyDrain::StartupRefused { stopped, .. }
            | ProxyDrain::StartupRejected { stopped, .. }
            | ProxyDrain::StartupCompleted { stopped, .. } => Self::stopped(stopped),
        }
    }

    fn started<Worker, Plan>(outcome: &InitialWorkerOutcome<Worker, Plan>) -> Self
    where
        Worker: Behavior<Protocol: Protocol<Addr = MailAddr>>,
        Plan: StartupPlan,
    {
        match outcome {
            InitialWorkerOutcome::Resolved {
                result: WorkerStartResult::CreationRejected { rejection, .. },
            } => Self::uncreated(rejection),
            InitialWorkerOutcome::Resolved {
                result: WorkerStartResult::Unavailable { drain, .. },
            } => Self::drained(drain),
            _ => Self::ProxyRefused,
        }
    }

    fn replaced<Worker, Plan>(failure: &ReplacementFailure<Worker, Plan>) -> Self
    where
        Worker: Behavior<Protocol: Protocol<Addr = MailAddr>>,
        Plan: StartupPlan,
        StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
    {
        match failure {
            ReplacementFailure::ProxyRefused { .. }
            | ReplacementFailure::WorkerAttemptsExhausted { .. } => Self::ProxyRefused,
            ReplacementFailure::WorkerCreationRejected { rejection, .. } => {
                Self::uncreated(rejection)
            }
            ReplacementFailure::WorkerUnavailable { drain } => Self::drained(drain),
        }
    }
}

/// What the supervisor tells the callers that wait for the child under `key`.
#[derive(Clone, Debug)]
pub(crate) struct ChildChange<Key> {
    key: Key,
    generation: u64,
    obstacle: Option<ChildNotReady>,
}

impl<Key: Clone> ChildChange<Key> {
    fn of<Worker, Plan>(message: &DynamicLifecycle<Key, Worker, Plan>) -> Self
    where
        Worker: Behavior<Protocol: Protocol<Addr = MailAddr>>,
        Plan: StartupPlan,
        StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
    {
        let (key, generation, obstacle) = match message {
            DynamicLifecycle::Started {
                key, generation, ..
            }
            | DynamicLifecycle::Replaced {
                key, generation, ..
            }
            | DynamicLifecycle::StopFinished {
                key, generation, ..
            }
            | DynamicLifecycle::CommandUnavailable {
                key, generation, ..
            } => (key, generation, None),
            DynamicLifecycle::StartCreationRejected {
                key, generation, ..
            } => (key, generation, Some(ChildNotReady::Uncreated)),
            DynamicLifecycle::StartInputRejected { key, generation }
            | DynamicLifecycle::ReplacementInputRejected {
                key, generation, ..
            } => (key, generation, Some(ChildNotReady::ProxyRefused)),
            DynamicLifecycle::WorkerChangeInterrupted {
                key,
                generation,
                interruption,
                ..
            } => (
                key,
                generation,
                Some(ChildNotReady::Interrupted(*interruption)),
            ),
            DynamicLifecycle::StartOutcomeRejected {
                key,
                generation,
                outcome,
                ..
            } => (key, generation, Some(ChildNotReady::started(outcome))),
            DynamicLifecycle::ReplacementFailed {
                key,
                generation,
                failure,
                ..
            } => (key, generation, Some(ChildNotReady::replaced(failure))),
            DynamicLifecycle::UnexpectedWorkerStopped {
                key,
                generation,
                stopped,
                ..
            } => (key, generation, Some(ChildNotReady::stopped(stopped))),
            DynamicLifecycle::OperationCancelled {
                key, generation, ..
            } => (key, generation, Some(ChildNotReady::Cancelled)),
            DynamicLifecycle::EntryRetired {
                key,
                generation,
                cause,
            } => (key, generation, Some(ChildNotReady::Retired(*cause))),
        };
        Self {
            key: key.clone(),
            generation: *generation,
            obstacle,
        }
    }
}

/// The changes of one key, read by a caller that waits for its child.
struct ChildNews<Key> {
    changes: broadcast::Receiver<ChildChange<Key>>,
    latest: Option<ChildChange<Key>>,
}

impl<Key: Clone + Eq> ChildNews<Key> {
    /// Wait until the child under `key` may have another status.
    async fn changed(&mut self, key: &Key) {
        loop {
            match self.changes.recv().await {
                Ok(change) if change.key == *key => {
                    self.note(change);
                    return;
                }
                Ok(_other) => {}
                // A change of this key may be among the missed ones. The reference holds a
                // sender, so the channel outlives this wait.
                Err(RecvError::Lagged(_) | RecvError::Closed) => return,
            }
        }
    }

    /// Why the child under `key` is not ready, as far as the supervisor has told.
    fn obstacle(mut self, key: &Key) -> Option<ChildNotReady> {
        loop {
            match self.changes.try_recv() {
                Ok(change) if change.key == *key => self.note(change),
                Ok(_) | Err(TryRecvError::Lagged(_)) => {}
                Err(TryRecvError::Empty | TryRecvError::Closed) => break,
            }
        }
        self.latest.and_then(|change| change.obstacle)
    }

    /// Keep `change`, unless it only repeats that the child already known to have failed is
    /// gone.
    fn note(&mut self, change: ChildChange<Key>) {
        let known = self.latest.as_ref().is_some_and(|latest| {
            latest.generation == change.generation && latest.obstacle.is_some()
        });
        if !(known && matches!(change.obstacle, Some(ChildNotReady::Retired(_)))) {
            self.latest = Some(change);
        }
    }
}

/// The keys whose child became ready and has not retired, kept by the
/// supervisor so each retirement is counted against a child that started.
///
/// An entry can retire without ever starting, when its first worker never
/// becomes ready, so a retirement alone does not prove a running child ended.
pub(crate) struct StartedChildren<Key> {
    keys: BTreeSet<Key>,
    recovery: DynamicRecoveryLedger<Key>,
    signs: Arc<DynamicVitalSigns>,
    changes: broadcast::Sender<ChildChange<Key>>,
}

impl<Key, Event> ObserveSupervisorEvent<Event> for StartedChildren<Key> {}

impl<Key, Worker, Plan> ObserveLifecycle<DynamicLifecycle<Key, Worker, Plan>>
    for StartedChildren<Key>
where
    Key: Clone + Ord + Send + 'static,
    Worker: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Plan: StartupPlan,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    type Observation = DynamicObservation<ChildChange<Key>>;

    fn observe(&mut self, message: &DynamicLifecycle<Key, Worker, Plan>) -> Self::Observation {
        let mut unrecovered_keys = None;
        let change = match message {
            DynamicLifecycle::Started { key, .. } => {
                if self.keys.insert(key.clone()) {
                    DynamicChange::ChildStarted
                } else {
                    DynamicChange::Unrecorded
                }
            }
            DynamicLifecycle::EntryRetired { key, .. } => {
                unrecovered_keys = self.recovery.clear_key(key);
                if self.keys.remove(key) {
                    if unrecovered_keys.is_some() {
                        DynamicChange::UnrecoveredChildRetired
                    } else {
                        DynamicChange::ChildRetired
                    }
                } else {
                    DynamicChange::Unrecorded
                }
            }
            DynamicLifecycle::Replaced { key, .. } => {
                unrecovered_keys = self.recovery.clear_key(key);
                DynamicChange::ChildRestarted
            }
            DynamicLifecycle::UnexpectedWorkerStopped {
                key, disposition, ..
            } => {
                let (change, updated) = self.recovery.worker_stopped(key, *disposition);
                unrecovered_keys = updated;
                change
            }
            DynamicLifecycle::ReplacementFailed { .. } => DynamicChange::ChildFailed,
            DynamicLifecycle::StartCreationRejected { .. }
            | DynamicLifecycle::WorkerChangeInterrupted { .. }
            | DynamicLifecycle::StartInputRejected { .. }
            | DynamicLifecycle::ReplacementInputRejected { .. }
            | DynamicLifecycle::StartOutcomeRejected { .. }
            | DynamicLifecycle::StopFinished { .. }
            | DynamicLifecycle::CommandUnavailable { .. }
            | DynamicLifecycle::OperationCancelled { .. } => DynamicChange::Unrecorded,
        };
        DynamicObservation {
            signs: Arc::clone(&self.signs),
            change,
            unrecovered_keys,
            // A caller subscribes before it submits, so none can miss its own child here.
            news: (self.changes.receiver_count() > 0).then(|| ChildChange::of(message)),
            audience: self.changes.clone(),
        }
    }

    fn record(observation: Self::Observation) {
        observation.record();
    }
}
type DynamicCommandOf<Child, Key> =
    DynamicCommand<Key, BehaviorOf<Child>, ImmediateStartup, ExactReplies>;
type DynamicManagementProtocol<Child, Key> =
    MessageProtocol<MailAddr, DynamicCommandOf<Child, Key>>;

impl<
    Lifecycle,
    Diagnostic,
    DiagnosticRoute,
    ProxyObservations,
    ProxyOperations,
    ShutdownSchedules,
    StartReplies,
    ReplaceReplies,
    StopReplies,
    QueryReplies,
    CancelReplies,
    Observer,
> SettleLifecycle<Observer>
    for DynamicSupervisorRequests<
        ProxyObservations,
        ProxyOperations,
        ShutdownSchedules,
        StartReplies,
        ReplaceReplies,
        StopReplies,
        QueryReplies,
        CancelReplies,
        Vec<Delivery<MessageProtocol<MailAddr, Lifecycle>>>,
        InterpreterRequests<DiagnosticAction<DiagnosticRoute, Diagnostic>>,
    >
where
    Lifecycle: Send + 'static,
    Diagnostic: Send + 'static,
    Observer: ObserveLifecycle<Lifecycle>,
    DynamicSupervisorRequests<
        ProxyObservations,
        ProxyOperations,
        ShutdownSchedules,
        StartReplies,
        ReplaceReplies,
        StopReplies,
        QueryReplies,
        CancelReplies,
        InterpreterRequests<LifecycleObservation<Lifecycle, Observer>>,
        InterpreterRequests<LifecycleObservation<Diagnostic, Unobserved>>,
    >: SendEffects,
{
    type Settled = DynamicSupervisorRequests<
        ProxyObservations,
        ProxyOperations,
        ShutdownSchedules,
        StartReplies,
        ReplaceReplies,
        StopReplies,
        QueryReplies,
        CancelReplies,
        InterpreterRequests<LifecycleObservation<Lifecycle, Observer>>,
        InterpreterRequests<LifecycleObservation<Diagnostic, Unobserved>>,
    >;

    fn settle_lifecycle(self, observer: &mut Observer) -> Self::Settled {
        let lifecycle = self
            .lifecycle
            .into_iter()
            .map(|delivery| LifecycleObservation::of(delivery.message, observer))
            .collect();
        let diagnostics = self
            .diagnostics
            .into_iter()
            .map(|action| match action {
                DiagnosticAction::Deliver { diagnostic, .. }
                | DiagnosticAction::Terminal { diagnostic } => {
                    LifecycleObservation::of(diagnostic, &mut Unobserved)
                }
            })
            .collect();
        DynamicSupervisorRequests {
            proxy_observations: self.proxy_observations,
            proxy_operations: self.proxy_operations,
            shutdown_schedules: self.shutdown_schedules,
            start_replies: self.start_replies,
            replace_replies: self.replace_replies,
            stop_replies: self.stop_replies,
            query_replies: self.query_replies,
            cancel_replies: self.cancel_replies,
            lifecycle: InterpreterRequests::new(lifecycle),
            diagnostics: InterpreterRequests::new(diagnostics),
        }
    }
}

impl<Child, Key, Identity> Registration<Identity> for DynamicSupervisorEntry<Child, Key>
where
    Child: RegisteredActor,
    Key: Clone + Ord + Send + Sync + 'static,
    Identity: AppIdentity,
    StableProxy<BehaviorOf<Child>, ImmediateStartup>: Behavior<
            Protocol = ProtocolOf<Child>,
            Event: Send,
            Sends: Send,
            Error: Send,
            Ph: Send,
            Birth: BirthMode<Child: Send>,
        >,
    SettledDynamicSupervisor<Child, Key>: LaunchOn<AppSpaces>
        + ShutdownLane<Outermost>
        + Behavior<Protocol = DynamicManagementProtocol<Child, Key>>,
    DynamicManagementProtocol<Child, Key>:
        Protocol<Addr = MailAddr, Msg = DynamicCommandOf<Child, Key>>,
{
    type Started = DynamicSupervisorRef<Child, Key>;
}

impl<Child, Key, Identity> StartEntry<Identity> for DynamicSupervisorEntry<Child, Key>
where
    Child: RegisteredActor,
    Key: Clone + Ord + Send + Sync + 'static,
    Identity: AppIdentity,
    StableProxy<BehaviorOf<Child>, ImmediateStartup>: Behavior<
            Protocol = ProtocolOf<Child>,
            Event: Send,
            Sends: Send,
            Error: Send,
            Ph: Send,
            Birth: BirthMode<Child: Send>,
        >,
    SettledDynamicSupervisor<Child, Key>: LaunchOn<AppSpaces>
        + ShutdownLane<Outermost>
        + Behavior<Protocol = DynamicManagementProtocol<Child, Key>>,
    DynamicManagementProtocol<Child, Key>:
        Protocol<Addr = MailAddr, Msg = DynamicCommandOf<Child, Key>>,
{
    fn keys() -> Vec<EntryKey> {
        vec![EntryKey::of::<DynamicSupervisorKey<Child, Key>>()]
    }

    async fn start(
        self,
        custody: &mut Custody,
        _identity: &mut Identity::Opened,
    ) -> Result<Self::Started, StartupRefusal> {
        const { takes_single_calls::<Child>() };
        let name = actor_name::<DynamicSupervisorKey<Child, Key>>();
        let inner = directory::new(directory::Config {
            entries: self.policy.entries,
            startup: self.policy.startup,
            exit: self.policy.unexpected_exit,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            lifecycle: Recipient::global(MailAddr::APPLICATION_ROOT),
            diagnostics: DiagnosticDisposition::deliver_to(Recipient::global(
                MailAddr::APPLICATION_ROOT,
            )),
        });
        let signs = Arc::new(DynamicVitalSigns::default());
        let changes = broadcast::Sender::new(CHANGE_BACKLOG);
        let started = StartedChildren {
            keys: BTreeSet::new(),
            recovery: DynamicRecoveryLedger::new(),
            signs: Arc::clone(&signs),
            changes: changes.clone(),
        };
        let supervisor: SettledDynamicSupervisor<Child, Key> =
            StopOnShutdown::new(SettledSupervisor::new(inner, started));
        let root = start_root(name, supervisor, keep_unread, custody)
            .await
            .map_err(|refusal| refusal.of(name))?;
        let directory = root.endpoint.established_recipient();
        let termination = root.endpoint.termination_observation();
        let allocations = custody.host().allocations.clone();
        custody.track(root.running.reported_as(NodeVitalSigns::Dynamic {
            kind: ActorNodeKind::DynamicSupervisor,
            signs,
        }));
        Ok(DynamicSupervisorRef {
            directory,
            termination,
            allocations,
            changes,
        })
    }
}

/// Failure starting or replacing a dynamic child on [`DynamicSupervisorRef`].
#[derive(thiserror::Error)]
pub enum DynamicSupervisorError<Key: fmt::Debug, Child: RegisteredActor, Reason: fmt::Debug> {
    /// Local reply mailbox or delivery to the supervisor failed.
    #[error("could not reach the dynamic supervisor")]
    Delivery(#[from] LocalCallError),
    /// The dynamic supervisor rejected admission of the child change.
    #[error("dynamic supervisor rejected child change: {:?}", .0.reason)]
    Rejected(Box<WorkerChangeRejection<Key, BehaviorOf<Child>, ImmediateStartup, Reason>>),
    /// The child failed initialization or exited before reaching `Ready`.
    #[error("dynamic child stopped before becoming ready")]
    StoppedBeforeReady {
        /// Key of the child that stopped before readiness.
        key: Key,
        /// Cancellation authority issued when startup was accepted.
        cancel: CancelAuthority<Key>,
        /// Why it stopped. `None` when more children changed at once than the supervisor
        /// remembers for its callers.
        #[source]
        cause: Option<ChildNotReady>,
    },
}

impl<Key: fmt::Debug, Child: RegisteredActor, Reason: fmt::Debug> fmt::Debug
    for DynamicSupervisorError<Key, Child, Reason>
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Delivery(cause) => formatter.debug_tuple("Delivery").field(cause).finish(),
            Self::Rejected(rejected) => formatter
                .debug_struct("Rejected")
                .field("key", &rejected.key)
                .field("reason", &rejected.reason)
                .finish_non_exhaustive(),
            Self::StoppedBeforeReady { key, cause, .. } => formatter
                .debug_struct("StoppedBeforeReady")
                .field("key", key)
                .field("cause", cause)
                .finish_non_exhaustive(),
        }
    }
}

/// Failure stopping a dynamic child on [`DynamicSupervisorRef`].
#[derive(Debug, thiserror::Error)]
pub enum DynamicStopError<Key: fmt::Debug> {
    /// Local reply mailbox or delivery to the supervisor failed.
    #[error("could not reach the dynamic supervisor")]
    Delivery(#[from] LocalCallError),
    /// The dynamic supervisor rejected the stop request.
    #[error("dynamic supervisor rejected stop: {0:?}")]
    Rejected(StopRejection<Key>),
}

/// Live authority and typed client handles for a ready child under [`DynamicSupervisorRef`].
pub struct StartedChild<Child: RegisteredActor, Key> {
    /// Key under which the child is supervised.
    pub key: Key,
    /// Affine authority to cancel this child operation.
    pub cancel: CancelAuthority<Key>,
    /// Typed actor client pointing at the child's stable proxy.
    pub actor: ActorRef<Child>,
    /// Flat protocol endpoint erasing the child's internal behavior wrappers.
    pub endpoint: EndpointRef<ProtocolOf<Child>>,
}

impl<Child: RegisteredActor, Key: fmt::Debug> fmt::Debug for StartedChild<Child, Key> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StartedChild")
            .field("key", &self.key)
            .field("actor", &self.actor)
            .finish_non_exhaustive()
    }
}

/// Cloneable typed handle to a registered [`DynamicSupervisor`] (`B10`).
pub struct DynamicSupervisorRef<Child: RegisteredActor, Key> {
    directory: EstablishedRecipient<DynamicManagementProtocol<Child, Key>>,
    termination: Observation<Termination<MailAddr>>,
    allocations: ApplicationAddresses,
    changes: broadcast::Sender<ChildChange<Key>>,
}

impl<Child: RegisteredActor, Key> Clone for DynamicSupervisorRef<Child, Key> {
    fn clone(&self) -> Self {
        Self {
            directory: self.directory.clone(),
            termination: self.termination.clone(),
            allocations: self.allocations.clone(),
            changes: self.changes.clone(),
        }
    }
}

impl<Child: RegisteredActor, Key> fmt::Debug for DynamicSupervisorRef<Child, Key> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DynamicSupervisorRef")
            .field("child", &type_name::<Child>())
            .field("key", &type_name::<Key>())
            .finish_non_exhaustive()
    }
}

impl<Child, Key> DynamicSupervisorRef<Child, Key>
where
    Child: RegisteredActor,
    ProtocolOf<Child>: Protocol<Addr = MailAddr>,
    Key: Clone + Ord + fmt::Debug + Send + Sync + 'static,
{
    async fn exchange<ReplyMsg>(
        &self,
        build: impl FnOnce(
            EstablishedRecipient<MessageProtocol<MailAddr, ReplyMsg>>,
        ) -> DynamicCommandOf<Child, Key>,
    ) -> Result<ReplyMsg, LocalCallError>
    where
        ReplyMsg: Send + 'static,
    {
        let capacity = crate::MailboxCapacity::new(1)
            .expect("minimum dynamic supervisor reply mailbox is positive");
        let mut inbox = ExternalActor::<MessageProtocol<MailAddr, ReplyMsg>>::establish(
            &self.allocations,
            capacity,
        )
        .map_err(LocalCallError::Allocation)?;
        let command = build(inbox.recipient());
        inbox.send(&self.directory, command).await.map_err(closed)?;
        let mut terminated = pin!(self.termination.clone().into_future());
        let delivery = tokio::select! {
            biased;
            reply = inbox.receive() => reply.ok_or(LocalCallError::Closed)?,
            _stopped = &mut terminated => return Err(LocalCallError::Closed),
        };
        Ok(delivery.message)
    }

    /// Admit `child` under `key`, returning its [`WorkerChangeReceipt`]
    /// (carrying affine [`CancelAuthority`]) as soon as admission succeeds.
    ///
    /// # Errors
    ///
    /// Returns [`DynamicSupervisorError`] if the supervisor is closed or rejects admission.
    pub async fn start(
        &self,
        key: Key,
        child: Child,
    ) -> Result<WorkerChangeReceipt<Key>, DynamicSupervisorError<Key, Child, StartRejection>> {
        let submission = WorkerSubmission::immediate(child.into_behavior());
        let reply = self
            .exchange(|reply_to| DynamicCommand::Start {
                key,
                submission,
                reply_to,
            })
            .await?;
        reply.map_err(|rejection| DynamicSupervisorError::Rejected(Box::new(rejection)))
    }

    /// Start `child` under `key` and wait until its stable proxy reaches
    /// `Ready`, returning [`StartedChild`] (`cancel`, `actor`, and `endpoint`).
    ///
    /// # Errors
    ///
    /// Returns [`DynamicSupervisorError`] if admission fails or the child exits before readiness.
    pub async fn start_ready(
        &self,
        key: Key,
        child: Child,
    ) -> Result<StartedChild<Child, Key>, DynamicSupervisorError<Key, Child, StartRejection>> {
        let news = self.news();
        let receipt = self.start(key, child).await?;
        self.await_ready(receipt, news).await
    }

    /// Replace the child currently retained under `key`, returning the new
    /// [`WorkerChangeReceipt`] (`cancel`).
    ///
    /// # Errors
    ///
    /// Returns [`DynamicSupervisorError`] if the supervisor is closed or rejects replacement.
    pub async fn replace(
        &self,
        key: Key,
        child: Child,
    ) -> Result<WorkerChangeReceipt<Key>, DynamicSupervisorError<Key, Child, ReplaceRejection>>
    {
        let submission = WorkerSubmission::immediate(child.into_behavior());
        let reply = self
            .exchange(|reply_to| DynamicCommand::Replace {
                key,
                submission,
                reply_to,
            })
            .await?;
        reply.map_err(|rejection| DynamicSupervisorError::Rejected(Box::new(rejection)))
    }

    /// Replace the child under `key` and wait until the replacement reaches
    /// `Ready`, returning [`StartedChild`].
    ///
    /// # Errors
    ///
    /// Returns [`DynamicSupervisorError`] if replacement fails or the child exits before readiness.
    pub async fn replace_ready(
        &self,
        key: Key,
        child: Child,
    ) -> Result<StartedChild<Child, Key>, DynamicSupervisorError<Key, Child, ReplaceRejection>>
    {
        let news = self.news();
        let receipt = self.replace(key, child).await?;
        self.await_ready(receipt, news).await
    }

    /// Request orderly stop of the child under `key`.
    ///
    /// # Errors
    ///
    /// Returns [`DynamicStopError`] if the supervisor is closed or rejects the stop request.
    pub async fn stop(&self, key: Key) -> Result<Key, DynamicStopError<Key>> {
        let reply = self
            .exchange(|reply_to| DynamicCommand::Stop { key, reply_to })
            .await?;
        reply.map_err(DynamicStopError::Rejected)
    }

    /// Cancel an accepted start or replacement using its affine [`CancelAuthority`].
    ///
    /// # Errors
    ///
    /// Returns [`LocalCallError`] if the supervisor cannot be reached.
    pub async fn cancel(
        &self,
        authority: CancelAuthority<Key>,
    ) -> Result<CancellationReceipt<Key, BehaviorOf<Child>, ImmediateStartup>, LocalCallError> {
        self.exchange(|reply_to| DynamicCommand::Cancel {
            authority,
            reply_to,
        })
        .await
    }

    /// Query the current [`QueryReply`] status of `key` (returning its stable
    /// proxy capability when `Ready`).
    ///
    /// # Errors
    ///
    /// Returns [`LocalCallError`] if the supervisor cannot be reached.
    pub async fn query(
        &self,
        key: Key,
    ) -> Result<QueryReply<Key, ProtocolOf<Child>>, LocalCallError> {
        self.exchange(|reply_to| DynamicCommand::Query { key, reply_to })
            .await
    }

    fn news(&self) -> ChildNews<Key> {
        ChildNews {
            changes: self.changes.subscribe(),
            latest: None,
        }
    }

    async fn await_ready<Reason: fmt::Debug>(
        &self,
        receipt: WorkerChangeReceipt<Key>,
        mut news: ChildNews<Key>,
    ) -> Result<StartedChild<Child, Key>, DynamicSupervisorError<Key, Child, Reason>> {
        let WorkerChangeReceipt { key, cancel } = receipt;
        let mut terminated = pin!(self.termination.clone().into_future());
        loop {
            match self.query(key.clone()).await? {
                QueryReply::Known {
                    status: DynamicStatus::Ready { proxy },
                    ..
                } => {
                    let endpoint = EndpointRef::new(proxy.clone(), self.allocations.clone());
                    let client = LocalClient::<Child>::new(proxy, self.allocations.clone());
                    return Ok(StartedChild {
                        key,
                        cancel,
                        actor: client.into(),
                        endpoint,
                    });
                }
                QueryReply::Unknown { .. }
                | QueryReply::Known {
                    status:
                        DynamicStatus::Empty
                        | DynamicStatus::Stopping
                        | DynamicStatus::Cancelling
                        | DynamicStatus::Retiring
                        | DynamicStatus::Draining,
                    ..
                } => {
                    let cause = news.obstacle(&key);
                    return Err(DynamicSupervisorError::StoppedBeforeReady { key, cancel, cause });
                }
                QueryReply::Known {
                    status:
                        DynamicStatus::CreatingProxy
                        | DynamicStatus::WaitingForStartup
                        | DynamicStatus::AwaitingProxy
                        | DynamicStatus::Replacing,
                    ..
                } => tokio::select! {
                    biased;
                    () = news.changed(&key) => {}
                    _stopped = &mut terminated => return Err(LocalCallError::Closed.into()),
                },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use core::convert::Infallible;

    use behavior::{
        Actions, ActiveTurn, Behavior, BehaviorActed, InitializationTurn, MessageProtocol, Never,
        NoBirths, User,
    };
    use behavior_actors::{Crash, Exit, StopOnShutdown};

    use super::{ChildNotReady, DynamicSupervisorError, DynamicSupervisorPolicy};
    use crate::address::MailAddr;
    use crate::application::{App, ShutdownError};

    /// A child that never becomes ready.
    enum Doomed {
        Panics,
        Stops,
    }

    impl Behavior for Doomed {
        type Protocol = MessageProtocol<MailAddr, ()>;
        type Event = User<MailAddr, ()>;
        type Sends = Vec<Never>;
        type Ph = Never;
        type Error = Infallible;
        type Birth = NoBirths;

        fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
            match self {
                Self::Panics => panic!("the child refuses to start"),
                Self::Stops => Ok(Actions::stop()),
            }
        }

        fn transition(&mut self, _: ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
            Ok(Actions::cont())
        }
    }

    #[tokio::test]
    async fn a_child_that_never_gets_ready_says_why() {
        let mut app = App::begin().open().await.expect("the application opens");
        let supervisor = app
            .dynamic_supervisor::<StopOnShutdown<Doomed>, u8>(DynamicSupervisorPolicy::standard())
            .await
            .expect("the supervisor starts");
        let app = app.ready().await.expect("the application starts");
        for (key, child, expected) in [
            (1, Doomed::Panics, ChildNotReady::Crashed(Crash::Panicked)),
            (2, Doomed::Stops, ChildNotReady::Ended(Exit::Normal)),
        ] {
            let refused = supervisor
                .start_ready(key, StopOnShutdown::new(child))
                .await
                .err();
            let Some(DynamicSupervisorError::StoppedBeforeReady { cause, .. }) = refused else {
                panic!("child {key} is not ready: {refused:?}");
            };
            assert_eq!(cause, Some(expected));
        }
        assert!(matches!(
            app.shutdown().await,
            Err(ShutdownError::Unclean { .. })
        ));
    }
}
