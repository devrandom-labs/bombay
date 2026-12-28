//! First-class `DynamicSupervisor` registration and typed handle on [`App`] (`B10`).

use core::any::type_name;
use core::fmt;
use core::future::IntoFuture;
use core::marker::PhantomData;
use core::pin::pin;
use std::collections::BTreeSet;
use std::sync::Arc;

use behavior::{
    Behavior, BirthMode, Delivery, EstablishedRecipient, Here, Inside, InterpreterRequests,
    MessageProtocol, Protocol, Recipient, SendEffects,
};
use behavior_actors::StopOnShutdown;
use behavior_actors::composition::replies::ExactReplies;
use behavior_actors::diagnostic::{DiagnosticAction, DiagnosticDisposition};
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::proxy::StableProxy;
use behavior_actors::supervisor::directory::{
    self, CancelAuthority, CancellationReceipt, DynamicCommand, DynamicDiagnostic,
    DynamicLifecycle, DynamicStatus, DynamicSupervisor, DynamicSupervisorRequests, EntryCapacity,
    QueryReply, ReplaceRejection, StartRejection, StopRejection, UnexpectedExit,
    WorkerChangeReceipt, WorkerChangeRejection,
};
use behavior_actors::worker::{ImmediateStartup, StartupLimit, StartupPlan, WorkerSubmission};

use super::actor::{
    ActorRef, BehaviorOf, LocalCallError, LocalClient, ProtocolOf, RegisteredActor, closed,
};
use super::custody::NodeVitalSigns;
use super::endpoint::EndpointRef;
use super::inspect::ActorNodeKind;
use super::registration::{
    RegistrationSlot, Standalone, StartEntry, StartRegistrations, StartupRefusal,
};
use super::root::{LaunchOn, Outermost, ShutdownLane, start_root};
use super::supervision::{LifecycleObservation, SettleLifecycle, SettledSupervisor};
use super::vital_signs::{
    DynamicChange, DynamicObservation, DynamicVitalSigns, ObserveLifecycle, Unobserved,
};
use super::{App, AppIdentity, Custody, RunningApp, actor_name};
use crate::address::{ApplicationAddresses, MailAddr};
use crate::interface::ExternalActor;
use crate::launch::keep_unread;
use crate::observe::Observation;
use crate::termination::Termination;
use crate::topology::AppSpaces;

/// Validated capacity, startup concurrency, and exit policy for [`App::dynamic_supervisor`].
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
pub struct DynamicSupervisorKey<Child, Key>(PhantomData<fn(Key) -> Child>);

/// Registration entry created by [`App::dynamic_supervisor`].
pub struct DynamicSupervisorEntry<Child, Key> {
    policy: DynamicSupervisorPolicy,
    marker: PhantomData<fn(Key) -> Child>,
}

impl<Child, Key> fmt::Debug for DynamicSupervisorEntry<Child, Key> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DynamicSupervisorEntry")
            .field("child", &type_name::<Child>())
            .field("key", &type_name::<Key>())
            .field("policy", &self.policy)
            .finish()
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

/// The keys whose child became ready and has not retired, kept by the
/// supervisor so each retirement is counted against a child that started.
///
/// An entry can retire without ever starting, when its first worker never
/// becomes ready, so a retirement alone does not prove a running child ended.
pub(crate) struct StartedChildren<Key> {
    keys: BTreeSet<Key>,
    signs: Arc<DynamicVitalSigns>,
}

impl<Key, Worker, Plan> ObserveLifecycle<DynamicLifecycle<Key, Worker, Plan>>
    for StartedChildren<Key>
where
    Key: Clone + Ord + Send + 'static,
    Worker: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Plan: StartupPlan,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    type Observation = DynamicObservation;

    fn observe(&mut self, message: &DynamicLifecycle<Key, Worker, Plan>) -> DynamicObservation {
        let change = match message {
            DynamicLifecycle::Started { key, .. } => {
                if self.keys.insert(key.clone()) {
                    DynamicChange::ChildStarted
                } else {
                    DynamicChange::Unrecorded
                }
            }
            DynamicLifecycle::EntryRetired { key, .. } => {
                if self.keys.remove(key) {
                    DynamicChange::ChildRetired
                } else {
                    DynamicChange::Unrecorded
                }
            }
            DynamicLifecycle::Replaced { .. } => DynamicChange::ChildRestarted,
            DynamicLifecycle::UnexpectedWorkerStopped { .. }
            | DynamicLifecycle::ReplacementFailed { .. } => DynamicChange::ChildFailed,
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
        }
    }

    fn record(observation: DynamicObservation) {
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

pub(crate) struct StartedDynamicSupervisor<Child: RegisteredActor, Key> {
    directory: EstablishedRecipient<DynamicManagementProtocol<Child, Key>>,
    termination: Observation<Termination<MailAddr>>,
    allocations: ApplicationAddresses,
}

impl<Child, Key> RegistrationSlot for DynamicSupervisorEntry<Child, Key>
where
    Child: RegisteredActor,
    Key: Clone + Ord + Send + Sync + 'static,
{
    type Key = DynamicSupervisorKey<Child, Key>;
    type Started = StartedDynamicSupervisor<Child, Key>;
    type Start = Standalone;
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
    fn check(&self) -> Result<(), StartupRefusal> {
        Ok(())
    }

    async fn start(
        self,
        custody: &mut Custody,
        _identity: &Identity::Running,
    ) -> Result<Self::Started, StartupRefusal> {
        let name = actor_name::<<Self as RegistrationSlot>::Key>();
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
        let started = StartedChildren {
            keys: BTreeSet::new(),
            signs: Arc::clone(&signs),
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
        Ok(StartedDynamicSupervisor {
            directory,
            termination,
            allocations,
        })
    }
}

impl<Actors, Store, Identity> App<Actors, Store, Identity> {
    /// Register a keyed [`DynamicSupervisor`] for children of type `Child`
    /// indexed by `Key`.
    #[allow(
        private_bounds,
        reason = "only the runtime starts registered dynamic supervisors"
    )]
    pub fn dynamic_supervisor<Child, Key>(
        self,
        policy: DynamicSupervisorPolicy,
    ) -> App<(DynamicSupervisorEntry<Child, Key>, Actors), Store, Identity>
    where
        DynamicSupervisorEntry<Child, Key>: StartEntry,
    {
        App {
            actors: (
                DynamicSupervisorEntry {
                    policy,
                    marker: PhantomData,
                },
                self.actors,
            ),
            store: self.store,
            identity: self.identity,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
            shutdown_budget: self.shutdown_budget,
        }
    }
}

/// Static lookup witness for a registered [`DynamicSupervisor`] on [`RunningApp`] or [`StartupContext`](crate::StartupContext).
#[diagnostic::on_unimplemented(
    message = "dynamic supervisor for `{Child}` with key `{Key}` was not registered on this `App`",
    label = "no dynamic supervisor for `{Child}` with key `{Key}` is among these registrations",
    note = "register it with `App::new().dynamic_supervisor::<Child, Key>(policy)` before `start`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime reads a started dynamic supervisor out of the registration list"
)]
pub trait HasDynamicSupervisor<Child, Key, Index>:
    SelectDynamicSupervisor<Child, Key, Index>
where
    Child: RegisteredActor,
    Key: Clone + Ord + Send + Sync + 'static,
{
}

impl<Child, Key, Index, Actors> HasDynamicSupervisor<Child, Key, Index> for Actors
where
    Child: RegisteredActor,
    Key: Clone + Ord + Send + Sync + 'static,
    Actors: SelectDynamicSupervisor<Child, Key, Index>,
{
}

#[diagnostic::on_unimplemented(
    message = "dynamic supervisor for `{Child}` with key `{Key}` was not registered on this `App`",
    label = "no dynamic supervisor for `{Child}` with key `{Key}` is among these registrations",
    note = "register it with `App::new().dynamic_supervisor::<Child, Key>(policy)` before `start`"
)]
pub(crate) trait SelectDynamicSupervisor<Child, Key, Index>: StartRegistrations
where
    Child: RegisteredActor,
    Key: Clone + Ord + Send + Sync + 'static,
{
    fn started(running: &Self::Running) -> &StartedDynamicSupervisor<Child, Key>;
}

impl<Child, Key, Slot, Older> SelectDynamicSupervisor<Child, Key, Here> for (Slot, Older)
where
    Child: RegisteredActor,
    Key: Clone + Ord + Send + Sync + 'static,
    Slot: RegistrationSlot<
            Key = DynamicSupervisorKey<Child, Key>,
            Started = StartedDynamicSupervisor<Child, Key>,
        >,
    Older: StartRegistrations,
{
    fn started(running: &Self::Running) -> &StartedDynamicSupervisor<Child, Key> {
        &running.0
    }
}

impl<Child, Key, Index, Slot, Older> SelectDynamicSupervisor<Child, Key, Inside<Index>>
    for (Slot, Older)
where
    Child: RegisteredActor,
    Key: Clone + Ord + Send + Sync + 'static,
    Slot: RegistrationSlot,
    Older: SelectDynamicSupervisor<Child, Key, Index>,
{
    fn started(running: &Self::Running) -> &StartedDynamicSupervisor<Child, Key> {
        Older::started(&running.1)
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
            Self::StoppedBeforeReady { key, .. } => formatter
                .debug_struct("StoppedBeforeReady")
                .field("key", key)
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
}

impl<Child: RegisteredActor, Key> Clone for DynamicSupervisorRef<Child, Key> {
    fn clone(&self) -> Self {
        Self {
            directory: self.directory.clone(),
            termination: self.termination.clone(),
            allocations: self.allocations.clone(),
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
    pub(crate) fn from_started(started: &StartedDynamicSupervisor<Child, Key>) -> Self {
        Self {
            directory: started.directory.clone(),
            termination: started.termination.clone(),
            allocations: started.allocations.clone(),
        }
    }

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
        let receipt = self.start(key, child).await?;
        self.await_ready(receipt).await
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
        let receipt = self.replace(key, child).await?;
        self.await_ready(receipt).await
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

    async fn await_ready<Reason: fmt::Debug>(
        &self,
        receipt: WorkerChangeReceipt<Key>,
    ) -> Result<StartedChild<Child, Key>, DynamicSupervisorError<Key, Child, Reason>> {
        let WorkerChangeReceipt { key, cancel } = receipt;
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
                    return Err(DynamicSupervisorError::StoppedBeforeReady { key, cancel });
                }
                QueryReply::Known {
                    status:
                        DynamicStatus::CreatingProxy
                        | DynamicStatus::WaitingForStartup
                        | DynamicStatus::AwaitingProxy
                        | DynamicStatus::Replacing,
                    ..
                } => tokio::task::yield_now().await,
            }
        }
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors: StartRegistrations, Store, Identity: AppIdentity> RunningApp<Actors, Store, Identity> {
    /// Obtain the cloneable [`DynamicSupervisorRef`] for `(Child, Key)`.
    #[must_use]
    pub fn dynamic_supervisor<Child, Key, Index>(&self) -> DynamicSupervisorRef<Child, Key>
    where
        Child: RegisteredActor,
        ProtocolOf<Child>: Protocol<Addr = MailAddr>,
        Key: Clone + Ord + fmt::Debug + Send + Sync + 'static,
        Actors: HasDynamicSupervisor<Child, Key, Index>,
    {
        let started = <Actors as SelectDynamicSupervisor<Child, Key, Index>>::started(&self.actors);
        DynamicSupervisorRef::from_started(started)
    }
}
