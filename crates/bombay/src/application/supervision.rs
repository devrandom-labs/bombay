//! One method actor restarted from its initial state whenever it fails.

use core::any::Any;
use core::convert::Infallible;
use core::future::{Future, IntoFuture};
use core::hash::Hash;
use core::pin::pin;
use core::time::Duration;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use behavior::{
    ActionItem, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, BirthMode, Delivery,
    EstablishedRecipient, InitializationTurn, InterpretItem, InterpreterRequest,
    InterpreterRequests, ItemSettlement, MessageProtocol, MisroutedSumEvent, Never,
    NoBirthProtocols, NoReturnToEmitter, OwnedItem, Protocol, Recipient, SendEffects, SendsFor,
};
use behavior_actors::StopOnShutdown;
use behavior_actors::composition::replies::ExactReplies;
use behavior_actors::diagnostic::{DiagnosticAction, DiagnosticDisposition};
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::proxy::StableProxy;
use behavior_actors::routing::RatePolicy;
use behavior_actors::supervisor::roster::{
    self, CapabilityResult, FailureReaction, FixedCommand, FixedLifecycle, FixedSupervisor,
    FixedSupervisorRequests, Recovery, RecoveryPolicy, Strategy, UnavailablePhase,
};
use behavior_actors::worker::{
    ImmediateStartup, OrderedRoles, RestartLimit, RestartRelease, StartupLimit, WorkerSource,
    WorkerSubmission,
};

use super::actor::{
    BehaviorOf, FlowCalls, LocalClient, MessageOf, ProtocolOf, RegisteredActor, takes_single_calls,
};
use super::custody::NodeVitalSigns;
use super::inspect::ActorNodeKind;
use super::rate_limited::{FlowOf, RateLimited};
use super::registration::{ActorRegistration, StartRegistration, Started, StartupRefusal};
use super::root::{
    LaunchOn, Outermost, RootBehavior, ShutdownLane, StartedRoot, start_root_with_host,
};
use super::vital_signs::{ObserveLifecycle, ObserveSupervisorEvent, RosterVitalSigns};
use super::{Custody, actor_name};
use crate::address::MailAddr;
use crate::capabilities::ApplicationCapabilities;
use crate::interface::{ExternalActor, ExternalActorError};
use crate::launch::keep_unread;
use crate::observe::Observation;
use crate::termination::Termination;
use crate::topology::AppSpaces;
use crate::worker_preparation::{WorkerPreparationSource, WorkerPreparationStart};

/// One method actor restarted from its initial state whenever it fails.
///
/// Built by [`MethodCalls::supervise`](crate::MethodCalls::supervise). A method
/// that panics stops the running actor; the supervisor starts a replacement
/// from a clone of the registered state, and the same
/// [`ActorRef`](crate::ActorRef) reaches it.
/// Calls that fail with the worker or arrive while its replacement is starting
/// end as [`LocalCallError::Unanswered`](crate::LocalCallError::Unanswered).
/// When restarts exceed the limit the supervisor stops, which
/// [`RunningApp::stopped`](crate::RunningApp::stopped) observes.
#[derive(Clone, Debug)]
pub struct Supervised<A> {
    state: A,
    budget: RestartBudget,
}

impl<A> Supervised<A> {
    /// Restarts allowed before the supervisor gives up: three within five
    /// seconds.
    pub const DEFAULT_RESTART_LIMIT: RestartLimit = RestartBudget::DEFAULT.limit();

    pub(crate) const fn new(state: A) -> Self {
        Self {
            state,
            budget: RestartBudget::DEFAULT,
        }
    }

    /// Allow at most `maximum` restarts within any `window`.
    #[must_use]
    pub const fn restart_limit(mut self, maximum: u32, window: Duration) -> Self {
        self.budget = RestartBudget { maximum, window };
        self
    }

    /// Admit at most `policy` calls per partition of `partition` and refuse
    /// the rest at once; see [`RateLimited`].
    ///
    /// A restart of the actor leaves the rates untouched.
    #[must_use]
    pub const fn rate_limited_by<Part, Select>(
        self,
        policy: RatePolicy,
        partition: Select,
    ) -> RateLimited<Self, Select>
    where
        A: RegisteredActor,
        Part: Clone + Eq + Hash + Send + 'static,
        Select: Fn(&MessageOf<A>) -> Part + Send + Sync + 'static,
    {
        RateLimited::new(self, policy, partition)
    }

    /// Admit at most `policy` calls per flow of the actor and refuse the rest
    /// at once; see [`FlowCalls`] and [`RateLimited`].
    #[must_use]
    pub const fn rate_limited(self, policy: RatePolicy) -> RateLimited<Self, FlowOf<A>>
    where
        A: FlowCalls,
    {
        self.rate_limited_by(policy, A::flow)
    }
}

/// Restarts a supervisor admits within one sliding window.
///
/// [`RestartLimit`] does not give its two values back, and the application
/// reports them, so a registration keeps them here.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RestartBudget {
    pub(crate) maximum: u32,
    pub(crate) window: Duration,
}

impl RestartBudget {
    /// Three restarts within five seconds.
    pub(crate) const DEFAULT: Self = Self {
        maximum: 3,
        window: Duration::from_secs(5),
    };

    pub(crate) const fn limit(self) -> RestartLimit {
        RestartLimit::new(self.maximum, self.window)
    }
}

/// Builds one fresh supervised member from a registration's initial state.
pub(crate) trait MemberSource: Clone + Send + 'static {
    /// The behavior one member runs.
    type Member: RootBehavior;

    /// A fresh member from the initial state.
    fn member(&self) -> Self::Member;
}

/// A method actor's own behavior, rebuilt from a clone of its initial state.
#[derive(Clone)]
pub(crate) struct Fresh<A> {
    state: A,
}

impl<A: RegisteredActor + Clone> MemberSource for Fresh<A> {
    type Member = BehaviorOf<A>;

    fn member(&self) -> BehaviorOf<A> {
        self.state.clone().into_behavior()
    }
}

type Submission<Source> = WorkerSubmission<<Source as MemberSource>::Member, ImmediateStartup>;

/// Rebuilds the supervised member from its registered initial state.
pub(crate) struct Restart<Source> {
    source: Source,
    signs: Arc<RosterVitalSigns>,
}

impl<Source: MemberSource> Restart<Source> {
    fn member(&self, role: usize) -> Submission<Source> {
        self.signs.recovering(role);
        WorkerSubmission::immediate(self.source.member())
    }
}

impl<Source: MemberSource> WorkerSource<usize, Source::Member, ImmediateStartup>
    for Restart<Source>
{
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

impl<Source: MemberSource> WorkerPreparationSource<usize, Source::Member, ImmediateStartup>
    for Restart<Source>
{
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Clone the registered state only when the preparation future is polled."
    )]
    async fn prepare_first(
        &mut self,
        role: &usize,
    ) -> WorkerPreparationStart<Source::Member, ImmediateStartup, Never, Never> {
        WorkerPreparationStart::Submitted(self.member(*role))
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Clone the registered state only when the preparation future is polled."
    )]
    async fn prepare_next(&mut self, role: &usize) -> Result<Submission<Source>, Never> {
        Ok(self.member(*role))
    }
}

type LifecycleOf<Member> = FixedLifecycle<usize, Member, ImmediateStartup>;
type LifecycleProtocol<Member> = MessageProtocol<MailAddr, LifecycleOf<Member>>;
type LifecycleRecipient<Member> = Recipient<LifecycleProtocol<Member>>;
/// A fixed supervisor over `usize` roles whose workers `Source` prepares.
pub(crate) type RosterSupervisor<Worker, Source> = FixedSupervisor<
    usize,
    Worker,
    ImmediateStartup,
    Source,
    Infallible,
    LifecycleRecipient<Worker>,
    ExactReplies,
    ExactReplies,
>;

/// Panic raised while disposing one supervisor lifecycle event outside every
/// transition.
pub(crate) struct LifecycleDisposalPanic {
    _payload: Box<dyn Any + Send>,
}

/// Records, then disposes, one supervisor lifecycle event outside every
/// transition so any call that raced with a worker restart settles its reply
/// token without terminating the supervisor, while preserving any destructor
/// panic as a rejected settlement (`ActorFailureAssessment::FailuresFound`).
pub(crate) struct LifecycleObservation<Message, Observer: ObserveLifecycle<Message>> {
    message: Option<Message>,
    observation: Option<Observer::Observation>,
}

impl<Message, Observer: ObserveLifecycle<Message>> LifecycleObservation<Message, Observer> {
    /// Derive what `message` changes, inside the publishing transition.
    pub(crate) fn of(message: Message, observer: &mut Observer) -> Self {
        let observation = observer.observe(&message);
        Self {
            message: Some(message),
            observation: Some(observation),
        }
    }

    /// Schedule a pure state observation derived without an accompanying message.
    pub(crate) const fn recorded(observation: Observer::Observation) -> Self {
        Self {
            message: None,
            observation: Some(observation),
        }
    }

    const fn empty() -> Self {
        Self {
            message: None,
            observation: None,
        }
    }
}

impl<Message: Send, Observer: ObserveLifecycle<Message>> OwnedItem
    for LifecycleObservation<Message, Observer>
{
    type Accepted = ();
    type Rejection = LifecycleDisposalPanic;
    type Prerequisite = Never;
}

impl<Message: Send, Observer: ObserveLifecycle<Message>> InterpreterRequest
    for LifecycleObservation<Message, Observer>
{
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

fn record_and_dispose<Message: Send, Observer: ObserveLifecycle<Message>>(
    input: &mut Option<LifecycleObservation<Message, Observer>>,
) -> Option<<LifecycleObservation<Message, Observer> as ActionItem>::Reply> {
    let mut published = input.take()?;
    let recorded = catch_unwind(AssertUnwindSafe(|| {
        if let Some(observation) = published.observation.take() {
            Observer::record(observation);
        }
        drop(published.message.take());
    }));
    let settlement = match recorded {
        Ok(()) => ItemSettlement::Accepted(()),
        Err(payload) => ItemSettlement::Rejected {
            item: LifecycleObservation::empty(),
            reason: LifecycleDisposalPanic { _payload: payload },
        },
    };
    Some(settlement)
}

impl<Responder, Spaces, Parent, Bindings, Path, Services, Message, Observer>
    InterpretItem<LifecycleObservation<Message, Observer>, Responder::Event, Path>
    for ApplicationCapabilities<Responder, Spaces, Parent, Bindings, Services>
where
    Responder: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Message: Send,
    Observer: ObserveLifecycle<Message>,
    Self: Send,
{
    #[expect(
        clippy::manual_async_fn,
        reason = "retain the original receiving-loan opaque future; an async function captures unused route tags and would require new lifetime bounds"
    )]
    fn interpret_item<'a>(
        &'a mut self,
        input: <LifecycleObservation<Message, Observer> as ActionItem>::Input<'a>,
        received: &'a mut Option<<LifecycleObservation<Message, Observer> as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        LifecycleObservation<Message, Observer>: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            if let Some(settlement) = record_and_dispose(input) {
                *received = Some(settlement);
            }
        }
    }
}

/// Accepts an event that reached the branch of a behavior sum that is not
/// live.
///
/// A supervisor group delivers each member's messages to that member's own
/// stable proxy, whose worker runs exactly that member's branch, so a typed
/// client never produces one. The event is disposed here, outside every
/// transition, where dropping it declines the call it carries.
impl<Responder, Spaces, Parent, Bindings, Path, Services, Left, Right>
    InterpretItem<MisroutedSumEvent<Left, Right>, Responder::Event, Path>
    for ApplicationCapabilities<Responder, Spaces, Parent, Bindings, Services>
where
    Responder: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Left: Send,
    Right: Send,
    Self: Send,
{
    #[expect(
        clippy::manual_async_fn,
        reason = "retain the original receiving-loan opaque future; an async function captures unused route tags and would require new lifetime bounds"
    )]
    fn interpret_item<'a>(
        &'a mut self,
        input: <MisroutedSumEvent<Left, Right> as ActionItem>::Input<'a>,
        received: &'a mut Option<<MisroutedSumEvent<Left, Right> as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        MisroutedSumEvent<Left, Right>: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            if let Some(misrouted) = input.take() {
                drop(misrouted);
                *received = Some(ItemSettlement::Accepted(()));
            }
        }
    }
}

/// Replaces a fixed supervisor's lifecycle-delivery lane with local
/// out-of-transition disposal so unavailable-during-restart calls never
/// terminate the supervisor and never require a second root actor.
pub(crate) trait SettleLifecycle<Observer> {
    type Settled: SendEffects;

    fn settle_lifecycle(self, observer: &mut Observer) -> Self::Settled;
}

impl<
    Lifecycle,
    ProxyObservations,
    WorkerPreparations,
    ProxyOperations,
    RestartSchedules,
    StatusReplies,
    CapabilityReplies,
    DiagnosticRoute,
    Diagnostic,
    Observer,
> SettleLifecycle<Observer>
    for FixedSupervisorRequests<
        ProxyObservations,
        WorkerPreparations,
        ProxyOperations,
        RestartSchedules,
        Vec<Delivery<MessageProtocol<MailAddr, Lifecycle>>>,
        StatusReplies,
        CapabilityReplies,
        InterpreterRequests<DiagnosticAction<DiagnosticRoute, Diagnostic>>,
    >
where
    Lifecycle: Send + 'static,
    Diagnostic: Send + 'static,
    Observer: ObserveLifecycle<Lifecycle> + ObserveLifecycle<Diagnostic>,
    FixedSupervisorRequests<
        ProxyObservations,
        WorkerPreparations,
        ProxyOperations,
        RestartSchedules,
        InterpreterRequests<LifecycleObservation<Lifecycle, Observer>>,
        StatusReplies,
        CapabilityReplies,
        InterpreterRequests<LifecycleObservation<Diagnostic, Observer>>,
    >: SendEffects,
{
    type Settled = FixedSupervisorRequests<
        ProxyObservations,
        WorkerPreparations,
        ProxyOperations,
        RestartSchedules,
        InterpreterRequests<LifecycleObservation<Lifecycle, Observer>>,
        StatusReplies,
        CapabilityReplies,
        InterpreterRequests<LifecycleObservation<Diagnostic, Observer>>,
    >;

    fn settle_lifecycle(self, observer: &mut Observer) -> Self::Settled {
        let disposals = self
            .lifecycle
            .into_iter()
            .map(|delivery| LifecycleObservation::of(delivery.message, observer))
            .collect();
        let diagnostics = self
            .diagnostics
            .into_requests()
            .into_iter()
            .map(|action| match action {
                DiagnosticAction::Deliver { diagnostic, .. }
                | DiagnosticAction::Terminal { diagnostic } => {
                    LifecycleObservation::of(diagnostic, observer)
                }
            })
            .collect();
        FixedSupervisorRequests {
            proxy_observations: self.proxy_observations,
            worker_preparations: self.worker_preparations,
            proxy_operations: self.proxy_operations,
            restart_schedules: self.restart_schedules,
            lifecycle: InterpreterRequests::new(disposals),
            status_replies: self.status_replies,
            capability_replies: self.capability_replies,
            diagnostics: InterpreterRequests::new(diagnostics),
        }
    }
}

/// Supervisor whose lifecycle lane is recorded by `Observer` and disposed
/// outside every transition instead of routed to `Terminate`.
pub(crate) struct SettledSupervisor<Supervisor, Observer> {
    inner: Supervisor,
    observer: Observer,
}

impl<Supervisor, Observer> SettledSupervisor<Supervisor, Observer> {
    pub(crate) const fn new(inner: Supervisor, observer: Observer) -> Self {
        Self { inner, observer }
    }
}

impl<Supervisor, Observer> BehaviorBase for SettledSupervisor<Supervisor, Observer> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Supervisor, Observer> Behavior for SettledSupervisor<Supervisor, Observer>
where
    Supervisor: Behavior<Ph = Never>,
    Observer: ObserveSupervisorEvent<Supervisor::Event>,
    Supervisor::Sends: SettleLifecycle<Observer>,
    <Supervisor::Sends as SettleLifecycle<Observer>>::Settled: SendsFor<Supervisor::Event>,
{
    type Protocol = Supervisor::Protocol;
    type Event = Supervisor::Event;
    type Sends = <Supervisor::Sends as SettleLifecycle<Observer>>::Settled;
    type Ph = Never;
    type Error = Supervisor::Error;
    type Birth = Supervisor::Birth;

    fn init(&mut self, turn: InitializationTurn) -> BehaviorActed<Self> {
        let observer = &mut self.observer;
        self.inner
            .init(turn)
            .map(|actions| actions.map_sends(|sends| sends.settle_lifecycle(observer)))
    }

    fn transition(&mut self, turn: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let observer = &mut self.observer;
        observer.before_transition(&event);
        self.inner
            .transition(turn, event)
            .map(|actions| actions.map_sends(|sends| sends.settle_lifecycle(observer)))
    }
}

/// A fixed supervisor whose lifecycle is recorded into its roster's vital
/// signs.
pub(crate) type RecordedRoster<Worker, Source> =
    StopOnShutdown<SettledSupervisor<RosterSupervisor<Worker, Source>, Arc<RosterVitalSigns>>>;
/// The settled supervisor of one member built by `Source`.
pub(crate) type SupervisorOf<Member, Source> = RecordedRoster<Member, Restart<Source>>;
/// What a fixed supervisor over `usize` roles is asked.
pub(crate) type RosterCommand<Service> =
    FixedCommand<MailAddr, usize, Service, ExactReplies, ExactReplies>;
pub(crate) type SupervisorCommand<A> = RosterCommand<ProtocolOf<A>>;

const MEMBER: usize = 0;

impl<A> ActorRegistration for Supervised<A>
where
    A: RegisteredActor + Clone,
    StableProxy<BehaviorOf<A>, ImmediateStartup>: Behavior<
            Protocol = ProtocolOf<A>,
            Event: Send,
            Sends: Send,
            Error: Send,
            Ph: Send,
            Birth: BirthMode<Child: Send>,
        >,
    SupervisorOf<BehaviorOf<A>, Fresh<A>>: LaunchOn<AppSpaces> + ShutdownLane<Outermost>,
    <SupervisorOf<BehaviorOf<A>, Fresh<A>> as Behavior>::Protocol:
        Protocol<Addr = MailAddr, Msg = SupervisorCommand<A>>,
{
    type Actor = A;
}

impl<A> StartRegistration for Supervised<A>
where
    A: RegisteredActor + Clone,
    StableProxy<BehaviorOf<A>, ImmediateStartup>: Behavior<
            Protocol = ProtocolOf<A>,
            Event: Send,
            Sends: Send,
            Error: Send,
            Ph: Send,
            Birth: BirthMode<Child: Send>,
        >,
    SupervisorOf<BehaviorOf<A>, Fresh<A>>: LaunchOn<AppSpaces> + ShutdownLane<Outermost>,
    <SupervisorOf<BehaviorOf<A>, Fresh<A>> as Behavior>::Protocol:
        Protocol<Addr = MailAddr, Msg = SupervisorCommand<A>>,
{
    fn start(
        self,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<Started<A>, StartupRefusal>> + Send + '_ {
        const { takes_single_calls::<A>() };
        let Self { state, budget } = self;
        let host = Arc::clone(&custody.host().spaces);
        let restarts = Restarts {
            budget,
            kind: ActorNodeKind::Supervised {
                max_restarts: budget.maximum,
                window: budget.window,
            },
        };
        start_supervised::<A, Fresh<A>, _>(Fresh { state }, restarts, host, custody)
    }
}

/// How often one supervised member restarts and how its node is reported.
pub(crate) struct Restarts {
    pub(crate) budget: RestartBudget,
    pub(crate) kind: ActorNodeKind,
}

/// Start one supervisor restarting the members `source` builds under
/// `restarts`, and reach its member through `A`'s client.
#[expect(
    clippy::manual_async_fn,
    reason = "the declared Send bound spares generic callers from proving the future Send through auto-trait leakage"
)]
pub(crate) fn start_supervised<A, Source, Host>(
    source: Source,
    restarts: Restarts,
    host: Arc<Host>,
    custody: &mut Custody,
) -> impl Future<Output = Result<Started<A>, StartupRefusal>> + Send + '_
where
    A: RegisteredActor,
    Host: Send + Sync + 'static,
    Source: MemberSource<Member: Behavior<Protocol = ProtocolOf<A>>>,
    StableProxy<Source::Member, ImmediateStartup>: Behavior<
            Protocol = ProtocolOf<A>,
            Event: Send,
            Sends: Send,
            Error: Send,
            Ph: Send,
            Birth: BirthMode<Child: Send>,
        >,
    SupervisorOf<Source::Member, Source>: LaunchOn<Host> + ShutdownLane<Outermost>,
    <SupervisorOf<Source::Member, Source> as Behavior>::Protocol:
        Protocol<Addr = MailAddr, Msg = SupervisorCommand<A>>,
{
    async move {
        let actor = actor_name::<A>();
        let Restarts { budget, kind } = restarts;
        let initial = source.clone();
        let signs = RosterVitalSigns::of(1);
        let built = roster::new(
            move |_role: &usize| WorkerSubmission::immediate(initial.member()),
            OrderedRoles::single(MEMBER),
            roster::Config {
                startup: StartupLimit::new(1)
                    .map_err(|_zero| StartupRefusal::NoWorkers { actor })?,
                recovery: Recovery::permanent(
                    Restart {
                        source,
                        signs: Arc::clone(&signs),
                    },
                    RecoveryPolicy {
                        strategy: Strategy::OneForOne,
                        limit: budget.limit(),
                        delay: RestartRelease::immediate(),
                    },
                ),
                failure: FailureReaction::StopSupervisor,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::terminate(),
            },
        )
        .publish_lifecycle(unrouted_lifecycle())
        .build();
        let supervisor: SupervisorOf<Source::Member, Source> = match built {
            Ok(inner) => StopOnShutdown::new(SettledSupervisor::new(inner, Arc::clone(&signs))),
            Err(rejected) => match rejected.workers.reason {},
        };
        let node = NodeVitalSigns::Roster {
            kind,
            signs,
            members: Vec::new(),
        };
        // The supervisor launches from the heap: inline, every layer of the
        // launch would hold it once more in the application's start future.
        let root = Box::pin(start_root_with_host::<_, _, Outermost>(
            actor,
            supervisor,
            host,
            keep_unread,
            &custody.host().with_lanes(A::MAILBOX_LANES),
        ))
        .await
        .map_err(|refusal| refusal.of(actor))?;
        let mut roster = track_roster(actor, root, node, custody)?;
        let proxy = roster
            .ready(MEMBER)
            .await
            .ok_or(StartupRefusal::Stopped { actor })?;
        let client = LocalClient::<A>::new(proxy, custody.host().allocations.clone());
        Ok(Started {
            client: client.into(),
            termination: roster.termination,
        })
    }
}

/// The lifecycle route every recorded supervisor is built with.
///
/// `FixedLifecycleRoute` is sealed and has no unrouted sink;
/// [`SettledSupervisor`] intercepts this logical-delivery lane and replaces
/// it with a local [`LifecycleObservation`] before any delivery to
/// `MailAddr::APPLICATION_ROOT` occurs.
pub(crate) fn unrouted_lifecycle<Worker>() -> LifecycleRecipient<Worker>
where
    Worker: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    StableProxy<Worker, ImmediateStartup>: Behavior<Protocol = Worker::Protocol>,
{
    Recipient::global(MailAddr::APPLICATION_ROOT)
}

/// One started fixed supervisor and the caller its roles are asked from.
pub(crate) struct StartedRoster<Service, Command>
where
    Service: Protocol<Addr = MailAddr, Msg: Send + 'static> + 'static,
    Command: Protocol<Addr = MailAddr>,
{
    supervisor: EstablishedRecipient<Command>,
    caller: ExternalActor<MessageProtocol<MailAddr, CapabilityResult<usize, Service>>>,
    /// The supervisor's own address.
    pub(crate) address: MailAddr,
    pub(crate) termination: Observation<Termination<MailAddr>>,
}

/// Track the started supervisor `root` as one registration named `actor`,
/// reported as `node`, and establish the caller its roles are asked from.
///
/// It is not `async`: a supervisor passed through one more `async fn` is held
/// once more in every start future.
pub(crate) fn track_roster<Supervisor, Service>(
    actor: &'static str,
    root: StartedRoot<Supervisor>,
    node: NodeVitalSigns,
    custody: &mut Custody,
) -> Result<StartedRoster<Service, Supervisor::Protocol>, StartupRefusal>
where
    Supervisor: RootBehavior,
    Supervisor::Protocol: Protocol<Addr = MailAddr, Msg = RosterCommand<Service>>,
    Service: Protocol<Addr = MailAddr, Msg: Send + 'static> + 'static,
{
    let supervisor = root.endpoint.established_recipient();
    let termination = root.endpoint.termination_observation();
    let address = root.endpoint.address();
    // From here the supervisor runs: the application retires it with
    // every earlier registration when a role never becomes ready.
    custody.track(root.running.reported_as(node));
    let caller =
        ExternalActor::establish(&custody.host().allocations, custody.host().mailbox_capacity)
            .map_err(
                |ExternalActorError::Allocation(rejection)| StartupRefusal::Allocation {
                    actor,
                    rejection,
                },
            )?;
    Ok(StartedRoster {
        supervisor,
        caller,
        address,
        termination,
    })
}

impl<Service, Command> StartedRoster<Service, Command>
where
    Service: Protocol<Addr = MailAddr, Msg: Send + 'static> + 'static,
    Command: Protocol<Addr = MailAddr, Msg = RosterCommand<Service>>,
{
    /// Ask the supervisor for `role`'s stable proxy until startup settles.
    ///
    /// Each question is one supervisor turn, so the wait advances with the
    /// supervisor's own startup events. `None` when the supervisor stopped
    /// first, including with a question still unanswered in its mailbox.
    pub(crate) async fn ready(&mut self, role: usize) -> Option<EstablishedRecipient<Service>> {
        let mut terminated = pin!(self.termination.clone().into_future());
        loop {
            let question = FixedCommand::capability(role, self.caller.recipient());
            self.caller.send(&self.supervisor, question).await.ok()?;
            let answer = tokio::select! {
                biased;
                answer = self.caller.receive() => answer?,
                _stopped = &mut terminated => return None,
            };
            match answer.message {
                CapabilityResult::Ready { proxy, .. } => return Some(proxy),
                CapabilityResult::Unavailable {
                    phase: UnavailablePhase::Stopping | UnavailablePhase::Retired,
                    ..
                }
                | CapabilityResult::UnknownRole { .. } => return None,
                CapabilityResult::Unavailable { .. } => tokio::task::yield_now().await,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;

    use behavior::{Here, InterpretItem, ItemSettlement, MisroutedSumEvent, Never, User};
    use behavior_actors::StopOnShutdown;

    use super::{LifecycleObservation, record_and_dispose};
    use crate::address::MailAddr;
    use crate::application::custody::{FailureContainment, NodeVitalSigns};
    use crate::application::inspect::ActorNodeKind;
    use crate::application::vital_signs::{
        DynamicVitalSigns, PoolVitalSigns, RosterVitalSigns, Unobserved,
    };
    use crate::capabilities::ApplicationCapabilities;
    use crate::capabilities::children::NoChildBindings;
    use crate::launch::dispose_unread;
    use crate::topology::AppSpaces;

    enum DropAction {
        Complete,
        Panic,
    }

    struct PanickingDrop {
        drops: Arc<AtomicUsize>,
        action: DropAction,
    }

    impl Drop for PanickingDrop {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::Relaxed);
            if matches!(self.action, DropAction::Panic) {
                panic!("deliberate destructor panic during disposal");
            }
        }
    }

    #[test]
    fn lifecycle_disposal_rejects_destructor_panic_instead_of_accepting() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut input = Some(LifecycleObservation::of(
            PanickingDrop {
                drops: Arc::clone(&drops),
                action: DropAction::Panic,
            },
            &mut Unobserved,
        ));
        let settlement = record_and_dispose(&mut input);
        assert!(input.is_none());
        assert_eq!(drops.load(Ordering::Relaxed), 1);
        assert!(
            matches!(settlement, Some(ItemSettlement::Rejected { .. })),
            "panicking lifecycle disposal must reject so FailuresFound is preserved"
        );
    }

    #[test]
    fn dispose_unread_drains_remaining_messages_and_preserves_first_panic() {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut unread = vec![
            User {
                from: MailAddr::APPLICATION_ROOT,
                message: PanickingDrop {
                    drops: Arc::clone(&drops),
                    action: DropAction::Panic,
                },
            },
            User {
                from: MailAddr::APPLICATION_ROOT,
                message: PanickingDrop {
                    drops: Arc::clone(&drops),
                    action: DropAction::Complete,
                },
            },
        ];
        let outcome = catch_unwind(AssertUnwindSafe(|| dispose_unread(&mut unread)));
        assert!(outcome.is_err(), "first destructor panic must be preserved");
        assert!(unread.is_empty(), "all unread messages must be drained");
        assert_eq!(
            drops.load(Ordering::Relaxed),
            2,
            "second unread message must still be dropped after first panics"
        );
    }

    #[test]
    fn interpret_item_lifecycle_disposal_is_bound_on_application_capabilities() {
        fn assert_bound<Actor>()
        where
            Actor: behavior::Behavior<Protocol: behavior::Protocol<Addr = MailAddr>>,
            ApplicationCapabilities<
                Actor,
                AppSpaces,
                crate::capabilities::NoParent,
                NoChildBindings,
            >: InterpretItem<LifecycleObservation<Never, Unobserved>, Actor::Event, Here>,
        {
        }
        struct Inert;
        #[crate::actor(message = Never)]
        impl Inert {}
        assert_bound::<StopOnShutdown<Inert>>();
    }

    #[test]
    fn interpret_item_misrouted_sum_event_is_bound_on_application_capabilities() {
        fn assert_bound<Actor>()
        where
            Actor: behavior::Behavior<Protocol: behavior::Protocol<Addr = MailAddr>>,
            ApplicationCapabilities<
                Actor,
                AppSpaces,
                crate::capabilities::NoParent,
                NoChildBindings,
            >: InterpretItem<MisroutedSumEvent<u8, u16>, Actor::Event, Here>,
        {
        }
        struct Inert;
        #[crate::actor(message = Never)]
        impl Inert {}
        assert_bound::<StopOnShutdown<Inert>>();
    }

    #[test]
    fn node_vital_signs_containment_requires_every_supervised_slot_recovered() {
        let plain = NodeVitalSigns::Plain(ActorNodeKind::Singleton);
        assert_eq!(plain.containment(), FailureContainment::Uncontained);

        let roster_signs = RosterVitalSigns::of(2);
        let roster = NodeVitalSigns::Roster {
            kind: ActorNodeKind::Singleton,
            signs: Arc::clone(&roster_signs),
            members: Vec::new(),
        };
        assert_eq!(
            roster.containment(),
            FailureContainment::ContainedBySupervision
        );
        assert!(roster_signs.roles()[0].admits());

        let pool_signs = Arc::new(PoolVitalSigns::default());
        let pool = NodeVitalSigns::Pool {
            kind: ActorNodeKind::Singleton,
            signs: Arc::clone(&pool_signs),
        };
        assert_eq!(
            pool.containment(),
            FailureContainment::ContainedBySupervision
        );
        pool_signs.unrecovered_stops.store(1, Ordering::Release);
        assert_eq!(pool.containment(), FailureContainment::Uncontained);
        pool_signs.unrecovered_stops.store(0, Ordering::Release);
        assert_eq!(
            pool.containment(),
            FailureContainment::ContainedBySupervision
        );

        let dynamic_signs = Arc::new(DynamicVitalSigns::default());
        let dynamic = NodeVitalSigns::Dynamic {
            kind: ActorNodeKind::DynamicSupervisor,
            signs: Arc::clone(&dynamic_signs),
        };
        assert_eq!(
            dynamic.containment(),
            FailureContainment::ContainedBySupervision
        );
        dynamic_signs.unrecovered_keys.store(1, Ordering::Release);
        assert_eq!(dynamic.containment(), FailureContainment::Uncontained);
        dynamic_signs.unrecovered_keys.store(0, Ordering::Release);
        dynamic_signs.permanently_unrecovered.record();
        assert_eq!(dynamic.containment(), FailureContainment::Uncontained);
    }
}
