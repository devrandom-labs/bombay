//! One method actor restarted from its initial state whenever it fails.

use core::any::Any;
use core::convert::Infallible;
use core::future::{Future, IntoFuture};
use core::pin::pin;
use core::time::Duration;
use std::panic::{AssertUnwindSafe, catch_unwind};

use behavior::{
    ActionItem, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, BirthMode, Delivery,
    EstablishedRecipient, InitializationTurn, InterpretItem, InterpreterRequest,
    InterpreterRequests, ItemSettlement, MessageProtocol, Never, NoBirthProtocols,
    NoReturnToEmitter, OwnedItem, Protocol, Recipient, SendEffects, SendsFor,
};
use behavior_actors::StopOnShutdown;
use behavior_actors::composition::replies::ExactReplies;
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::proxy::StableProxy;
use behavior_actors::supervisor::roster::{
    self, CapabilityResult, FailureReaction, FixedCommand, FixedLifecycle, FixedSupervisor,
    FixedSupervisorRequests, Recovery, RecoveryPolicy, Strategy, UnavailablePhase,
};
use behavior_actors::worker::{
    ImmediateStartup, OrderedRoles, RestartLimit, RestartRelease, StartupLimit, WorkerSource,
    WorkerSubmission,
};

use super::actor::{BehaviorOf, LocalClient, ProtocolOf, RegisteredActor};
use super::registration::{StartRegistration, Started, StartupRefusal, start_root};
use super::root::{LaunchOn, Outermost, ShutdownLane};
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
    limit: RestartLimit,
}

impl<A> Supervised<A> {
    /// Restarts allowed before the supervisor gives up: three within five
    /// seconds.
    pub const DEFAULT_RESTART_LIMIT: RestartLimit = RestartLimit::new(3, Duration::from_secs(5));

    pub(crate) const fn new(state: A) -> Self {
        Self {
            state,
            limit: Self::DEFAULT_RESTART_LIMIT,
        }
    }

    /// Allow at most `maximum` restarts within any `window`.
    #[must_use]
    pub const fn restart_limit(mut self, maximum: u32, window: Duration) -> Self {
        self.limit = RestartLimit::new(maximum, window);
        self
    }
}

type Submission<A> = WorkerSubmission<BehaviorOf<A>, ImmediateStartup>;

/// Rebuilds the supervised actor from its registered initial state.
pub(crate) struct Restart<A> {
    state: A,
}

impl<A: RegisteredActor + Clone> Restart<A> {
    fn member(&self) -> Submission<A> {
        WorkerSubmission::immediate(self.state.clone().into_behavior())
    }
}

impl<A: RegisteredActor + Clone> WorkerSource<usize, BehaviorOf<A>, ImmediateStartup>
    for Restart<A>
{
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

impl<A: RegisteredActor + Clone> WorkerPreparationSource<usize, BehaviorOf<A>, ImmediateStartup>
    for Restart<A>
{
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Clone the registered state only when the preparation future is polled."
    )]
    async fn prepare_first(
        &mut self,
        _role: &usize,
    ) -> WorkerPreparationStart<BehaviorOf<A>, ImmediateStartup, Never, Never> {
        WorkerPreparationStart::Submitted(self.member())
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Clone the registered state only when the preparation future is polled."
    )]
    async fn prepare_next(&mut self, _role: &usize) -> Result<Submission<A>, Never> {
        Ok(self.member())
    }
}

type LifecycleOf<A> = FixedLifecycle<usize, BehaviorOf<A>, ImmediateStartup>;
type LifecycleProtocol<A> = MessageProtocol<MailAddr, LifecycleOf<A>>;
type LifecycleRecipient<A> = Recipient<LifecycleProtocol<A>>;
type RawSupervisor<A> = FixedSupervisor<
    usize,
    BehaviorOf<A>,
    ImmediateStartup,
    Restart<A>,
    Infallible,
    LifecycleRecipient<A>,
    ExactReplies,
    ExactReplies,
>;

/// Panic raised while disposing one supervisor lifecycle event outside every
/// transition.
pub(crate) struct LifecycleDisposalPanic {
    _payload: Box<dyn Any + Send>,
}

/// Disposes one supervisor lifecycle event outside every transition so any
/// call that raced with a worker restart settles its reply token without
/// terminating the supervisor, while preserving any destructor panic as a
/// rejected settlement (`ActorFailureAssessment::FailuresFound`).
pub(crate) struct LifecycleDisposal<Message> {
    message: Option<Message>,
}

impl<Message> LifecycleDisposal<Message> {
    pub(crate) const fn new(message: Message) -> Self {
        Self {
            message: Some(message),
        }
    }

    const fn empty() -> Self {
        Self { message: None }
    }
}

impl<Message: Send> OwnedItem for LifecycleDisposal<Message> {
    type Accepted = ();
    type Rejection = LifecycleDisposalPanic;
    type Prerequisite = Never;
}

impl<Message: Send> InterpreterRequest for LifecycleDisposal<Message> {
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

fn dispose_message<Message: Send>(
    input: &mut Option<LifecycleDisposal<Message>>,
) -> Option<<LifecycleDisposal<Message> as ActionItem>::Reply> {
    let mut disposal = input.take()?;
    let settlement = match catch_unwind(AssertUnwindSafe(|| drop(disposal.message.take()))) {
        Ok(()) => ItemSettlement::Accepted(()),
        Err(payload) => ItemSettlement::Rejected {
            item: LifecycleDisposal::empty(),
            reason: LifecycleDisposalPanic { _payload: payload },
        },
    };
    Some(settlement)
}

impl<Responder, Spaces, Parent, Bindings, Path, Services, Message>
    InterpretItem<LifecycleDisposal<Message>, Responder::Event, Path>
    for ApplicationCapabilities<Responder, Spaces, Parent, Bindings, Services>
where
    Responder: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Message: Send,
    Self: Send,
{
    #[expect(
        clippy::manual_async_fn,
        reason = "retain the original receiving-loan opaque future; an async function captures unused route tags and would require new lifetime bounds"
    )]
    fn interpret_item<'a>(
        &'a mut self,
        input: <LifecycleDisposal<Message> as ActionItem>::Input<'a>,
        received: &'a mut Option<<LifecycleDisposal<Message> as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        LifecycleDisposal<Message>: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            if let Some(settlement) = dispose_message(input) {
                *received = Some(settlement);
            }
        }
    }
}

/// Replaces a fixed supervisor's lifecycle-delivery lane with local
/// out-of-transition disposal so unavailable-during-restart calls never
/// terminate the supervisor and never require a second root actor.
pub(crate) trait SettleLifecycle {
    type Settled: SendEffects;

    fn settle_lifecycle(self) -> Self::Settled;
}

impl<
    Lifecycle,
    ProxyObservations,
    WorkerPreparations,
    ProxyOperations,
    RestartSchedules,
    StatusReplies,
    CapabilityReplies,
    Diagnostics,
> SettleLifecycle
    for FixedSupervisorRequests<
        ProxyObservations,
        WorkerPreparations,
        ProxyOperations,
        RestartSchedules,
        Vec<Delivery<MessageProtocol<MailAddr, Lifecycle>>>,
        StatusReplies,
        CapabilityReplies,
        Diagnostics,
    >
where
    Lifecycle: Send + 'static,
    FixedSupervisorRequests<
        ProxyObservations,
        WorkerPreparations,
        ProxyOperations,
        RestartSchedules,
        InterpreterRequests<LifecycleDisposal<Lifecycle>>,
        StatusReplies,
        CapabilityReplies,
        Diagnostics,
    >: SendEffects,
{
    type Settled = FixedSupervisorRequests<
        ProxyObservations,
        WorkerPreparations,
        ProxyOperations,
        RestartSchedules,
        InterpreterRequests<LifecycleDisposal<Lifecycle>>,
        StatusReplies,
        CapabilityReplies,
        Diagnostics,
    >;

    fn settle_lifecycle(self) -> Self::Settled {
        let disposals = self
            .lifecycle
            .into_iter()
            .map(|delivery| LifecycleDisposal::new(delivery.message))
            .collect();
        FixedSupervisorRequests {
            proxy_observations: self.proxy_observations,
            worker_preparations: self.worker_preparations,
            proxy_operations: self.proxy_operations,
            restart_schedules: self.restart_schedules,
            lifecycle: InterpreterRequests::new(disposals),
            status_replies: self.status_replies,
            capability_replies: self.capability_replies,
            diagnostics: self.diagnostics,
        }
    }
}

/// Fixed supervisor whose lifecycle lane disposes unavailable-during-restart
/// calls outside every transition instead of routing them to `Terminate`.
pub(crate) struct SettledSupervisor<Supervisor> {
    inner: Supervisor,
}

impl<Supervisor> SettledSupervisor<Supervisor> {
    pub(crate) const fn new(inner: Supervisor) -> Self {
        Self { inner }
    }
}

impl<Supervisor> BehaviorBase for SettledSupervisor<Supervisor> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Supervisor> Behavior for SettledSupervisor<Supervisor>
where
    Supervisor: Behavior<Ph = Never>,
    Supervisor::Sends: SettleLifecycle,
    <Supervisor::Sends as SettleLifecycle>::Settled: SendsFor<Supervisor::Event>,
{
    type Protocol = Supervisor::Protocol;
    type Event = Supervisor::Event;
    type Sends = <Supervisor::Sends as SettleLifecycle>::Settled;
    type Ph = Never;
    type Error = Supervisor::Error;
    type Birth = Supervisor::Birth;

    fn init(&mut self, turn: InitializationTurn) -> BehaviorActed<Self> {
        self.inner
            .init(turn)
            .map(|actions| actions.map_sends(SettleLifecycle::settle_lifecycle))
    }

    fn transition(&mut self, turn: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        self.inner
            .transition(turn, event)
            .map(|actions| actions.map_sends(SettleLifecycle::settle_lifecycle))
    }
}

type SupervisorOf<A> = StopOnShutdown<SettledSupervisor<RawSupervisor<A>>>;
type Capability<A> = CapabilityResult<usize, ProtocolOf<A>>;
type SupervisorCommand<A> =
    FixedCommand<MailAddr, usize, ProtocolOf<A>, ExactReplies, ExactReplies>;

const MEMBER: usize = 0;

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
    SupervisorOf<A>: LaunchOn<AppSpaces> + ShutdownLane<Outermost>,
    <SupervisorOf<A> as Behavior>::Protocol: Protocol<Addr = MailAddr, Msg = SupervisorCommand<A>>,
{
    type Actor = A;

    async fn start(self, custody: &mut Custody) -> Result<Started<A>, StartupRefusal> {
        let actor = actor_name::<A>();
        let Self { state, limit } = self;
        let initial = state.clone();
        let built = roster::new(
            move |_role: &usize| WorkerSubmission::immediate(initial.clone().into_behavior()),
            OrderedRoles::single(MEMBER),
            roster::Config {
                startup: StartupLimit::new(1)
                    .map_err(|_zero| StartupRefusal::NoWorkers { actor })?,
                recovery: Recovery::permanent(
                    Restart { state },
                    RecoveryPolicy {
                        strategy: Strategy::OneForOne,
                        limit,
                        delay: RestartRelease::immediate(),
                    },
                ),
                failure: FailureReaction::StopSupervisor,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::terminate(),
            },
        )
        // `FixedLifecycleRoute` is sealed and has no unrouted sink; `SettledSupervisor`
        // intercepts this logical-delivery lane and replaces it with local `LifecycleDisposal`
        // before any delivery to `MailAddr::APPLICATION_ROOT` occurs.
        .publish_lifecycle(Recipient::global(MailAddr::APPLICATION_ROOT))
        .build();
        let supervisor: SupervisorOf<A> = match built {
            Ok(inner) => StopOnShutdown::new(SettledSupervisor { inner }),
            Err(rejected) => match rejected.workers.reason {},
        };
        let root = start_root(actor, supervisor, Box::new(keep_unread), custody)
            .await
            .map_err(|refusal| refusal.of(actor))?;
        let supervisor = root.endpoint.established_recipient();
        let termination = root.endpoint.termination_observation();
        // From here the supervisor runs: the application retires it with
        // every earlier registration when its member never becomes ready.
        custody.track(root.running);
        let caller =
            ExternalActor::establish(&custody.host().allocations, custody.host().mailbox_capacity)
                .map_err(|ExternalActorError::Allocation(rejection)| {
                    StartupRefusal::Allocation { actor, rejection }
                })?;
        let proxy = ready_member::<A, _>(&supervisor, caller, termination.clone())
            .await
            .ok_or(StartupRefusal::Stopped { actor })?;
        let client = LocalClient::<A>::new(proxy, custody.host().allocations.clone());
        Ok(Started {
            client: client.into(),
            termination,
        })
    }
}

/// Ask the supervisor for its member's stable proxy until startup settles.
///
/// Each question is one supervisor turn, so the wait advances with the
/// supervisor's own startup events. `None` when the supervisor stopped
/// first, including with a question still unanswered in its mailbox.
async fn ready_member<A, P>(
    supervisor: &EstablishedRecipient<P>,
    mut caller: ExternalActor<MessageProtocol<MailAddr, Capability<A>>>,
    termination: Observation<Termination<MailAddr>>,
) -> Option<EstablishedRecipient<ProtocolOf<A>>>
where
    A: RegisteredActor,
    P: Protocol<Addr = MailAddr, Msg = SupervisorCommand<A>>,
{
    let mut terminated = pin!(termination.into_future());
    loop {
        let question = FixedCommand::capability(MEMBER, caller.recipient());
        caller.send(supervisor, question).await.ok()?;
        let answer = tokio::select! {
            biased;
            answer = caller.receive() => answer?,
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

#[cfg(test)]
mod tests {
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;

    use behavior::{Here, InterpretItem, ItemSettlement, Never, User};
    use behavior_actors::StopOnShutdown;

    use super::{LifecycleDisposal, dispose_message};
    use crate::address::MailAddr;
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
        let mut input = Some(LifecycleDisposal::new(PanickingDrop {
            drops: Arc::clone(&drops),
            action: DropAction::Panic,
        }));
        let settlement = dispose_message(&mut input);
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
            >: InterpretItem<LifecycleDisposal<Never>, Actor::Event, Here>,
        {
        }
        struct Inert;
        #[crate::actor(message = Never)]
        impl Inert {}
        assert_bound::<StopOnShutdown<Inert>>();
    }
}
