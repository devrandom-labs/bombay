//! One method actor restarted from its initial state whenever it fails.

use core::convert::Infallible;
use core::future::IntoFuture;
use core::pin::pin;
use core::time::Duration;

use behavior::{Behavior, BirthMode, EstablishedRecipient, MessageProtocol, Never, Protocol};
use behavior_actors::StopOnShutdown;
use behavior_actors::composition::replies::ExactReplies;
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::proxy::StableProxy;
use behavior_actors::supervisor::roster::{
    self, CapabilityResult, FailureReaction, FixedCommand, FixedSupervisor, Recovery,
    RecoveryPolicy, Strategy, UnavailablePhase,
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
/// The call that failed ends as
/// [`LocalCallError::Unanswered`](crate::LocalCallError::Unanswered). When
/// restarts exceed the limit the supervisor stops, which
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

type SupervisorOf<A> = StopOnShutdown<
    FixedSupervisor<
        usize,
        BehaviorOf<A>,
        ImmediateStartup,
        Restart<A>,
        Infallible,
        Infallible,
        ExactReplies,
        ExactReplies,
    >,
>;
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
        .build();
        let supervisor: SupervisorOf<A> = match built {
            Ok(supervisor) => StopOnShutdown::new(supervisor),
            Err(rejected) => match rejected.workers.reason {},
        };
        let root = start_root(actor, supervisor, keep_unread, custody)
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
        let proxy = ready_member::<A, _>(&supervisor, caller, termination)
            .await
            .ok_or(StartupRefusal::Stopped { actor })?;
        let client = LocalClient::<A>::new(proxy, custody.host().allocations.clone());
        Ok(Started {
            client: client.into(),
            #[cfg(feature = "remote")]
            export: None,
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
