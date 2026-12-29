//! One method actor that also folds a periodic tick, supervised by default.

use core::future::Future;
use core::time::Duration;
use std::sync::Arc;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, BirthMode, InitializationTurn,
    InterpreterRequests, Never, NoBirths, Protocol, User, delegate_transition,
};
use behavior_actors::proxy::StableProxy;
use behavior_actors::worker::{ImmediateStartup, RestartLimit};
use behavior_actors::{Periodic, StopOnShutdown};

use super::Custody;
use super::actor::{
    MethodActor, MethodCalls, MethodEvent, ProtocolOf, RegisteredActor, takes_single_calls,
};
use super::answer::{ActorAnswer, Answer, IntoMethodAnswer};
use super::inspect::ActorNodeKind;
use super::registration::{
    ActorRegistration, StartRegistration, Started, StartupRefusal, register_behavior,
};
use super::root::{LaunchOn, Outermost, RootBehavior, ShutdownLane};
use super::stash::StashingActor;
use super::supervision::{
    MemberSource, RestartBudget, Restarts, Supervised, SupervisorCommand, SupervisorOf,
    start_supervised,
};
use crate::address::MailAddr;
use crate::topology::AppSpaces;

/// One method actor whose `tick` the runtime folds every `interval`, built
/// by [`MethodCalls::every`].
///
/// Calls and ticks share the actor's one mailbox turn order: a tick never
/// runs concurrently with a method or with itself. The timer rearms when a
/// tick's fold returns; when `tick` returns an [`Answer::effect`] that runs
/// longer than `interval`, the next tick runs as soon as that effect ends.
///
/// An actor with `#[bombay(stash_unless = ...)]` holds its calls until it is
/// ready, as it does without a timer. A tick is no call: it runs whether or
/// not the actor is ready, and it releases no held call.
///
/// Supervised by default: a method or tick that panics stops the running
/// actor, and the supervisor restarts it, with its timer, from a clone of the
/// registered state behind the same [`ActorRef`](crate::ActorRef), allowing
/// [`Self::DEFAULT_RESTART_LIMIT`] restarts before the supervisor stops and
/// [`RunningApp::stopped`](crate::RunningApp::stopped) wakes. Calls that fail
/// with the actor or arrive while its replacement starts end as
/// [`LocalCallError::Unanswered`](crate::LocalCallError::Unanswered).
///
/// Define `tick` outside the `#[bombay::actor]` impl, where every `&mut self`
/// method becomes a call.
#[derive(Clone, Debug)]
pub struct PeriodicActor<A, Tick = fn(&mut A) -> Answer> {
    source: Ticking<A, Tick>,
    recovery: Option<RestartBudget>,
}

/// When a [`PeriodicActor`] folds its first tick.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum InitialTick {
    /// One `interval` after the actor starts, the default.
    #[default]
    AfterInterval,
    /// While the actor initializes, before it serves its first call.
    Immediate,
}

/// The tick a [`PeriodicActor`] folds: a function or closure over the actor
/// returning `()`, an [`Answer`](crate::Answer) or an [`ActorAnswer`].
pub trait TickAction<Actor>: Clone + Send + 'static {
    /// Fold one tick into `actor` and stage what it publishes.
    fn tick(&mut self, actor: &mut Actor) -> ActorAnswer<Actor>;
}

impl<Actor, Tick, Out> TickAction<Actor> for Tick
where
    Tick: FnMut(&mut Actor) -> Out + Clone + Send + 'static,
    Out: IntoMethodAnswer<Actor>,
{
    fn tick(&mut self, actor: &mut Actor) -> ActorAnswer<Actor> {
        self(actor).into_method_answer()
    }
}

impl<A, Tick> PeriodicActor<A, Tick> {
    /// Restarts allowed before the supervisor gives up: identical to
    /// [`Supervised::DEFAULT_RESTART_LIMIT`].
    pub const DEFAULT_RESTART_LIMIT: RestartLimit = Supervised::<A>::DEFAULT_RESTART_LIMIT;

    pub(crate) const fn new(state: A, interval: Duration, tick: Tick) -> Self {
        Self {
            source: Ticking {
                state,
                interval,
                tick,
                initial_tick: InitialTick::AfterInterval,
            },
            recovery: Some(RestartBudget::DEFAULT),
        }
    }

    /// Fold the first tick while the actor initializes, then every `interval`.
    ///
    /// The tick's answer runs to its end, every
    /// [`Answer::then`](crate::Answer::then) step included, before the actor
    /// reads its first call: no call ever observes the actor before its first
    /// tick, and a supervisor restart folds the tick again before the
    /// replacement serves a call.
    ///
    /// An [`unsupervised`](Self::unsupervised) actor also holds
    /// [`OpenApp::actor`](crate::OpenApp::actor) until that answer ended, and a first
    /// tick that panics fails the start. A supervised actor, the default,
    /// starts once its supervisor bound it: a first tick that panics there is
    /// restarted within the restart limit like any later failure.
    #[must_use]
    pub const fn immediately(self) -> Self {
        self.initial_tick(InitialTick::Immediate)
    }

    /// Choose when the first tick folds; see [`InitialTick`].
    #[must_use]
    pub const fn initial_tick(mut self, initial_tick: InitialTick) -> Self {
        self.source.initial_tick = initial_tick;
        self
    }

    /// Restart the actor and its timer using [`Self::DEFAULT_RESTART_LIMIT`],
    /// the default.
    #[must_use]
    pub const fn supervise(mut self) -> Self {
        self.recovery = Some(RestartBudget::DEFAULT);
        self
    }

    /// Allow at most `maximum` restarts within any `window`.
    #[must_use]
    pub const fn restart_limit(mut self, maximum: u32, window: Duration) -> Self {
        self.recovery = Some(RestartBudget { maximum, window });
        self
    }

    /// Never restart the actor: a method or tick that panics stops it, and
    /// calls it retired without reading end as
    /// [`LocalCallError::Unread`](crate::LocalCallError::Unread).
    #[must_use]
    pub const fn unsupervised(mut self) -> Self {
        self.recovery = None;
        self
    }
}

impl<A: MethodCalls, Tick: TickAction<A>> PeriodicActor<A, Tick> {
    /// The ticking actor under its timer, for a supervisor that restarts it
    /// under its own policy.
    pub(crate) fn into_ticking_member(self) -> PeriodicMember<A, Tick> {
        self.source.into_member()
    }
}

/// The method-actor behavior of a [`PeriodicActor`]: each call runs its
/// method once the actor is ready for it, and each tick runs `tick`.
pub(crate) struct TickingMethodActor<A: MethodCalls, Tick> {
    calls: StashingActor<A>,
    tick: Tick,
    initial_tick: InitialTick,
}

impl<A: MethodCalls, Tick> BehaviorBase for TickingMethodActor<A, Tick> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

/// Speaks [`MethodActor`]'s own protocol, so the actor's client reaches it.
impl<A: MethodCalls, Tick: TickAction<A>> Behavior for TickingMethodActor<A, Tick> {
    type Protocol = MethodActor<A>;
    type Event = MethodEvent<A>;
    type Sends = InterpreterRequests<ActorAnswer<A>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(match self.initial_tick {
            InitialTick::AfterInterval => Actions::cont(),
            InitialTick::Immediate => Self::on_tick(self),
        })
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        delegate_transition(&mut self.calls, event)
    }
}

impl<A: MethodCalls, Tick: TickAction<A>> TickingMethodActor<A, Tick> {
    fn on_tick(
        actor: &mut Self,
    ) -> Actions<MailAddr, Never, InterpreterRequests<ActorAnswer<A>>, NoBirths> {
        let Self { calls, tick, .. } = actor;
        let ticked = calls.run_turn(|state| tick.tick(state));
        Actions::send(InterpreterRequests::one(ticked))
    }
}

/// One member of a [`PeriodicActor`]: the ticking actor under its timer.
pub(crate) type PeriodicMember<A, Tick> = StopOnShutdown<Periodic<TickingMethodActor<A, Tick>>>;

/// The registered state, interval and tick each member starts from.
#[derive(Clone, Debug)]
pub(crate) struct Ticking<A, Tick> {
    state: A,
    interval: Duration,
    tick: Tick,
    initial_tick: InitialTick,
}

impl<A: MethodCalls, Tick: TickAction<A>> Ticking<A, Tick> {
    fn into_member(self) -> PeriodicMember<A, Tick> {
        let actor = TickingMethodActor {
            calls: self.state.behind_stash(),
            tick: self.tick,
            initial_tick: self.initial_tick,
        };
        StopOnShutdown::new(Periodic::new(
            actor,
            self.interval,
            TickingMethodActor::on_tick,
        ))
    }
}

impl<A, Tick> MemberSource for Ticking<A, Tick>
where
    A: MethodCalls + Clone,
    Tick: TickAction<A>,
    PeriodicMember<A, Tick>: RootBehavior,
{
    type Member = PeriodicMember<A, Tick>;

    fn member(&self) -> PeriodicMember<A, Tick> {
        self.clone().into_member()
    }
}

impl<A, Tick> ActorRegistration for PeriodicActor<A, Tick>
where
    A: MethodCalls + RegisteredActor + Clone,
    Tick: TickAction<A>,
    ProtocolOf<A>: Protocol<Msg = A::Call>,
    PeriodicMember<A, Tick>: RootBehavior
        + Behavior<Protocol = ProtocolOf<A>>
        + LaunchOn<AppSpaces>
        + ShutdownLane<Outermost>,
    StableProxy<PeriodicMember<A, Tick>, ImmediateStartup>: Behavior<
            Protocol = ProtocolOf<A>,
            Event: Send,
            Sends: Send,
            Error: Send,
            Ph: Send,
            Birth: BirthMode<Child: Send>,
        >,
    SupervisorOf<PeriodicMember<A, Tick>, Ticking<A, Tick>>:
        LaunchOn<AppSpaces> + ShutdownLane<Outermost>,
    <SupervisorOf<PeriodicMember<A, Tick>, Ticking<A, Tick>> as Behavior>::Protocol:
        Protocol<Addr = MailAddr, Msg = SupervisorCommand<A>>,
{
    type Actor = A;
}

impl<A, Tick> StartRegistration for PeriodicActor<A, Tick>
where
    A: MethodCalls + RegisteredActor + Clone,
    Tick: TickAction<A>,
    ProtocolOf<A>: Protocol<Msg = A::Call>,
    PeriodicMember<A, Tick>: RootBehavior
        + Behavior<Protocol = ProtocolOf<A>>
        + LaunchOn<AppSpaces>
        + ShutdownLane<Outermost>,
    StableProxy<PeriodicMember<A, Tick>, ImmediateStartup>: Behavior<
            Protocol = ProtocolOf<A>,
            Event: Send,
            Sends: Send,
            Error: Send,
            Ph: Send,
            Birth: BirthMode<Child: Send>,
        >,
    SupervisorOf<PeriodicMember<A, Tick>, Ticking<A, Tick>>:
        LaunchOn<AppSpaces> + ShutdownLane<Outermost>,
    <SupervisorOf<PeriodicMember<A, Tick>, Ticking<A, Tick>> as Behavior>::Protocol:
        Protocol<Addr = MailAddr, Msg = SupervisorCommand<A>>,
{
    async fn start(self, custody: &mut Custody) -> Result<Started<A>, StartupRefusal> {
        const { takes_single_calls::<A>() };
        let Self { source, recovery } = self;
        match recovery {
            Some(budget) => {
                let host = Arc::clone(&custody.host().spaces);
                let restarts = Restarts {
                    budget,
                    kind: ActorNodeKind::Periodic {
                        interval: source.interval,
                        max_restarts: budget.maximum,
                        window: budget.window,
                    },
                };
                start_supervised::<A, Ticking<A, Tick>, _>(source, restarts, host, custody).await
            }
            None => start_unsupervised(source, custody).await,
        }
    }
}

fn start_unsupervised<A, Tick>(
    source: Ticking<A, Tick>,
    custody: &mut Custody,
) -> impl Future<Output = Result<Started<A>, StartupRefusal>> + Send + '_
where
    A: MethodCalls + RegisteredActor,
    Tick: TickAction<A>,
    ProtocolOf<A>: Protocol<Msg = A::Call>,
    PeriodicMember<A, Tick>: RootBehavior
        + Behavior<Protocol = ProtocolOf<A>>
        + LaunchOn<AppSpaces>
        + ShutdownLane<Outermost>,
{
    let host = Arc::clone(&custody.host().spaces);
    register_behavior::<A, _, _>(
        source.into_member(),
        |unread: &mut Vec<User<MailAddr, A::Call>>| {
            for unread in unread.iter_mut() {
                <A as MethodCalls>::settle_unread(&mut unread.message);
            }
        },
        host,
        custody,
    )
}
