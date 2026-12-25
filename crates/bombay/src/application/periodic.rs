//! One method actor that also folds a periodic tick, supervised by default.

use core::future::Future;
use core::time::Duration;
use std::sync::Arc;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, BirthMode, InitializationTurn,
    InterpreterRequests, Never, NoBirths, Protocol, User,
};
use behavior_actors::proxy::StableProxy;
use behavior_actors::worker::{ImmediateStartup, RestartLimit};
use behavior_actors::{Periodic, StopOnShutdown};

use super::Custody;
use super::actor::{MethodActor, MethodCalls, ProtocolOf, RegisteredActor};
use super::answer::Answer;
use super::registration::{StartRegistration, Started, StartupRefusal, register_behavior};
use super::root::{LaunchOn, Outermost, RootBehavior, ShutdownLane};
use super::supervision::{
    MemberSource, Supervised, SupervisorCommand, SupervisorOf, start_supervised,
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
pub struct PeriodicActor<A> {
    source: Ticking<A>,
    recovery: Option<RestartLimit>,
}

impl<A> PeriodicActor<A> {
    /// Restarts allowed before the supervisor gives up: identical to
    /// [`Supervised::DEFAULT_RESTART_LIMIT`].
    pub const DEFAULT_RESTART_LIMIT: RestartLimit = Supervised::<A>::DEFAULT_RESTART_LIMIT;

    pub(crate) const fn new(state: A, interval: Duration, tick: fn(&mut A) -> Answer) -> Self {
        Self {
            source: Ticking {
                state,
                interval,
                tick,
            },
            recovery: Some(Self::DEFAULT_RESTART_LIMIT),
        }
    }

    /// Restart the actor and its timer using [`Self::DEFAULT_RESTART_LIMIT`],
    /// the default.
    #[must_use]
    pub const fn supervise(mut self) -> Self {
        self.recovery = Some(Self::DEFAULT_RESTART_LIMIT);
        self
    }

    /// Allow at most `maximum` restarts within any `window`.
    #[must_use]
    pub const fn restart_limit(mut self, maximum: u32, window: Duration) -> Self {
        self.recovery = Some(RestartLimit::new(maximum, window));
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

/// The method-actor behavior of a [`PeriodicActor`]: each call runs its
/// method, and each tick runs `tick`.
pub(crate) struct TickingMethodActor<A> {
    state: A,
    tick: fn(&mut A) -> Answer,
}

impl<A> BehaviorBase for TickingMethodActor<A> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

/// Speaks [`MethodActor`]'s own protocol, so the actor's client reaches it.
impl<A: MethodCalls> Behavior for TickingMethodActor<A> {
    type Protocol = MethodActor<A>;
    type Event = User<MailAddr, A::Call>;
    type Sends = InterpreterRequests<Answer>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::send(InterpreterRequests::one(
            self.state.answer(event.message),
        )))
    }
}

impl<A: MethodCalls> TickingMethodActor<A> {
    fn on_tick(
        actor: &mut Self,
    ) -> Actions<MailAddr, Never, InterpreterRequests<Answer>, NoBirths> {
        Actions::send(InterpreterRequests::one((actor.tick)(&mut actor.state)))
    }
}

/// One member of a [`PeriodicActor`]: the ticking actor under its timer.
pub(crate) type PeriodicMember<A> = StopOnShutdown<Periodic<TickingMethodActor<A>>>;

/// The registered state, interval and tick each member starts from.
#[derive(Clone, Debug)]
pub(crate) struct Ticking<A> {
    state: A,
    interval: Duration,
    tick: fn(&mut A) -> Answer,
}

impl<A: MethodCalls> Ticking<A> {
    fn into_member(self) -> PeriodicMember<A> {
        let actor = TickingMethodActor {
            state: self.state,
            tick: self.tick,
        };
        StopOnShutdown::new(Periodic::new(
            actor,
            self.interval,
            TickingMethodActor::on_tick,
        ))
    }
}

impl<A> MemberSource for Ticking<A>
where
    A: MethodCalls + Clone,
    PeriodicMember<A>: RootBehavior,
{
    type Member = PeriodicMember<A>;

    fn member(&self) -> PeriodicMember<A> {
        self.clone().into_member()
    }
}

impl<A> StartRegistration for PeriodicActor<A>
where
    A: MethodCalls + RegisteredActor + Clone,
    ProtocolOf<A>: Protocol<Msg = A::Call>,
    PeriodicMember<A>: RootBehavior
        + Behavior<Protocol = ProtocolOf<A>>
        + LaunchOn<AppSpaces>
        + ShutdownLane<Outermost>,
    StableProxy<PeriodicMember<A>, ImmediateStartup>: Behavior<
            Protocol = ProtocolOf<A>,
            Event: Send,
            Sends: Send,
            Error: Send,
            Ph: Send,
            Birth: BirthMode<Child: Send>,
        >,
    SupervisorOf<PeriodicMember<A>, Ticking<A>>: LaunchOn<AppSpaces> + ShutdownLane<Outermost>,
    <SupervisorOf<PeriodicMember<A>, Ticking<A>> as Behavior>::Protocol:
        Protocol<Addr = MailAddr, Msg = SupervisorCommand<A>>,
{
    type Actor = A;

    async fn start(self, custody: &mut Custody) -> Result<Started<A>, StartupRefusal> {
        let Self { source, recovery } = self;
        match recovery {
            Some(limit) => start_supervised::<A, Ticking<A>>(source, limit, custody).await,
            None => start_unsupervised(source, custody).await,
        }
    }
}

fn start_unsupervised<A>(
    source: Ticking<A>,
    custody: &mut Custody,
) -> impl Future<Output = Result<Started<A>, StartupRefusal>> + Send + '_
where
    A: MethodCalls + RegisteredActor,
    ProtocolOf<A>: Protocol<Msg = A::Call>,
    PeriodicMember<A>: RootBehavior
        + Behavior<Protocol = ProtocolOf<A>>
        + LaunchOn<AppSpaces>
        + ShutdownLane<Outermost>,
{
    let host = Arc::clone(&custody.host().spaces);
    register_behavior::<A, _, _>(
        source.into_member(),
        Box::new(|unread: &mut Vec<User<MailAddr, A::Call>>| {
            for unread in unread.iter_mut() {
                <A as MethodCalls>::settle_unread(&mut unread.message);
            }
        }),
        host,
        custody,
    )
}
