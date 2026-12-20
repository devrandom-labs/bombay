//! Shared zero-overhead optional [`ReceiveTimeout`] behavior combinator for
//! entity families (`B14` durable aggregates and `B15` virtual actors).

use core::time::Duration;

use behavior::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase, BirthMode, EventLayer,
    InitializationTurn, InterpreterRequests, Protocol, SendEffects, SendLayer, SendsFor,
};
use behavior_actors::{OwnedScheduleAfter, OwnedTimerElapsed, ReceiveTimeout};

/// Zero-overhead static wrapper adding optional native [`ReceiveTimeout`] idle
/// passivation around any actor behavior without scheduling timers when disabled.
pub(crate) enum OptionalReceiveTimeout<B: Behavior> {
    Direct(B),
    Timed(ReceiveTimeout<B>),
}

fn stop_on_idle<B: Behavior>(
    _behavior: &mut B,
) -> Actions<behavior::BehaviorAddr<B>, B::Ph, B::Sends, B::Birth> {
    Actions::stop()
}

impl<B: Behavior> OptionalReceiveTimeout<B> {
    pub(crate) fn new(inner: B, idle_after: Option<Duration>) -> Self {
        match idle_after {
            None => Self::Direct(inner),
            Some(after) => Self::Timed(ReceiveTimeout::new(inner, after, stop_on_idle)),
        }
    }
}

impl<B: Behavior + BehaviorBase> BehaviorBase for OptionalReceiveTimeout<B> {
    type Base = B::Base;

    fn base(&self) -> &Self::Base {
        match self {
            Self::Direct(inner) => inner.base(),
            Self::Timed(timed) => timed.base(),
        }
    }
}

impl<B, A, Ph, Sends, Br> Behavior for OptionalReceiveTimeout<B>
where
    A: Address,
    Sends: SendEffects + SendsFor<B::Event>,
    Br: BirthMode,
    B: Behavior<Ph = Ph, Sends = Sends, Birth = Br>,
    B::Protocol: Protocol<Addr = A>,
{
    type Protocol = B::Protocol;
    type Event = EventLayer<OwnedTimerElapsed, B::Event>;
    type Sends = SendLayer<InterpreterRequests<OwnedScheduleAfter>, Sends>;
    type Ph = Ph;
    type Error = B::Error;
    type Birth = Br;

    fn init(&mut self, turn: InitializationTurn) -> BehaviorActed<Self> {
        match self {
            Self::Direct(inner) => inner.init(turn).map(|actions| {
                actions.map_sends(|sends| SendLayer::new(InterpreterRequests::empty(), sends))
            }),
            Self::Timed(timed) => timed.init(turn),
        }
    }

    fn transition(&mut self, turn: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match self {
            Self::Direct(inner) => match event {
                EventLayer::Owned(_timer) => Ok(Actions::cont()),
                EventLayer::Inner(inner_event) => {
                    inner.transition(turn, inner_event).map(|actions| {
                        actions
                            .map_sends(|sends| SendLayer::new(InterpreterRequests::empty(), sends))
                    })
                }
            },
            Self::Timed(timed) => timed.transition(turn, event),
        }
    }
}
