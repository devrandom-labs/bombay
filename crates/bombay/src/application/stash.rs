//! A method actor that holds the calls it is not ready for.

use core::mem;
use std::collections::VecDeque;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EventLayer, InitializationTurn,
    InterpreterRequests, Never, NoBirths, User,
};
use behavior_actors::StashRoute;

use super::actor::{MethodActor, MethodCalls, MethodEvent, fold_method_event};
use super::answer::{ActorAnswer, Answer, SyncPublish};
use super::pool_job::settle_each;
use crate::address::MailAddr;
use crate::local::mailbox::MailboxCapacity;

type HeldCall<A> = User<MailAddr, <A as MethodCalls>::Call>;

/// Marker implemented by `#[bombay::actor]` for actors without
/// `#[bombay(stash_unless = ...)]`, allowing multi-copy pools and topic
/// subscriptions where calls are not held behind one readiness gate.
#[diagnostic::on_unimplemented(
    message = "an actor with `#[bombay(stash_unless = ...)]` cannot run as pool workers or subscribe to a topic",
    label = "this actor holds calls until ready (`#[bombay(stash_unless = ...)]`)",
    note = "run a stashing actor alone, `.supervise()`, or `.every(..)`"
)]
pub trait UnstashedCalls: MethodCalls {}

/// How far the held calls have been replayed since the last release.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Replay {
    /// No replay is under way.
    Settled,
    /// The calls from `next` on wait to be replayed. Those before it were
    /// routed back to the stash and keep their place.
    Waiting { next: usize },
}

/// The behavior of a method actor with `#[bombay(stash_unless = ...)]`: it
/// holds the calls the actor is not ready for and replays them in order once
/// a call marked `#[bombay(unstash_all)]` ran.
///
/// A replayed call has a turn of its own: when its answer awaits a future,
/// the next held call runs only after the actor resumed from it, and is routed
/// by the state the actor has then.
///
/// A call that finds the stash full is answered as
/// [`LocalCallError::StashFull`](crate::LocalCallError::StashFull). A call
/// still held when the actor retires is answered as
/// [`LocalCallError::Unread`](crate::LocalCallError::Unread). Neither ran.
pub struct StashingActor<A: MethodCalls> {
    actor: MethodActor<A>,
    held: VecDeque<HeldCall<A>>,
    limit: usize,
    route: fn(&MethodActor<A>, &A::Call) -> StashRoute,
    replay: Replay,
    /// Answers whose turn has not ended: each awaits a future the actor
    /// resumes from.
    open_turns: usize,
}

impl<A: MethodCalls> StashingActor<A> {
    /// Run `state` behind a stash of at most `limit` calls, or as many as a
    /// mailbox of default capacity holds.
    ///
    /// `route` decides what each call does to the stash.
    #[must_use]
    pub fn new(
        state: A,
        limit: Option<usize>,
        route: fn(&MethodActor<A>, &A::Call) -> StashRoute,
    ) -> Self {
        Self {
            actor: MethodActor::new(state),
            held: VecDeque::new(),
            limit: limit.unwrap_or_else(|| MailboxCapacity::default().get()),
            route,
            replay: Replay::Settled,
            open_turns: 0,
        }
    }

    /// Run `state` with every call delivered in its turn.
    pub(crate) fn delivering(state: A) -> Self {
        Self::new(state, Some(0), |_, _| StashRoute::Deliver)
    }

    /// How many calls the actor holds now.
    #[must_use]
    pub fn held(&self) -> usize {
        self.held.len()
    }

    /// Run `turn` on the actor's state, as a turn that is no call.
    pub(crate) fn run_turn(
        &mut self,
        turn: impl FnOnce(&mut A) -> ActorAnswer<A>,
    ) -> ActorAnswer<A> {
        let answer = turn(&mut self.actor.state);
        self.track(answer)
    }

    /// Note whether the turn that staged `answer` is still open.
    fn track(&mut self, answer: ActorAnswer<A>) -> ActorAnswer<A> {
        if answer.holds_turn() {
            // Each open turn is one staged answer in memory, so this count
            // cannot reach its end.
            self.open_turns = self
                .open_turns
                .checked_add(1)
                .expect("in-flight open turns cannot exceed usize::MAX");
        }
        answer
    }

    fn receive(&mut self, call: HeldCall<A>) -> ActorAnswer<A> {
        match (self.route)(&self.actor, &call.message) {
            StashRoute::Stash if self.held.len() < self.limit => {
                self.held.push_back(call);
                ActorAnswer::deferred()
            }
            StashRoute::Stash => {
                ActorAnswer::from(Answer::publishing(RefusedCall::<A> { call: call.message }))
            }
            StashRoute::Deliver => self.run_turn(|state| state.answer(call.message)),
            StashRoute::Release => {
                self.replay = Replay::Waiting { next: 0 };
                self.run_turn(|state| state.answer(call.message))
            }
        }
    }

    /// Replay held calls behind `answer`, up to the first one whose turn stays
    /// open.
    fn replay_after(&mut self, answer: ActorAnswer<A>) -> ActorAnswer<A> {
        let mut answers = vec![answer];
        while self.open_turns == 0
            && let Some(call) = self.next_replayed()
        {
            answers.push(self.run_turn(|state| state.answer(call.message)));
        }
        ActorAnswer::batch(answers)
    }

    /// Take the next held call the actor is ready for now.
    fn next_replayed(&mut self) -> Option<HeldCall<A>> {
        let Replay::Waiting { next } = self.replay else {
            return None;
        };
        let ready = (next..self.held.len()).find(|&place| {
            self.held.get(place).is_some_and(|call| {
                !matches!((self.route)(&self.actor, &call.message), StashRoute::Stash)
            })
        });
        self.replay = ready.map_or(Replay::Settled, |next| Replay::Waiting { next });
        ready.and_then(|place| self.held.remove(place))
    }
}

impl<A: MethodCalls> BehaviorBase for StashingActor<A> {
    type Base = MethodActor<A>;

    fn base(&self) -> &MethodActor<A> {
        &self.actor
    }
}

impl<A: MethodCalls> Behavior for StashingActor<A> {
    type Protocol = MethodActor<A>;
    type Event = MethodEvent<A>;
    type Sends = InterpreterRequests<ActorAnswer<A>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let answer = match event {
            EventLayer::Owned(continuation) => {
                // A piped future ends between turns: only the continuation of
                // an open turn closes it.
                if continuation.holds_turn()
                    && let Some(remaining) = self.open_turns.checked_sub(1)
                {
                    self.open_turns = remaining;
                }
                self.run_turn(|state| fold_method_event(state, EventLayer::Owned(continuation)))
            }
            EventLayer::Inner(call) => self.receive(call),
        };
        let answer = self.replay_after(answer);
        Ok(Actions::send(InterpreterRequests::one(answer)))
    }
}

impl<A: MethodCalls> Drop for StashingActor<A> {
    fn drop(&mut self) {
        settle_each(mem::take(&mut self.held), |mut held| {
            A::settle_unread(&mut held.message);
        });
    }
}

/// One call the full stash refused, answered outside the transition.
struct RefusedCall<A: MethodCalls> {
    call: A::Call,
}

impl<A: MethodCalls> SyncPublish for RefusedCall<A> {
    fn publish(mut self) {
        A::settle_stash_full(&mut self.call);
    }
}
