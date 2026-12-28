//! One call on its way through a worker pool, and the worker that runs it.

use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EventLayer, InterpreterRequests,
    MessageProtocol, Never, NoBirths, ReportToParent, SendLayer, User,
};
use behavior_actors::pool::queue::{AdmissionRejection, QueuedReturnReason};
use behavior_actors::pool::router::{KeyedAdmissionRejection, KeyedQueuedReturnReason};
use behavior_actors::pool::{Assignment, Completion};
use behavior_actors::worker::{ImmediateStartup, WorkerSource, WorkerSubmission};

use super::actor::{LocalCallError, MethodCalls};
use super::answer::{ActorAnswer, ActorContinuation};
use crate::address::MailAddr;
use crate::local::reply::Reply;
use crate::worker_preparation::{WorkerPreparationSource, WorkerPreparationStart};

/// Why a pool never ran a call it was given.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PoolRefusal {
    /// The pool's mailbox was closed.
    Closed,
    /// The pool's mailbox was full and the pool sheds.
    Full,
    /// The pool stopped with the call unread in its mailbox.
    Unread,
    Refused(AdmissionRejection),
    Returned(QueuedReturnReason),
    KeyedRefused(KeyedAdmissionRejection),
    KeyedReturned(KeyedQueuedReturnReason),
}

impl From<PoolRefusal> for LocalCallError {
    fn from(refusal: PoolRefusal) -> Self {
        match refusal {
            PoolRefusal::Closed => Self::Closed,
            PoolRefusal::Full => Self::Full,
            PoolRefusal::Unread => Self::Unread,
            PoolRefusal::Refused(reason) => Self::Refused(reason),
            PoolRefusal::Returned(reason) => Self::Returned(reason),
            PoolRefusal::KeyedRefused(reason) => Self::KeyedRefused(reason),
            PoolRefusal::KeyedReturned(reason) => Self::KeyedReturned(reason),
        }
    }
}

/// What accompanies a call until its turn ends: who hears that the pool
/// never ran it.
///
/// A worker holds the ticket beside the assignment and drops it when the
/// assignment completes.
pub(crate) trait PoolTicket: Send + 'static {
    /// Report that the call was never run.
    fn refuse(self, refusal: PoolRefusal);
}

/// A single call's caller. Dropping the token publishes nothing.
impl PoolTicket for Reply<LocalCallError> {
    fn refuse(self, refusal: PoolRefusal) {
        self.respond(refusal.into()).publish();
    }
}

/// The ticket of a call no worker has started. Dropping it reports the call as
/// [`PoolRefusal::Unread`], whoever held it last.
struct UnstartedTicket<Ticket: PoolTicket>(Option<Ticket>);

impl<Ticket: PoolTicket> UnstartedTicket<Ticket> {
    /// Hand the ticket over without a report.
    const fn take(&mut self) -> Option<Ticket> {
        self.0.take()
    }

    fn refuse(&mut self, refusal: PoolRefusal) {
        if let Some(ticket) = self.take() {
            ticket.refuse(refusal);
        }
    }
}

impl<Ticket: PoolTicket> Drop for UnstartedTicket<Ticket> {
    fn drop(&mut self) {
        self.refuse(PoolRefusal::Unread);
    }
}

/// One call on its way through the pool to exactly one worker.
///
/// A pool that stops may drop a job inside an input it only diagnosed. The
/// ticket is declared first, so it reports before the call drops: a dropped
/// call answers its caller as unanswered, which would hide that it never ran.
pub(crate) struct PoolJob<Call, Ticket: PoolTicket> {
    ticket: UnstartedTicket<Ticket>,
    call: Call,
}

impl<Call, Ticket: PoolTicket> PoolJob<Call, Ticket> {
    pub(crate) const fn new(call: Call, ticket: Ticket) -> Self {
        Self {
            ticket: UnstartedTicket(Some(ticket)),
            call,
        }
    }

    /// Report the pool's refusal, then release the call it never ran.
    pub(crate) fn refuse(mut self, refusal: PoolRefusal) {
        self.ticket.refuse(refusal);
    }

    /// Take the call out; its ticket drops unreported.
    pub(crate) fn into_call(mut self) -> Call {
        drop(self.ticket.take());
        self.call
    }
}

/// Run `settle` on every entry, then resume the first panic one raised: one
/// caller's panicking waker must not leave the next caller waiting.
pub(crate) fn settle_each<Entry>(
    entries: impl IntoIterator<Item = Entry>,
    mut settle: impl FnMut(Entry),
) {
    let mut first_panic = None;
    for entry in entries {
        if let Err(panic) = catch_unwind(AssertUnwindSafe(|| settle(entry)))
            && first_panic.is_none()
        {
            first_panic = Some(panic);
        }
    }
    if let Some(panic) = first_panic {
        resume_unwind(panic);
    }
}

/// What a worker holds from taking a call until its turn ends.
struct InFlight<Ticket> {
    completion: Assignment<()>,
    ticket: Option<Ticket>,
}

/// A pool worker's own accounting broke; the worker fails instead of running
/// on with a wrong count.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub(crate) enum PoolWorkerError {
    #[error("the pool assigned a call to a worker that is still running one")]
    AssignedWhileBusy,
    #[error("a continuation reached a pool worker that awaits none")]
    UnexpectedContinuation,
    #[error("a pool worker awaits more continuations than can be counted")]
    ContinuationsOverflow,
}

/// One pool worker: its own copy of the actor state.
///
/// Each worker publishes its method's [`ActorAnswer`] on its own interpreter
/// lane, so a call the worker ran during shutdown is always answered before
/// the worker stops.
///
/// The worker reports its assignment complete in the turn whose answer no
/// longer returns to it, ahead of that answer's publications. While any
/// continuation-producing step remains pending (an `async fn` method, an
/// [`Answer::effect`](super::Answer::effect), an
/// [`Answer::then`](super::Answer::then), or an
/// [`Answer::pipe`](super::Answer::pipe)) the pool counts the worker busy; a
/// non-blocking `pipe` method may wake its caller immediately (`-> ()` / early
/// `ReplyHandle::respond`) while the worker stays occupied until every piped
/// continuation settles.
pub(crate) struct PoolWorker<A, Ticket> {
    state: A,
    in_flight: Option<InFlight<Ticket>>,
    pending_continuations: usize,
}

impl<A, Ticket> PoolWorker<A, Ticket> {
    pub(crate) const fn new(state: A) -> Self {
        Self {
            state,
            in_flight: None,
            pending_continuations: 0,
        }
    }
}

/// Rebuilds a failed pool worker from a clone of the registered initial state.
pub(crate) struct RestartPoolWorker<A> {
    state: A,
}

impl<A> RestartPoolWorker<A> {
    pub(crate) const fn new(state: A) -> Self {
        Self { state }
    }
}

impl<A: MethodCalls + Clone> RestartPoolWorker<A> {
    fn submission<Ticket: PoolTicket>(
        &self,
    ) -> WorkerSubmission<PoolWorker<A, Ticket>, ImmediateStartup> {
        WorkerSubmission::immediate(PoolWorker::new(self.state.clone()))
    }
}

impl<A, Ticket> WorkerSource<usize, PoolWorker<A, Ticket>, ImmediateStartup>
    for RestartPoolWorker<A>
where
    A: MethodCalls + Clone,
    Ticket: PoolTicket,
{
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

impl<A, Ticket> WorkerPreparationSource<usize, PoolWorker<A, Ticket>, ImmediateStartup>
    for RestartPoolWorker<A>
where
    A: MethodCalls + Clone,
    Ticket: PoolTicket,
{
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Clone the registered state only when the preparation future is polled."
    )]
    async fn prepare_first(
        &mut self,
        _role: &usize,
    ) -> WorkerPreparationStart<PoolWorker<A, Ticket>, ImmediateStartup, Never, Never> {
        WorkerPreparationStart::Submitted(self.submission())
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Clone the registered state only when the preparation future is polled."
    )]
    async fn prepare_next(
        &mut self,
        _role: &usize,
    ) -> Result<WorkerSubmission<PoolWorker<A, Ticket>, ImmediateStartup>, Never> {
        Ok(self.submission())
    }
}

/// What a [`PoolWorker`] sends in one turn: its answer, in front of the
/// completion report. The runtime interprets the inner lane first, so the
/// completion reaches the pool before the answer publishes.
type PoolWorkerSends<A> = SendLayer<
    InterpreterRequests<ActorAnswer<A>>,
    InterpreterRequests<ReportToParent<Completion<()>>>,
>;

type PoolAssignment<A, Ticket> = Assignment<PoolJob<<A as MethodCalls>::Call, Ticket>>;

impl<A: MethodCalls, Ticket: PoolTicket> BehaviorBase for PoolWorker<A, Ticket> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<A: MethodCalls, Ticket: PoolTicket> Behavior for PoolWorker<A, Ticket> {
    type Protocol = MessageProtocol<MailAddr, PoolAssignment<A, Ticket>>;
    type Event = EventLayer<ActorContinuation<A>, User<MailAddr, PoolAssignment<A, Ticket>>>;
    type Sends = PoolWorkerSends<A>;
    type Ph = Never;
    type Error = PoolWorkerError;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let answer = match event {
            EventLayer::Owned(continuation) => {
                self.pending_continuations = self
                    .pending_continuations
                    .checked_sub(1)
                    .ok_or(PoolWorkerError::UnexpectedContinuation)?;
                continuation.apply(&mut self.state)
            }
            EventLayer::Inner(assigned) => {
                if self.in_flight.is_some() || self.pending_continuations > 0 {
                    return Err(PoolWorkerError::AssignedWhileBusy);
                }
                let (PoolJob { mut ticket, call }, completion) = assigned.message.take_payload();
                let ticket = ticket.take();
                let answer = self.state.answer(call);
                self.in_flight = Some(InFlight { completion, ticket });
                answer
            }
        };
        self.pending_continuations = self
            .pending_continuations
            .checked_add(answer.spawned_continuations())
            .ok_or(PoolWorkerError::ContinuationsOverflow)?;
        let mut actions = Actions::cont();
        if self.pending_continuations == 0
            && let Some(InFlight { completion, ticket }) = self.in_flight.take()
        {
            actions = actions.with_send(completion.complete(()));
            drop(ticket);
        }
        Ok(actions.with_send(answer))
    }
}
