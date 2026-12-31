//! Reply custody and staged answers of method calls.

mod pipe;
mod reply;

use pipe::PipeAdmission;
pub use pipe::PipeRefusal;
pub use reply::{CallReply, ReplyHandle};

use core::fmt;
use core::future::{Future, poll_fn};
use core::pin::Pin;
use core::task::{Context, Poll};

use behavior::{
    ActionItem, Behavior, Here, InjectEvent, InterpretItem, InterpreterRequest,
    InterpreterRequests, ItemSettlement, Never, NoBirthProtocols, NoReturnToEmitter, OwnedItem,
    Protocol, ReturnsToEmitter,
};

use crate::address::MailAddr;
use crate::capabilities::ApplicationCapabilities;

/// Return contract of a `#[bombay::actor]` method that stages its own answer:
/// one declaring a trailing [`ReplyHandle`], or one returning
/// [`ActorAnswer<Self>`] (`B2`).
///
/// `Actor` is the actor a continuation staged with [`Answer::then`] folds
/// into. It defaults to `()` for answers that never re-enter an actor: the
/// only ones a read-only method may return.
#[diagnostic::on_unimplemented(
    note = "a method that stages its own answer returns `()`, an `Answer` or an `ActorAnswer<Self>`",
    note = "`#[bombay::actor]` takes a `&self` method for a read-only one unless its signature names `ActorAnswer`: a type alias hides it"
)]
pub trait IntoMethodAnswer<Actor = ()> {
    /// Convert a method turn's return value into its staged [`ActorAnswer`].
    fn into_method_answer(self) -> ActorAnswer<Actor>;
}

impl<Actor> IntoMethodAnswer<Actor> for () {
    fn into_method_answer(self) -> ActorAnswer<Actor> {
        ActorAnswer::deferred()
    }
}

impl<Actor> IntoMethodAnswer<Actor> for Answer {
    fn into_method_answer(self) -> ActorAnswer<Actor> {
        ActorAnswer::from(self)
    }
}

impl<Actor> IntoMethodAnswer<Actor> for Option<Answer> {
    fn into_method_answer(self) -> ActorAnswer<Actor> {
        self.map_or_else(ActorAnswer::deferred, ActorAnswer::from)
    }
}

impl<Actor> IntoMethodAnswer<Actor> for Vec<Answer> {
    fn into_method_answer(self) -> ActorAnswer<Actor> {
        ActorAnswer::from(Answer::batch(self))
    }
}

impl<Actor> IntoMethodAnswer<Actor> for InterpreterRequests<Answer> {
    fn into_method_answer(self) -> ActorAnswer<Actor> {
        ActorAnswer::from(Answer::batch(self.into_requests()))
    }
}

impl<Actor> IntoMethodAnswer<Actor> for ActorAnswer<Actor> {
    fn into_method_answer(self) -> Self {
        self
    }
}

impl<Actor> IntoMethodAnswer<Actor> for Option<ActorAnswer<Actor>> {
    fn into_method_answer(self) -> ActorAnswer<Actor> {
        self.unwrap_or_else(ActorAnswer::deferred)
    }
}

impl<Actor> IntoMethodAnswer<Actor> for Vec<ActorAnswer<Actor>> {
    fn into_method_answer(self) -> ActorAnswer<Actor> {
        ActorAnswer::batch(self)
    }
}

impl<Actor> IntoMethodAnswer<Actor> for InterpreterRequests<ActorAnswer<Actor>> {
    fn into_method_answer(self) -> ActorAnswer<Actor> {
        ActorAnswer::batch(self.into_requests())
    }
}

/// A synchronous publication the capability interpreter runs outside the transition.
pub(crate) trait SyncPublish: Send {
    fn publish(self);
}

/// Whether a staged answer finishes without re-entering its actor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Continuity {
    /// Every step publishes at once, outside the actor; nothing returns to it.
    Terminal,
    /// A step spawns a background piped task that re-enters in a future
    /// independent turn without pausing steps staged after it.
    Piped,
    /// A step awaits a future, and the actor resumes when it ends: the actor
    /// is still in the call that staged this answer.
    Continuing,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TurnScan {
    Continue,
    Paused,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct TurnContinuations {
    count: usize,
    scan: TurnScan,
}

/// What one staged step did when the interpreter polled it to completion.
pub(crate) enum PublishOutcome {
    /// The step published; the next step runs.
    Published,
    /// The step's future ended; later steps wait until its actor resumed.
    ReadyToContinue,
}

/// One staged step interpreted outside the transition.
pub(crate) trait Publish<Actor>: Send {
    fn continuity(&self) -> Continuity {
        Continuity::Terminal
    }

    /// How this step enters its actor's task table when it runs beside the
    /// actor's turns.
    fn pipe_admission(&self) -> Option<PipeAdmission> {
        None
    }

    fn refuse_pipe(self: Pin<&mut Self>, _refusal: PipeRefusal) {}

    fn poll_publish(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<PublishOutcome>;

    /// Resume `actor` after a [`PublishOutcome::ReadyToContinue`] step,
    /// folding the value that step holds when it holds one.
    fn apply_continuation(self: Pin<&mut Self>, _actor: &mut Actor) -> ActorAnswer<Actor> {
        ActorAnswer::deferred()
    }
}

/// The one erased staged step every answer shares.
type Erased<Actor> = Pin<Box<dyn Publish<Actor>>>;

async fn publish_step<Actor>(staged: &mut Erased<Actor>) -> PublishOutcome {
    poll_fn(|context| staged.as_mut().poll_publish(context)).await
}

struct SyncPublished<Item> {
    item: Option<Item>,
}

impl<Item> Unpin for SyncPublished<Item> {}

impl<Actor, Item: SyncPublish> Publish<Actor> for SyncPublished<Item> {
    fn poll_publish(mut self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<PublishOutcome> {
        if let Some(item) = self.item.take() {
            item.publish();
        }
        Poll::Ready(PublishOutcome::Published)
    }
}

/// An effect: the actor resumes once it ended, with nothing to fold.
impl<Actor, Fut: Future<Output = ()> + Send> Publish<Actor> for Fut {
    fn continuity(&self) -> Continuity {
        Continuity::Continuing
    }

    fn poll_publish(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<PublishOutcome> {
        self.poll(context).map(|()| PublishOutcome::ReadyToContinue)
    }
}

/// A method's awaited value on its way to its caller.
///
/// The actor resumes once the value is computed, and that turn stages it for
/// the caller. Dropped before that turn, the computed value still answers
/// the call: the method ran to its end.
struct Computing<Fut>
where
    Fut: Future,
    Fut::Output: Send + 'static,
{
    future: Option<Pin<Box<Fut>>>,
    computed: Option<Fut::Output>,
    reply: Option<CallReply<Fut::Output>>,
}

// The future is boxed and nothing else is pin-projected.
impl<Fut> Unpin for Computing<Fut>
where
    Fut: Future,
    Fut::Output: Send + 'static,
{
}

impl<Actor, Fut> Publish<Actor> for Computing<Fut>
where
    Fut: Future + Send,
    Fut::Output: Send + 'static,
{
    fn continuity(&self) -> Continuity {
        Continuity::Continuing
    }

    fn poll_publish(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<PublishOutcome> {
        let Some(future) = self.future.as_mut() else {
            return Poll::Ready(PublishOutcome::Published);
        };
        let Poll::Ready(value) = future.as_mut().poll(context) else {
            return Poll::Pending;
        };
        // A completed future is never polled again.
        self.future = None;
        self.computed = Some(value);
        Poll::Ready(PublishOutcome::ReadyToContinue)
    }

    fn apply_continuation(mut self: Pin<&mut Self>, _actor: &mut Actor) -> ActorAnswer<Actor> {
        match (self.reply.take(), self.computed.take()) {
            (Some(reply), Some(value)) => ActorAnswer::from(reply.respond(value)),
            _ => ActorAnswer::deferred(),
        }
    }
}

impl<Fut> Drop for Computing<Fut>
where
    Fut: Future,
    Fut::Output: Send + 'static,
{
    fn drop(&mut self) {
        // Only an actor that retired before its next turn leaves both here.
        // That retirement runs outside every transition.
        if let (Some(mut reply), Some(value)) = (self.reply.take(), self.computed.take()) {
            reply.publish_now(value);
        }
    }
}

/// A future whose output the actor folds in a later turn.
struct Continuing<Fut: Future, OnReady> {
    future: Option<Pin<Box<Fut>>>,
    value: Option<Fut::Output>,
    on_ready: Option<OnReady>,
}

// The future is boxed and nothing else is pin-projected.
impl<Fut: Future, OnReady> Unpin for Continuing<Fut, OnReady> {}

impl<Actor, Fut, Out, OnReady> Publish<Actor> for Continuing<Fut, OnReady>
where
    Fut: Future + Send,
    Fut::Output: Send,
    OnReady: FnOnce(&mut Actor, Fut::Output) -> Out + Send,
    Out: IntoMethodAnswer<Actor>,
{
    fn continuity(&self) -> Continuity {
        Continuity::Continuing
    }

    fn poll_publish(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<PublishOutcome> {
        let Some(future) = self.future.as_mut() else {
            return Poll::Ready(PublishOutcome::Published);
        };
        let Poll::Ready(value) = future.as_mut().poll(context) else {
            return Poll::Pending;
        };
        // A completed future is never polled again.
        self.future = None;
        self.value = Some(value);
        Poll::Ready(PublishOutcome::ReadyToContinue)
    }

    fn apply_continuation(mut self: Pin<&mut Self>, actor: &mut Actor) -> ActorAnswer<Actor> {
        match (self.on_ready.take(), self.value.take()) {
            (Some(on_ready), Some(value)) => on_ready(actor, value).into_method_answer(),
            _ => ActorAnswer::deferred(),
        }
    }
}

/// One step of an answer to `Inner`, run for an actor that holds `Inner`.
#[cfg(feature = "remote")]
struct Within<Inner, Outer> {
    step: Erased<Inner>,
    inner: fn(&mut Outer) -> &mut Inner,
}

#[cfg(feature = "remote")]
impl<Inner: 'static, Outer: 'static> Publish<Outer> for Within<Inner, Outer> {
    fn continuity(&self) -> Continuity {
        self.step.continuity()
    }

    fn pipe_admission(&self) -> Option<PipeAdmission> {
        self.step.pipe_admission()
    }

    fn refuse_pipe(mut self: Pin<&mut Self>, refusal: PipeRefusal) {
        self.step.as_mut().refuse_pipe(refusal);
    }

    fn poll_publish(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<PublishOutcome> {
        self.step.as_mut().poll_publish(context)
    }

    fn apply_continuation(mut self: Pin<&mut Self>, actor: &mut Outer) -> ActorAnswer<Outer> {
        let inner = self.inner;
        self.step
            .as_mut()
            .apply_continuation(inner(actor))
            .within(inner)
    }
}

enum AnswerKind {
    Deferred,
    Single(Erased<()>),
    Batch(Vec<Answer>),
}

/// One method call's staged answer, published outside the transition.
///
/// An `Answer` folds nothing into an actor. [`Self::then`] and [`Self::and`]
/// build the actor-bound [`ActorAnswer`].
#[must_use = "emit this answer in the actor's actions to complete the call"]
pub struct Answer {
    staged: AnswerKind,
}

impl Answer {
    /// Zero-allocation deferred turn marker when a [`ReplyHandle`] is retained
    /// for a subsequent turn or downstream actor.
    pub const fn deferred() -> Self {
        Self {
            staged: AnswerKind::Deferred,
        }
    }

    /// Stage an asynchronous capability effect interpreted outside the pure
    /// transition under Driver custody (`B2`).
    ///
    /// The actor stays in the call that staged `effect` until it ends: no
    /// call, tick or timer of the actor runs before the steps staged after
    /// it, and a pool worker is busy for that long.
    pub fn effect<Fut>(effect: Fut) -> Self
    where
        Fut: Future<Output = ()> + Send + 'static,
    {
        Self {
            staged: AnswerKind::Single(Box::pin(effect)),
        }
    }

    /// Run `future` outside the pure transition, then fold its output into
    /// the actor with `on_ready` in the actor's next turn.
    ///
    /// No call, tick or timer of the actor runs between the future ending and
    /// `on_ready`. The answer `on_ready` returns runs to its end, further
    /// `then` steps included, before any step staged after this one.
    ///
    /// A `future` or `on_ready` that panics fails the actor and drops every
    /// later step unrun.
    ///
    /// ```
    /// use bombay::prelude::*;
    ///
    /// #[derive(Default)]
    /// struct Cache {
    ///     loaded: Option<u64>,
    /// }
    ///
    /// #[bombay::actor]
    /// impl Cache {
    ///     fn load(&mut self) -> ActorAnswer<Self> {
    ///         Answer::then(async { 42 }, |cache: &mut Self, value| {
    ///             cache.loaded = Some(value);
    ///         })
    ///     }
    ///
    ///     fn loaded(&self) -> Option<u64> {
    ///         self.loaded
    ///     }
    /// }
    ///
    /// # #[bombay::main]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let mut app = App::begin().open().await?;
    /// let cache = app.actor(Cache::default()).await?;
    /// let app = app.ready().await?;
    /// cache.load().await?;
    /// let loaded = cache.loaded().await?;
    /// assert_eq!(loaded, Some(42));
    /// app.shutdown().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn then<Actor, Fut, Out, OnReady>(future: Fut, on_ready: OnReady) -> ActorAnswer<Actor>
    where
        Actor: 'static,
        Fut: Future + Send + 'static,
        Fut::Output: Send + 'static,
        OnReady: FnOnce(&mut Actor, Fut::Output) -> Out + Send + 'static,
        Out: IntoMethodAnswer<Actor> + 'static,
    {
        ActorAnswer {
            staged: ActorAnswerKind::Single(Box::pin(Continuing {
                future: Some(Box::pin(future)),
                value: None,
                on_ready: Some(on_ready),
            })),
        }
    }

    /// Run `next` after this answer finished.
    pub fn and<Actor, Next>(self, next: Next) -> ActorAnswer<Actor>
    where
        Next: IntoMethodAnswer<Actor>,
    {
        ActorAnswer::from(self).and(next)
    }

    /// Combine multiple staged [`Answer`]s into one turn emission.
    pub fn batch(mut answers: Vec<Self>) -> Self {
        match answers.len() {
            0 => Self::deferred(),
            1 => answers.pop().unwrap_or_else(Self::deferred),
            _ => Self {
                staged: AnswerKind::Batch(answers),
            },
        }
    }

    // One allocation erases the staged type so a single lane carries every
    // method's answer.
    pub(crate) fn publishing(staged: impl SyncPublish + 'static) -> Self {
        Self {
            staged: AnswerKind::Single(Box::pin(SyncPublished { item: Some(staged) })),
        }
    }
}

enum ActorAnswerKind<Actor> {
    Deferred,
    Single(Erased<Actor>),
    /// One step of an [`Answer`]: it folds nothing into the actor.
    Independent(Erased<()>),
    Batch(Vec<ActorAnswer<Actor>>),
}

/// One method call's staged answer that may fold values back into `Actor`.
///
/// Steps run in order outside the transition. Steps staged with
/// [`Answer::then`], [`Self::then`], or [`Answer::effect`] pause steps staged
/// after them until their future ends and any continuation fold finishes.
/// Steps staged with [`Answer::pipe`] or [`Self::pipe`] spawn onto the
/// actor's activation task table immediately without pausing subsequent
/// synchronous publications or later steps in the same turn, re-entering
/// `&mut Actor` in an independent turn when ready.
#[must_use = "emit this answer in the actor's actions to complete the call"]
pub struct ActorAnswer<Actor> {
    staged: ActorAnswerKind<Actor>,
}

impl<Actor> ActorAnswer<Actor> {
    /// Zero-allocation marker of a turn that stages nothing.
    pub const fn deferred() -> Self {
        Self {
            staged: ActorAnswerKind::Deferred,
        }
    }

    /// Stage an asynchronous capability effect; see [`Answer::effect`].
    pub fn effect<Fut>(effect: Fut) -> Self
    where
        Fut: Future<Output = ()> + Send + 'static,
    {
        Self::from(Answer::effect(effect))
    }

    /// After this answer finished, run `future` and fold its output into the
    /// actor; see [`Answer::then`].
    pub fn then<Fut, Out, OnReady>(self, future: Fut, on_ready: OnReady) -> Self
    where
        Actor: 'static,
        Fut: Future + Send + 'static,
        Fut::Output: Send + 'static,
        OnReady: FnOnce(&mut Actor, Fut::Output) -> Out + Send + 'static,
        Out: IntoMethodAnswer<Actor> + 'static,
    {
        self.and(Answer::then(future, on_ready))
    }

    /// Stage `next` after this answer.
    ///
    /// Pausing steps ([`Answer::then`], [`Answer::effect`]) hold `next` until
    /// their continuation finishes; non-blocking [`Answer::pipe`] steps admit
    /// onto the actor's task table and proceed immediately to `next`.
    pub fn and<Next>(self, next: Next) -> Self
    where
        Next: IntoMethodAnswer<Actor>,
    {
        Self::batch(vec![self, next.into_method_answer()])
    }

    /// Run `answers` strictly in order as one turn emission.
    pub fn batch(mut answers: Vec<Self>) -> Self {
        answers.retain(|answer| !matches!(answer.staged, ActorAnswerKind::Deferred));
        match answers.len() {
            0 => Self::deferred(),
            1 => answers.pop().unwrap_or_else(Self::deferred),
            _ => Self {
                staged: ActorAnswerKind::Batch(answers),
            },
        }
    }

    /// Answer a `-> ()` call once this answer finished.
    ///
    /// `#[bombay::actor]` calls this for a method returning
    /// [`ActorAnswer<Self>`] without a [`ReplyHandle`]. A step that fails
    /// drops `reply` unanswered.
    pub fn finish_unit(self, reply: CallReply<()>) -> Self {
        self.and(reply.respond(()))
    }

    /// Run this answer for `Outer`, an actor that holds `Actor` at `inner`:
    /// every continuation folds into that part of it.
    #[cfg(feature = "remote")]
    pub(crate) fn within<Outer: 'static>(
        self,
        inner: fn(&mut Outer) -> &mut Actor,
    ) -> ActorAnswer<Outer>
    where
        Actor: 'static,
    {
        let staged = match self.staged {
            ActorAnswerKind::Deferred => ActorAnswerKind::Deferred,
            ActorAnswerKind::Independent(step) => ActorAnswerKind::Independent(step),
            ActorAnswerKind::Single(step) => {
                ActorAnswerKind::Single(Box::pin(Within { step, inner }))
            }
            ActorAnswerKind::Batch(answers) => ActorAnswerKind::Batch(
                answers
                    .into_iter()
                    .map(|answer| answer.within(inner))
                    .collect(),
            ),
        };
        ActorAnswer { staged }
    }

    pub(crate) fn spawned_continuations(&self) -> usize {
        self.scan_turn_continuations().count
    }

    /// Whether the turn that staged this answer stays open: a step awaits a
    /// future the actor resumes from.
    pub(crate) fn holds_turn(&self) -> bool {
        self.scan_turn_continuations().scan == TurnScan::Paused
    }

    fn scan_turn_continuations(&self) -> TurnContinuations {
        const fn continuity_scan(continuity: Continuity) -> TurnContinuations {
            match continuity {
                Continuity::Terminal => TurnContinuations {
                    count: 0,
                    scan: TurnScan::Continue,
                },
                Continuity::Piped => TurnContinuations {
                    count: 1,
                    scan: TurnScan::Continue,
                },
                Continuity::Continuing => TurnContinuations {
                    count: 1,
                    scan: TurnScan::Paused,
                },
            }
        }

        match &self.staged {
            ActorAnswerKind::Deferred => TurnContinuations {
                count: 0,
                scan: TurnScan::Continue,
            },
            ActorAnswerKind::Single(staged) => continuity_scan(staged.continuity()),
            ActorAnswerKind::Independent(staged) => continuity_scan(staged.continuity()),
            ActorAnswerKind::Batch(answers) => {
                let mut count = 0_usize;
                for answer in answers {
                    let sub = answer.scan_turn_continuations();
                    count = count.saturating_add(sub.count);
                    if sub.scan == TurnScan::Paused {
                        return TurnContinuations {
                            count,
                            scan: TurnScan::Paused,
                        };
                    }
                }
                TurnContinuations {
                    count,
                    scan: TurnScan::Continue,
                }
            }
        }
    }

    /// Run the staged steps in order until they end or one needs the actor.
    ///
    /// Only outside every transition. Dropped mid-step, the steps not yet run
    /// are dropped unrun.
    pub(crate) async fn advance(self) -> Option<ActorContinuation<Actor>> {
        let mut stack = vec![self];
        while let Some(next) = stack.pop() {
            match next.staged {
                ActorAnswerKind::Deferred => {}
                ActorAnswerKind::Single(mut ready) => match publish_step(&mut ready).await {
                    PublishOutcome::Published => {}
                    PublishOutcome::ReadyToContinue => {
                        return Some(ActorContinuation {
                            ready: ReadyStep::OfActor(ready),
                            remaining: stack,
                        });
                    }
                },
                ActorAnswerKind::Independent(mut ready) => match publish_step(&mut ready).await {
                    PublishOutcome::Published => {}
                    PublishOutcome::ReadyToContinue => {
                        return Some(ActorContinuation {
                            ready: ReadyStep::Independent(ready),
                            remaining: stack,
                        });
                    }
                },
                ActorAnswerKind::Batch(mut answers) => {
                    while let Some(answer) = answers.pop() {
                        stack.push(answer);
                    }
                }
            }
        }
        None
    }
}

impl<Actor> From<Answer> for ActorAnswer<Actor> {
    fn from(answer: Answer) -> Self {
        match answer.staged {
            AnswerKind::Deferred => Self::deferred(),
            AnswerKind::Single(step) => Self {
                staged: ActorAnswerKind::Independent(step),
            },
            AnswerKind::Batch(answers) => {
                Self::batch(answers.into_iter().map(Self::from).collect())
            }
        }
    }
}

impl ActorAnswer<()> {
    /// Stage this answer, which folds into no actor, as an answer of any
    /// `Actor`.
    ///
    /// `#[bombay::actor]` calls this for a read-only method: its answer
    /// cannot hold a continuation that folds into the actor.
    pub fn into_actor<Actor>(self) -> ActorAnswer<Actor> {
        match self.staged {
            ActorAnswerKind::Deferred => ActorAnswer::deferred(),
            ActorAnswerKind::Single(step) | ActorAnswerKind::Independent(step) => ActorAnswer {
                staged: ActorAnswerKind::Independent(step),
            },
            ActorAnswerKind::Batch(answers) => {
                ActorAnswer::batch(answers.into_iter().map(Self::into_actor).collect())
            }
        }
    }
}

impl<Actor> fmt::Debug for ActorAnswer<Actor> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ActorAnswer")
            .finish_non_exhaustive()
    }
}

/// The step whose future ended and that resumes its actor.
enum ReadyStep<Actor> {
    /// Holds a value the actor folds.
    OfActor(Erased<Actor>),
    /// A step of an [`Answer`]: what it holds folds into no actor.
    Independent(Erased<()>),
}

/// The step of an answer whose future ended, with the value it holds for its
/// actor when it holds one, and the steps staged after it.
///
/// The runtime returns it to the actor that emitted the answer, ahead of the
/// actor's mailbox. Dropped unapplied, the later steps are dropped unrun.
pub struct ActorContinuation<Actor> {
    ready: ReadyStep<Actor>,
    /// The steps after `ready`, last to run first.
    remaining: Vec<ActorAnswer<Actor>>,
}

impl<Actor> ActorContinuation<Actor> {
    /// Whether the actor's turn stayed open for this step: a piped step ran
    /// beside later turns instead.
    pub(crate) fn holds_turn(&self) -> bool {
        let continuity = match &self.ready {
            ReadyStep::OfActor(ready) => ready.continuity(),
            ReadyStep::Independent(ready) => ready.continuity(),
        };
        continuity == Continuity::Continuing
    }

    /// Fold the held value into `actor`.
    ///
    /// The answer that fold returns runs before the steps staged after the
    /// continuation. A fold that panics drops them unrun.
    pub(crate) fn apply(self, actor: &mut Actor) -> ActorAnswer<Actor> {
        let Self {
            ready,
            mut remaining,
        } = self;
        let next = match ready {
            ReadyStep::OfActor(mut ready) => ready.as_mut().apply_continuation(actor),
            ReadyStep::Independent(mut ready) => {
                ready.as_mut().apply_continuation(&mut ()).into_actor()
            }
        };
        remaining.push(next);
        remaining.reverse();
        ActorAnswer::batch(remaining)
    }
}

impl<Actor> fmt::Debug for ActorContinuation<Actor> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ActorContinuation")
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for Answer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Answer").finish_non_exhaustive()
    }
}

impl OwnedItem for Answer {
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
}

impl InterpreterRequest for Answer {
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

impl<Responder, Spaces, Parent, Bindings, Path, Services>
    InterpretItem<Answer, Responder::Event, Path>
    for ApplicationCapabilities<Responder, Spaces, Parent, Bindings, Services>
where
    Responder: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Self: Send,
{
    #[expect(
        clippy::manual_async_fn,
        reason = "retain the original receiving-loan opaque future; an async function captures unused route tags and would require new lifetime bounds"
    )]
    fn interpret_item<'a>(
        &'a mut self,
        input: <Answer as ActionItem>::Input<'a>,
        received: &'a mut Option<<Answer as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        Answer: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            let Some(answer) = input.take() else {
                return;
            };
            let mut staged = ActorAnswer::<()>::from(answer);
            loop {
                if staged.spawned_continuations() == 0 {
                    self.mark_turn_epilogue();
                }
                let Some(continuation) = staged.advance().await else {
                    break;
                };
                staged = continuation.apply(&mut ());
            }
            *received = Some(ItemSettlement::Accepted(()));
        }
    }
}

impl<Actor: 'static> OwnedItem for ActorAnswer<Actor> {
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
}

impl<Actor: 'static> InterpreterRequest for ActorAnswer<Actor> {
    type ReturnToEmitter = ReturnsToEmitter<ActorContinuation<Actor>, Here>;
    type LogicalProtocols = NoBirthProtocols;
}

impl<Responder, Actor, Spaces, Parent, Bindings, Path, Services>
    InterpretItem<ActorAnswer<Actor>, Responder::Event, Path>
    for ApplicationCapabilities<Responder, Spaces, Parent, Bindings, Services>
where
    Responder: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Responder::Event: InjectEvent<ActorContinuation<Actor>, Path> + Send + 'static,
    Actor: 'static,
    Self: Send,
{
    #[expect(
        clippy::manual_async_fn,
        reason = "retain the original receiving-loan opaque future; an async function captures unused route tags and would require new lifetime bounds"
    )]
    fn interpret_item<'a>(
        &'a mut self,
        input: <ActorAnswer<Actor> as ActionItem>::Input<'a>,
        received: &'a mut Option<<ActorAnswer<Actor> as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        ActorAnswer<Actor>: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            let Some(answer) = input.take() else {
                return;
            };
            if answer.spawned_continuations() == 0 {
                self.mark_turn_epilogue();
            }
            pipe::interpret_actor_answer(self, answer).await;
            *received = Some(ItemSettlement::Accepted(()));
        }
    }
}
