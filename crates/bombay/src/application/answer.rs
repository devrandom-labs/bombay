//! Reply custody and staged answers of method calls.

use core::fmt;
use core::future::{Future, poll_fn};
use core::pin::Pin;
use core::task::{Context, Poll};
use std::panic::{AssertUnwindSafe, catch_unwind};

use behavior::{
    ActionItem, Behavior, InterpretItem, InterpreterRequest, InterpreterRequests, ItemSettlement,
    Never, NoBirthProtocols, NoReturnToEmitter, OwnedItem, Protocol,
};

use super::actor::LocalCallError;
use crate::address::MailAddr;
use crate::capabilities::ApplicationCapabilities;
use crate::local::reply::Reply;

/// A correlated-call token that never leaves its caller waiting.
///
/// Dropping the token unanswered answers the call as
/// [`LocalCallError::Unanswered`], so a caller observes an actor that failed
/// while holding it. A call the actor retired without reading answers
/// [`LocalCallError::Unread`]. Generated actor calls carry this token.
pub struct CallReply<Value> {
    reply: Option<Reply<Result<Value, LocalCallError>>>,
}

impl<Value> CallReply<Value> {
    /// Detached one-way token used by fire-and-forget
    /// [`ActorRef::cast`](super::actor::ActorRef::cast) and
    /// [`ActorRef::try_tell`](super::actor::ActorRef::try_tell) sends (`B2`).
    #[must_use]
    pub const fn detached() -> Self {
        Self { reply: None }
    }
}

impl<Value: Send + 'static> CallReply<Value> {
    /// Stage `value` as this call's answer.
    ///
    /// The answer is published when the runtime interprets the returned
    /// action; dropping it unpublished answers the call as unanswered.
    pub fn respond(self, value: Value) -> Answer {
        Answer::publishing(Responded { reply: self, value })
    }

    pub(crate) fn publish_now(&mut self, value: Value) {
        if let Some(reply) = self.reply.take() {
            let publication = catch_unwind(AssertUnwindSafe(|| {
                reply.respond(Ok(value)).publish();
            }));
            drop(publication);
        }
    }
}

/// Affine one-shot reply custody for deferred local and remote method calls (`!Clone`, `B2`).
///
/// Declare a trailing `reply: ReplyHandle<T>` parameter on a `#[bombay::actor]`
/// or `#[bombay::actor(remote)]` method to delegate or defer answering across
/// multi-hop actor, pool, entity, or service turns while keeping client method
/// signatures (`async fn(...) -> Result<T, ...>`) identical.
///
/// Dropping `ReplyHandle<Value>` without calling [`Self::stage`] or
/// [`Self::respond`] automatically settles local callers as
/// [`LocalCallError::Unanswered`] (and remote callers according to wire outcome
/// conservation), never leaving callers hung.
#[must_use = "a ReplyHandle must be answered with .stage(value) / .respond(value) or stored for a later turn; dropping it leaves the caller unanswered"]
pub struct ReplyHandle<Value> {
    inner: CallReply<Value>,
}

impl<Value: Send + 'static> ReplyHandle<Value> {
    /// Stage `value` as an [`Answer`] action published outside a pure actor turn.
    pub fn stage(self, value: Value) -> Answer {
        self.inner.respond(value)
    }

    /// Publish `value` immediately from outside a pure actor fold (for example,
    /// inside an async `Service`, entity pipeline, or worker completion).
    pub fn respond(mut self, value: Value) {
        self.inner.publish_now(value);
    }

    /// Run `compute` outside the pure actor fold under Driver capability custody
    /// and publish its resulting value to the caller (`B2`).
    pub fn respond_async<Fut>(self, compute: Fut) -> Answer
    where
        Fut: Future<Output = Value> + Send + 'static,
    {
        Answer::effect(async move {
            let value = compute.await;
            self.respond(value);
        })
    }

    pub(crate) fn into_call_reply(self) -> CallReply<Value> {
        self.inner
    }
}

impl<Value> From<CallReply<Value>> for ReplyHandle<Value> {
    fn from(inner: CallReply<Value>) -> Self {
        Self { inner }
    }
}

impl<Value> fmt::Debug for ReplyHandle<Value> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReplyHandle")
            .finish_non_exhaustive()
    }
}

/// Return contract accepted by `#[bombay::actor]` methods declaring a trailing
/// [`ReplyHandle`] parameter (`B2`).
pub trait IntoMethodAnswer {
    /// Convert a deferred method turn's return value into a staged [`Answer`].
    fn into_method_answer(self) -> Answer;
}

impl IntoMethodAnswer for () {
    fn into_method_answer(self) -> Answer {
        Answer::deferred()
    }
}

impl IntoMethodAnswer for Answer {
    fn into_method_answer(self) -> Answer {
        self
    }
}

impl IntoMethodAnswer for Option<Answer> {
    fn into_method_answer(self) -> Answer {
        self.unwrap_or_else(Answer::deferred)
    }
}

impl IntoMethodAnswer for Vec<Answer> {
    fn into_method_answer(self) -> Answer {
        Answer::batch(self)
    }
}

impl IntoMethodAnswer for InterpreterRequests<Answer> {
    fn into_method_answer(self) -> Answer {
        Answer::batch(self.into_iter().collect())
    }
}

impl<Value> CallReply<Value> {
    /// Answer this call as [`LocalCallError::Unread`]: the actor retired
    /// before reading it.
    ///
    /// The runtime calls this once the actor stopped, outside every
    /// transition. A caller's panicking waker does not unwind it.
    pub fn settle_unread(&mut self) {
        if let Some(reply) = self.reply.take() {
            let publication = catch_unwind(AssertUnwindSafe(|| {
                reply.respond(Err(LocalCallError::Unread)).publish();
            }));
            drop(publication);
        }
    }
}

impl<Value> From<Reply<Result<Value, LocalCallError>>> for CallReply<Value> {
    fn from(reply: Reply<Result<Value, LocalCallError>>) -> Self {
        Self { reply: Some(reply) }
    }
}

impl<Value> Drop for CallReply<Value> {
    fn drop(&mut self) {
        if let Some(reply) = self.reply.take() {
            // This drop can run while a failed method unwinds; a caller's
            // panicking waker must not turn that into a double panic.
            let publication = catch_unwind(AssertUnwindSafe(|| reply.decline().publish()));
            drop(publication);
        }
    }
}

impl<Value> fmt::Debug for CallReply<Value> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("CallReply").finish_non_exhaustive()
    }
}

/// One method's value staged for its caller.
///
/// Dropped unpublished, its [`CallReply`] answers the call as unanswered.
struct Responded<Value> {
    reply: CallReply<Value>,
    value: Value,
}

/// A synchronous publication the capability interpreter runs outside the transition.
pub(crate) trait SyncPublish: Send {
    fn publish(self);
}

/// An asynchronous or synchronous publication interpreted outside the transition.
pub(crate) trait Publish: Send {
    fn poll_publish(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()>;
}

struct SyncPublished<Item> {
    item: Option<Item>,
}

impl<Item> Unpin for SyncPublished<Item> {}

impl<Item: SyncPublish> Publish for SyncPublished<Item> {
    fn poll_publish(mut self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<()> {
        if let Some(item) = self.item.take() {
            item.publish();
        }
        Poll::Ready(())
    }
}

impl<Fut: Future<Output = ()> + Send> Publish for Fut {
    fn poll_publish(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        self.poll(context)
    }
}

impl<Value: Send> SyncPublish for Responded<Value> {
    fn publish(self) {
        let Self { mut reply, value } = self;
        if let Some(reply) = reply.reply.take() {
            reply.respond(Ok(value)).publish();
        }
    }
}

enum AnswerKind {
    Deferred,
    Single(Pin<Box<dyn Publish>>),
    Batch(Vec<Answer>),
}

/// One method call's staged answer, published outside the transition.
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
    pub fn effect<Fut>(effect: Fut) -> Self
    where
        Fut: Future<Output = ()> + Send + 'static,
    {
        Self {
            staged: AnswerKind::Single(Box::pin(effect)),
        }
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

    /// Publish now; only outside every transition.
    async fn publish(self) {
        let mut stack = vec![self];
        while let Some(next) = stack.pop() {
            match next.staged {
                AnswerKind::Deferred => {}
                AnswerKind::Single(mut staged) => {
                    poll_fn(|context| staged.as_mut().poll_publish(context)).await;
                }
                AnswerKind::Batch(mut answers) => {
                    while let Some(answer) = answers.pop() {
                        stack.push(answer);
                    }
                }
            }
        }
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
            answer.publish().await;
            *received = Some(ItemSettlement::Accepted(()));
        }
    }
}
