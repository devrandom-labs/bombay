//! Correlated reply tokens (`CallReply` and `ReplyHandle`) for method calls.

use core::fmt;
use core::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};

use behavior::Never;
use futures_util::FutureExt;
use tokio::sync::oneshot;

use super::{Answer, AnswerKind, Computing, SyncPublish};
use crate::application::actor::LocalCallError;
use crate::local::reply::{AwaitedReply, Reply};

/// A correlated-call token that never leaves its caller waiting.
///
/// Dropping the token unanswered answers the call as
/// [`LocalCallError::Unanswered`], so a caller observes an actor that failed
/// while holding it. A call the actor retired without reading answers
/// [`LocalCallError::Unread`]. Generated actor calls carry this token.
pub struct CallReply<Value> {
    reply: Option<Reply<Result<Value, LocalCallError>>>,
    delegation: Option<Box<Delegation<Value>>>,
}

/// What became of a call that one actor handed on to another.
struct Delegation<Value> {
    /// The target's own refusal, published before it drops the call.
    refused: AwaitedReply<LocalCallError>,
    /// Takes the unanswered reply back while the delegating actor still submits
    /// the call, so that actor can name the refusal it is told.
    returned: oneshot::Sender<Reply<Result<Value, LocalCallError>>>,
}

impl<Value> CallReply<Value> {
    /// Detached one-way token used by fire-and-forget
    /// [`calls::cast`](crate::calls::cast) and
    /// [`calls::try_tell`](crate::calls::try_tell) sends (`B2`).
    #[must_use]
    pub const fn detached() -> Self {
        Self {
            reply: None,
            delegation: None,
        }
    }

    /// Carry this token in a call whose refusals must reach the same caller.
    pub(crate) fn delegated(
        mut self,
        refused: AwaitedReply<LocalCallError>,
        returned: oneshot::Sender<Reply<Result<Value, LocalCallError>>>,
    ) -> Self {
        self.delegation = Some(Box::new(Delegation { refused, returned }));
        self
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
    ///
    /// The actor stays in this call until `compute` ends: its value returns
    /// to the actor, whose next turn stages it for the caller. A pool worker
    /// is busy for that long. An actor that retires after `compute` ended
    /// still answers the call with its value.
    pub fn respond_async<Fut>(self, compute: Fut) -> Answer
    where
        Fut: Future<Output = Value> + Send + 'static,
    {
        Answer {
            staged: AnswerKind::Single(Box::pin(Computing {
                future: Some(Box::pin(compute)),
                computed: None,
                reply: Some(self.inner),
            })),
        }
    }

    /// Answer the call as [`LocalCallError::Unread`].
    pub(crate) fn settle_unread(&mut self) {
        self.inner.settle_unread();
    }

    /// Answer the call as [`LocalCallError::StashFull`].
    pub(crate) fn settle_stash_full(&mut self) {
        self.inner.settle_stash_full();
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

impl<Value> CallReply<Value> {
    /// Answer this call as [`LocalCallError::Unread`]: the actor retired
    /// before reading it.
    ///
    /// The runtime calls this once the actor stopped, outside every
    /// transition. A caller's panicking waker does not unwind it.
    pub fn settle_unread(&mut self) {
        self.refuse(LocalCallError::Unread);
    }

    /// Answer this call as [`LocalCallError::StashFull`]: the actor could not
    /// hold it until it was ready.
    pub fn settle_stash_full(&mut self) {
        self.refuse(LocalCallError::StashFull);
    }

    /// Answer this call with `error`.
    pub(crate) fn refuse(&mut self, error: LocalCallError) {
        if let Some(reply) = self.reply.take() {
            let publication = catch_unwind(AssertUnwindSafe(|| {
                reply.respond(Err(error)).publish();
            }));
            drop(publication);
        }
    }
}

impl<Value> From<Reply<Result<Value, LocalCallError>>> for CallReply<Value> {
    fn from(reply: Reply<Result<Value, LocalCallError>>) -> Self {
        Self {
            reply: Some(reply),
            delegation: None,
        }
    }
}

impl<Value> Drop for CallReply<Value> {
    fn drop(&mut self) {
        if let Some(reply) = self.reply.take() {
            // This drop can run while a failed method unwinds; a caller's
            // panicking waker must not turn that into a double panic.
            let publication = catch_unwind(AssertUnwindSafe(|| match self.delegation.take() {
                None => reply.decline().publish(),
                Some(delegation) => {
                    let Delegation { refused, returned } = *delegation;
                    match refused.answer::<Never>().now_or_never() {
                        Some(Ok(refusal)) => reply.respond(Err(refusal)).publish(),
                        // Nobody submits the call any more once this hands the reply
                        // back in vain, and the dropped reply declines.
                        Some(Err(_)) | None => drop(returned.send(reply)),
                    }
                }
            }));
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

impl<Value: Send> SyncPublish for Responded<Value> {
    fn publish(self) {
        let Self { mut reply, value } = self;
        if let Some(reply) = reply.reply.take() {
            reply.respond(Ok(value)).publish();
        }
    }
}
