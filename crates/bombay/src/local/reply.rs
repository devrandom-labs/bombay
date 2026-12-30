//! Correlated local calls over one affine Observe slot per call.
//!
//! The unique completion slot is the correlation: requests and answers move
//! whole, with no request registry, reply protocol or caller mailbox.

use crate::address::MailAddr;
use crate::capabilities::ApplicationCapabilities;
use crate::interface::ExternalActorError;
use crate::observe::{AffineObservation, Publisher, affine_pair};
use behavior::{
    ActionItem, Behavior, InterpretItem, InterpreterRequest, InterpreterRequests, ItemSettlement,
    Never, NoBirthProtocols, NoReturnToEmitter, OwnedItem, Protocol,
};
use behavior_actors::ReplySink;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use std::panic::{AssertUnwindSafe, catch_unwind};

/// One caller's non-cloneable publication capability for a correlated call.
///
/// A responder answers by emitting [`Reply::respond`] or [`Reply::decline`]
/// in its actions. Dropping the token of a call declines that call. Retaining
/// it leaves the call pending.
pub struct Reply<Value> {
    publish: Option<Publisher<Option<Value>>>,
    unused: Unused,
}

/// What dropping an unpublished token tells whoever awaits it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Unused {
    /// The awaited value may never come, and its absence reports nothing.
    Silent,
    /// The awaited answer can no longer come.
    Declines,
}

/// One terminal answer for a correlated call, interpreted outside the fold.
#[must_use = "emit this reply in the actor's actions to complete the call"]
pub struct ReplyToCaller<Value> {
    reply: Reply<Value>,
    value: Option<Value>,
}

impl<Value> Reply<Value> {
    /// Answer the call with `value` once this action is interpreted.
    pub fn respond(self, value: Value) -> ReplyToCaller<Value> {
        ReplyToCaller {
            reply: self,
            value: Some(value),
        }
    }

    /// Explicitly decline the call once this action is interpreted.
    pub fn decline(self) -> ReplyToCaller<Value> {
        ReplyToCaller {
            reply: self,
            value: None,
        }
    }
}

impl<Value> ReplyToCaller<Value> {
    pub(crate) fn publish(mut self) {
        if let Some(publish) = self.reply.publish.take() {
            publish.complete(self.value);
        }
    }
}

impl<Value> Drop for Reply<Value> {
    fn drop(&mut self) {
        if let (Some(publish), Unused::Declines) = (self.publish.take(), self.unused) {
            // This drop can run while a failed transition unwinds; a caller's
            // panicking waker must not turn that into a double panic.
            let publication = catch_unwind(AssertUnwindSafe(|| publish.complete(None)));
            drop(publication);
        }
    }
}

impl<Value> fmt::Debug for Reply<Value> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Reply").finish_non_exhaustive()
    }
}

impl<Value> fmt::Debug for ReplyToCaller<Value> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReplyToCaller")
            .finish_non_exhaustive()
    }
}

impl<Value> ReplySink<Value> for Reply<Value> {
    type Sends = InterpreterRequests<ReplyToCaller<Value>>;

    fn settle(self, outcome: Value) -> Self::Sends {
        InterpreterRequests::one(self.respond(outcome))
    }
}

impl<Value: Send> OwnedItem for ReplyToCaller<Value> {
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
}

impl<Value> InterpreterRequest for ReplyToCaller<Value> {
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

impl<Responder, Spaces, Parent, Bindings, Value, Path, Services>
    InterpretItem<ReplyToCaller<Value>, Responder::Event, Path>
    for ApplicationCapabilities<Responder, Spaces, Parent, Bindings, Services>
where
    Responder: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Value: Send,
    Self: Send,
{
    #[expect(
        clippy::manual_async_fn,
        reason = "retain the original receiving-loan opaque future; an async function captures unused route tags and would require new lifetime bounds"
    )]
    fn interpret_item<'a>(
        &'a mut self,
        input: <ReplyToCaller<Value> as ActionItem>::Input<'a>,
        received: &'a mut Option<<ReplyToCaller<Value> as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        ReplyToCaller<Value>: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            let Some(answer) = input.take() else {
                return;
            };
            self.mark_turn_epilogue();
            answer.publish();
            *received = Some(ItemSettlement::Accepted(()));
        }
    }
}

/// Failure of a correlated call.
///
/// `Refused` preserves the refusal that stopped the call before admission: a
/// target's native refusal keeps the complete original command, and an
/// application allocation refusal keeps the uninvoked builder. `Declined` is
/// the responder's explicit terminal answer. `Uncertain` reports a transport
/// that cannot establish whether the command was admitted or answered; it is
/// uninhabited for local calls.
#[derive(thiserror::Error)]
pub enum CallError<Refusal, Unknown = Infallible> {
    /// The call was refused before its command was admitted.
    #[error("the call was refused before admission")]
    Refused(#[source] Refusal),
    /// The responder explicitly declined to answer.
    #[error("the responder declined the call")]
    Declined,
    /// The transport could not establish the call's outcome.
    #[error("the call outcome is uncertain")]
    Uncertain(#[source] Unknown),
}

impl<Refusal, Unknown> fmt::Debug for CallError<Refusal, Unknown> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused(_) => formatter.debug_tuple("Refused").finish_non_exhaustive(),
            Self::Declined => formatter.write_str("Declined"),
            Self::Uncertain(_) => formatter.debug_tuple("Uncertain").finish_non_exhaustive(),
        }
    }
}

/// Refusal of an application-originated call before its command is admitted.
#[derive(thiserror::Error)]
pub enum ApplicationCallRefusal<Build, Admission> {
    /// No caller identity could be allocated; the builder was never invoked.
    #[error("the application could not allocate a caller identity")]
    Allocation {
        /// The original, uninvoked command builder.
        build: Build,
        /// The exact allocation rejection.
        #[source]
        cause: ExternalActorError,
    },
    /// The target's native admission refused the built command.
    #[error("the target refused admission of the call command")]
    Admission(#[source] Admission),
}

impl<Build, Admission> fmt::Debug for ApplicationCallRefusal<Build, Admission> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Allocation { cause, .. } => formatter
                .debug_struct("Allocation")
                .field("cause", cause)
                .finish_non_exhaustive(),
            Self::Admission(_) => formatter.debug_struct("Admission").finish_non_exhaustive(),
        }
    }
}

/// The result of one application-originated correlated call.
pub(crate) type ApplicationCallResult<Value, Build, Admission> =
    Result<Value, CallError<ApplicationCallRefusal<Build, Admission>>>;

/// The caller's affine wait for one correlated answer.
pub(crate) struct AwaitedReply<Value> {
    observation: AffineObservation<Option<Value>>,
}

/// Open one fresh slot for a report that may never come, such as a refusal
/// decided after admission.
pub(crate) fn correlate<Value>() -> (Reply<Value>, AwaitedReply<Value>) {
    open_slot(Unused::Silent)
}

/// Open one fresh slot for the answer of a single call attempt.
pub(crate) fn correlate_call<Value>() -> (Reply<Value>, AwaitedReply<Value>) {
    open_slot(Unused::Declines)
}

fn open_slot<Value>(unused: Unused) -> (Reply<Value>, AwaitedReply<Value>) {
    let (publish, observation) = affine_pair();
    (
        Reply {
            publish: Some(publish),
            unused,
        },
        AwaitedReply { observation },
    )
}

impl<Value> AwaitedReply<Value> {
    /// Wait for the interpreter's publication of the terminal answer.
    pub(crate) async fn answer<Refusal>(self) -> Result<Value, CallError<Refusal>> {
        self.observation.await.ok_or(CallError::Declined)
    }

    /// Wait for the interpreter's publication while borrowing this handle so a
    /// cancellation guard can inspect whether an answer already arrived on drop.
    pub(crate) async fn answer_mut<Refusal>(&mut self) -> Result<Value, CallError<Refusal>> {
        (&mut self.observation).await.ok_or(CallError::Declined)
    }

    /// Take an already-published terminal answer via a single non-blocking poll
    /// with [`Waker::noop`]. Must not be called again after returning `Some`.
    pub(crate) fn try_take<Refusal>(&mut self) -> Option<Result<Value, CallError<Refusal>>> {
        match Pin::new(&mut self.observation).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(answer) => Some(answer.ok_or(CallError::Declined)),
            Poll::Pending => None,
        }
    }
}

#[cfg(test)]
#[path = "../../tests/reply_whitebox/mod.rs"]
mod tests;
