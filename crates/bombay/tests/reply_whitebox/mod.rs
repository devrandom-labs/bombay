//! Direct folds over the correlated reply slot: only interpreter publication wakes.

use super::{CallError, Reply, ReplyToCaller, correlate};
use crate::MailAddr;
use behavior::{Actions, BehaviorActed, InterpreterRequests};
use behavior_actors::Activate;
use core::convert::Infallible;
use core::future::Future;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Wake;

struct CountedWaker {
    wakes: AtomicUsize,
}

impl Wake for CountedWaker {
    fn wake(self: Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::Release);
    }
}

impl CountedWaker {
    fn wakes(&self) -> usize {
        self.wakes.load(Ordering::Acquire)
    }
}

enum Command {
    Answer {
        value: Box<u64>,
        reply: Reply<Box<u64>>,
    },
    Refuse(Reply<Box<u64>>),
    Forget(Reply<Box<u64>>),
}

struct Responder {
    forgotten: usize,
}

#[crate::actor(sends = { replies: InterpreterRequests<ReplyToCaller<Box<u64>>> })]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the Behavior fold returns the typed action algebra"
)]
impl Responder {
    fn receive(&mut self, command: Command) -> BehaviorActed<Self> {
        match command {
            Command::Answer { value, reply } => {
                Ok(Actions::cont().send_replies(reply.respond(value)))
            }
            Command::Refuse(reply) => Ok(Actions::cont().send_replies(reply.decline())),
            Command::Forget(reply) => {
                drop(reply);
                self.forgotten += 1;
                Ok(Actions::cont())
            }
        }
    }
}

type Answer = Result<Box<u64>, CallError<Infallible>>;

fn receive_once(command: Command) -> (Vec<ReplyToCaller<Box<u64>>>, usize) {
    let mut responder = Responder { forgotten: 0 }
        .initialize()
        .expect("the responder initializes")
        .behavior;
    let actions = responder
        .receive(MailAddr(1), command)
        .expect("the responder folds");
    (
        actions.sends.replies.into_iter().collect(),
        responder.definition().forgotten,
    )
}

#[test]
fn response_is_published_only_by_interpretation() {
    let waker = Arc::new(CountedWaker {
        wakes: AtomicUsize::new(0),
    });
    let task = Waker::from(Arc::clone(&waker));
    let mut context = Context::from_waker(&task);
    let (reply, awaited) = correlate::<Box<u64>>();
    let mut answer = pin!(awaited.answer::<Infallible>());
    let polled = answer.as_mut().poll(&mut context);
    assert!(polled.is_pending());
    let original = Box::new(41);
    let allocation: *const u64 = &raw const *original;
    let (replies, forgotten) = receive_once(Command::Answer {
        value: original,
        reply,
    });
    assert_eq!(forgotten, 0);
    assert_eq!(replies.len(), 1);
    assert_eq!(waker.wakes(), 0);
    let polled = answer.as_mut().poll(&mut context);
    assert!(polled.is_pending());
    for action in replies {
        action.publish();
    }
    assert_eq!(waker.wakes(), 1);
    let Poll::Ready(Ok(value)) = answer.as_mut().poll(&mut context) else {
        panic!("the interpreted response completes the exact call");
    };
    assert_eq!(*value, 41);
    assert_eq!(&raw const *value, allocation);
}

#[test]
fn decline_is_published_only_by_interpretation() {
    let waker = Arc::new(CountedWaker {
        wakes: AtomicUsize::new(0),
    });
    let task = Waker::from(Arc::clone(&waker));
    let mut context = Context::from_waker(&task);
    let (reply, awaited) = correlate::<Box<u64>>();
    let mut answer = pin!(awaited.answer::<Infallible>());
    let polled = answer.as_mut().poll(&mut context);
    assert!(polled.is_pending());
    let (replies, forgotten) = receive_once(Command::Refuse(reply));
    assert_eq!(forgotten, 0);
    assert_eq!(replies.len(), 1);
    assert_eq!(waker.wakes(), 0);
    let polled = answer.as_mut().poll(&mut context);
    assert!(polled.is_pending());
    for action in replies {
        action.publish();
    }
    assert_eq!(waker.wakes(), 1);
    let polled: Poll<Answer> = answer.as_mut().poll(&mut context);
    assert!(matches!(polled, Poll::Ready(Err(CallError::Declined))));
}

#[test]
fn discarded_token_never_wakes_or_completes_the_call() {
    let waker = Arc::new(CountedWaker {
        wakes: AtomicUsize::new(0),
    });
    let task = Waker::from(Arc::clone(&waker));
    let mut context = Context::from_waker(&task);
    let (reply, awaited) = correlate::<Box<u64>>();
    let mut answer = pin!(awaited.answer::<Infallible>());
    let polled = answer.as_mut().poll(&mut context);
    assert!(polled.is_pending());
    let (replies, forgotten) = receive_once(Command::Forget(reply));
    assert_eq!(forgotten, 1);
    assert_eq!(replies.len(), 0);
    assert_eq!(waker.wakes(), 0);
    let polled = answer.as_mut().poll(&mut context);
    assert!(polled.is_pending());
    assert_eq!(waker.wakes(), 0);
}

#[test]
fn each_attempt_owns_a_fresh_slot() {
    let (first, first_awaited) = correlate::<Box<u64>>();
    let (second, second_awaited) = correlate::<Box<u64>>();
    let task = Waker::noop();
    let mut context = Context::from_waker(task);
    let mut first_answer = pin!(first_awaited.answer::<Infallible>());
    let mut second_answer = pin!(second_awaited.answer::<Infallible>());
    second.respond(Box::new(2)).publish();
    first.respond(Box::new(1)).publish();
    let Poll::Ready(Ok(first_value)) = first_answer.as_mut().poll(&mut context) else {
        panic!("the first slot holds its own answer");
    };
    let Poll::Ready(Ok(second_value)) = second_answer.as_mut().poll(&mut context) else {
        panic!("the second slot holds its own answer");
    };
    assert_eq!((*first_value, *second_value), (1, 2));
}

#[test]
fn debug_omits_values_and_commands() {
    let (reply, _awaited) = correlate::<Box<u64>>();
    assert_eq!(format!("{reply:?}"), "Reply { .. }");
    let action = reply.respond(Box::new(7));
    assert_eq!(format!("{action:?}"), "ReplyToCaller { .. }");
    let refused: CallError<Box<u64>> = CallError::Refused(Box::new(9));
    assert_eq!(format!("{refused:?}"), "Refused(..)");
    let declined: CallError<Box<u64>> = CallError::Declined;
    assert_eq!(format!("{declined:?}"), "Declined");
    drop(action);
}
