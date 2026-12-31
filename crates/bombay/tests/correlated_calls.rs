//! Correlated local calls through the application and actor entry points.

mod application_support;

use application_support::{retired, within};
use bombay::behavior::{Behavior, InterpreterRequests};
use bombay::prelude::*;
use bombay::{ActorFailureAssessment, RetirementAssessment};
use futures_util::FutureExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// A move-only response whose heap allocation and disposal are observable.
struct Payload {
    allocation: Box<u64>,
    disposals: Option<Arc<AtomicUsize>>,
}

impl Payload {
    fn new(value: u64) -> Self {
        Self {
            allocation: Box::new(value),
            disposals: None,
        }
    }

    fn witnessed(value: u64, disposals: &Arc<AtomicUsize>) -> Self {
        Self {
            allocation: Box::new(value),
            disposals: Some(Arc::clone(disposals)),
        }
    }

    fn address(&self) -> *const u64 {
        &raw const *self.allocation
    }

    fn value(&self) -> u64 {
        *self.allocation
    }
}

impl Drop for Payload {
    fn drop(&mut self) {
        if let Some(disposals) = &self.disposals {
            disposals.fetch_add(1, Ordering::Release);
        }
    }
}

enum Command {
    Echo {
        payload: Payload,
        reply: Reply<Payload>,
    },
    Hold {
        payload: Payload,
        reply: Reply<Payload>,
    },
    ReleaseReversed(Reply<Payload>),
    RecordThenDecline(Reply<Payload>),
    Effects(Reply<Payload>),
    Held(Reply<Payload>),
    Stop,
}

struct HeldCall {
    payload: Payload,
    reply: Reply<Payload>,
}

struct Ledger {
    held: Vec<HeldCall>,
    effects: u64,
}

impl Ledger {
    const fn new() -> Self {
        Self {
            held: Vec::new(),
            effects: 0,
        }
    }
}

#[bombay::actor(sends = { replies: InterpreterRequests<ReplyToCaller<Payload>> })]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the Behavior fold returns the typed action algebra"
)]
impl Ledger {
    fn receive(&mut self, command: Command) -> BehaviorActed<Self> {
        let replies = match command {
            Command::Echo { payload, reply } => vec![reply.respond(payload)],
            Command::Hold { payload, reply } => {
                self.held.push(HeldCall { payload, reply });
                Vec::new()
            }
            Command::ReleaseReversed(reply) => {
                let count = self.held.len() as u64;
                let mut replies: Vec<_> = self
                    .held
                    .drain(..)
                    .rev()
                    .map(|held| held.reply.respond(held.payload))
                    .collect();
                replies.push(reply.respond(Payload::new(count)));
                replies
            }
            Command::RecordThenDecline(reply) => {
                self.effects += 1;
                vec![reply.decline()]
            }
            Command::Effects(reply) => vec![reply.respond(Payload::new(self.effects))],
            Command::Held(reply) => {
                vec![reply.respond(Payload::new(self.held.len() as u64))]
            }
            Command::Stop => return Ok(Actions::stop()),
        };
        Ok(replies.into_iter().fold(Actions::cont(), |actions, reply| {
            actions.send_replies(reply)
        }))
    }
}

type LedgerProtocol = <StopOnShutdown<Ledger> as Behavior>::Protocol;

async fn running() -> RunningApp {
    let app = within(App::begin().open())
        .await
        .expect("the application starts");
    within(app.ready()).await.expect("the application starts")
}

async fn launched_ledger(application: &mut RunningApp) -> ActorEndpoint<LedgerProtocol> {
    within(application.launch(Ledger::new().stop_on_shutdown()))
        .await
        .expect("the ledger launches")
}

async fn retired_cleanly(application: RunningApp) {
    within(application.shutdown())
        .await
        .expect("the application retires cleanly");
}

#[tokio::test(flavor = "current_thread")]
async fn overlapping_calls_answered_in_reverse_order_keep_their_payloads() {
    let mut application = running().await;
    let ledger = launched_ledger(&mut application)
        .await
        .established_recipient();
    let first = Payload::new(3);
    let second = Payload::new(5);
    let first_address = first.address();
    let second_address = second.address();
    let (first, second, released) = tokio::join!(
        application.call_to(&ledger, move |reply| Command::Hold {
            payload: first,
            reply
        }),
        application.call_to(&ledger, move |reply| Command::Hold {
            payload: second,
            reply
        }),
        application.call_to(&ledger, Command::ReleaseReversed),
    );
    let first = first.unwrap_or_else(|_| panic!("the first call is answered"));
    let second = second.unwrap_or_else(|_| panic!("the second call is answered"));
    let released = released.unwrap_or_else(|_| panic!("the release is answered"));
    assert_eq!(released.value(), 2);
    assert_eq!(first.value(), 3);
    assert_eq!(first.address(), first_address);
    assert_eq!(second.value(), 5);
    assert_eq!(second.address(), second_address);
    retired_cleanly(application).await;
}

#[tokio::test(flavor = "current_thread")]
async fn refused_calls_return_the_exact_original_command() {
    let mut application = running().await;
    let ledger = launched_ledger(&mut application).await;
    let recipient = ledger.established_recipient();
    ledger
        .send_from(MailAddr(90), Command::Stop)
        .await
        .unwrap_or_else(|_| panic!("the live ledger admits its stop"));
    let stopped = within(ledger.termination()).await;
    assert!(stopped.is_ok(), "the ledger stops normally");

    let direct = Payload::new(7);
    let direct_address = direct.address();
    let refused = ledger
        .call(MailAddr(91), move |reply| Command::Echo {
            payload: direct,
            reply,
        })
        .await;
    let Err(CallError::Refused(refusal)) = refused else {
        panic!("a stopped actor refuses the direct call");
    };
    let Command::Echo { payload, .. } = refusal.into_message() else {
        panic!("the refusal returns the original command");
    };
    assert_eq!(payload.address(), direct_address);

    let routed = Payload::new(11);
    let routed_address = routed.address();
    let refused = application
        .call_to(&recipient, move |reply| Command::Echo {
            payload: routed,
            reply,
        })
        .await;
    let Err(CallError::Refused(ApplicationCallRefusal::Admission(refusal))) = refused else {
        panic!("a stopped actor refuses the application call at admission");
    };
    let Command::Echo { payload, .. } = refusal.into_message() else {
        panic!("the refusal returns the original command");
    };
    assert_eq!(payload.address(), routed_address);
    retired_cleanly(application).await;
}

#[tokio::test(flavor = "current_thread")]
async fn explicit_decline_follows_visible_actor_effects() {
    let mut application = running().await;
    let ledger = launched_ledger(&mut application).await;
    let declined = ledger.call(MailAddr(92), Command::RecordThenDecline).await;
    assert!(matches!(declined, Err(CallError::Declined)));
    let effects = application
        .call_to(&ledger.established_recipient(), Command::Effects)
        .await
        .unwrap_or_else(|_| panic!("the effects read is answered"));
    assert_eq!(effects.value(), 1);
    retired_cleanly(application).await;
}

async fn held_count(
    application: &RunningApp,
    ledger: &EstablishedRecipient<LedgerProtocol>,
) -> u64 {
    application
        .call_to(ledger, Command::Held)
        .await
        .unwrap_or_else(|_| panic!("the held count is answered"))
        .value()
}

#[tokio::test(flavor = "current_thread")]
async fn cancelled_wait_disposes_its_response_while_the_actor_lives() {
    let disposals = Arc::new(AtomicUsize::new(0));
    let witness = Payload::witnessed(13, &disposals);
    let mut application = running().await;
    let ledger = launched_ledger(&mut application).await;
    let recipient = ledger.established_recipient();
    let caller = ledger.clone();
    let waiting = tokio::spawn(async move {
        caller
            .call(MailAddr(93), move |reply| Command::Hold {
                payload: witness,
                reply,
            })
            .await
            .is_ok()
    });
    while held_count(&application, &recipient).await == 0 {
        tokio::task::yield_now().await;
    }
    waiting.abort();
    let cancelled = waiting.await;
    assert!(cancelled.is_err_and(|error| error.is_cancelled()));
    assert_eq!(disposals.load(Ordering::Acquire), 0);
    let released = application
        .call_to(&recipient, Command::ReleaseReversed)
        .await
        .unwrap_or_else(|_| panic!("the release is answered"));
    assert_eq!(released.value(), 1);
    assert_eq!(disposals.load(Ordering::Acquire), 1);
    let polled = ledger.termination().now_or_never();
    assert!(polled.is_none());
    let independent = application
        .call_to(&recipient, |reply| Command::Echo {
            payload: Payload::new(17),
            reply,
        })
        .await
        .unwrap_or_else(|_| panic!("an independent call succeeds"));
    assert_eq!(independent.value(), 17);
    retired_cleanly(application).await;
    assert_eq!(disposals.load(Ordering::Acquire), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn termination_ends_the_wait_of_a_call_the_stopped_actor_never_read() {
    let disposals = Arc::new(AtomicUsize::new(0));
    let payload = Payload::witnessed(37, &disposals);
    let mut application = running().await;
    let ledger = launched_ledger(&mut application).await;
    let mut waiting =
        Box::pin(ledger.call(MailAddr(94), move |reply| Command::Echo { payload, reply }));
    let polled = waiting.as_mut().now_or_never();
    assert!(polled.is_none());
    assert_eq!(disposals.load(Ordering::Acquire), 0);
    // The first poll submits the shutdown request before the actor's task
    // reads its mailbox.
    let mut retiring = Box::pin(retired(application));
    let joined = retiring.as_mut().now_or_never();
    assert!(joined.is_none());
    let answered = tokio::select! {
        biased;
        answer = &mut waiting => Some(answer.is_ok()),
        _terminated = ledger.termination() => None,
    };
    assert_eq!(answered, None);
    let report = retiring.await;
    // The shutdown request overtook the admitted call: the actor retired
    // without reading it. The report keeps the unread original until it is
    // dropped, at which point dropping the Reply token declines the call.
    assert_eq!(report.actors().len(), 1);
    assert_eq!(report.actors()[0].unread_count(), 1);
    assert_eq!(report.actors()[0].address(), ledger.address());
    assert_eq!(
        report.actors()[0].retirement().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        report.actors()[0].retirement().failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    assert_eq!(disposals.load(Ordering::Acquire), 0);
    drop(report);
    assert_eq!(disposals.load(Ordering::Acquire), 1);
    let polled = waiting.as_mut().now_or_never();
    assert!(matches!(polled, Some(Err(CallError::Declined))));
}
