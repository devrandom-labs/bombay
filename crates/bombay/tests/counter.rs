//! Counter transition and native processing laws: the raw counter protocol on
//! a launched behavior, and the same journey through a method-level actor.

mod application_support;
#[path = "counter/raw.rs"]
mod raw;

use application_support::{retired, retired_clean, within};
use bombay::prelude::*;
use bombay::{ActorFailureAssessment, RetirementAssessment};
use futures_util::FutureExt;
use raw::{
    Counter, CounterError, CounterIncremented, CounterMessage, CounterProcessed, CounterSends,
    CounterValue,
};

type CounterProtocol = <Counter as bombay::behavior::Behavior>::Protocol;

#[test]
fn initialization_and_increment_preserve_the_complete_actions() {
    let initialized = Counter::new()
        .initialize()
        .expect("zero initialization succeeds");
    let initialization_actions = initialized.actions;
    let mut counter = initialized.behavior;
    let increment = counter
        .receive(MailAddr(1), CounterMessage::Increment)
        .expect("increment below the limit succeeds");

    assert_eq!(counter.definition().value(), 1);
    assert!(matches!(initialization_actions.become_, Step::Continue));
    assert_eq!(initialization_actions.sends.values.len(), 0);
    assert!(matches!(increment.become_, Step::Continue));
    assert_eq!(increment.sends.values.len(), 0);
}

#[test]
fn overflow_preserves_state_and_returns_the_exact_domain_error() {
    let mut counter = Counter::at_maximum()
        .initialize()
        .expect("counter initialization succeeds")
        .behavior;

    let result = counter.receive(MailAddr(1), CounterMessage::Increment);

    assert!(matches!(result, Err(CounterError::Overflow)));
    assert_eq!(counter.definition().value(), u64::MAX);
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
fn assert_increment_processing_actions(
    processing_reply_to: EstablishedRecipient<CounterProcessed>,
    values_reply_to: EstablishedRecipient<CounterValue>,
) {
    let initialized = Counter::new()
        .initialize()
        .expect("zero initialization succeeds");
    let Actions {
        sends: CounterSends {
            values,
            processed_increments,
        },
        creates,
        become_,
    } = initialized.actions;
    assert_eq!(values.as_slice(), []);
    assert_eq!(processed_increments.as_slice(), []);
    assert!(creates.is_empty());
    assert!(matches!(become_, Step::Continue));
    let mut counter = initialized.behavior;
    for request_sequence in [5, 13] {
        let increment = counter
            .receive(
                MailAddr(1),
                CounterMessage::IncrementAndReply {
                    request_sequence,
                    reply_to: processing_reply_to.clone(),
                },
            )
            .expect("increment below the limit succeeds");
        let Actions {
            sends:
                CounterSends {
                    values,
                    processed_increments,
                },
            creates,
            become_,
        } = increment;
        assert!(matches!(become_, Step::Continue));
        assert!(creates.is_empty());
        assert_eq!(values.as_slice(), []);
        assert_eq!(processed_increments.len(), 1);
        assert_eq!(
            processed_increments[0].message,
            CounterIncremented { request_sequence },
        );
    }
    assert_eq!(counter.definition().value(), 2);
    let increment = counter
        .receive(MailAddr(1), CounterMessage::Increment)
        .expect("increment below the limit succeeds");
    assert_eq!(counter.definition().value(), 3);
    let Actions {
        sends: CounterSends {
            values,
            processed_increments,
        },
        creates,
        become_,
    } = increment;
    assert_eq!(values.as_slice(), []);
    assert_eq!(processed_increments.as_slice(), []);
    assert!(creates.is_empty());
    assert!(matches!(become_, Step::Continue));
    let read = counter
        .receive(MailAddr(1), CounterMessage::Read(values_reply_to))
        .expect("a read never fails");
    let Actions {
        sends: CounterSends {
            values,
            processed_increments,
        },
        creates,
        become_,
    } = read;
    assert_eq!(values.len(), 1);
    assert_eq!(values[0].message, 3);
    assert_eq!(processed_increments.as_slice(), []);
    assert!(creates.is_empty());
    assert!(matches!(become_, Step::Continue));
    let mut exhausted = Counter::at_maximum()
        .initialize()
        .expect("counter initialization succeeds")
        .behavior;
    let overflow = exhausted.receive(
        MailAddr(1),
        CounterMessage::IncrementAndReply {
            request_sequence: 29,
            reply_to: processing_reply_to,
        },
    );
    assert!(matches!(overflow, Err(CounterError::Overflow)));
    assert_eq!(exhausted.definition().value(), u64::MAX);
}

async fn running() -> RunningApp {
    let app = within(App::begin().open())
        .await
        .expect("the application starts");
    within(app.ready()).await.expect("the application starts")
}

async fn launched(
    application: &mut RunningApp,
    counter: Counter,
) -> ActorEndpoint<CounterProtocol> {
    within(application.launch(counter.stop_on_shutdown()))
        .await
        .expect("the counter launches")
}

#[tokio::test(flavor = "current_thread")]
async fn correlated_increments_publish_after_the_actual_mutation() {
    let mut application = running().await;
    let counter = launched(&mut application, Counter::new()).await;
    let root_address = counter.address();
    let target = counter.established_recipient();
    let mut first = application
        .external::<CounterProcessed>()
        .expect("the first processing port starts");
    let mut second = application
        .external::<CounterProcessed>()
        .expect("the second processing port starts");
    let mut values = application
        .external::<CounterValue>()
        .expect("the value port starts");
    let processing_reply_to = first.recipient();
    let values_reply_to = values.recipient();
    let first_admission = first
        .send(
            &target,
            CounterMessage::IncrementAndReply {
                request_sequence: 37,
                reply_to: processing_reply_to.clone(),
            },
        )
        .await;
    let second_admission = second
        .send(
            &target,
            CounterMessage::IncrementAndReply {
                request_sequence: 41,
                reply_to: second.recipient(),
            },
        )
        .await;
    let read_admission = values
        .send(&target, CounterMessage::Read(values_reply_to.clone()))
        .await;
    assert!(first_admission.is_ok());
    assert!(second_admission.is_ok());
    assert!(read_admission.is_ok());
    // Read is a native processing barrier, never an Increment receipt.
    let snapshot = tokio::select! {
        snapshot = values.receive() => snapshot,
        _terminated = counter.termination() => None,
    };
    let first_processing = first.receive().now_or_never();
    let second_processing = second.receive().now_or_never();
    let Some(snapshot) = snapshot else {
        panic!("the actual native Counter snapshot must be acquired");
    };
    assert_eq!(snapshot.message, 2);
    assert_eq!(snapshot.from, root_address);
    let Some(Some(first_processing)) = first_processing else {
        panic!("the first exact processing port must contain its actual receipt");
    };
    let Some(Some(second_processing)) = second_processing else {
        panic!("the second exact processing port must contain its actual receipt");
    };
    assert_eq!(first_processing.from, root_address);
    assert_eq!(second_processing.from, root_address);
    assert_eq!(
        first_processing.message,
        CounterIncremented {
            request_sequence: 37
        },
    );
    assert_eq!(
        second_processing.message,
        CounterIncremented {
            request_sequence: 41
        },
    );

    let report = retired_clean(application).await;
    assert_eq!(report.actors().len(), 1);
    assert_eq!(report.actors()[0].address(), root_address);
    assert_eq!(counter.termination().await, Ok(Exit::Normal));
    assert_increment_processing_actions(processing_reply_to, values_reply_to);
}

#[tokio::test(flavor = "current_thread")]
async fn overflowing_increment_fails_the_actor_without_processing_success() {
    let mut application = running().await;
    let counter = launched(&mut application, Counter::at_maximum()).await;
    let target = counter.established_recipient();
    let mut increments = application
        .external::<CounterProcessed>()
        .expect("the processing port starts");
    let mut values = application
        .external::<CounterValue>()
        .expect("the value port starts");
    let increment_admission = increments
        .send(
            &target,
            CounterMessage::IncrementAndReply {
                request_sequence: 29,
                reply_to: increments.recipient(),
            },
        )
        .await;
    assert!(increment_admission.is_ok());
    let read_admission = values
        .send(&target, CounterMessage::Read(values.recipient()))
        .await;
    let (snapshot, observed_termination) = match &read_admission {
        Ok(()) => tokio::select! {
            snapshot = values.receive() => (snapshot, None),
            termination = counter.termination() => (None, Some(termination)),
        },
        Err(_) => (None, None),
    };
    let processing = increments.receive().now_or_never();
    let termination = match observed_termination {
        Some(termination) => termination,
        None => within(counter.termination()).await,
    };
    assert!(snapshot.is_none());
    assert!(!matches!(processing, Some(Some(_))));
    assert_eq!(termination, Err(Crash::Failed));

    // The failed actor still joins; its failure makes the shutdown unclean.
    let unclean = within(application.shutdown())
        .await
        .expect_err("the overflow failure is reported");
    let ShutdownError::Unclean { report } = unclean else {
        panic!("expected an unclean shutdown, got {unclean:?}");
    };
    assert_eq!(report.actors().len(), 1);
    assert_eq!(report.actors()[0].address(), counter.address());
    assert_eq!(
        report.actors()[0].retirement().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        report.actors()[0].retirement().failures(),
        ActorFailureAssessment::FailuresFound
    );
}

#[tokio::test(flavor = "current_thread")]
async fn separate_read_ports_preserve_cancelled_waits_and_refuse_late_replies() {
    let mut application = running().await;
    let counter = launched(&mut application, Counter::new()).await;
    let target = counter.established_recipient();
    let root_address = counter.address();
    let mut first = application
        .external::<CounterValue>()
        .expect("the first read port starts");
    let mut second = application
        .external::<CounterValue>()
        .expect("the second read port starts");
    let mut continuation = application
        .external::<CounterValue>()
        .expect("the continuation read port starts");
    assert_ne!(first.address(), second.address());
    assert_ne!(first.address(), continuation.address());
    assert_ne!(second.address(), continuation.address());
    let first_recipient = first.recipient();
    let first_admission = first.try_send(&target, CounterMessage::Read(first_recipient.clone()));
    assert!(first_admission.is_ok());
    let cancelled_wait = first.receive().now_or_never();
    assert!(cancelled_wait.is_none());
    let increment = second.send(&target, CounterMessage::Increment).await;
    assert!(increment.is_ok());
    let second_admission = second
        .send(&target, CounterMessage::Read(second.recipient()))
        .await;
    assert!(second_admission.is_ok());
    let second_reply = tokio::select! {
        reply = second.receive() => reply,
        _terminated = counter.termination() => None,
    };
    let Some(second_reply) = second_reply else {
        panic!("the separate second request owns its actual reply");
    };
    assert_eq!(second_reply.from, root_address);
    assert_eq!(second_reply.message, 1);
    let Some(Some(first_reply)) = first.receive().now_or_never() else {
        panic!("cancelling only the borrowed wait preserves the first request's reply");
    };
    assert_eq!(first_reply.from, root_address);
    assert_eq!(first_reply.message, 0);
    first.close_admission();
    let first_exhaustion = first.receive().now_or_never();
    assert!(matches!(first_exhaustion, Some(None)));
    second.close_admission();
    let second_exhaustion = second.receive().now_or_never();
    assert!(matches!(second_exhaustion, Some(None)));
    let Err(original_refusal) = second.send(&first_recipient, u64::MAX).await else {
        panic!("the original late reply must remain refused by the exact closed port");
    };
    let late_read = second
        .send(&target, CounterMessage::Read(first_recipient))
        .await;
    assert!(late_read.is_ok());
    let later_increment = second.send(&target, CounterMessage::Increment).await;
    assert!(later_increment.is_ok());
    let final_admission = continuation
        .send(&target, CounterMessage::Read(continuation.recipient()))
        .await;
    assert!(final_admission.is_ok());
    let final_reply = tokio::select! {
        reply = continuation.receive() => reply,
        _terminated = counter.termination() => None,
    };
    let Some(final_reply) = final_reply else {
        panic!("the native Counter continues after the closed reply refusal");
    };
    assert_eq!(final_reply.from, root_address);
    assert_eq!(final_reply.message, 2);
    let extra_reply = continuation.receive().now_or_never();
    assert!(extra_reply.is_none());

    // The reply the counter could not deliver to the closed port is the one
    // recorded failure of an otherwise complete retirement.
    let report = retired(application).await;
    assert_eq!(counter.termination().await, Ok(Exit::Normal));
    assert_eq!(report.actors().len(), 1);
    assert_eq!(report.actors()[0].address(), root_address);
    assert_eq!(
        report.actors()[0].retirement().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        report.actors()[0].retirement().failures(),
        ActorFailureAssessment::FailuresFound
    );
    assert_eq!(original_refusal.into_message(), u64::MAX);
}

/// The counter as a method-level actor: overflow is a returned value.
#[derive(Debug, Default)]
struct Tally {
    value: u64,
}

#[bombay::actor]
impl Tally {
    fn increment(&mut self) -> Result<u64, CounterError> {
        self.value = self.value.checked_add(1).ok_or(CounterError::Overflow)?;
        Ok(self.value)
    }

    const fn value(&self) -> u64 {
        self.value
    }
}

#[test]
fn the_method_counter_runs_without_a_runtime() {
    let mut tally = Tally::default();
    assert_eq!(tally.increment(), Ok(1));
    assert_eq!(tally.increment(), Ok(2));
    assert_eq!(tally.value(), 2);
    let mut exhausted = Tally { value: u64::MAX };
    assert_eq!(exhausted.increment(), Err(CounterError::Overflow));
    assert_eq!(exhausted.value(), u64::MAX);
}

#[tokio::test(flavor = "current_thread")]
async fn a_method_counter_answers_each_call_and_survives_a_returned_overflow() {
    let mut application = within(App::begin().open())
        .await
        .expect("the application starts");
    let tally = within(application.actor(Tally {
        value: u64::MAX - 1,
    }))
    .await
    .expect("the application starts");
    let application = within(application.ready())
        .await
        .expect("the application starts");

    assert_eq!(
        tally.increment().await.expect("the first call is answered"),
        Ok(u64::MAX)
    );
    assert_eq!(
        tally.increment().await.expect("the overflow is answered"),
        Err(CounterError::Overflow)
    );
    assert_eq!(
        tally.value().await.expect("the actor still serves"),
        u64::MAX
    );

    let report = retired_clean(application).await;
    assert_eq!(report.actors().len(), 1);
    assert_eq!(report.actors()[0].actor(), core::any::type_name::<Tally>());
}
