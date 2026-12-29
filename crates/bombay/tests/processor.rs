//! For learning how to select a standalone actor template and compose wrapper
//! policy through `ActorExt` without implementing a custom Behavior.

mod application_support;
#[path = "../../../examples/actor-templates/src/processor.rs"]
mod processor;

use application_support::{retired_clean, within};
use bombay::prelude::*;
use core::time::Duration;
use processor::{ProcessorMessage, ProcessorPhase, ProcessorState, transition};

/// The origin every command of this suite is sent from.
const OUTSIDE: MailAddr = MailAddr(u64::MAX);

#[tokio::test(flavor = "current_thread")]
async fn receive_timeout_replays_deferred_work_and_preserves_retirement() {
    let actor = Machine::new(ProcessorState::new(), ProcessorPhase::Closed, transition)
        .with_receive_timeout(Duration::from_millis(50), |processor| {
            if processor.state().completed(7) {
                Actions::stop()
            } else {
                Actions::cont()
            }
        })
        .stop_on_shutdown();
    let application = within(App::begin().open())
        .await
        .expect("the application starts");
    let mut application = within(application.ready())
        .await
        .expect("the application starts");
    let processor = within(application.launch(actor))
        .await
        .expect("the receive-timeout actor launches");
    processor
        .send_from(OUTSIDE, ProcessorMessage::Work(7))
        .await
        .unwrap_or_else(|_| panic!("the actor accepts work while closed"));
    processor
        .send_from(OUTSIDE, ProcessorMessage::Open)
        .await
        .unwrap_or_else(|_| panic!("the actor opens and replays deferred work"));
    let termination = tokio::time::timeout(Duration::from_secs(1), processor.termination())
        .await
        .expect("the receive-timeout policy terminates before the example deadline");
    assert_eq!(termination, Ok(Exit::Normal));
    within(application.stopped()).await;

    let report = retired_clean(application).await;
    assert_eq!(report.actors().len(), 1);
    assert_eq!(report.actors()[0].address(), processor.address());
}

#[tokio::test(flavor = "current_thread")]
async fn shutdown_preserves_the_complete_processor_retirement() {
    let application = within(App::begin().open())
        .await
        .expect("the application starts");
    let mut application = within(application.ready())
        .await
        .expect("the application starts");
    let processor = within(application.launch(
        Machine::new(ProcessorState::new(), ProcessorPhase::Closed, transition).stop_on_shutdown(),
    ))
    .await
    .expect("the processor launches");

    let report = retired_clean(application).await;
    assert_eq!(report.actors().len(), 1);
    assert_eq!(report.actors()[0].address(), processor.address());
    assert_eq!(processor.termination().await, Ok(Exit::Normal));
}
