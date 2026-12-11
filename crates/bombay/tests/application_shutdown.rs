//! Application shutdown retires a launched actor through its shutdown lane;
//! an actor that completes on its own ends the application's wait.

mod application_support;
#[path = "counter/raw.rs"]
mod raw;

use application_support::{retired_clean, within};
#[cfg(feature = "axum")]
use bombay::http::Router;
use bombay::prelude::*;
use core::future::Future;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use raw::{Counter, CounterError, CounterMessage, CounterValue};

struct CounterSession {
    value: u64,
}

enum CounterSessionCommand {
    Increment,
    Finish(EstablishedRecipient<CounterValue>),
}

#[bombay::actor(
    sends = { values: Vec<EstablishedDelivery<CounterValue>> },
    error = CounterError,
)]
impl CounterSession {
    fn receive(&mut self, command: CounterSessionCommand) -> BehaviorActed<Self> {
        match command {
            CounterSessionCommand::Increment => {
                self.value = self.value.checked_add(1).ok_or(CounterError::Overflow)?;
                Ok(Actions::cont())
            }
            CounterSessionCommand::Finish(customer) => {
                Ok(Actions::stop().send_values(EstablishedDelivery::new(customer, self.value)))
            }
        }
    }
}

async fn running() -> RunningApp {
    within(App::new().start())
        .await
        .expect("the application starts")
}

/// Increment the counter once and read the new value back as a customer.
async fn increment_counter<Target>(application: &RunningApp, counter: &Target, origin: MailAddr)
where
    Target: ExternalTarget<Message = CounterMessage> + Sync,
    Target::Error: Send,
{
    let mut customer = application
        .external::<CounterValue>()
        .expect("live customer");
    customer
        .send(counter, CounterMessage::Increment)
        .await
        .unwrap_or_else(|_| panic!("counter accepts increment"));
    customer
        .send(counter, CounterMessage::Read(customer.recipient()))
        .await
        .unwrap_or_else(|_| panic!("counter accepts reply capability"));
    let reply = within(customer.receive())
        .await
        .expect("counter returns business reply");
    assert_eq!(reply.from, origin);
    assert_eq!(reply.message, 1);
}

#[tokio::test(flavor = "current_thread")]
async fn shutdown_outside_timer_keeps_business_and_complete_retirement() {
    let root = Counter::new()
        .with_one_shot(Duration::from_secs(60), |_| Actions::stop())
        .stop_on_shutdown();
    let mut application = running().await;
    let counter = within(application.launch(root))
        .await
        .expect("the timed counter launches");
    increment_counter(
        &application,
        &counter.established_recipient(),
        counter.address(),
    )
    .await;

    let report = retired_clean(application).await;
    assert_eq!(report.actors().len(), 1);
    assert_eq!(report.actors()[0].address(), counter.address());
    assert_eq!(counter.termination().await, Ok(Exit::Normal));
}

#[tokio::test(flavor = "current_thread")]
async fn timer_outside_shutdown_infers_the_actual_lifecycle_lane() {
    let root = Counter::new()
        .stop_on_shutdown()
        .with_one_shot(Duration::from_secs(60), |_| Actions::stop());
    let mut application = running().await;
    let counter = within(application.launch(root))
        .await
        .expect("the counter under its timer launches");
    increment_counter(
        &application,
        &counter.established_recipient(),
        counter.address(),
    )
    .await;

    let report = retired_clean(application).await;
    assert_eq!(report.actors().len(), 1);
    assert_eq!(report.actors()[0].address(), counter.address());
    assert_eq!(counter.termination().await, Ok(Exit::Normal));
}

#[tokio::test(flavor = "current_thread")]
async fn natural_completion_ends_the_application_wait_and_retires_clean() {
    let mut application = running().await;
    let session = within(application.launch(CounterSession { value: 0 }.stop_on_shutdown()))
        .await
        .expect("the session launches");
    let target = session.established_recipient();
    let mut customer = application
        .external::<CounterValue>()
        .expect("live customer");
    customer
        .send(&target, CounterSessionCommand::Increment)
        .await
        .unwrap_or_else(|_| panic!("session accepts increment"));
    customer
        .send(&target, CounterSessionCommand::Finish(customer.recipient()))
        .await
        .unwrap_or_else(|_| panic!("session accepts its domain completion command"));
    let reply = within(customer.receive())
        .await
        .expect("complete business reply");
    assert_eq!(reply.from, session.address());
    assert_eq!(reply.message, 1);
    within(application.stopped()).await;
    assert_eq!(session.termination().await, Ok(Exit::Normal));

    let report = retired_clean(application).await;
    assert_eq!(report.actors().len(), 1);
    assert_eq!(report.actors()[0].address(), session.address());
}

#[tokio::test(flavor = "current_thread")]
async fn a_stop_request_ends_the_wait_without_shutting_any_actor_down() {
    let mut application = running().await;
    let counter = within(application.launch(Counter::new().stop_on_shutdown()))
        .await
        .expect("the counter launches");
    let stop = application.stop_handle();
    stop.clone().stop();
    within(application.stopped()).await;
    increment_counter(
        &application,
        &counter.established_recipient(),
        counter.address(),
    )
    .await;

    let report = retired_clean(application).await;
    assert_eq!(report.actors().len(), 1);
    assert_eq!(counter.termination().await, Ok(Exit::Normal));
}

#[test]
fn starting_outside_a_runtime_is_refused_before_any_actor_starts() {
    let mut starting = pin!(App::new().start());
    let mut context = Context::from_waker(Waker::noop());
    let Poll::Ready(Err(StartupError::NoRuntime(_))) = starting.as_mut().poll(&mut context) else {
        panic!("startup outside a Tokio runtime must be refused at once");
    };
}

#[test]
#[cfg_attr(
    feature = "durable",
    ignore = "these snapshots are recorded for the workspace features; durable adds crates that change the paths and impl lists rustc prints (#779)"
)]
fn shutdown_requires_a_present_unambiguous_lane() {
    let cases = trybuild::TestCases::new();
    cases.compile_fail("tests/compile/fail/application_shutdown_absent.rs");
    cases.compile_fail("tests/compile/fail/application_shutdown_ambiguous.rs");
    cases.compile_fail("tests/compile/fail/app_launch_requires_a_shutdown_lane.rs");
}

#[cfg(feature = "axum")]
#[tokio::test(flavor = "current_thread")]
async fn http_serving_ends_when_the_domain_session_completes() {
    let (customer_publication, customer_receiving) = tokio::sync::oneshot::channel();
    let served = App::new()
        .actor(CounterSession { value: 0 }.stop_on_shutdown())
        .serve(
            "127.0.0.1:0".parse().expect("local listener address"),
            move |application| {
                let session = application
                    .actor::<StopOnShutdown<CounterSession>, _>()
                    .recipient()
                    .expect("a single actor has an exact recipient");
                let mut customer = application
                    .external::<CounterValue>()
                    .expect("live customer");
                let customer = tokio::spawn(async move {
                    customer
                        .send(&session, CounterSessionCommand::Increment)
                        .await
                        .unwrap_or_else(|_| panic!("session accepts increment"));
                    customer
                        .send(
                            &session,
                            CounterSessionCommand::Finish(customer.recipient()),
                        )
                        .await
                        .unwrap_or_else(|_| panic!("session accepts domain completion"));
                    let reply = customer.receive().await.expect("complete business reply");
                    assert_eq!(reply.message, 1);
                });
                customer_publication
                    .send(customer)
                    .expect("outside customer custody");
                Router::new()
            },
        )
        .await;
    served.expect("serving ends cleanly once the session completes");
    customer_receiving
        .await
        .expect("original customer task returns")
        .await
        .expect("customer completes independently");
}
