//! `ShutdownSignal` against actors that start after it was taken.

mod application_support;

use application_support::within;
use bombay::behavior::MessageProtocol;
use bombay::prelude::*;
use futures_util::FutureExt;
use tokio::sync::oneshot;

struct Early;

#[bombay::actor]
impl Early {
    pub const fn ping(&self) -> u64 {
        1
    }
}

struct Late;

#[bombay::actor]
impl Late {
    pub fn fail(&self) -> u64 {
        panic!("simulated actor fault")
    }
}

#[tokio::test]
async fn startup_signal_observes_a_later_registered_actor_and_a_dropped_application() {
    let (taken, startup_signal) = oneshot::channel();
    let mut app = App::begin().open().await.expect("start");
    app.actor({
        drop(taken.send(app.shutdown_signal()));
        Early
    })
    .await
    .expect("start");
    let late = app.actor(Late).await.expect("start");
    let app = app.ready().await.expect("start");
    let startup_signal: ShutdownSignal = startup_signal.await.expect("taken at startup");
    assert!(!startup_signal.is_triggered());
    assert!(late.fail().await.is_err());
    within(startup_signal.wait()).await;
    assert!(startup_signal.is_triggered());
    drop(app.shutdown_with_report().await.expect("report"));

    let mut dropped = App::begin().open().await.expect("start");
    dropped.actor(Early).await.expect("start");
    let dropped = dropped.ready().await.expect("start");
    let (signal, _stop) = (dropped.shutdown_signal(), dropped.stop_handle());
    assert!(!signal.is_triggered());
    drop(dropped);
    within(signal.wait()).await;
    assert!(signal.is_triggered());
}

#[tokio::test]
async fn open_and_running_applications_share_one_signal() {
    let mut open = App::begin().open().await.expect("open");
    open.actor(Early).await.expect("start");
    let from_open = open.shutdown_signal();
    let running = open.ready().await.expect("start");
    let from_running = running.shutdown_signal();
    running.stop_handle().stop();
    for signal in [from_open, from_running] {
        within(signal.wait()).await;
        assert!(signal.is_triggered());
    }
    running.shutdown().await.expect("clean shutdown");
}

struct Faulting;

#[bombay::actor(error = &'static str)]
impl Faulting {
    fn receive(&mut self, _message: u8) -> BehaviorActed<Self> {
        panic!("simulated fault of a launched actor")
    }
}

#[tokio::test]
async fn running_signal_observes_an_actor_launched_after_it_was_taken() {
    let mut app = App::begin().open().await.expect("start");
    app.actor(Early).await.expect("start");
    let mut app = app.ready().await.expect("start");
    let signal = app.shutdown_signal();
    let waiting = signal.wait();
    tokio::pin!(waiting);
    // The wait is already parked on the actors known now.
    assert!(waiting.as_mut().now_or_never().is_none());

    let launched = app
        .launch(Faulting.stop_on_shutdown())
        .await
        .expect("launch");
    assert!(waiting.as_mut().now_or_never().is_none());
    assert!(!signal.is_triggered());

    let sender = app
        .external::<MessageProtocol<MailAddr, Never>>()
        .expect("a sender");
    sender
        .send(&launched.established_recipient(), 7)
        .await
        .expect("delivered");
    within(waiting).await;
    assert!(signal.is_triggered());
    drop(app.shutdown_with_report().await.expect("report"));
}
