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
    let app = App::new()
        .actor_with(move |context| {
            drop(taken.send(context.shutdown_signal()));
            Early
        })
        .actor(Late)
        .start()
        .await
        .expect("start");
    let startup_signal: ShutdownSignal = startup_signal.await.expect("taken at startup");
    assert!(!startup_signal.is_triggered());
    let late: ActorRef<Late> = app.actor();
    assert!(late.fail().await.is_err());
    within(startup_signal.wait()).await;
    assert!(startup_signal.is_triggered());
    drop(app.shutdown_with_report().await.expect("report"));

    let dropped = App::new().actor(Early).start().await.expect("start");
    let (signal, _stop) = (dropped.shutdown_signal(), dropped.stop_handle());
    assert!(!signal.is_triggered());
    drop(dropped);
    within(signal.wait()).await;
    assert!(signal.is_triggered());
}

#[tokio::test]
async fn prepared_running_and_erased_lifecycles_share_one_signal() {
    let prepared = App::new()
        .actor(Early)
        .start_unexposed()
        .await
        .expect("start");
    let from_prepared = prepared.shutdown_signal();
    let running = prepared.expose_mesh().await.expect("expose");
    let from_running = running.shutdown_signal();
    let lifecycle = running.into_lifecycle();
    let from_lifecycle = lifecycle.shutdown_signal();
    lifecycle.stop_handle().stop();
    for signal in [from_prepared, from_running, from_lifecycle] {
        within(signal.wait()).await;
        assert!(signal.is_triggered());
    }
    lifecycle.shutdown().await.expect("clean shutdown");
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
    let mut app = App::new().actor(Early).start().await.expect("start");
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
