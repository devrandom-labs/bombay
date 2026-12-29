//! An application drains and retires when the operating system signals its process.
//!
//! A signal reaches every listener in the process, so the tests take turns.

#![cfg(unix)]

mod application_support;
#[cfg(all(feature = "axum", feature = "remote"))]
mod network_support;

use core::future::Future;
use core::pin::pin;
use core::task::{Context, Poll};
use core::time::Duration;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
#[cfg(feature = "axum")]
use std::sync::mpsc::sync_channel;
use std::task::{Wake, Waker};
use std::thread::{self, Thread};

#[cfg(feature = "axum")]
use application_support::STEP_LIMIT;
use application_support::{ATTEMPT, answered, within};
#[cfg(feature = "axum")]
use bombay::http::{BoundLocalIpcAddr, LocalIpcEndpoint, LoopbackIpcPolicy, Router, routing};
use bombay::prelude::*;
#[cfg(all(feature = "axum", feature = "remote"))]
use bombay::remote::{DeploymentId, Network, NetworkLayoutKind, NodeAid};
#[cfg(all(feature = "axum", feature = "remote"))]
use bombay::testing::SimulatedMeshIdentity;
use bombay::{
    OsSignal, OsSignalError, OsSignalListener, ShutdownTrigger, SignalShutdown,
    SignalShutdownError, blocking,
};
#[cfg(feature = "axum")]
use bombay::{ServeError, SignalServeError};
use futures_util::FutureExt;
#[cfg(all(feature = "axum", feature = "remote"))]
use network_support::network::endpoints;
#[cfg(all(feature = "axum", feature = "remote"))]
use network_support::network::reserve_localhost_addresses;
#[cfg(feature = "axum")]
use std::net::{Ipv4Addr, SocketAddr};
#[cfg(feature = "axum")]
use tokio::io::{AsyncReadExt, AsyncWriteExt};
#[cfg(feature = "axum")]
use tokio::net::TcpStream;
#[cfg(feature = "axum")]
use tokio::sync::Notify;
use tokio::sync::{Mutex, MutexGuard};

static TURN: Mutex<()> = Mutex::const_new(());

/// Exclusive use of the process's signals, with their default action replaced.
struct ProcessSignals {
    _turn: MutexGuard<'static, ()>,
    listener: OsSignalListener,
}

impl ProcessSignals {
    async fn take() -> Self {
        Self {
            _turn: TURN.lock().await,
            listener: OsSignalListener::bind().expect("the process listens for signals"),
        }
    }
}

fn raise(signal: i32) {
    // SAFETY: `raise` takes no pointer, and every caller holds `ProcessSignals`,
    // whose listener replaced the signal's default action.
    let raised = unsafe { libc::raise(signal) };
    assert_eq!(raised, 0);
}

/// Counts its own retirement.
struct Witness {
    retired: Arc<AtomicUsize>,
}

impl Drop for Witness {
    fn drop(&mut self) {
        self.retired.fetch_add(1, Ordering::SeqCst);
    }
}

#[bombay::actor]
impl Witness {
    fn retired(&self) -> usize {
        self.retired.load(Ordering::SeqCst)
    }

    fn fault(&self) -> usize {
        panic!("the witness fails on purpose")
    }
}

fn counted_witness() -> (Witness, Arc<AtomicUsize>) {
    let retired = Arc::new(AtomicUsize::new(0));
    let witness = Witness {
        retired: Arc::clone(&retired),
    };
    (witness, retired)
}

#[bombay::test]
async fn a_listener_reports_each_signal_by_name() {
    let mut signals = ProcessSignals::take().await;
    raise(libc::SIGINT);
    let received = within(signals.listener.recv()).await;
    assert_eq!(received, OsSignal::Interrupt);
    raise(libc::SIGTERM);
    let received = within(signals.listener.recv()).await;
    assert_eq!(received, OsSignal::Terminate);

    let mut waiting = pin!(bombay::wait_for_shutdown_signal());
    let first_poll = waiting.as_mut().now_or_never();
    assert!(first_poll.is_none());
    raise(libc::SIGINT);
    let received = within(waiting).await.expect("the process listens");
    assert_eq!(received, OsSignal::Interrupt);
}

#[bombay::test]
async fn pre_bound_signal_listener_retires_running_app_and_lifecycle() {
    let mut signals = ProcessSignals::take().await;

    let completed = within(signals.listener.run_until_signal(async { 42_u8 })).await;
    assert_eq!(completed, Ok(42_u8));
    raise(libc::SIGTERM);
    let interrupted = within(
        signals
            .listener
            .run_until_signal(core::future::pending::<u8>()),
    )
    .await;
    assert_eq!(interrupted, Err(OsSignal::Terminate));

    let (witness, retired) = counted_witness();
    let mut app = App::begin().open().await.expect("start");
    app.actor(witness).await.expect("start");
    let app = app.ready().await.expect("start");
    raise(libc::SIGINT);
    let trigger = within(app.run_until_signal(&mut signals.listener))
        .await
        .expect("app retires cleanly on pre-bound signal listener");
    assert_eq!(trigger, ShutdownTrigger::Signal(OsSignal::Interrupt));
    assert_eq!(retired.load(Ordering::SeqCst), 1);

    let (reported, reported_retired) = counted_witness();
    let mut app = App::begin().open().await.expect("start");
    app.actor(reported).await.expect("start");
    let app = app.ready().await.expect("start");
    raise(libc::SIGTERM);
    let app_settled = within(app.run_until_signal_with_report(&mut signals.listener))
        .await
        .expect("app retires cleanly with report");
    assert_eq!(
        app_settled.trigger,
        ShutdownTrigger::Signal(OsSignal::Terminate)
    );
    assert_eq!(app_settled.report.actors().len(), 1);
    assert_eq!(reported_retired.load(Ordering::SeqCst), 1);

    let (erased, erased_retired) = counted_witness();
    let mut app = App::begin().open().await.expect("start");
    app.actor(erased).await.expect("start");
    let app = app.ready().await.expect("start");
    raise(libc::SIGINT);
    let erased_trigger = within(app.run_until_signal(&mut signals.listener))
        .await
        .expect("lifecycle retires cleanly");
    assert_eq!(erased_trigger, ShutdownTrigger::Signal(OsSignal::Interrupt));
    assert_eq!(erased_retired.load(Ordering::SeqCst), 1);

    let (second, second_retired) = counted_witness();
    let mut app = App::begin().open().await.expect("start");
    app.actor(second).await.expect("start");
    let app = app.ready().await.expect("start");
    raise(libc::SIGTERM);
    let settled = within(app.run_until_signal_with_report(&mut signals.listener))
        .await
        .expect("lifecycle retires cleanly with report");
    assert_eq!(
        settled.trigger,
        ShutdownTrigger::Signal(OsSignal::Terminate)
    );
    assert_eq!(settled.report.actors().len(), 1);
    assert_eq!(second_retired.load(Ordering::SeqCst), 1);
}

#[bombay::test]
async fn a_signal_retires_a_running_application() {
    let _signals = ProcessSignals::take().await;
    let (witness, retired) = counted_witness();
    let mut app = App::begin().open().await.expect("start");
    app.actor(witness).await.expect("start");
    let app = app.ready().await.expect("start");
    let mut running = pin!(app.run_until_shutdown_signal());
    let first_poll = running.as_mut().now_or_never();
    assert!(first_poll.is_none());
    assert_eq!(retired.load(Ordering::SeqCst), 0);

    raise(libc::SIGTERM);
    let trigger = within(running)
        .await
        .expect("the application retires clean");
    assert_eq!(trigger, ShutdownTrigger::Signal(OsSignal::Terminate));
    assert_eq!(retired.load(Ordering::SeqCst), 1);
}

#[bombay::test]
async fn a_signal_retires_an_erased_lifecycle_with_its_report() {
    let _signals = ProcessSignals::take().await;
    let (witness, retired) = counted_witness();
    let mut app = App::begin().open().await.expect("start");
    app.actor(witness).await.expect("start");
    let app = app.ready().await.expect("start");
    let mut running = pin!(app.run_until_shutdown_signal_with_report());
    let first_poll = running.as_mut().now_or_never();
    assert!(first_poll.is_none());

    raise(libc::SIGINT);
    let ended = within(running).await.expect("the application joins");
    assert_eq!(ended.trigger, ShutdownTrigger::Signal(OsSignal::Interrupt));
    assert_eq!(ended.report.actors().len(), 1);
    assert_eq!(retired.load(Ordering::SeqCst), 1);
}

#[bombay::test]
async fn a_requested_stop_is_not_reported_as_a_signal() {
    let mut signals = ProcessSignals::take().await;
    let (witness, retired) = counted_witness();
    let mut app = App::begin().open().await.expect("start");
    app.actor(witness).await.expect("start");
    let app = app.ready().await.expect("start");
    let stop = app.stop_handle();
    let mut running = pin!(app.run_until_shutdown_signal());
    let first_poll = running.as_mut().now_or_never();
    assert!(first_poll.is_none());

    stop.stop();
    raise(libc::SIGTERM);
    // Both causes are ready before the application looks again.
    let received = within(signals.listener.recv()).await;
    assert_eq!(received, OsSignal::Terminate);
    let trigger = within(running)
        .await
        .expect("the application retires clean");
    assert_eq!(trigger, ShutdownTrigger::ApplicationStopped);
    assert_eq!(retired.load(Ordering::SeqCst), 1);
}

#[bombay::test]
async fn an_actor_fault_ends_the_wait_and_keeps_its_evidence() {
    let _signals = ProcessSignals::take().await;
    let (faulting, _) = counted_witness();
    let mut app = App::begin().open().await.expect("start");
    let faulting = app.actor(faulting).await.expect("start");
    let app = app.ready().await.expect("start");
    let faulted = within(faulting.fault()).await;
    assert!(matches!(faulted, Err(LocalCallError::Unanswered)));
    let ended = within(app.run_until_shutdown_signal()).await;
    let Err(SignalShutdownError::Shutdown { trigger, error }) = ended else {
        panic!("a faulted actor does not retire clean, got {ended:?}");
    };
    assert_eq!(trigger, ShutdownTrigger::ApplicationStopped);
    let ShutdownError::Unclean { report } = error else {
        panic!("the fault is retirement evidence, got {error:?}");
    };
    assert_eq!(report.actors().len(), 1);
}

/// An actor that panics on request and is restarted from a clone.
#[derive(Clone)]
struct Fragile {
    value: u64,
}

#[bombay::actor]
impl Fragile {
    const fn value(&self) -> u64 {
        self.value
    }

    fn fail(&mut self) -> u64 {
        panic!("the fragile actor fails on request");
    }
}

/// A running application whose supervisor restarted its one actor once.
async fn recovered_application() -> RunningApp {
    let mut app = App::begin().open().await.expect("start");
    let fragile = app
        .actor(Fragile { value: 5 }.supervise())
        .await
        .expect("start");
    let app = app.ready().await.expect("start");
    let failed = within(fragile.fail()).await;
    assert!(matches!(failed, Err(LocalCallError::Unanswered)));
    assert_eq!(answered(|| fragile.value()).await, 5);
    app
}

#[bombay::test]
async fn a_signal_after_a_recovered_supervised_panic_is_no_error() {
    let _signals = ProcessSignals::take().await;
    let app = recovered_application().await;
    let mut running = pin!(app.run_until_shutdown_signal());
    let first_poll = running.as_mut().now_or_never();
    assert!(first_poll.is_none());

    raise(libc::SIGTERM);
    let trigger = within(running)
        .await
        .expect("a recovered failure does not fail an operator's stop");
    assert_eq!(trigger, ShutdownTrigger::Signal(OsSignal::Terminate));
}

#[bombay::test]
async fn a_signal_report_names_the_recovered_supervised_panic() {
    let _signals = ProcessSignals::take().await;
    let app = recovered_application().await;
    let mut running = pin!(app.run_until_shutdown_signal_with_report());
    let first_poll = running.as_mut().now_or_never();
    assert!(first_poll.is_none());

    raise(libc::SIGINT);
    let SignalShutdown { trigger, report } = within(running).await.expect("the application joins");
    assert_eq!(trigger, ShutdownTrigger::Signal(OsSignal::Interrupt));
    assert_eq!(
        report.standing(),
        ShutdownStanding::RecoveredSupervisionFailuresOnly
    );
    assert_eq!(report.actors().len(), 1);
    assert_eq!(
        report.actors()[0].standing(),
        ShutdownStanding::RecoveredSupervisionFailuresOnly
    );
}

#[bombay::test]
async fn a_recovered_supervised_panic_still_fails_a_stop_from_inside_the_application() {
    let _signals = ProcessSignals::take().await;
    let app = recovered_application().await;
    app.stop_handle().stop();
    let ended = within(app.run_until_shutdown_signal()).await;
    let Err(SignalShutdownError::Shutdown { trigger, error }) = ended else {
        panic!("only an operator's signal accepts a recovered failure, got {ended:?}");
    };
    assert_eq!(trigger, ShutdownTrigger::ApplicationStopped);
    let ShutdownError::Unclean { report } = error else {
        panic!("the recovered failure is retirement evidence, got {error:?}");
    };
    assert_eq!(
        report.standing(),
        ShutdownStanding::RecoveredSupervisionFailuresOnly
    );

    let strict = within(recovered_application().await.shutdown()).await;
    let Err(ShutdownError::Unclean { report }) = strict else {
        panic!("a plain shutdown accepts a clean retirement only, got {strict:?}");
    };
    assert_eq!(
        report.standing(),
        ShutdownStanding::RecoveredSupervisionFailuresOnly
    );
}

#[bombay::test]
async fn a_supervisor_that_spent_its_restarts_is_unclean() {
    let _signals = ProcessSignals::take().await;
    let mut app = App::begin().open().await.expect("start");
    let fragile = app
        .actor(
            Fragile { value: 1 }
                .supervise()
                .restart_limit(1, Duration::from_secs(60)),
        )
        .await
        .expect("start");
    let app = app.ready().await.expect("start");
    let stopped = app.stopped();
    within(async {
        let mut stopped = pin!(stopped);
        loop {
            tokio::select! {
                biased;
                () = &mut stopped => break,
                attempt = tokio::time::timeout(ATTEMPT, fragile.fail()) => {
                    assert!(!matches!(attempt, Ok(Ok(_))), "no run answers");
                }
            }
        }
    })
    .await;

    let ended = within(app.run_until_shutdown_signal()).await;
    let Err(SignalShutdownError::Shutdown { trigger, error }) = ended else {
        panic!("a supervisor that gave up does not retire clean, got {ended:?}");
    };
    assert_eq!(trigger, ShutdownTrigger::ApplicationStopped);
    let ShutdownError::Unclean { report } = error else {
        panic!("the spent supervisor is retirement evidence, got {error:?}");
    };
    assert_eq!(report.standing(), ShutdownStanding::Unclean);
}

#[bombay::test]
async fn a_worker_pool_that_spent_its_restarts_is_unclean() {
    let _signals = ProcessSignals::take().await;
    let mut app = App::begin().open().await.expect("start");
    let pool = app
        .actor(
            Fragile { value: 1 }
                .workers(2)
                .restart_limit(1, Duration::from_secs(60)),
        )
        .await
        .expect("start");
    let app = app.ready().await.expect("start");
    let stopped = app.stopped();
    within(async {
        let mut stopped = pin!(stopped);
        loop {
            tokio::select! {
                biased;
                () = &mut stopped => break,
                attempt = tokio::time::timeout(ATTEMPT, pool.fail()) => {
                    assert!(!matches!(attempt, Ok(Ok(_))), "no run answers");
                }
            }
        }
    })
    .await;

    let ended = within(app.run_until_shutdown_signal_with_report()).await;
    let SignalShutdown { trigger, report } = ended.expect("the application joins");
    assert_eq!(trigger, ShutdownTrigger::ApplicationStopped);
    assert_eq!(report.standing(), ShutdownStanding::Unclean);
}

#[bombay::test]
async fn a_worker_pool_that_replaced_a_failed_worker_recovered() {
    let _signals = ProcessSignals::take().await;
    let mut app = App::begin().open().await.expect("start");
    let pool = app
        .actor(Fragile { value: 5 }.workers(2).supervise())
        .await
        .expect("start");
    let app = app.ready().await.expect("start");
    let failed = within(pool.fail()).await;
    assert!(
        failed.is_err(),
        "the failed worker answers nothing: {failed:?}"
    );
    assert_eq!(answered(|| pool.value()).await, 5);
    let mut running = pin!(app.run_until_shutdown_signal_with_report());
    let first_poll = running.as_mut().now_or_never();
    assert!(first_poll.is_none());

    raise(libc::SIGTERM);
    let SignalShutdown { trigger, report } = within(running).await.expect("the application joins");
    assert_eq!(trigger, ShutdownTrigger::Signal(OsSignal::Terminate));
    assert_eq!(
        report.standing(),
        ShutdownStanding::RecoveredSupervisionFailuresOnly
    );
}

#[bombay::test]
async fn an_unsupervised_panic_is_unclean() {
    let _signals = ProcessSignals::take().await;
    let (faulting, _) = counted_witness();
    let mut app = App::begin().open().await.expect("start");
    let faulting = app.actor(faulting).await.expect("start");
    let app = app.ready().await.expect("start");
    let faulted = within(faulting.fault()).await;
    assert!(matches!(faulted, Err(LocalCallError::Unanswered)));

    let ended = within(app.run_until_shutdown_signal_with_report()).await;
    let SignalShutdown { trigger, report } = ended.expect("the application joins");
    assert_eq!(trigger, ShutdownTrigger::ApplicationStopped);
    assert_eq!(report.standing(), ShutdownStanding::Unclean);
    assert_eq!(report.actors()[0].standing(), ShutdownStanding::Unclean);
}

/// Polls a future on a thread that runs in no async runtime.
struct Unpark(Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

fn outside_any_runtime<Outcome: Send + 'static>(
    future: impl Future<Output = Outcome> + Send + 'static,
) -> Outcome {
    thread::spawn(move || {
        let waker = Waker::from(Arc::new(Unpark(thread::current())));
        let mut context = Context::from_waker(&waker);
        let mut future = pin!(future);
        loop {
            match future.as_mut().poll(&mut context) {
                Poll::Ready(outcome) => break outcome,
                Poll::Pending => thread::park(),
            }
        }
    })
    .join()
    .expect("the polling thread returns")
}

#[bombay::test(worker_threads = 2)]
async fn a_failed_listener_still_retires_the_application_and_hides_neither_outcome() {
    let (clean, retired) = counted_witness();
    let mut app = App::begin().open().await.expect("start");
    app.actor(clean).await.expect("start");
    let app = app.ready().await.expect("start");
    let ended = within(blocking::run(|| {
        outside_any_runtime(app.run_until_shutdown_signal())
    }))
    .await
    .expect("the blocking work returns");
    let Err(SignalShutdownError::Signal {
        error: OsSignalError::NoRuntime(_),
        shutdown: Ok(()),
    }) = ended
    else {
        panic!("the listener fails and the application retires clean, got {ended:?}");
    };
    assert_eq!(retired.load(Ordering::SeqCst), 1);

    let (faulting, _) = counted_witness();
    let mut app = App::begin().open().await.expect("start");
    let faulting = app.actor(faulting).await.expect("start");
    let app = app.ready().await.expect("start");
    let faulted = within(faulting.fault()).await;
    assert!(matches!(faulted, Err(LocalCallError::Unanswered)));
    let ended = within(blocking::run(|| {
        outside_any_runtime(app.run_until_shutdown_signal())
    }))
    .await
    .expect("the blocking work returns");
    let Err(SignalShutdownError::Signal {
        error: OsSignalError::NoRuntime(_),
        shutdown: Err(ShutdownError::Unclean { report }),
    }) = ended
    else {
        panic!("both failures are reported, got {ended:?}");
    };
    assert_eq!(report.actors().len(), 1);

    let (clean, _) = counted_witness();
    let mut app = App::begin().open().await.expect("start");
    app.actor(clean).await.expect("start");
    let app = app.ready().await.expect("start");
    let ended = within(blocking::run(|| {
        outside_any_runtime(app.run_until_shutdown_signal_with_report())
    }))
    .await
    .expect("the blocking work returns");
    let Err(SignalShutdownError::Signal {
        shutdown: Ok(report),
        ..
    }) = ended
    else {
        panic!("the report survives the listener's failure, got {ended:?}");
    };
    assert_eq!(report.actors().len(), 1);
}

/// Runs `test` on a runtime that a caller built without its I/O driver.
fn without_io_driver(test: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("the runtime builds")
        .block_on(test);
}

#[test]
fn a_runtime_without_its_io_driver_still_retires_the_application() {
    without_io_driver(async {
        let refused = bombay::wait_for_shutdown_signal().await;
        assert!(matches!(refused, Err(OsSignalError::NoIoDriver)));

        let (clean, retired) = counted_witness();
        let mut app = App::begin().open().await.expect("start");
        app.actor(clean).await.expect("start");
        let app = app.ready().await.expect("start");
        let ended = within(app.run_until_shutdown_signal()).await;
        let Err(SignalShutdownError::Signal {
            error: OsSignalError::NoIoDriver,
            shutdown: Ok(()),
        }) = ended
        else {
            panic!("the listener fails and the application retires clean, got {ended:?}");
        };
        assert_eq!(retired.load(Ordering::SeqCst), 1);

        let (clean, retired) = counted_witness();
        let mut app = App::begin().open().await.expect("start");
        app.actor(clean).await.expect("start");
        let app = app.ready().await.expect("start");
        let ended = within(app.run_until_shutdown_signal_with_report()).await;
        let Err(SignalShutdownError::Signal {
            error: OsSignalError::NoIoDriver,
            shutdown: Ok(report),
        }) = ended
        else {
            panic!("the report survives the listener's failure, got {ended:?}");
        };
        assert_eq!(report.actors().len(), 1);
        assert_eq!(retired.load(Ordering::SeqCst), 1);
    });
}

#[cfg(feature = "axum")]
const ANY_LOOPBACK: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

#[cfg(feature = "axum")]
#[bombay::test(worker_threads = 2)]
async fn a_signal_delivered_during_startup_is_not_lost() {
    let mut signals = ProcessSignals::take().await;
    let (witness, retired) = counted_witness();
    let (delivered, delivery) = sync_channel(1);
    let observing = tokio::spawn(async move {
        let signal = signals.listener.recv().await;
        delivered.send(signal).expect("the router still waits");
        signals
    });
    let mut app = App::begin().open().await.expect("the application opens");
    app.actor(witness).await.expect("the witness starts");
    let app = app.ready().await.expect("the application is ready");
    // The router is built before serving begins, after the signal listener is bound.
    let served = within(app.serve_local_ipc_until_shutdown_signal(
        LocalIpcEndpoint::LoopbackV4Only {
            port: 0,
            policy: LoopbackIpcPolicy::default(),
        },
        move |_bound| {
            raise(libc::SIGTERM);
            // Every listener bound so far has the signal once this one does.
            let signal = delivery.recv_timeout(STEP_LIMIT);
            assert_eq!(signal, Ok(OsSignal::Terminate));
            Router::new()
        },
    ))
    .await
    .expect("the application retires clean");
    assert_eq!(served, ShutdownTrigger::Signal(OsSignal::Terminate));
    assert_eq!(retired.load(Ordering::SeqCst), 1);
    drop(observing.await.expect("the observer returns"));
}

#[cfg(feature = "axum")]
#[bombay::test]
async fn signal_aware_serving_accepts_and_reports_a_recovered_supervised_panic() {
    let _signals = ProcessSignals::take().await;
    let app = recovered_application().await;
    let mut serving = pin!(app.serve_until_shutdown_signal(ANY_LOOPBACK, Router::new()));
    let first_poll = serving.as_mut().now_or_never();
    assert!(first_poll.is_none());
    raise(libc::SIGTERM);
    let served = within(serving)
        .await
        .expect("a recovered failure does not fail an operator's stop");
    assert_eq!(served, ShutdownTrigger::Signal(OsSignal::Terminate));

    let app = recovered_application().await;
    let mut serving =
        pin!(app.serve_until_shutdown_signal_with_report(ANY_LOOPBACK, Router::new()));
    let first_poll = serving.as_mut().now_or_never();
    assert!(first_poll.is_none());
    raise(libc::SIGINT);
    let SignalShutdown { trigger, report } = within(serving).await.expect("the application joins");
    assert_eq!(trigger, ShutdownTrigger::Signal(OsSignal::Interrupt));
    assert_eq!(
        report.standing(),
        ShutdownStanding::RecoveredSupervisionFailuresOnly
    );
}

#[cfg(feature = "axum")]
#[bombay::test]
async fn a_requested_stop_ends_signal_aware_serving() {
    let _signals = ProcessSignals::take().await;
    let (witness, retired) = counted_witness();
    let mut app = App::begin().open().await.expect("the application opens");
    app.actor(witness).await.expect("the witness starts");
    let app = app.ready().await.expect("the application is ready");
    app.stop_handle().stop();
    let served = within(app.serve_until_shutdown_signal(ANY_LOOPBACK, Router::new()))
        .await
        .expect("the application retires clean");
    assert_eq!(served, ShutdownTrigger::ApplicationStopped);
    assert_eq!(retired.load(Ordering::SeqCst), 1);
}

#[cfg(feature = "axum")]
#[bombay::test]
async fn a_signal_drains_the_request_in_flight() {
    let _signals = ProcessSignals::take().await;
    let (witness, retired) = counted_witness();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let (handler_entered, handler_release) = (Arc::clone(&entered), Arc::clone(&release));
    let (address_known, address) = tokio::sync::oneshot::channel();
    let mut app = App::begin().open().await.expect("the application opens");
    let witness = app.actor(witness).await.expect("the witness starts");
    let app = app.ready().await.expect("the application is ready");
    let serving = app.serve_local_ipc_until_shutdown_signal(
        LocalIpcEndpoint::LoopbackV4Only {
            port: 0,
            policy: LoopbackIpcPolicy::default(),
        },
        move |bound| {
            let BoundLocalIpcAddr::LoopbackV4(bound) = bound.clone() else {
                panic!("a loopback endpoint binds a loopback address");
            };
            address_known.send(bound).expect("the client still waits");
            Router::new().route(
                "/retired",
                routing::get(move || async move {
                    handler_entered.notify_one();
                    handler_release.notified().await;
                    witness
                        .retired()
                        .await
                        .expect("the actor still runs")
                        .to_string()
                }),
            )
        },
    );
    let client = async {
        let mut stream = TcpStream::connect(address.await.expect("the server binds"))
            .await
            .expect("connect");
        stream
            .write_all(b"GET /retired HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .expect("write the request");
        entered.notified().await;
        raise(libc::SIGTERM);
        bombay::time::sleep(core::time::Duration::from_millis(50)).await;
        release.notify_one();
        let mut response = String::new();
        stream
            .read_to_string(&mut response)
            .await
            .expect("read the response");
        response
    };
    let (served, response) = Box::pin(within(async { tokio::join!(serving, client) })).await;
    assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
    assert!(
        response.ends_with("\r\n\r\n0"),
        "no actor had retired: {response}"
    );
    assert_eq!(
        served.expect("the application retires clean"),
        ShutdownTrigger::Signal(OsSignal::Terminate)
    );
    assert_eq!(retired.load(Ordering::SeqCst), 1);
}

#[cfg(feature = "axum")]
#[bombay::test]
async fn an_unclean_shutdown_after_a_signal_keeps_the_signal() {
    let mut signals = ProcessSignals::take().await;
    let (witness, _) = counted_witness();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let (handler_entered, handler_release) = (Arc::clone(&entered), Arc::clone(&release));
    let (address_known, address) = tokio::sync::oneshot::channel();
    let mut app = App::begin().open().await.expect("the application opens");
    let witness = app.actor(witness).await.expect("the witness starts");
    let app = app.ready().await.expect("the application is ready");
    let serving = app.serve_local_ipc_until_shutdown_signal(
        LocalIpcEndpoint::LoopbackV4Only {
            port: 0,
            policy: LoopbackIpcPolicy::default(),
        },
        move |bound| {
            let BoundLocalIpcAddr::LoopbackV4(bound) = bound.clone() else {
                panic!("a loopback endpoint binds a loopback address");
            };
            address_known.send(bound).expect("the client still waits");
            Router::new().route(
                "/fault",
                routing::get(move || async move {
                    handler_entered.notify_one();
                    handler_release.notified().await;
                    witness.fault().await.map_or("faulted", |_| "answered")
                }),
            )
        },
    );
    let client = async {
        let mut stream = TcpStream::connect(address.await.expect("the server binds"))
            .await
            .expect("connect");
        stream
            .write_all(b"GET /fault HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .expect("write the request");
        entered.notified().await;
        raise(libc::SIGTERM);
        // The handler runs in its own task, so the serving future, woken by the
        // same delivery, sees the signal before the actor faults.
        let received = signals.listener.recv().await;
        release.notify_one();
        let mut response = String::new();
        stream
            .read_to_string(&mut response)
            .await
            .expect("read the response");
        (received, response)
    };
    let (served, (received, response)) =
        Box::pin(within(async { tokio::join!(serving, client) })).await;
    assert_eq!(received, OsSignal::Terminate);
    assert!(response.ends_with("\r\n\r\nfaulted"), "{response}");
    let Err(SignalServeError::Stopped {
        trigger,
        error: ServeError::Shutdown(ShutdownError::Unclean { report }),
    }) = served
    else {
        panic!("the fault is reported with the signal, got {served:?}");
    };
    assert_eq!(trigger, ShutdownTrigger::Signal(OsSignal::Terminate));
    assert_eq!(report.actors().len(), 1);
}

#[cfg(all(feature = "axum", feature = "remote"))]
#[bombay::test(worker_threads = 2)]
async fn client_ingress_retires_on_a_signal_and_refuses_a_peer_layout() {
    let _signals = ProcessSignals::take().await;
    let [mesh] = reserve_localhost_addresses::<1>();
    let deployment = DeploymentId::try_from(Box::from("signal-ingress")).expect("deployment");
    let node = |aid: &str| aid.parse::<NodeAid>().expect("a valid node AID");
    let identity = |aid: &str, network| {
        SimulatedMeshIdentity::new(node(aid), deployment.clone(), network, 0x5eed)
    };
    let upstream = within(
        App::begin()
            .test_identity(identity(
                "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
                Network::router(endpoints(vec![mesh.clone()])),
            ))
            .open(),
    )
    .await
    .expect("the upstream router starts");
    let upstream = within(upstream.ready())
        .await
        .expect("the upstream router starts");
    let caller = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    let (witness, retired) = counted_witness();
    let mut edge = within(
        App::begin()
            .test_identity(identity(
                caller,
                Network::client(endpoints(vec![mesh.clone()])),
            ))
            .open(),
    )
    .await
    .expect("the edge gateway opens");
    within(edge.actor(witness))
        .await
        .expect("the witness starts");
    let edge = within(edge.ready())
        .await
        .expect("the edge gateway is ready");
    let [ingress] = reserve_localhost_addresses::<1>();
    let ingress: SocketAddr = ingress
        .replace("localhost", "127.0.0.1")
        .parse()
        .expect("a reserved loopback address");
    let serving = edge.serve_client_ingress_until_shutdown_signal(ingress, Router::new());
    let signalling = async {
        while TcpStream::connect(ingress).await.is_err() {
            tokio::task::yield_now().await;
        }
        raise(libc::SIGTERM);
    };
    let (served, ()) = Box::pin(within(async { tokio::join!(serving, signalling) })).await;
    let served = served.expect("the edge gateway retires clean");
    assert_eq!(served, ShutdownTrigger::Signal(OsSignal::Terminate));
    assert_eq!(retired.load(Ordering::SeqCst), 1);

    let peer = App::begin()
        .test_identity(identity(
            caller,
            Network::peer(None, Some(endpoints(vec![mesh]))),
        ))
        .open()
        .await
        .expect("the peer opens");
    let refused = peer
        .ready()
        .await
        .expect("the peer is ready")
        .serve_client_ingress_until_shutdown_signal(ANY_LOOPBACK, Router::new())
        .await;
    assert!(matches!(
        refused,
        Err(SignalServeError::Unprompted(
            ServeError::RequiresClientLayout {
                observed: NetworkLayoutKind::Peer,
                shutdown: Ok(()),
            }
        ))
    ));
    within(upstream.shutdown())
        .await
        .expect("the upstream router retires clean");
}
