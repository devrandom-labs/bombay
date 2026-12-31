//! Live `App` witnesses for the phased shutdown barrier (CAT-01): a
//! coordinator starts the next phase only after every child of the current
//! phase has stopped.
//!
//! The first-phase child answers its shutdown request with one request that its
//! interpreter holds, so it has been asked to stop but cannot retire. A
//! coordinator that moves on before that child has stopped either reaches the
//! later child while the request is still held, or ends before the first-phase
//! child is held at all.

mod application_support;
#[path = "application_services/requests.rs"]
mod requests;

use application_support::{retired_clean, within};
use behavior_actors::{ShutdownRequested, TerminalOutcome};
use bombay::behavior::{Behavior, InterpreterRequests, Never, NoBirths};
use bombay::prelude::*;
use bombay::{ActorNotificationReceipts, RunningApp};
use core::future::Future;
use core::pin::pin;
use requests::{FileAccess, OpenFile, Services};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::sync::{Notify, oneshot};

impl bombay::ExternalRequest for OpenFile {
    type Interpreter = Services;
}

type Log = Arc<Mutex<Vec<&'static str>>>;

fn logged(log: &Log) -> Vec<&'static str> {
    log.lock().expect("the log is not poisoned").clone()
}

/// A child that logs its name when it is asked to stop. The one that carries a
/// request sends it from that same reaction, and retires only once it settles.
struct Worker {
    name: &'static str,
    log: Log,
    held: Option<OpenFile>,
}

#[bombay::actor(message = Never, sends = { files: InterpreterRequests<OpenFile> })]
impl Worker {}

fn worker_stops(
    worker: &mut Worker,
    _: ShutdownRequested,
) -> Actions<MailAddr, Never, <Worker as Behavior>::Sends, NoBirths> {
    worker
        .log
        .lock()
        .expect("the log is not poisoned")
        .push(worker.name);
    match worker.held.take() {
        Some(request) => Actions::cont().with_send(request),
        None => Actions::cont(),
    }
}

/// The test's side of the request that the first-phase child's interpreter holds.
struct Hold {
    entered: Arc<Notify>,
    release: oneshot::Sender<()>,
}

fn held_request() -> (OpenFile, Hold) {
    let entered = Arc::new(Notify::new());
    let (release, permission) = oneshot::channel();
    let request = OpenFile {
        path: PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml"),
        access: FileAccess::Waiting {
            entered: Arc::clone(&entered),
            permission,
        },
    };
    (request, Hold { entered, release })
}

/// What the test saw of one phased shutdown.
#[derive(Debug, PartialEq, Eq)]
struct Barrier {
    /// The log 64 turns after the interpreter began holding the first-phase
    /// child's request; `None` when the root ended before it held one.
    while_held: Option<Vec<&'static str>>,
    /// `Ok` unless that request was accepted before the test let it go.
    release: Result<(), ()>,
    /// The log once the root ended.
    after_release: Vec<&'static str>,
    termination: TerminalOutcome<MailAddr>,
}

fn next_phase_waited() -> Barrier {
    Barrier {
        while_held: Some(vec!["held"]),
        release: Ok(()),
        after_release: vec!["held", "next"],
        termination: Ok(Exit::Normal),
    }
}

/// Reads the log while the first-phase child is held, lets that child go, and
/// waits for the root to end.
async fn observe_barrier(
    log: &Log,
    hold: Hold,
    termination: impl Future<Output = TerminalOutcome<MailAddr>>,
) -> Barrier {
    let mut termination = pin!(termination);
    let ended_before_hold = tokio::select! {
        biased;
        () = hold.entered.notified() => None,
        ended = &mut termination => Some(ended),
    };
    if let Some(termination) = ended_before_hold {
        return Barrier {
            while_held: None,
            release: hold.release.send(()),
            after_release: logged(log),
            termination,
        };
    }
    // Each yield lets the ready actors run once. A coordinator that does not
    // wait for the held child needs only a few such turns to reach the next phase.
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
    let while_held = Some(logged(log));
    let release = hold.release.send(());
    let termination = termination.await;
    Barrier {
        while_held,
        release,
        after_release: logged(log),
        termination,
    }
}

/// Shuts the application down while the barrier is observed, and requires the
/// launched coordinator to be its one actor, joined without failures.
async fn shut_down_observed(
    app: RunningApp,
    root: MailAddr,
    termination: impl Future<Output = TerminalOutcome<MailAddr>>,
    log: &Log,
    hold: Hold,
) -> Barrier {
    // The observer is polled first, so it waits before shutdown is requested;
    // the shutdown stays pending until the test lets the held child go.
    let observing =
        async { tokio::join!(observe_barrier(log, hold, termination), retired_clean(app)) };
    // One bound covers the scenario and the retirement that follows it.
    let (barrier, report) = within(observing).await;
    let [coordinator] = report.actors() else {
        panic!("the launched coordinator is the application's only actor");
    };
    assert_eq!(coordinator.address(), root);
    assert!(matches!(
        coordinator.notifications(),
        ActorNotificationReceipts {
            termination: Ok(()),
            retirement: Ok(()),
        }
    ));
    barrier
}

mod heterogeneous {
    //! `HeterogeneousShutdownCoordinator` through `shutdown_after_children`: the
    //! held child and the later child are two different child types.

    use super::{Log, Worker, held_request, next_phase_waited, shut_down_observed, worker_stops};
    use crate::requests::{OpenFile, Services};
    use behavior_actors::{FinalizeOnShutdown, ShutdownRequested};
    use bombay::actors::ActorExt;
    use bombay::behavior::{Children, CreationSequence, Never, NoBirths, NoSends};
    use bombay::lifecycle::shutdown_after_children;
    use bombay::prelude::*;
    use std::sync::Arc;

    struct Later {
        log: Log,
    }

    #[bombay::actor(message = Never)]
    impl Later {}

    fn later_stops(
        later: &mut Later,
        _: ShutdownRequested,
    ) -> Actions<MailAddr, Never, NoSends, NoBirths> {
        later
            .log
            .lock()
            .expect("the log is not poisoned")
            .push("next");
        Actions::cont()
    }

    struct Parent {
        log: Log,
        held: Option<OpenFile>,
    }

    #[bombay::actor(
        message = Never,
        births = {
            later: FinalizeOnShutdown<Later>,
            worker: FinalizeOnShutdown<Worker>,
        },
        creation_settlements = retain_for_retirement,
    )]
    impl Parent {
        fn init(&mut self) -> BehaviorActed<Self> {
            let mut creations = CreationSequence::new();
            let later = creations.issue().expect("the later creation ID exists");
            let worker = creations.issue().expect("the held creation ID exists");
            let children = Children::<MailAddr>::new()
                .child(
                    later,
                    Later {
                        log: Arc::clone(&self.log),
                    }
                    .finalize_on_shutdown(later_stops),
                )
                .child(
                    worker,
                    Worker {
                        name: "held",
                        log: Arc::clone(&self.log),
                        held: self.held.take(),
                    }
                    .finalize_on_shutdown(worker_stops),
                )
                .into_creates();
            Ok(Actions::create(children))
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn next_phase_waits_for_the_held_child_of_another_type() {
        let log = Log::default();
        let (request, hold) = held_request();
        let coordinator = shutdown_after_children(Parent {
            log: Arc::clone(&log),
            held: Some(request),
        })
        .shutdown_phase(ParentChild::Worker)
        .shutdown_phase(ParentChild::Later)
        .finish();
        let app = App::begin()
            .open()
            .await
            .expect("an application without registrations starts");
        let mut app = app
            .ready()
            .await
            .expect("an application without registrations starts");
        let root = app
            .launch(coordinator.with_interpreter(|| Services))
            .await
            .expect("the two-phase parent activates");
        let barrier = shut_down_observed(app, root.address(), root.termination(), &log, hold).await;
        assert_eq!(barrier, next_phase_waited());
    }
}

mod homogeneous {
    //! `ShutdownCoordinator` on a running application: the held child and the
    //! later child are the one concrete child protocol, named by creation ID.

    use super::{Log, Worker, held_request, next_phase_waited, shut_down_observed, worker_stops};
    use crate::requests::{OpenFile, Services};
    use behavior_actors::{FinalizeOnShutdown, ShutdownCoordinator, ShutdownPlan};
    use bombay::actors::ActorExt;
    use bombay::behavior::{ChildHead, CreateChild, CreationSequence, Creations, Never};
    use bombay::prelude::*;
    use std::sync::Arc;

    struct Parent {
        log: Log,
        held: Option<OpenFile>,
    }

    #[bombay::actor(
        message = Never,
        births = { worker: FinalizeOnShutdown<Worker> },
        creation_settlements = retain_for_retirement,
    )]
    impl Parent {
        fn init(&mut self) -> BehaviorActed<Self> {
            let mut creations = CreationSequence::new();
            let next_child = creations.issue().expect("the next creation ID exists");
            let held_child = creations.issue().expect("the held creation ID exists");
            let children = Creations::one(CreateChild::birth(
                next_child,
                Worker {
                    name: "next",
                    log: Arc::clone(&self.log),
                    held: None,
                }
                .finalize_on_shutdown(worker_stops),
            ))
            .and(CreateChild::birth(
                held_child,
                Worker {
                    name: "held",
                    log: Arc::clone(&self.log),
                    held: self.held.take(),
                }
                .finalize_on_shutdown(worker_stops),
            ));
            Ok(Actions::create(children))
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn next_phase_waits_for_the_held_child_of_the_same_type() {
        let mut creations = CreationSequence::new();
        let next_child = creations.issue().expect("the next creation ID exists");
        let held_child = creations.issue().expect("the held creation ID exists");
        let plan = ShutdownPlan::new([vec![held_child], vec![next_child]])
            .expect("two distinct children form two phases");
        let log = Log::default();
        let (request, hold) = held_request();
        let coordinator = ShutdownCoordinator::<Parent, FinalizeOnShutdown<Worker>, ChildHead>::new(
            Parent {
                log: Arc::clone(&log),
                held: Some(request),
            },
            plan,
        );
        let app = App::begin()
            .open()
            .await
            .expect("an application without registrations starts");
        let mut app = app
            .ready()
            .await
            .expect("an application without registrations starts");
        let root = app
            .launch(coordinator.with_interpreter(|| Services))
            .await
            .expect("the coordinated parent activates");
        let barrier = shut_down_observed(app, root.address(), root.termination(), &log, hold).await;
        assert_eq!(barrier, next_phase_waited());
    }
}
