//! Live application witnesses for the phased shutdown coordinators and terminal
//! propagation (CAT-01).

mod application_support;

use bombay::{ActorRetirementReport, ShutdownReport};
use std::sync::{Arc, Mutex};

type Log = Arc<Mutex<Vec<&'static str>>>;

#[derive(Clone, Copy)]
enum Finalization {
    Completes,
    Panics,
}

/// The joined assessment of the one root the application launched.
fn root_retirement(report: &ShutdownReport) -> ActorRetirementReport {
    let [root] = report.actors() else {
        panic!("the launched root is the application's only actor");
    };
    root.retirement()
}

mod heterogeneous {
    //! `HeterogeneousShutdownCoordinator` through `shutdown_after_children`:
    //! children of two different types stop in the declared phase order, which
    //! is the reverse of their creation order.

    use super::{Finalization, Log, root_retirement};
    use crate::application_support::{retired, within};
    use behavior_actors::{FinalizeOnShutdown, ShutdownRequested};
    use bombay::actors::ActorExt;
    use bombay::behavior::{Children, CreationSequence, Never, NoBirths, NoSends};
    use bombay::lifecycle::shutdown_after_children;
    use bombay::prelude::*;
    use bombay::{ActorFailureAssessment, RetirementAssessment};
    use std::panic::panic_any;
    use std::sync::Arc;

    const LEAF_PANIC: u64 = 313;

    struct Base {
        log: Log,
    }
    struct Leaf {
        log: Log,
        finalization: Finalization,
    }

    #[bombay::actor]
    impl Base {
        fn receive(&mut self, message: Never) -> BehaviorActed<Self> {
            match message {}
        }
    }

    #[bombay::actor]
    impl Leaf {
        fn receive(&mut self, message: Never) -> BehaviorActed<Self> {
            match message {}
        }
    }

    fn base_stops(
        child: &mut Base,
        _: ShutdownRequested,
    ) -> Actions<MailAddr, Never, NoSends, NoBirths> {
        child
            .log
            .lock()
            .expect("the log is not poisoned")
            .push("base");
        Actions::cont()
    }

    fn leaf_stops(
        child: &mut Leaf,
        _: ShutdownRequested,
    ) -> Actions<MailAddr, Never, NoSends, NoBirths> {
        child
            .log
            .lock()
            .expect("the log is not poisoned")
            .push("leaf");
        if matches!(child.finalization, Finalization::Panics) {
            panic_any(LEAF_PANIC);
        }
        Actions::cont()
    }

    struct Parent {
        log: Log,
        finalization: Finalization,
    }

    #[bombay::actor(
        message = Never,
        births = {
            base: FinalizeOnShutdown<Base>,
            leaf: FinalizeOnShutdown<Leaf>,
        },
        creation_settlements = retain_for_retirement,
    )]
    impl Parent {
        fn init(&mut self) -> BehaviorActed<Self> {
            let mut creations = CreationSequence::new();
            let base = creations.issue().expect("the base creation ID exists");
            let leaf = creations.issue().expect("the leaf creation ID exists");
            let children = Children::<MailAddr>::new()
                .child(
                    base,
                    Base {
                        log: Arc::clone(&self.log),
                    }
                    .finalize_on_shutdown(base_stops),
                )
                .child(
                    leaf,
                    Leaf {
                        log: Arc::clone(&self.log),
                        finalization: self.finalization,
                    }
                    .finalize_on_shutdown(leaf_stops),
                )
                .into_creates();
            Ok(Actions::create(children))
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    struct PhaseReport {
        log: Vec<&'static str>,
        failures: ActorFailureAssessment,
    }

    async fn run_in_phase_order(finalization: Finalization) -> PhaseReport {
        let log = Log::default();
        let application = shutdown_after_children(Parent {
            log: Arc::clone(&log),
            finalization,
        })
        .shutdown_phase(ParentChild::Leaf)
        .shutdown_phase(ParentChild::Base)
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
            .launch(application)
            .await
            .expect("the two-phase parent activates");
        let report = retired(app).await;
        assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
        let retirement = root_retirement(&report);
        assert_eq!(retirement.retirement(), RetirementAssessment::Established);
        PhaseReport {
            log: log.lock().expect("the log is not poisoned").clone(),
            failures: retirement.failures(),
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn phases_run_in_declared_order_not_creation_order() {
        assert_eq!(
            run_in_phase_order(Finalization::Completes).await,
            PhaseReport {
                log: vec!["leaf", "base"],
                failures: ActorFailureAssessment::NoFailuresFound,
            }
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn panicking_phase_reports_its_failure_and_lets_the_later_phase_run() {
        assert_eq!(
            run_in_phase_order(Finalization::Panics).await,
            PhaseReport {
                log: vec!["leaf", "base"],
                failures: ActorFailureAssessment::FailuresFound,
            }
        );
    }
}

mod homogeneous {
    //! `ShutdownCoordinator` on a running application: both children are the one
    //! concrete child protocol, and the explicit plan names them by creation ID.

    use super::{Log, root_retirement};
    use crate::application_support::{retired, within};
    use behavior_actors::{
        FinalizeOnShutdown, ShutdownCoordinator, ShutdownPlan, ShutdownRequested,
    };
    use bombay::actors::ActorExt;
    use bombay::behavior::{
        ChildHead, CreateChild, CreationSequence, Creations, Never, NoBirths, NoSends,
    };
    use bombay::prelude::*;
    use bombay::{ActorFailureAssessment, RetirementAssessment};
    use std::sync::Arc;

    struct Worker {
        name: &'static str,
        log: Log,
    }

    #[bombay::actor]
    impl Worker {
        fn receive(&mut self, message: Never) -> BehaviorActed<Self> {
            match message {}
        }
    }

    fn worker_stops(
        child: &mut Worker,
        _: ShutdownRequested,
    ) -> Actions<MailAddr, Never, NoSends, NoBirths> {
        child
            .log
            .lock()
            .expect("the log is not poisoned")
            .push(child.name);
        Actions::cont()
    }

    struct Parent {
        log: Log,
    }

    #[bombay::actor(
        message = Never,
        births = { worker: FinalizeOnShutdown<Worker> },
        creation_settlements = retain_for_retirement,
    )]
    impl Parent {
        fn init(&mut self) -> BehaviorActed<Self> {
            let mut creations = CreationSequence::new();
            let first = creations.issue().expect("the first creation ID exists");
            let second = creations.issue().expect("the second creation ID exists");
            let worker = |name| Worker {
                name,
                log: Arc::clone(&self.log),
            };
            let children = Creations::one(CreateChild::birth(
                first,
                worker("first").finalize_on_shutdown(worker_stops),
            ))
            .and(CreateChild::birth(
                second,
                worker("second").finalize_on_shutdown(worker_stops),
            ));
            Ok(Actions::create(children))
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn explicit_plan_stops_children_in_phase_order() {
        let mut creations = CreationSequence::new();
        let first = creations.issue().expect("the first creation ID exists");
        let second = creations.issue().expect("the second creation ID exists");
        let plan = ShutdownPlan::new([vec![second], vec![first]])
            .expect("two distinct children form two phases");
        let log = Log::default();
        let application = ShutdownCoordinator::<Parent, FinalizeOnShutdown<Worker>, ChildHead>::new(
            Parent {
                log: Arc::clone(&log),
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
            .launch(application)
            .await
            .expect("the coordinated parent activates");
        let report = retired(app).await;
        assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
        let retirement = root_retirement(&report);
        assert_eq!(retirement.retirement(), RetirementAssessment::Established);
        assert_eq!(
            retirement.failures(),
            ActorFailureAssessment::NoFailuresFound
        );
        assert_eq!(
            *log.lock().expect("the log is not poisoned"),
            vec!["second", "first"]
        );
    }
}

mod propagation {
    //! `PropagateTermination` on a running application: the observed child's
    //! exact terminal outcome becomes the root's own when the policy says so,
    //! and is consumed locally otherwise. A child that stops at startup is
    //! observed by a root that only propagation or a command stops before the
    //! application shuts down; a child that panics inside its shutdown reaction
    //! is observed by a root whose shutdown lane finalizes its children.

    use super::root_retirement;
    use crate::application_support::{retired, within};
    use behavior_actors::{
        ChildTermination, FinalizeOnShutdown, PropagateTermination, ShutdownRequested,
        TerminalPropagationPolicy, propagate_abnormal, propagate_all,
    };
    use bombay::actors::ActorExt;
    use bombay::behavior::{
        Behavior, ChildHead, CreateChild, CreationSequence, Creations, MessageProtocol, Never,
        NoBirths, NoSends,
    };
    use bombay::lifecycle::shutdown_after_children;
    use bombay::prelude::*;
    use bombay::{ActorFailureAssessment, RetirementAssessment};
    use std::panic::panic_any;

    const WORKER_PANIC: u64 = 7;

    #[derive(Clone, Copy)]
    enum Ending {
        StopsAtStart,
        PanicsWhenFinalized,
    }

    struct Worker {
        ending: Ending,
    }

    #[bombay::actor]
    impl Worker {
        fn init(&mut self) -> BehaviorActed<Self> {
            match self.ending {
                Ending::StopsAtStart => Ok(Actions::stop()),
                Ending::PanicsWhenFinalized => Ok(Actions::cont()),
            }
        }

        fn receive(&mut self, message: Never) -> BehaviorActed<Self> {
            match message {}
        }
    }

    fn worker_finalizes(
        worker: &mut Worker,
        _: ShutdownRequested,
    ) -> Actions<MailAddr, Never, NoSends, NoBirths> {
        if matches!(worker.ending, Ending::PanicsWhenFinalized) {
            panic_any(WORKER_PANIC);
        }
        Actions::cont()
    }

    enum Command {
        Stop,
    }

    struct Parent {
        ending: Ending,
    }

    #[bombay::actor(
        births = { worker: FinalizeOnShutdown<Worker> },
        creation_settlements = retain_for_retirement,
    )]
    impl Parent {
        fn init(&mut self) -> BehaviorActed<Self> {
            let worker = CreationSequence::new()
                .issue()
                .expect("the worker creation ID exists");
            Ok(Actions::create(Creations::one(CreateChild::birth(
                worker,
                Worker {
                    ending: self.ending,
                }
                .finalize_on_shutdown(worker_finalizes),
            ))))
        }

        fn receive(&mut self, message: Command) -> BehaviorActed<Self> {
            match message {
                Command::Stop => Ok(Actions::stop()),
            }
        }
    }

    type Observation =
        ChildTermination<<FinalizeOnShutdown<Worker> as Behavior>::Protocol, ChildHead>;

    fn observation() -> Observation {
        ChildTermination::new(
            CreationSequence::new()
                .issue()
                .expect("the worker creation ID exists"),
        )
    }

    async fn started() -> RunningApp {
        let app = App::begin()
            .open()
            .await
            .expect("an application without registrations starts");
        app.ready()
            .await
            .expect("an application without registrations starts")
    }

    fn observing_stopped_child(
        policy: TerminalPropagationPolicy<MailAddr>,
    ) -> StopOnShutdown<PropagateTermination<Parent, Observation>> {
        PropagateTermination::new(
            Parent {
                ending: Ending::StopsAtStart,
            },
            observation(),
            policy,
        )
        .stop_on_shutdown()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn propagate_all_republishes_a_normal_child_exit() {
        let mut app = started().await;
        let root = app
            .launch(observing_stopped_child(propagate_all))
            .await
            .expect("the observing parent activates");
        // No shutdown was requested: only the propagated outcome ends the root.
        assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
        let retirement = root_retirement(&retired(app).await);
        assert_eq!(retirement.retirement(), RetirementAssessment::Established);
        assert_eq!(
            retirement.failures(),
            ActorFailureAssessment::NoFailuresFound
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn propagate_abnormal_discharges_a_normal_child_exit_and_keeps_the_root_alive() {
        let mut app = started().await;
        let root = app
            .launch(observing_stopped_child(propagate_abnormal))
            .await
            .expect("the observing parent activates");
        // Control input outranks user input, so the child's report is
        // handled first; the yields let the ready actors run once each.
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        let sender = app
            .external::<MessageProtocol<MailAddr, Never>>()
            .expect("the application allocates an external sender");
        let sent = sender
            .send(&root.established_recipient(), Command::Stop)
            .await;
        assert!(sent.is_ok(), "the discharging root admits its command");
        assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
        let retirement = root_retirement(&retired(app).await);
        assert_eq!(retirement.retirement(), RetirementAssessment::Established);
        assert_eq!(
            retirement.failures(),
            ActorFailureAssessment::NoFailuresFound
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn propagate_abnormal_republishes_a_child_panic() {
        let application = PropagateTermination::new(
            shutdown_after_children(Parent {
                ending: Ending::PanicsWhenFinalized,
            })
            .shutdown_phase(ParentChild::Worker)
            .finish(),
            observation(),
            propagate_abnormal,
        );
        let mut app = started().await;
        let root = app
            .launch(application)
            .await
            .expect("the observing parent activates");
        let report = retired(app).await;
        assert_eq!(within(root.termination()).await, Err(Crash::Panicked));
        let retirement = root_retirement(&report);
        assert_eq!(retirement.retirement(), RetirementAssessment::Established);
        assert_eq!(retirement.failures(), ActorFailureAssessment::FailuresFound);
    }
}
