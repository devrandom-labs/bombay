//! Live `Application` witnesses for the phased shutdown coordinators (CAT-01).

mod application_support;

mod heterogeneous {
    //! `HeterogeneousShutdownCoordinator` through `shutdown_after_children`:
    //! children of two different types stop in the declared phase order.

    use crate::application_support::current_thread_host;
    use behavior_actors::{FinalizeOnShutdown, ShutdownRequested};
    use bombay::WorkOutcome;
    use bombay::actors::ActorExt;
    use bombay::behavior::{Children, CreationSequence, Never, NoBirths, NoSends};
    use bombay::lifecycle::shutdown_after_children;
    use bombay::prelude::*;
    use bombay::{
        ActorNotificationReceipts, ActorRetirement, ApplicationParts, RetirementOutcome,
        RootRetirement,
    };
    use std::panic::panic_any;
    use std::sync::{Arc, Mutex};

    const FIRST_PANIC: u64 = 313;

    type Log = Arc<Mutex<Vec<&'static str>>>;

    #[derive(Clone, Copy)]
    enum Finalization {
        Completes,
        Panics,
    }

    struct First {
        log: Log,
        finalization: Finalization,
    }
    struct Second {
        log: Log,
    }

    #[bombay::actor]
    impl First {
        fn receive(&mut self, message: Never) -> BehaviorActed<Self> {
            match message {}
        }
    }

    #[bombay::actor]
    impl Second {
        fn receive(&mut self, message: Never) -> BehaviorActed<Self> {
            match message {}
        }
    }

    fn first_stops(
        child: &mut First,
        _: ShutdownRequested,
    ) -> Actions<MailAddr, Never, NoSends, NoBirths> {
        child
            .log
            .lock()
            .expect("the log is not poisoned")
            .push("first");
        if matches!(child.finalization, Finalization::Panics) {
            panic_any(FIRST_PANIC);
        }
        Actions::cont()
    }

    fn second_stops(
        child: &mut Second,
        _: ShutdownRequested,
    ) -> Actions<MailAddr, Never, NoSends, NoBirths> {
        child
            .log
            .lock()
            .expect("the log is not poisoned")
            .push("second");
        Actions::cont()
    }

    struct Parent {
        log: Log,
        finalization: Finalization,
    }

    #[bombay::actor(
        message = Never,
        births = {
            first: FinalizeOnShutdown<First>,
            second: FinalizeOnShutdown<Second>,
        },
        creation_settlements = retain_for_retirement,
    )]
    impl Parent {
        fn init(&mut self) -> BehaviorActed<Self> {
            let mut creations = CreationSequence::new();
            let first = creations.issue().expect("the first creation ID exists");
            let second = creations.issue().expect("the second creation ID exists");
            let children = Children::<MailAddr>::new()
                .child(
                    first,
                    First {
                        log: Arc::clone(&self.log),
                        finalization: self.finalization,
                    }
                    .finalize_on_shutdown(first_stops),
                )
                .child(
                    second,
                    Second {
                        log: Arc::clone(&self.log),
                    }
                    .finalize_on_shutdown(second_stops),
                )
                .into_creates();
            Ok(Actions::create(children))
        }
    }

    bombay::topology! {
        ordered {
            root: Parent {
                First(ParentChildrenFirst) => first;
                Second(ParentChildrenSecond) => second;
            }
            first {}
            second {}
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    struct PhaseReport {
        log: Vec<&'static str>,
        first_panic: Option<u64>,
        second_completed: bool,
    }

    fn run_in_order(finalization: Finalization) -> PhaseReport {
        let log = Log::default();
        let application = shutdown_after_children(Parent {
            log: Arc::clone(&log),
            finalization,
        })
        .shutdown_phase(ParentChild::First)
        .shutdown_phase(ParentChild::Second)
        .finish();
        let host = current_thread_host();
        let outcome = host
            .block_on(
                Application::with_topology(application, ordered::Topology::new()).run_with(
                    |application| async move {
                        assert_eq!(application.shutdown(), Ok(()));
                        application.termination().await
                    },
                ),
            )
            .unwrap_or_else(|failed| {
                drop(failed);
                panic!("the two-phase topology activates and shuts down");
            })
            .into_parts();
        let ApplicationParts {
            disposition:
                WorkOutcome::Completed {
                    output: termination,
                    cleanup: Ok(()),
                },
            root: Ok(RootRetirement { retirement, .. }),
            notifications:
                Ok(ActorNotificationReceipts {
                    termination: Ok(()),
                    retirement: Ok(()),
                }),
            ..
        } = outcome
        else {
            panic!("the work and the joined root complete");
        };
        assert_eq!(termination, Ok(Exit::Normal));
        let ActorRetirement::Retained { custody, .. } = retirement else {
            panic!("the joined root keeps its custody");
        };
        let mut report = PhaseReport {
            log: log.lock().expect("the log is not poisoned").clone(),
            first_panic: None,
            second_completed: false,
        };
        for descendant in custody.descendants {
            match descendant {
                ordered::RootRetirements::First { retirement, .. } => {
                    if let ActorRetirement::Retained {
                        outcome: RetirementOutcome::TransitionPanicked { payload, .. },
                        ..
                    } = *retirement
                    {
                        report.first_panic = payload.downcast::<u64>().ok().map(|code| *code);
                    }
                }
                ordered::RootRetirements::Second { retirement, .. } => {
                    report.second_completed = matches!(
                        *retirement,
                        ActorRetirement::Retained {
                            outcome: RetirementOutcome::Completed { .. },
                            ..
                        }
                    );
                }
            }
        }
        report
    }

    #[test]
    fn phases_run_in_declared_order() {
        assert_eq!(
            run_in_order(Finalization::Completes),
            PhaseReport {
                log: vec!["first", "second"],
                first_panic: None,
                second_completed: true,
            }
        );
    }

    #[test]
    fn panicking_phase_still_lets_the_later_phase_run() {
        assert_eq!(
            run_in_order(Finalization::Panics),
            PhaseReport {
                log: vec!["first", "second"],
                first_panic: Some(FIRST_PANIC),
                second_completed: true,
            }
        );
    }
}

mod homogeneous {
    //! `ShutdownCoordinator` through `Application`: both children are the one
    //! concrete child protocol, and the explicit plan names them by creation ID.

    use crate::application_support::current_thread_host;
    use behavior_actors::{
        FinalizeOnShutdown, ShutdownCoordinator, ShutdownPlan, ShutdownRequested,
    };
    use bombay::WorkOutcome;
    use bombay::actors::ActorExt;
    use bombay::behavior::{
        ChildHead, CreateChild, CreationSequence, Creations, Never, NoBirths, NoSends,
    };
    use bombay::prelude::*;
    use bombay::{ActorNotificationReceipts, ApplicationParts, RootRetirement};
    use std::sync::{Arc, Mutex};

    type Log = Arc<Mutex<Vec<&'static str>>>;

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

    bombay::topology! {
        pair {
            root: Parent {
                Worker(ParentChildrenWorker) => worker;
            }
            worker {}
        }
    }

    #[test]
    fn explicit_plan_stops_children_in_phase_order() {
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
        let host = current_thread_host();
        let outcome = host
            .block_on(
                Application::with_topology(application, pair::Topology::new()).run_with(
                    |application| async move {
                        assert_eq!(application.shutdown(), Ok(()));
                        application.termination().await
                    },
                ),
            )
            .unwrap_or_else(|failed| {
                drop(failed);
                panic!("the coordinated topology activates and shuts down");
            })
            .into_parts();
        let ApplicationParts {
            disposition:
                WorkOutcome::Completed {
                    output: termination,
                    cleanup: Ok(()),
                },
            root: Ok(RootRetirement { .. }),
            notifications:
                Ok(ActorNotificationReceipts {
                    termination: Ok(()),
                    retirement: Ok(()),
                }),
            ..
        } = outcome
        else {
            panic!("the work and the joined root complete");
        };
        assert_eq!(termination, Ok(Exit::Normal));
        assert_eq!(
            *log.lock().expect("the log is not poisoned"),
            vec!["second", "first"]
        );
    }
}

mod propagation {
    //! `PropagateTermination` through `Application`: the observed child's exact
    //! terminal outcome becomes the root's own when the policy says so, and is
    //! consumed locally otherwise.

    use crate::application_support::current_thread_host;
    use behavior_actors::{
        ChildTermination, FinalizeOnShutdown, PropagateTermination, ShutdownRequested,
        TerminalOutcome, TerminalPropagationPolicy, TerminalPropagationState, propagate_abnormal,
        propagate_all,
    };
    use bombay::WorkOutcome;
    use bombay::actors::ActorExt;
    use bombay::behavior::{
        Behavior, ChildHead, CreateChild, CreationSequence, Creations, Never, NoBirths, NoSends,
    };
    use bombay::lifecycle::shutdown_after_children;
    use bombay::prelude::*;
    use bombay::{ActorCustody, ActorRetirement, ApplicationParts, RootRetirement};
    use std::panic::panic_any;
    use std::time::Duration;
    use tokio::time::timeout;

    const BOUND: Duration = Duration::from_secs(5);

    #[derive(Clone, Copy)]
    enum Finalization {
        Completes,
        Panics,
    }

    struct Worker {
        finalization: Finalization,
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
        if matches!(child.finalization, Finalization::Panics) {
            panic_any(7_u64);
        }
        Actions::cont()
    }

    struct Parent {
        finalization: Finalization,
    }

    #[bombay::actor(
        message = Never,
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
                    finalization: self.finalization,
                }
                .finalize_on_shutdown(worker_stops),
            ))))
        }
    }

    bombay::topology! {
        observed {
            root: Parent {
                Worker(ParentChildrenWorker) => worker;
            }
            worker {}
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    struct Propagation {
        termination: TerminalOutcome<MailAddr>,
        state: TerminalPropagationState,
    }

    fn observe(
        finalization: Finalization,
        policy: TerminalPropagationPolicy<MailAddr>,
    ) -> Propagation {
        let worker = CreationSequence::new()
            .issue()
            .expect("the worker creation ID exists");
        let application = PropagateTermination::new(
            shutdown_after_children(Parent { finalization })
                .shutdown_phase(ParentChild::Worker)
                .finish(),
            ChildTermination::<<FinalizeOnShutdown<Worker> as Behavior>::Protocol, ChildHead>::new(
                worker,
            ),
            policy,
        );
        let host = current_thread_host();
        let outcome = host
            .block_on(
                Application::with_topology(application, observed::Topology::new()).run_with(
                    |application| async move {
                        assert_eq!(application.shutdown(), Ok(()));
                        timeout(BOUND, application.termination()).await
                    },
                ),
            )
            .unwrap_or_else(|failed| {
                drop(failed);
                panic!("the observing topology activates");
            })
            .into_parts();
        let ApplicationParts {
            disposition:
                WorkOutcome::Completed {
                    output: Ok(termination),
                    cleanup: Ok(()),
                },
            root:
                Ok(RootRetirement {
                    retirement:
                        ActorRetirement::Retained {
                            custody: ActorCustody { behavior, .. },
                            ..
                        },
                    ..
                }),
            ..
        } = outcome
        else {
            panic!("the work completes within its bound and the root keeps its custody");
        };
        Propagation {
            termination,
            state: behavior.state(),
        }
    }

    #[test]
    fn propagate_all_republishes_a_normal_child_exit() {
        assert_eq!(
            observe(Finalization::Completes, propagate_all),
            Propagation {
                termination: Ok(Exit::Normal),
                state: TerminalPropagationState::Propagated,
            }
        );
    }

    #[test]
    fn propagate_abnormal_discharges_a_normal_child_exit() {
        assert_eq!(
            observe(Finalization::Completes, propagate_abnormal),
            Propagation {
                termination: Ok(Exit::Normal),
                state: TerminalPropagationState::Discharged,
            }
        );
    }

    #[test]
    fn propagate_abnormal_republishes_a_child_panic() {
        assert_eq!(
            observe(Finalization::Panics, propagate_abnormal),
            Propagation {
                termination: Err(Crash::Panicked),
                state: TerminalPropagationState::Propagated,
            }
        );
    }
}
