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
