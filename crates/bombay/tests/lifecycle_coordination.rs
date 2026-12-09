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
    use bombay::{ActorNotificationReceipts, ApplicationParts};
    use std::sync::{Arc, Mutex};

    type Log = Arc<Mutex<Vec<&'static str>>>;

    struct First {
        log: Log,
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

    fn run_in_order() -> Vec<&'static str> {
        let log = Log::default();
        let application = shutdown_after_children(Parent {
            log: Arc::clone(&log),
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
        let recorded = log.lock().expect("the log is not poisoned").clone();
        recorded
    }

    #[test]
    fn phases_run_in_declared_order() {
        assert_eq!(run_in_order(), ["first", "second"]);
    }
}
