//! A phased shutdown must finish when a child already stopped on its own.

mod application_support;

mod stopped_child {
    use crate::application_support::current_thread_host;
    use bombay::behavior::{
        Children, ClassifySettlement, CreationSequence, Never, SettlementStatus,
    };
    use bombay::lifecycle::{FinalizeOnShutdown, shutdown_after_children};
    use bombay::prelude::*;
    use bombay::{ActorCustody, ApplicationParts, RetirementOutcome, WorkOutcome};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    #[derive(Clone, Copy)]
    pub(super) enum Departure {
        Normal,
        Crash,
    }

    #[derive(Debug, thiserror::Error)]
    #[error("the child crashed on purpose")]
    pub(super) struct Crashed;

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub(super) struct Finish;

    pub(super) struct SelfStopping {
        departure: Departure,
    }

    #[bombay::actor(error = Crashed)]
    impl SelfStopping {
        fn receive(&mut self, _finish: Finish) -> BehaviorActed<Self> {
            match self.departure {
                Departure::Normal => Ok(Actions::stop()),
                Departure::Crash => Err(Crashed),
            }
        }
    }

    pub(super) struct Steady {
        finalized: Arc<AtomicBool>,
    }

    #[bombay::actor]
    impl Steady {
        fn receive(&mut self, _finish: Finish) -> BehaviorActed<Self> {
            Ok(Actions::cont())
        }
    }

    pub(super) struct System {
        departure: Departure,
        finalized: Arc<AtomicBool>,
    }

    #[bombay::actor(
        message = Never,
        sends = pub(crate) {
            finishing: Vec<ChildDelivery<SelfStopping, SystemChildrenSelfStopping>>,
        },
        births = {
            self_stopping: StopOnShutdown<SelfStopping>,
            steady: FinalizeOnShutdown<Steady>,
        },
        creation_settlements = retain_for_retirement,
    )]
    impl System {
        fn init(&mut self) -> BehaviorActed<Self> {
            let mut creations = CreationSequence::new();
            let self_stopping = creations.issue().expect("first creation ID");
            let steady = creations.issue().expect("second creation ID");
            let children = Children::<MailAddr>::new()
                .child(
                    self_stopping,
                    SelfStopping {
                        departure: self.departure,
                    }
                    .stop_on_shutdown(),
                )
                .child(
                    steady,
                    Steady {
                        finalized: Arc::clone(&self.finalized),
                    }
                    .finalize_on_shutdown(|steady, _requested| {
                        steady.finalized.store(true, Ordering::SeqCst);
                        Actions::cont()
                    }),
                )
                .into_creates();
            Ok(Actions::create(children)
                .send_finishing(ChildDelivery::after(self_stopping, Finish)))
        }
    }

    bombay::topology! {
        pub(super) stopped_application {
            root: System {
                SelfStopping(SystemChildrenSelfStopping) => self_stopping;
                Steady(SystemChildrenSteady) => steady;
            }
            self_stopping {}
            steady {}
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    pub(super) struct Shutdown {
        pub(super) exit: Option<Exit<MailAddr>>,
        pub(super) root_settlement: SettlementStatus,
        pub(super) child_failures: usize,
        pub(super) later_phase_finalized: bool,
    }

    fn run_phased_shutdown(departure: Departure) -> Shutdown {
        let finalized = Arc::new(AtomicBool::new(false));
        let application = shutdown_after_children(System {
            departure,
            finalized: Arc::clone(&finalized),
        })
        .shutdown_phase(SystemChild::SelfStopping)
        .shutdown_phase(SystemChild::Steady)
        .finish();
        let host = current_thread_host();
        let outcome = host
            .block_on(
                Application::with_topology(application, stopped_application::Topology::new())
                    .run_with(|application| async move {
                        tokio::time::sleep(Duration::from_millis(300)).await;
                        assert_eq!(application.shutdown(), Ok(()));
                        tokio::time::timeout(Duration::from_secs(5), application.termination())
                            .await
                    }),
            )
            .unwrap_or_else(|_| panic!("the application runs"))
            .into_parts();
        drop(host);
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
                            custody: ActorCustody { child_failures, .. },
                            outcome: RetirementOutcome::Completed { settlements, .. },
                        },
                    ..
                }),
            ..
        } = outcome
        else {
            panic!("the application terminated within its bound with a completed root");
        };
        Shutdown {
            exit: termination.ok(),
            root_settlement: settlements.settlement_status(),
            child_failures: child_failures.len(),
            later_phase_finalized: finalized.load(Ordering::SeqCst),
        }
    }

    /// Cleanup of a never-terminating application blocks past the in-app timeout,
    /// so the bound has to live outside the runtime.
    pub(super) fn bounded<T: Send + 'static>(scenario: impl FnOnce() -> T + Send + 'static) -> T {
        let (done, outcome) = mpsc::sync_channel(1);
        thread::spawn(move || {
            drop(done.send(scenario()));
        });
        outcome
            .recv_timeout(Duration::from_secs(20))
            .unwrap_or_else(|_| panic!("phased shutdown must terminate once a child stopped"))
    }

    #[test]
    fn phased_shutdown_finishes_after_a_child_stopped_normally() {
        assert_eq!(
            bounded(|| run_phased_shutdown(Departure::Normal)),
            Shutdown {
                exit: Some(Exit::Normal),
                root_settlement: SettlementStatus::Accepted,
                child_failures: 0,
                later_phase_finalized: true,
            }
        );
    }

    #[test]
    fn phased_shutdown_finishes_after_a_child_crashed() {
        assert_eq!(
            bounded(|| run_phased_shutdown(Departure::Crash)),
            Shutdown {
                exit: Some(Exit::Normal),
                root_settlement: SettlementStatus::Accepted,
                child_failures: 0,
                later_phase_finalized: true,
            }
        );
    }
}

mod repeated_request {
    use crate::application_support::current_thread_host;
    use crate::stopped_child::bounded;
    use behavior_actors::{
        ChildShutdownRejected, ChildShutdownRejection, ChildStopped, ShutdownChild,
    };
    use bombay::behavior::{
        ActiveTurn, Behavior, BehaviorBase, Births, ChildHead, CreateChild, CreationEvent,
        CreationId, CreationSequence, Creations, CreationsSettled, EventIngress, Here,
        InitializationTurn, InjectEvent, InterpreterRequests, ItemSettlement, Never, SettledItem,
        User, UserEvent,
    };
    use bombay::prelude::*;
    use bombay::{ActorCustody, ApplicationParts, RetirementOutcome, WorkOutcome};

    pub(super) struct Idle;

    #[bombay::actor]
    impl Idle {
        fn receive(&mut self, _finish: ()) -> BehaviorActed<Self> {
            Ok(Actions::cont())
        }
    }

    type Worker = StopOnShutdown<Idle>;

    pub(super) enum Seen {
        Born(CreationEvent<MailAddr, Worker, Never>),
        Stopped(ChildStopped<MailAddr>),
        #[expect(
            dead_code,
            reason = "the request's contract needs this ingress; Bombay delivers none yet (#724)"
        )]
        Rejected(ChildShutdownRejected),
    }

    impl EventIngress<Births<Worker>, CreationsSettled<MailAddr, Worker>> for Seen {
        fn ingress(settled: CreationsSettled<MailAddr, Worker>) -> Self {
            Self::Born(CreationEvent::Settlements(settled))
        }
    }

    impl InjectEvent<ChildStopped<MailAddr>, Here> for Seen {
        fn inject_at(stopped: ChildStopped<MailAddr>) -> Self {
            Self::Stopped(stopped)
        }
    }

    impl InjectEvent<ChildShutdownRejected, Here> for Seen {
        fn inject_at(rejected: ChildShutdownRejected) -> Self {
            Self::Rejected(rejected)
        }
    }

    impl UserEvent for Seen {
        type Addr = MailAddr;
        type Message = Never;
        fn user(_: MailAddr, message: Never) -> Self {
            match message {}
        }
        fn into_user(self) -> Result<User<MailAddr, Never>, Self> {
            match self {
                Self::Born(event) => event.into_user().map_err(Self::Born),
                lifecycle @ (Self::Stopped(_) | Self::Rejected(_)) => Err(lifecycle),
            }
        }
    }

    pub(super) struct Repeater {
        repeated: CreationId,
        other: CreationId,
        stopped: Vec<CreationId>,
    }

    impl Protocol for Repeater {
        type Addr = MailAddr;
        type Msg = Never;
    }

    impl BehaviorBase for Repeater {
        type Base = Self;
        fn base(&self) -> &Self {
            self
        }
    }

    impl Behavior for Repeater {
        type Protocol = Self;
        type Event = Seen;
        type Sends = InterpreterRequests<ShutdownChild<Worker, ChildHead>>;
        type Birth = Births<Worker>;
        type Ph = Never;
        type Error = Never;
        fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
            let children =
                Creations::one(CreateChild::birth(self.repeated, Idle.stop_on_shutdown()))
                    .and(CreateChild::birth(self.other, Idle.stop_on_shutdown()));
            Ok(Actions::create(children))
        }
        fn transition(&mut self, _: ActiveTurn, event: Seen) -> BehaviorActed<Self> {
            let requests = match event {
                Seen::Born(CreationEvent::Settlements(_)) => vec![
                    ShutdownChild::new(self.repeated),
                    ShutdownChild::new(self.repeated),
                ],
                Seen::Stopped(stopped) => {
                    self.stopped.push(stopped.child);
                    if stopped.child == self.other {
                        return Ok(Actions::stop());
                    }
                    // A late repeat, then the other child. Ready observations are
                    // delivered in registration order, so a duplicate for the
                    // repeated child would arrive before the other child's stop.
                    if self.stopped.len() == 1 {
                        vec![
                            ShutdownChild::new(self.repeated),
                            ShutdownChild::new(self.other),
                        ]
                    } else {
                        Vec::new()
                    }
                }
                Seen::Born(CreationEvent::User(user)) => match user.message {},
                Seen::Rejected(_) => Vec::new(),
            };
            Ok(Actions::new(
                InterpreterRequests::new(requests),
                Creations::empty(),
                Step::Continue,
            ))
        }
    }

    bombay::topology! {
        pub(super) repeated_children {
            root { Worker => worker; }
            worker {}
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    struct Repeat {
        completion: Completion,
        child_failures: usize,
        rejections: Vec<(CreationId, ChildShutdownRejection)>,
        stopped: Vec<CreationId>,
    }

    fn run_repeated_request(repeated: CreationId, other: CreationId) -> Repeat {
        let host = current_thread_host();
        let outcome = host
            .block_on(
                Application::with_topology(
                    Repeater {
                        repeated,
                        other,
                        stopped: Vec::new(),
                    }
                    .stop_on_shutdown(),
                    repeated_children::Topology::new(),
                )
                .run_with(|application| async move { application.termination().await }),
            )
            .unwrap_or_else(|_| panic!("the application runs"))
            .into_parts();
        drop(host);
        let ApplicationParts {
            disposition: WorkOutcome::Completed {
                cleanup: Ok(()), ..
            },
            root:
                Ok(RootRetirement {
                    retirement:
                        ActorRetirement::Retained {
                            custody:
                                ActorCustody {
                                    behavior,
                                    control,
                                    child_failures,
                                    ..
                                },
                            outcome:
                                RetirementOutcome::Completed {
                                    settlements,
                                    completion,
                                    ..
                                },
                        },
                    ..
                }),
            ..
        } = outcome
        else {
            panic!("the application terminated with a completed root");
        };
        assert!(control.is_empty());
        let rejections = settlements
            .iter()
            .flat_map(|settlement| &settlement.sends.inner)
            .map(|request| match request {
                SettledItem::Attempted(ItemSettlement::Rejected { item, reason }) => {
                    (item.child, *reason)
                }
                _ => panic!("only a rejected request is retained"),
            })
            .collect();
        Repeat {
            completion,
            child_failures: child_failures.len(),
            rejections,
            stopped: behavior.base().stopped.clone(),
        }
    }

    #[test]
    fn a_repeated_shutdown_request_is_rejected_and_reports_the_child_once() {
        let mut creations = CreationSequence::new();
        let repeated = creations.issue().expect("first creation ID");
        let other = creations.issue().expect("second creation ID");
        assert_eq!(
            bounded(move || run_repeated_request(repeated, other)),
            Repeat {
                completion: Completion::Stopped,
                child_failures: 0,
                rejections: vec![(repeated, ChildShutdownRejection::AlreadyStopping); 2],
                stopped: vec![repeated, other],
            }
        );
    }
}
