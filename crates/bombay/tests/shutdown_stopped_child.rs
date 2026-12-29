//! A phased shutdown must finish when a child already stopped on its own.

mod application_support;

mod stopped_child {
    use crate::application_support::{retired, within};
    use bombay::behavior::{Children, CreationSequence, Never};
    use bombay::lifecycle::{FinalizeOnShutdown, shutdown_after_children};
    use bombay::prelude::*;
    use bombay::{ActorFailureAssessment, RetirementAssessment};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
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

    #[derive(Debug, PartialEq, Eq)]
    pub(super) struct Shutdown {
        pub(super) exit: Option<Exit<MailAddr>>,
        pub(super) retirement: RetirementAssessment,
        pub(super) failures: ActorFailureAssessment,
        pub(super) later_phase_finalized: bool,
    }

    async fn run_phased_shutdown(departure: Departure) -> Shutdown {
        let finalized = Arc::new(AtomicBool::new(false));
        let system = shutdown_after_children(System {
            departure,
            finalized: Arc::clone(&finalized),
        })
        .shutdown_phase(SystemChild::SelfStopping)
        .shutdown_phase(SystemChild::Steady)
        .finish();
        let app = App::begin().open().await.expect("the application starts");
        let mut app = app.ready().await.expect("the application starts");
        let root = app.launch(system).await.expect("the system launches");
        tokio::time::sleep(Duration::from_millis(300)).await;
        let termination = root.termination();
        // The bound on this join is the regression: a phase waiting for the
        // already-stopped child would never let the root retire.
        let report = retired(app).await;
        let [system] = report.actors() else {
            panic!("the launched system is the only reported actor");
        };
        assert_eq!(system.address(), root.address());
        Shutdown {
            exit: within(termination).await.ok(),
            retirement: system.retirement().retirement(),
            failures: system.retirement().failures(),
            later_phase_finalized: finalized.load(Ordering::SeqCst),
        }
    }

    #[tokio::test]
    async fn phased_shutdown_finishes_after_a_child_stopped_normally() {
        assert_eq!(
            run_phased_shutdown(Departure::Normal).await,
            Shutdown {
                exit: Some(Exit::Normal),
                retirement: RetirementAssessment::Established,
                failures: ActorFailureAssessment::NoFailuresFound,
                later_phase_finalized: true,
            }
        );
    }

    #[tokio::test]
    async fn phased_shutdown_finishes_after_a_child_crashed() {
        assert_eq!(
            run_phased_shutdown(Departure::Crash).await,
            Shutdown {
                exit: Some(Exit::Normal),
                retirement: RetirementAssessment::Established,
                // The root exits normally; its joined tree records the crash.
                failures: ActorFailureAssessment::FailuresFound,
                later_phase_finalized: true,
            }
        );
    }
}

mod repeated_request {
    use crate::application_support::{retired, within};
    use behavior_actors::{ChildShutdownRejected, ChildStopped, ShutdownChild};
    use bombay::behavior::{
        ActiveTurn, Behavior, BehaviorBase, Births, ChildHead, CreateChild, CreationEvent,
        CreationId, CreationSequence, Creations, CreationsSettled, EventIngress, Here,
        InitializationTurn, InjectEvent, InterpreterRequests, Never, User, UserEvent,
    };
    use bombay::prelude::*;
    use bombay::{ActorFailureAssessment, RetirementAssessment};
    use core::mem;
    use std::sync::mpsc;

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

    /// How often the repeater asks for the first child's shutdown.
    #[derive(Clone, Copy)]
    enum Requests {
        Once,
        Repeated,
    }

    pub(super) struct Repeater {
        requests: Requests,
        repeated: CreationId,
        other: CreationId,
        stopped: Vec<CreationId>,
        /// Receives every reported child once the repeater stops itself.
        reported: mpsc::SyncSender<Vec<CreationId>>,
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
                Seen::Born(CreationEvent::Settlements(_)) => match self.requests {
                    Requests::Once => vec![ShutdownChild::new(self.repeated)],
                    Requests::Repeated => vec![
                        ShutdownChild::new(self.repeated),
                        ShutdownChild::new(self.repeated),
                    ],
                },
                Seen::Stopped(stopped) => {
                    self.stopped.push(stopped.child);
                    if stopped.child == self.other {
                        self.reported
                            .try_send(mem::take(&mut self.stopped))
                            .expect("the test awaits the reported children");
                        return Ok(Actions::stop());
                    }
                    // A late repeat, then the other child. Ready observations are
                    // delivered in registration order, so a duplicate for the
                    // repeated child would arrive before the other child's stop.
                    match (self.stopped.len(), self.requests) {
                        (1, Requests::Once) => vec![ShutdownChild::new(self.other)],
                        (1, Requests::Repeated) => vec![
                            ShutdownChild::new(self.repeated),
                            ShutdownChild::new(self.other),
                        ],
                        _ => Vec::new(),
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

    #[derive(Debug, PartialEq, Eq)]
    struct Repeat {
        exit: Option<Exit<MailAddr>>,
        retirement: RetirementAssessment,
        failures: ActorFailureAssessment,
        stopped: Vec<CreationId>,
    }

    async fn run_requests(requests: Requests) -> Repeat {
        let mut creations = CreationSequence::new();
        let repeated = creations.issue().expect("first creation ID");
        let other = creations.issue().expect("second creation ID");
        let (reported, reports) = mpsc::sync_channel(1);
        let app = App::begin().open().await.expect("the application starts");
        let mut app = app.ready().await.expect("the application starts");
        let root = app
            .launch(
                Repeater {
                    requests,
                    repeated,
                    other,
                    stopped: Vec::new(),
                    reported,
                }
                .stop_on_shutdown(),
            )
            .await
            .expect("the repeater launches");
        let exit = within(root.termination()).await.ok();
        let stopped = reports
            .try_recv()
            .expect("the stopped repeater handed over its reported children");
        let report = retired(app).await;
        let [actor] = report.actors() else {
            panic!("the launched repeater is the only reported actor");
        };
        Repeat {
            exit,
            retirement: actor.retirement().retirement(),
            failures: actor.retirement().failures(),
            stopped,
        }
    }

    fn issued() -> Vec<CreationId> {
        let mut creations = CreationSequence::new();
        let repeated = creations.issue().expect("first creation ID");
        let other = creations.issue().expect("second creation ID");
        vec![repeated, other]
    }

    #[tokio::test]
    async fn a_repeated_shutdown_request_is_refused_and_reports_the_child_once() {
        assert_eq!(
            run_requests(Requests::Repeated).await,
            Repeat {
                exit: Some(Exit::Normal),
                retirement: RetirementAssessment::Established,
                // The two refused repeats are this run's only failures; see
                // the single-request control below.
                failures: ActorFailureAssessment::FailuresFound,
                stopped: issued(),
            }
        );
    }

    #[tokio::test]
    async fn single_shutdown_requests_retire_without_failures() {
        assert_eq!(
            run_requests(Requests::Once).await,
            Repeat {
                exit: Some(Exit::Normal),
                retirement: RetirementAssessment::Established,
                failures: ActorFailureAssessment::NoFailuresFound,
                stopped: issued(),
            }
        );
    }
}
