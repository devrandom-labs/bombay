mod application_support;
use application_support::current_thread_host;
#[path = "application_services/requests.rs"]
mod requests;
use bombay::RetirementOutcome;
use bombay::RootRetirement;
use bombay::WorkOutcome;
use bombay::{
    ActorCustody, ActorNotificationReceipts, ApplicationParts, ApplicationScope, ExternalActor,
};
use core::convert::Infallible;
use core::time::Duration;
use requests::{FileAccess, OpenFile, Services};

use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::proxy::{InitialWorkerOutcome, ProxyOutcome, WorkerStartResult};
use behavior_actors::supervisor::roster::{
    self, FailureReaction, FixedCommand, FixedLifecycle, FixedLifecycleEvent, FixedSupervisor,
    FixedSupervisorEvent, Recovery, RecoveryPolicy, Strategy,
};
use behavior_actors::worker::{
    OrderedRoles, RestartLimit, RestartRelease, StartupLimit, StartupPlan, WorkerSource,
    WorkerSubmission,
};
use behavior_actors::{Exit, StopOnShutdown};
use bombay::actors::ActorExt as _;
use bombay::behavior::{
    self, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, ChildReport, EstablishedRecipient,
    EventLayer, InitializationTurn, InterpreterRequests, ItemSettlement, MessageProtocol, Never,
    SendEffects as _, SendLayer, SettledItem,
};
use bombay::composition::replies::ExactReplies;
use bombay::prelude::{ActorRetirement, Completion, MailAddr, RootOrigin};
use bombay::{WorkerPreparationSource, WorkerPreparationStart};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{Notify, oneshot};

impl bombay::ExternalRequest for OpenFile {
    type Interpreter = Services;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkerRole {
    Primary,
}

struct Worker;

#[bombay::actor(message = Never)]
impl Worker {}

type ManagedWorker = StopOnShutdown<Worker>;

/// Reports the allocation address of the readiness it hands to the proxy.
struct ActivationNotice(Option<oneshot::Sender<usize>>);

impl StartupPlan for ActivationNotice {
    type Ready = Box<[u8; 2]>;
    type Rejection = Never;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Defer trait-port work and owned inputs until the future is polled."
    )]
    async fn start(self) -> Result<Self::Ready, Self::Rejection> {
        let readiness = Box::new([59, 61]);
        if let Some(sender) = self.0 {
            sender
                .send(readiness.as_ptr().addr())
                .expect("the application boundary awaits activation");
        }
        Ok(readiness)
    }
}

struct Workshop;

impl WorkerSource<WorkerRole, ManagedWorker, ActivationNotice> for Workshop {
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

impl WorkerPreparationSource<WorkerRole, ManagedWorker, ActivationNotice> for Workshop {
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Defer trait-port work and owned inputs until the future is polled."
    )]
    async fn prepare_first(
        &mut self,
        _: &WorkerRole,
    ) -> WorkerPreparationStart<ManagedWorker, ActivationNotice, Never, Never> {
        WorkerPreparationStart::Submitted(WorkerSubmission::with_startup(
            Worker.stop_on_shutdown(),
            ActivationNotice(None),
        ))
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Defer trait-port work and owned inputs until the future is polled."
    )]
    async fn prepare_next(
        &mut self,
        _: &WorkerRole,
    ) -> Result<WorkerSubmission<ManagedWorker, ActivationNotice>, Never> {
        Ok(WorkerSubmission::with_startup(
            Worker.stop_on_shutdown(),
            ActivationNotice(None),
        ))
    }
}

type Supervisor = FixedSupervisor<
    WorkerRole,
    ManagedWorker,
    ActivationNotice,
    Workshop,
    Infallible,
    EstablishedRecipient<Lifecycle>,
    ExactReplies,
    ExactReplies,
>;
type Lifecycle =
    MessageProtocol<MailAddr, FixedLifecycle<WorkerRole, ManagedWorker, ActivationNotice>>;
type RootSupervisor = StopOnShutdown<Witnessed>;

/// One of the two inputs that settle a proxy's first startup, as the supervisor received it.
#[derive(Debug, PartialEq)]
enum Arrival {
    Receipt,
    Ready { readiness: usize },
}

/// The supervisor under test, recording its startup inputs. A held request, emitted
/// behind the batch that dispatches the proxy input, keeps that batch's receipt back.
struct Witnessed {
    supervisor: Supervisor,
    hold: Option<OpenFile>,
    arrivals: Vec<Arrival>,
}

impl BehaviorBase for Witnessed {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for Witnessed {
    type Protocol = <Supervisor as Behavior>::Protocol;
    // The empty owned lane is what lets `SendLayer` add the held request's lane.
    type Event = EventLayer<Never, <Supervisor as Behavior>::Event>;
    type Sends = SendLayer<InterpreterRequests<OpenFile>, <Supervisor as Behavior>::Sends>;
    type Ph = <Supervisor as Behavior>::Ph;
    type Error = <Supervisor as Behavior>::Error;
    type Birth = <Supervisor as Behavior>::Birth;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        behavior::initialize(&mut self.supervisor).map(|actions| {
            actions.map_sends(|inner| SendLayer::new(InterpreterRequests::empty(), inner))
        })
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let event = match event {
            EventLayer::Inner(event) => event,
            EventLayer::Owned(never) => match never {},
        };
        let hold = match &event {
            FixedSupervisorEvent::ProxyCreationsSettled(_) => self.hold.take(),
            FixedSupervisorEvent::ProxyInputSettled(SettledItem::Attempted(
                ItemSettlement::Accepted(_),
            )) => {
                self.arrivals.push(Arrival::Receipt);
                None
            }
            FixedSupervisorEvent::ProxyReported(ChildReport {
                report:
                    ProxyOutcome::Initial {
                        outcome:
                            InitialWorkerOutcome::Resolved {
                                result: WorkerStartResult::Ready { readiness, .. },
                            },
                    },
                ..
            }) => {
                self.arrivals.push(Arrival::Ready {
                    readiness: readiness.as_ptr().addr(),
                });
                None
            }
            _ => None,
        };
        behavior::delegate_transition(&mut self.supervisor, event).map(|actions| {
            let actions =
                actions.map_sends(|inner| SendLayer::new(InterpreterRequests::empty(), inner));
            match hold {
                Some(request) => actions.with_send(request),
                None => actions,
            }
        })
    }
}

bombay::topology! {
    supervisor_application {
        interpreter: fn() -> Services;
        root { Proxy => proxy; }
        proxy { Worker => worker; }
        worker {}
    }
}

fn prepared_supervisor(
    activation_sender: oneshot::Sender<usize>,
    lifecycle: EstablishedRecipient<Lifecycle>,
) -> Supervisor {
    let mut initial_activation = Some(activation_sender);
    let roles =
        OrderedRoles::new(WorkerRole::Primary, []).expect("the single declared role is unique");
    let release = RestartRelease::constant(Duration::from_millis(1))
        .expect("the positive release interval is valid");
    roster::new(
        move |_: &WorkerRole| {
            let sender = initial_activation
                .take()
                .expect("the sole initial role owns one activation notice");
            WorkerSubmission::with_startup(
                Worker.stop_on_shutdown(),
                ActivationNotice(Some(sender)),
            )
        },
        roles,
        roster::Config {
            startup: StartupLimit::new(1).expect("one activation is positive capacity"),
            recovery: Recovery::permanent(
                Workshop,
                RecoveryPolicy {
                    strategy: Strategy::OneForOne,
                    limit: RestartLimit::new(1, Duration::from_secs(30)),
                    delay: release,
                },
            ),
            failure: FailureReaction::StopSupervisor,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .publish_lifecycle(lifecycle)
    .build()
    .unwrap_or_else(|_| panic!("the sole worker is prepared"))
}

/// The order in which a proxy's receipt and readiness report reach the supervisor.
#[derive(Clone, Copy)]
enum StartupOrder {
    ReceiptFirst,
    ReportFirst,
}

#[test]
fn fixed_supervisor_executes_activation_and_retires_its_proxy_tree() {
    run_supervisor(StartupOrder::ReceiptFirst);
}

#[test]
fn fixed_supervisor_keeps_readiness_that_overtakes_its_startup_receipt() {
    run_supervisor(StartupOrder::ReportFirst);
}

/// A request the interpreter keeps waiting until the worker's readiness is reported.
/// It forwards the activation notice, which it must observe before releasing.
fn held_request(
    host: &tokio::runtime::Runtime,
    activated: oneshot::Receiver<usize>,
) -> (OpenFile, oneshot::Receiver<usize>) {
    let (release, permission) = oneshot::channel();
    let (forward, forwarded) = oneshot::channel();
    host.spawn(async move {
        let readiness = tokio::time::timeout(Duration::from_secs(5), activated)
            .await
            .expect("the worker activates while its receipt is held")
            .expect("the startup plan reports its activation");
        // Each yield lets the ready actors run once. The report needs a few such
        // turns to reach the supervisor; the recorded arrivals check that it did.
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        release
            .send(())
            .expect("the held interpreter awaits its release");
        forward
            .send(readiness)
            .expect("the application work awaits the activation");
    });
    let request = OpenFile {
        path: PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml"),
        access: FileAccess::Waiting {
            entered: Arc::new(Notify::new()),
            permission,
        },
    };
    (request, forwarded)
}

/// Call only after the root terminated, when every publication is already queued.
async fn assert_no_later_readiness(lifecycle: &mut ExternalActor<Lifecycle>) {
    lifecycle.close_admission();
    while let Some(later) = lifecycle.receive().await {
        assert!(
            !matches!(
                later.message.event(),
                FixedLifecycleEvent::Started { .. } | FixedLifecycleEvent::Restarted { .. }
            ),
            "readiness is published exactly once"
        );
    }
}

/// The last receipt settles the shutdown input the supervisor sends its proxy.
fn expected_arrivals(order: StartupOrder, readiness: usize) -> [Arrival; 3] {
    let ready = Arrival::Ready { readiness };
    match order {
        StartupOrder::ReceiptFirst => [Arrival::Receipt, ready, Arrival::Receipt],
        StartupOrder::ReportFirst => [ready, Arrival::Receipt, Arrival::Receipt],
    }
}

fn run_supervisor(order: StartupOrder) {
    let (activation_sender, activation_received) = oneshot::channel();
    let scope = ApplicationScope::new();
    let mut lifecycle = scope
        .external::<Lifecycle>()
        .expect("the lifecycle observer is established");
    let supervisor = prepared_supervisor(activation_sender, lifecycle.recipient());
    let spaces = supervisor_application::Topology::new(|| Services);
    let application_host = current_thread_host();
    let (hold, activation_received) = match order {
        StartupOrder::ReceiptFirst => (None, activation_received),
        StartupOrder::ReportFirst => {
            let (request, forwarded) = held_request(&application_host, activation_received);
            (Some(request), forwarded)
        }
    };
    let witnessed = Witnessed {
        supervisor,
        hold,
        arrivals: Vec::new(),
    };
    let application_outcome = application_host
        .block_on(
            scope
                .with_topology(witnessed.stop_on_shutdown(), spaces)
                .run_with(move |application| async move {
                    let readiness = activation_received
                        .await
                        .expect("the proxy activates its exact worker");
                    let published =
                        tokio::time::timeout(Duration::from_secs(5), lifecycle.receive())
                            .await
                            .expect("the supervisor publishes its readiness")
                            .expect("the lifecycle observer stays open");
                    assert!(matches!(
                        published.message.event(),
                        FixedLifecycleEvent::Started {
                            role: WorkerRole::Primary,
                            ..
                        }
                    ));
                    let caller = application
                        .sender()
                        .expect("the supervisor caller is established");
                    caller
                        .send(FixedCommand::shutdown())
                        .await
                        .expect("the supervisor accepts shutdown");
                    let termination =
                        tokio::time::timeout(Duration::from_secs(5), application.termination())
                            .await
                            .expect("the supervisor terminates after shutdown");
                    assert_no_later_readiness(&mut lifecycle).await;
                    (termination, readiness)
                }),
        )
        .unwrap_or_else(|failed| {
            drop(failed);
            panic!("the supervisor runs its worker and shuts down");
        })
        .into_parts();
    drop(application_host);
    assert!(
        !matches!(
            application_outcome.disposition,
            WorkOutcome::NotInvoked { .. }
        ),
        "the supervisor stopped during startup, before its work could run"
    );
    let ApplicationParts {
        disposition:
            WorkOutcome::Completed {
                output: (termination, readiness),
                cleanup: Ok(()),
            },
        root_report: _root_report,
        root:
            Ok(RootRetirement {
                origin: root_origin,
                retirement: joined_actor,
            }),
        notifications:
            Ok(ActorNotificationReceipts {
                termination: Ok(()),
                retirement: Ok(()),
            }),
        families: (),
    } = application_outcome
    else {
        panic!("the original completed Work and joined root remain independently owned");
    };
    let origin = root_origin;
    let terminal = match joined_actor {
        ActorRetirement::ActorTaskFailed(failure) => {
            panic!("the actual application actor task failed: {failure}")
        }
        retirement => retirement,
    };

    assert_eq!(termination, Ok(Exit::Normal));
    let arrivals = assert_orderly_supervisor_terminal(origin, terminal);
    assert_eq!(arrivals, expected_arrivals(order, readiness));
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
fn assert_orderly_supervisor_terminal(
    origin: RootOrigin<RootSupervisor>,
    terminal: ActorRetirement<RootSupervisor, supervisor_application::RootRetirements<RootSupervisor>, Vec<<supervisor_application::RootRetirements<RootSupervisor> as bombay::RetirementSchema>::Failure>>,
) -> Vec<Arrival> {
    assert_eq!(origin.address(), MailAddr::APPLICATION_ROOT);
    let ActorRetirement::Retained {
        custody:
            ActorCustody {
                behavior: root,
                child_failures,
                capability_failures,
                unread_owner_cancellation,
                descendants,
                ..
            },
        outcome: RetirementOutcome::Completed { completion, .. },
    } = terminal
    else {
        panic!("the supervisor completes after its proxy tree");
    };
    assert!(capability_failures.is_empty());
    assert!(unread_owner_cancellation.is_none());
    assert!(child_failures.is_empty());
    assert_eq!(completion, Completion::Stopped);
    assert_eq!(descendants.len(), 1);
    let supervisor_application::RootRetirements {
        origin,
        retirement: terminal,
    } = descendants
        .into_iter()
        .next()
        .expect("the declared role retains its proxy");
    assert_ne!(origin.address(), MailAddr::APPLICATION_ROOT);
    let ActorRetirement::Retained {
        custody:
            ActorCustody {
                child_failures,
                capability_failures,
                unread_owner_cancellation,
                descendants,
                ..
            },
        outcome: RetirementOutcome::Completed { completion, .. },
    } = *terminal
    else {
        panic!("the supervisor completes its proxy during shutdown");
    };
    assert!(capability_failures.is_empty());
    assert!(unread_owner_cancellation.is_none());
    assert!(child_failures.is_empty());
    assert_eq!(completion, Completion::Stopped);
    assert_eq!(descendants.len(), 1);
    let supervisor_application::ProxyRetirements {
        origin,
        retirement: terminal,
    } = descendants
        .into_iter()
        .next()
        .expect("the activated worker remains in retirement custody");
    assert_ne!(origin.address(), MailAddr::APPLICATION_ROOT);
    let ActorRetirement::Retained {
        custody:
            ActorCustody {
                child_failures,
                capability_failures,
                unread_owner_cancellation,
                descendants,
                ..
            },
        outcome: RetirementOutcome::Completed { completion, .. },
    } = *terminal
    else {
        panic!("the proxy completes its worker during shutdown");
    };
    assert_eq!(child_failures, []);
    assert!(capability_failures.is_empty());
    assert!(unread_owner_cancellation.is_none());
    assert_eq!(completion, Completion::Stopped);
    assert_eq!(descendants, []);
    root.into_inner().arrivals
}
