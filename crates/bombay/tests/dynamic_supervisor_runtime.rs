//! Live `App` witnesses for `DynamicSupervisor` replacement,
//! cancellation, unexpected stops, failed replacements and shutdown during an
//! activation (SUP-02, SUP-06, SUP-07).

mod application_support;
#[path = "application_support/supervised_worker.rs"]
mod supervised_worker;
#[path = "application_support/templates.rs"]
mod templates;

use core::fmt::Display;

use application_support::within;
use bombay::behavior::{Behavior, ChildReport, EstablishedRecipient, MessageProtocol};
use bombay::composition::replies::ExactReplies;
use bombay::diagnostic::DiagnosticDisposition;
use bombay::lifecycle::ActorDrainPolicy;
use bombay::prelude::{Crash, Exit, MailAddr};
use bombay::proxy::{InitialWorkerOutcome, ProxyDrain, ProxyOutcome, WorkerStartResult};
use bombay::supervisor::directory::{
    self, CancelAuthority, CancellationOutcome, CancellationReceipt, DynamicCommand,
    DynamicDiagnostic, DynamicLifecycle, DynamicStatus, EntryCapacity, EntryRetirement,
    InterruptedWorker, QueryReply, ReplaceRejection, ReplacementFailure, StartRejection,
    UnexpectedExit, WorkerChange, WorkerChangeInterruption, WorkerChangeReceipt,
    WorkerChangeRejection,
};
use bombay::worker::{StartupLimit, WorkerSubmission};
use bombay::{
    ActorEndpoint, ActorFailureAssessment, ActorNotificationReceipts, App, ExternalActor,
    ExternalTarget, RetirementAssessment, RunningApp, ShutdownError, ShutdownReport,
};
use supervised_worker::{
    Activation, ActivationDecision, Held, Initialization, SupervisedWorker, WorkerCommand,
    WorkerGeneration, held,
};
use templates::{Inbox, admit, assert_drained, exchange, reply};
use tokio::task::JoinHandle;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Service {
    Index,
    Search,
    Logs,
}

type Command = DynamicCommand<Service, SupervisedWorker, Activation, ExactReplies>;
type Management = MessageProtocol<MailAddr, Command>;
type Lifecycle = Inbox<DynamicLifecycle<Service, SupervisedWorker, Activation>>;
type Change<Rejection> = Result<
    WorkerChangeReceipt<Service>,
    WorkerChangeRejection<Service, SupervisedWorker, Activation, Rejection>,
>;
type Starts = Inbox<Change<StartRejection>>;
type Replacements = Inbox<Change<ReplaceRejection>>;
type Queries = Inbox<QueryReply<Service, <SupervisedWorker as Behavior>::Protocol>>;
type Cancellations = Inbox<CancellationReceipt<Service, SupervisedWorker, Activation>>;
type Reads = Inbox<WorkerGeneration>;
type Diagnostics = Inbox<DynamicDiagnostic<Service, SupervisedWorker, Activation>>;
type Submission = WorkerSubmission<SupervisedWorker, Activation>;

fn scripted(generation: u32, initialization: Initialization, activation: Activation) -> Submission {
    WorkerSubmission::with_startup(
        SupervisedWorker {
            generation: WorkerGeneration(generation),
            initialization,
        },
        activation,
    )
}

fn submission(generation: u32) -> Submission {
    scripted(generation, Initialization::Succeeds, Activation::Ready)
}

/// The phase a query reports, without its capability.
#[derive(Debug, PartialEq)]
enum Phase {
    Unknown,
    AwaitingProxy,
    Ready,
    Empty,
    CreatingProxy,
    WaitingForStartup,
    Other,
}

/// The external clients that address one running directory.
struct Clients {
    directory: EstablishedRecipient<Management>,
    lifecycle: ExternalActor<Lifecycle>,
    starts: ExternalActor<Starts>,
    replacements: ExternalActor<Replacements>,
    queries: ExternalActor<Queries>,
    cancellations: ExternalActor<Cancellations>,
    reads: ExternalActor<Reads>,
    diagnostics: ExternalActor<Diagnostics>,
}

impl Clients {
    async fn start(&mut self, key: Service, submission: Submission) -> CancelAuthority<Service> {
        let command = DynamicCommand::Start {
            key,
            submission,
            reply_to: self.starts.recipient(),
        };
        accepted(key, ask(&mut self.starts, &self.directory, command).await)
    }

    /// Start `key` and require it to publish readiness, returning its proxy.
    async fn ready(
        &mut self,
        key: Service,
        generation: u32,
    ) -> (
        CancelAuthority<Service>,
        EstablishedRecipient<SupervisedWorker>,
    ) {
        let authority = self.start(key, submission(generation)).await;
        let proxy = self.started(key).await;
        (authority, proxy)
    }

    async fn started(&mut self, expected: Service) -> EstablishedRecipient<SupervisedWorker> {
        let DynamicLifecycle::Started { key, proxy, .. } = next(&mut self.lifecycle).await else {
            panic!("the worker change publishes readiness");
        };
        assert_eq!(key, expected);
        proxy.into_recipient()
    }

    async fn replaced(&mut self, expected: Service) -> EstablishedRecipient<SupervisedWorker> {
        let DynamicLifecycle::Replaced { key, proxy, .. } = next(&mut self.lifecycle).await else {
            panic!("the replacement publishes readiness");
        };
        assert_eq!(key, expected);
        proxy.into_recipient()
    }

    async fn retired(&mut self, expected: Service, cause: EntryRetirement) {
        let DynamicLifecycle::EntryRetired {
            key,
            cause: retired,
            ..
        } = next(&mut self.lifecycle).await
        else {
            panic!("the entry retires");
        };
        assert_eq!((key, retired), (expected, cause));
    }

    /// Shutdown retires every entry the directory still holds, in whichever
    /// order their proxies stop.
    async fn retired_by_shutdown(&mut self, expected: &[Service]) {
        let mut retired = Vec::with_capacity(expected.len());
        for _ in expected {
            let DynamicLifecycle::EntryRetired {
                key,
                cause: EntryRetirement::Shutdown,
                ..
            } = next(&mut self.lifecycle).await
            else {
                panic!("shutdown retires every retained entry");
            };
            retired.push(key);
        }
        retired.sort_unstable();
        let mut expected = expected.to_vec();
        expected.sort_unstable();
        assert_eq!(retired, expected);
    }

    async fn replace(&mut self, key: Service, submission: Submission) -> CancelAuthority<Service> {
        let command = DynamicCommand::Replace {
            key,
            submission,
            reply_to: self.replacements.recipient(),
        };
        accepted(
            key,
            ask(&mut self.replacements, &self.directory, command).await,
        )
    }

    async fn cancel(
        &mut self,
        authority: CancelAuthority<Service>,
    ) -> CancellationReceipt<Service, SupervisedWorker, Activation> {
        let command = DynamicCommand::Cancel {
            authority,
            reply_to: self.cancellations.recipient(),
        };
        ask(&mut self.cancellations, &self.directory, command).await
    }

    async fn phase(&mut self, expected: Service) -> Phase {
        let command = DynamicCommand::Query {
            key: expected,
            reply_to: self.queries.recipient(),
        };
        let (key, phase) = match ask(&mut self.queries, &self.directory, command).await {
            QueryReply::Unknown { key } => (key, Phase::Unknown),
            QueryReply::Known { key, status } => (key, phase_of(&status)),
        };
        assert_eq!(key, expected);
        phase
    }

    async fn read(&mut self, proxy: &EstablishedRecipient<SupervisedWorker>) -> WorkerGeneration {
        let command = WorkerCommand::Read(self.reads.recipient());
        admit(&self.reads, proxy, command).await;
        next(&mut self.reads).await
    }
}

/// The next message of one publication stream; a missing one fails the test.
async fn next<Message: Send>(caller: &mut ExternalActor<Inbox<Message>>) -> Message {
    within(reply(caller)).await
}

/// One command and its correlated reply; a missing reply fails the test.
async fn ask<Replies, Target>(
    caller: &mut ExternalActor<Inbox<Replies>>,
    target: &Target,
    message: Target::Message,
) -> Replies
where
    Replies: Send,
    Target: ExternalTarget,
    Target::Error: Display,
{
    within(exchange(caller, target, message)).await
}

fn accepted<Rejection>(expected: Service, change: Change<Rejection>) -> CancelAuthority<Service> {
    let Ok(receipt) = change else {
        panic!("the directory accepts the worker change");
    };
    assert_eq!(receipt.key, expected);
    receipt.cancel
}

fn phase_of(status: &DynamicStatus<<SupervisedWorker as Behavior>::Protocol>) -> Phase {
    match status {
        DynamicStatus::AwaitingProxy => Phase::AwaitingProxy,
        DynamicStatus::Ready { .. } => Phase::Ready,
        DynamicStatus::Empty => Phase::Empty,
        DynamicStatus::CreatingProxy => Phase::CreatingProxy,
        DynamicStatus::WaitingForStartup => Phase::WaitingForStartup,
        _ => Phase::Other,
    }
}

/// A requested replacement shuts its predecessor down, and the directory then
/// rejects that stop as unexpected (bombay-behavior#140). Tolerate at most one
/// such report per replaced ready worker and no other diagnostic.
async fn only_departure_reports(diagnostics: &mut ExternalActor<Diagnostics>, replaced: usize) {
    diagnostics.close_admission();
    let mut reports = 0_usize;
    while let Some(delivery) = diagnostics.receive().await {
        assert!(matches!(
            delivery.message,
            DynamicDiagnostic::RejectedProxyOutcome {
                report: ChildReport {
                    report: ProxyOutcome::WorkerStopped { .. },
                    ..
                }
            }
        ));
        reports = reports.checked_add(1).expect("a countable diagnostic");
    }
    assert!(reports <= replaced, "{reports} departure reports");
}

/// One directory running as an application actor and the clients that drive it.
struct Directory {
    app: RunningApp,
    root: ActorEndpoint<Management>,
    clients: Clients,
}

async fn directory(exit: UnexpectedExit) -> Directory {
    let mut app = App::new().start().await.expect("the application starts");
    let lifecycle = app.external::<Lifecycle>().expect("a lifecycle client");
    let diagnostics = app.external::<Diagnostics>().expect("a diagnostic client");
    let supervisor = directory::new(directory::Config {
        entries: EntryCapacity::new(3).expect("a bounded service table"),
        startup: StartupLimit::new(1).expect("one active startup"),
        exit,
        shutdown: ActorDrainPolicy::WaitForActorGraph,
        lifecycle: lifecycle.recipient(),
        diagnostics: DiagnosticDisposition::deliver_to(diagnostics.recipient()),
    });
    let root = app
        .launch(supervisor)
        .await
        .expect("the directory launches");
    let clients = Clients {
        directory: root.established_recipient(),
        lifecycle,
        starts: app.external().expect("a start client"),
        replacements: app.external().expect("a replacement client"),
        queries: app.external().expect("a query client"),
        cancellations: app.external().expect("a cancellation client"),
        reads: app.external().expect("a worker client"),
        diagnostics,
    };
    Directory { app, root, clients }
}

/// The application's shutdown, running beside the scenario that observes it.
type Retiring = JoinHandle<Result<ShutdownReport, ShutdownError>>;

/// Request the directory's shutdown through the application. The scenario
/// keeps observing the drain while the returned task joins it.
fn shut_down(app: RunningApp) -> Retiring {
    tokio::spawn(app.shutdown_with_report())
}

/// Require the directory's own normal exit, no unread lifecycle publication,
/// at most `replaced` departure reports and a drained actor graph. Yields the
/// failure assessment the runtime joined for the directory, its proxies and
/// every worker.
async fn drained(
    retiring: Retiring,
    root: &ActorEndpoint<Management>,
    clients: &mut Clients,
    replaced: usize,
) -> ActorFailureAssessment {
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    within(assert_drained(&mut clients.lifecycle)).await;
    within(only_departure_reports(&mut clients.diagnostics, replaced)).await;
    let report = within(retiring)
        .await
        .expect("the shutdown task is joined")
        .unwrap_or_else(|error| panic!("the application joins the directory: {error}"));
    let [directory] = report.actors() else {
        panic!("the application launched exactly the directory");
    };
    assert_eq!(directory.address(), root.address());
    assert!(matches!(
        directory.notifications(),
        ActorNotificationReceipts {
            termination: Ok(()),
            retirement: Ok(()),
        }
    ));
    let retirement = directory.retirement();
    assert_eq!(retirement.retirement(), RetirementAssessment::Established);
    retirement.failures()
}

/// Replace a ready worker behind its proxy and yield the failure assessment.
async fn ready_replacement(departure_reports: usize) -> ActorFailureAssessment {
    let Directory {
        app,
        root,
        mut clients,
    } = directory(UnexpectedExit::KeepEmpty).await;
    let (_, proxy) = clients.ready(Service::Index, 1).await;
    let first = clients.read(&proxy).await;
    assert_eq!(first, WorkerGeneration(1));
    let _retained = clients.replace(Service::Index, submission(2)).await;
    let replacement = clients.replaced(Service::Index).await;
    assert_eq!(replacement, proxy);
    let second = clients.read(&proxy).await;
    assert_eq!(second, WorkerGeneration(2));
    let retiring = shut_down(app);
    clients.retired_by_shutdown(&[Service::Index]).await;
    drained(retiring, &root, &mut clients, departure_reports).await
}

#[tokio::test]
async fn replacing_a_ready_worker_keeps_its_proxy_and_routes_to_the_successor() {
    let failures = ready_replacement(1).await;
    assert_eq!(failures, ActorFailureAssessment::NoFailuresFound);
}

#[tokio::test]
#[ignore = "devrandom-labs/bombay-behavior#140: the predecessor's requested stop is reported as a rejected proxy outcome"]
async fn replacing_a_ready_worker_raises_no_diagnostic() {
    let failures = ready_replacement(0).await;
    assert_eq!(failures, ActorFailureAssessment::NoFailuresFound);
}

#[tokio::test]
async fn an_unexpected_stop_under_keep_empty_leaves_an_entry_that_replace_refills() {
    let Directory {
        app,
        root,
        mut clients,
    } = directory(UnexpectedExit::KeepEmpty).await;
    let (_, proxy) = clients.ready(Service::Index, 1).await;
    admit(&clients.reads, &proxy, WorkerCommand::Fail).await;
    let DynamicLifecycle::UnexpectedWorkerStopped {
        key,
        stopped,
        disposition,
        ..
    } = next(&mut clients.lifecycle).await
    else {
        panic!("the directory reports the unexpected stop");
    };
    assert_eq!(key, Service::Index);
    assert_eq!(stopped.outcome, Err(Crash::Failed));
    assert_eq!(disposition, UnexpectedExit::KeepEmpty);
    let observed = clients.phase(Service::Index).await;
    assert_eq!(observed, Phase::Empty);
    let _retained = clients.replace(Service::Index, submission(2)).await;
    let replacement = clients.replaced(Service::Index).await;
    assert_eq!(replacement, proxy);
    let observed = clients.read(&proxy).await;
    assert_eq!(observed, WorkerGeneration(2));
    let retiring = shut_down(app);
    clients.retired_by_shutdown(&[Service::Index]).await;
    let failures = drained(retiring, &root, &mut clients, 0).await;
    assert_eq!(failures, ActorFailureAssessment::FailuresFound);
}

#[tokio::test]
async fn an_unexpected_stop_under_retire_removes_the_entry() {
    let Directory {
        app,
        root,
        mut clients,
    } = directory(UnexpectedExit::Retire).await;
    let (_, proxy) = clients.ready(Service::Index, 1).await;
    admit(&clients.reads, &proxy, WorkerCommand::Fail).await;
    let DynamicLifecycle::UnexpectedWorkerStopped {
        key,
        stopped,
        disposition,
        ..
    } = next(&mut clients.lifecycle).await
    else {
        panic!("the directory reports the unexpected stop");
    };
    assert_eq!(key, Service::Index);
    assert_eq!(stopped.outcome, Err(Crash::Failed));
    assert_eq!(disposition, UnexpectedExit::Retire);
    clients
        .retired(Service::Index, EntryRetirement::UnexpectedWorkerStopped)
        .await;
    let observed = clients.phase(Service::Index).await;
    assert_eq!(observed, Phase::Unknown);
    let retiring = shut_down(app);
    clients.retired_by_shutdown(&[]).await;
    let failures = drained(retiring, &root, &mut clients, 0).await;
    assert_eq!(failures, ActorFailureAssessment::FailuresFound);
}

#[tokio::test]
async fn cancelling_a_held_start_is_pending_then_cancelled_then_stale() {
    let Held {
        activation,
        reached,
        decision,
    } = held();
    let Directory {
        app,
        root,
        mut clients,
    } = directory(UnexpectedExit::KeepEmpty).await;
    let authority = clients
        .start(
            Service::Index,
            scripted(1, Initialization::Succeeds, activation),
        )
        .await;
    reached.await.expect("the start is activating");
    let CancellationReceipt::Pending {
        authority,
        phase: DynamicStatus::AwaitingProxy,
    } = clients.cancel(authority).await
    else {
        panic!("the held activation is still owned");
    };
    let CancellationReceipt::Cancelled { authority } = clients.cancel(authority).await else {
        panic!("the same operation is already cancelling");
    };
    decision
        .send(ActivationDecision::Ready)
        .unwrap_or_else(|_| panic!("the activation is still held"));
    let DynamicLifecycle::OperationCancelled {
        key,
        change: WorkerChange::Start,
        outcome:
            CancellationOutcome::ProxyReported {
                outcome:
                    ProxyOutcome::Initial {
                        outcome:
                            InitialWorkerOutcome::Resolved {
                                result:
                                    WorkerStartResult::Unavailable {
                                        drain: ProxyDrain::StartupCompleted { .. },
                                        ..
                                    },
                            },
                    },
            },
        ..
    } = next(&mut clients.lifecycle).await
    else {
        panic!("the cancelled start returns the proxy report and never publishes readiness");
    };
    assert_eq!(key, Service::Index);
    clients
        .retired(Service::Index, EntryRetirement::Cancellation)
        .await;
    let receipt = clients.cancel(authority).await;
    assert!(matches!(receipt, CancellationReceipt::Stale { .. }));
    let observed = clients.phase(Service::Index).await;
    assert_eq!(observed, Phase::Unknown);
    let retiring = shut_down(app);
    clients.retired_by_shutdown(&[]).await;
    let failures = drained(retiring, &root, &mut clients, 0).await;
    assert_eq!(failures, ActorFailureAssessment::NoFailuresFound);
}

/// `Search` holds the one startup slot, so every command here acts on another
/// key and `Logs`' replacement stays queued until it is cancelled.
#[tokio::test]
async fn commands_on_other_keys_correlate_while_an_activation_is_held() {
    let Held {
        activation,
        reached,
        decision,
    } = held();
    let Directory {
        app,
        root,
        mut clients,
    } = directory(UnexpectedExit::KeepEmpty).await;
    let (index_start, _) = clients.ready(Service::Index, 1).await;
    let (_, logs) = clients.ready(Service::Logs, 3).await;
    let _retained = clients
        .start(
            Service::Search,
            scripted(1, Initialization::Succeeds, activation),
        )
        .await;
    reached.await.expect("the search start is activating");
    let query = DynamicCommand::Query {
        key: Service::Search,
        reply_to: clients.queries.recipient(),
    };
    let replace = DynamicCommand::Replace {
        key: Service::Logs,
        submission: submission(4),
        reply_to: clients.replacements.recipient(),
    };
    let cancel = DynamicCommand::Cancel {
        authority: index_start,
        reply_to: clients.cancellations.recipient(),
    };
    let (queried, replaced, cancelled) = tokio::join!(
        ask(&mut clients.queries, &clients.directory, query),
        ask(&mut clients.replacements, &clients.directory, replace),
        ask(&mut clients.cancellations, &clients.directory, cancel),
    );
    assert!(matches!(
        queried,
        QueryReply::Known {
            key: Service::Search,
            status: DynamicStatus::AwaitingProxy
        }
    ));
    let queued = accepted(Service::Logs, replaced);
    let CancellationReceipt::Committed { authority, .. } = cancelled else {
        panic!("the ready start is already committed");
    };
    assert_eq!(authority.key(), &Service::Index);

    let CancellationReceipt::Returned {
        authority,
        submission,
    } = clients.cancel(queued).await
    else {
        panic!("a queued replacement returns its submission");
    };
    let receipt = clients.cancel(authority).await;
    assert!(matches!(receipt, CancellationReceipt::Cancelled { .. }));
    let observed = clients.read(&logs).await;
    assert_eq!(observed, WorkerGeneration(3));

    decision
        .send(ActivationDecision::Ready)
        .unwrap_or_else(|_| panic!("the activation is still held"));
    clients.started(Service::Search).await;
    let _retained = clients.replace(Service::Logs, submission).await;
    let replacement = clients.replaced(Service::Logs).await;
    assert_eq!(replacement, logs);
    let observed = clients.read(&logs).await;
    assert_eq!(observed, WorkerGeneration(4));
    let retiring = shut_down(app);
    clients
        .retired_by_shutdown(&[Service::Index, Service::Search, Service::Logs])
        .await;
    let failures = drained(retiring, &root, &mut clients, 1).await;
    assert_eq!(failures, ActorFailureAssessment::NoFailuresFound);
}

/// Where a replacement that never became ready stopped.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Refusal {
    /// `init` failed, so no worker was committed.
    Creation,
    /// The committed worker's startup plan did not make it available.
    Startup,
}

/// Replace a ready worker with one that never becomes ready, require the
/// `expected` refusal and an empty entry, and yield the failure assessment.
async fn failed_replacement(
    initialization: Initialization,
    activation: Activation,
    expected: Refusal,
) -> ActorFailureAssessment {
    let Directory {
        app,
        root,
        mut clients,
    } = directory(UnexpectedExit::KeepEmpty).await;
    let _initial = clients.ready(Service::Index, 1).await;
    let _retained = clients
        .replace(Service::Index, scripted(2, initialization, activation))
        .await;
    let DynamicLifecycle::ReplacementFailed { key, failure, .. } =
        next(&mut clients.lifecycle).await
    else {
        panic!("the replacement never publishes readiness");
    };
    assert_eq!(key, Service::Index);
    let refusal = match failure {
        // The rejection's variants are not nameable downstream
        // (bombay-behavior#139).
        ReplacementFailure::WorkerCreationRejected { stopped: None, .. } => Some(Refusal::Creation),
        ReplacementFailure::WorkerUnavailable {
            drain: ProxyDrain::StartupRejected { .. },
        } => Some(Refusal::Startup),
        _ => None,
    };
    assert_eq!(refusal, Some(expected));
    let observed = clients.phase(Service::Index).await;
    assert_eq!(observed, Phase::Empty);
    let retiring = shut_down(app);
    clients.retired_by_shutdown(&[Service::Index]).await;
    drained(retiring, &root, &mut clients, 1).await
}

#[tokio::test]
async fn a_replacement_failing_in_init_is_not_ready() {
    let failures =
        failed_replacement(Initialization::Fails, Activation::Ready, Refusal::Creation).await;
    // No replacement was committed, yet its failed `init` is a recorded failure.
    assert_eq!(failures, ActorFailureAssessment::FailuresFound);
}

#[tokio::test]
async fn a_replacement_rejected_by_its_startup_plan_is_not_ready() {
    let failures = failed_replacement(
        Initialization::Succeeds,
        Activation::Rejected,
        Refusal::Startup,
    )
    .await;
    assert_eq!(failures, ActorFailureAssessment::NoFailuresFound);
}

/// Queue `Search` behind the held activation, then shut down. The queued start
/// is interrupted by the shutdown transition itself, so receiving that report
/// proves a later release cannot overtake the shutdown.
async fn shut_down_behind_held_activation(clients: &mut Clients, app: RunningApp) -> Retiring {
    let _queued = clients.start(Service::Search, submission(7)).await;
    loop {
        match clients.phase(Service::Search).await {
            Phase::WaitingForStartup => break,
            Phase::CreatingProxy => {}
            phase => panic!("Search must queue behind the held activation, not be {phase:?}"),
        }
    }
    let retiring = shut_down(app);
    let DynamicLifecycle::WorkerChangeInterrupted {
        key: Service::Search,
        interruption:
            WorkerChangeInterruption::SupervisorShutdown {
                change: WorkerChange::Start,
            },
        worker: InterruptedWorker::Submission(_),
        ..
    } = next(&mut clients.lifecycle).await
    else {
        panic!("shutdown returns the queued start's submission");
    };
    clients
        .retired(Service::Search, EntryRetirement::Shutdown)
        .await;
    retiring
}

#[tokio::test]
async fn shutdown_while_a_start_is_held_drains_it_without_readiness() {
    let Held {
        activation,
        reached,
        decision,
    } = held();
    let Directory {
        app,
        root,
        mut clients,
    } = directory(UnexpectedExit::KeepEmpty).await;
    let _retained = clients
        .start(
            Service::Index,
            scripted(1, Initialization::Succeeds, activation),
        )
        .await;
    reached.await.expect("the start is activating");
    let retiring = shut_down_behind_held_activation(&mut clients, app).await;
    decision
        .send(ActivationDecision::Ready)
        .unwrap_or_else(|_| panic!("the activation is still held"));
    let DynamicLifecycle::WorkerChangeInterrupted {
        key,
        interruption:
            WorkerChangeInterruption::SupervisorShutdown {
                change: WorkerChange::Start,
            },
        worker:
            InterruptedWorker::ProxyReported(ProxyOutcome::Initial {
                outcome:
                    InitialWorkerOutcome::Resolved {
                        result:
                            WorkerStartResult::Unavailable {
                                drain: ProxyDrain::StartupCompleted { .. },
                                ..
                            },
                    },
            }),
        ..
    } = next(&mut clients.lifecycle).await
    else {
        panic!("shutdown interrupts the held start");
    };
    assert_eq!(key, Service::Index);
    clients
        .retired(Service::Index, EntryRetirement::Shutdown)
        .await;
    let failures = drained(retiring, &root, &mut clients, 0).await;
    assert_eq!(failures, ActorFailureAssessment::NoFailuresFound);
}

#[tokio::test]
#[ignore = "devrandom-labs/bombay-behavior#137: the proxy stops without a replacement outcome, so the drain never ends"]
async fn shutdown_while_a_replacement_is_held_drains_the_replacement() {
    let Held {
        activation,
        reached,
        decision,
    } = held();
    let Directory {
        app,
        root,
        mut clients,
    } = directory(UnexpectedExit::KeepEmpty).await;
    let _initial = clients.ready(Service::Index, 1).await;
    let _retained = clients
        .replace(
            Service::Index,
            scripted(2, Initialization::Succeeds, activation),
        )
        .await;
    reached.await.expect("the replacement is activating");
    let retiring = shut_down_behind_held_activation(&mut clients, app).await;
    decision
        .send(ActivationDecision::Ready)
        .unwrap_or_else(|_| panic!("the activation is still held"));
    let DynamicLifecycle::WorkerChangeInterrupted {
        key,
        interruption:
            WorkerChangeInterruption::SupervisorShutdown {
                change: WorkerChange::Replacement,
            },
        ..
    } = next(&mut clients.lifecycle).await
    else {
        panic!("shutdown interrupts the held replacement");
    };
    assert_eq!(key, Service::Index);
    clients
        .retired(Service::Index, EntryRetirement::Shutdown)
        .await;
    let failures = drained(retiring, &root, &mut clients, 1).await;
    assert_eq!(failures, ActorFailureAssessment::NoFailuresFound);
}
