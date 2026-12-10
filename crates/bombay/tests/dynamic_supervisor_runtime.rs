//! Live `Application` witnesses for `DynamicSupervisor` replacement,
//! cancellation, unexpected stops, failed replacements and shutdown during an
//! activation (SUP-02, SUP-06, SUP-07).

mod application_support;
#[path = "application_support/supervised_worker.rs"]
mod supervised_worker;
#[path = "application_support/templates.rs"]
mod templates;

use std::time::Duration;

use application_support::current_thread_host;
use bombay::behavior::{Behavior, ChildReport, EstablishedRecipient, MessageProtocol};
use bombay::composition::replies::ExactReplies;
use bombay::diagnostic::DiagnosticDisposition;
use bombay::lifecycle::ActorDrainPolicy;
use bombay::prelude::{ActorRetirement, Crash, Exit, MailAddr, RootRetirement};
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
    ActorNotificationReceipts, ApplicationParts, ApplicationScope, ExternalActor, WorkOutcome,
};
use supervised_worker::{
    Activation, ActivationDecision, Ending, Held, Initialization, SupervisedWorker, WorkerCommand,
    WorkerGeneration, ending, held,
};
use templates::{Inbox, admit, assert_drained, exchange, reply};

const BOUND: Duration = Duration::from_secs(5);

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

bombay::topology! {
    directory_application {
        root { Proxy => proxy; }
        proxy { Worker => worker; }
        worker {}
    }
}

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
        accepted(
            key,
            exchange(&mut self.starts, &self.directory, command).await,
        )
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
        let DynamicLifecycle::Started { key, proxy, .. } = reply(&mut self.lifecycle).await else {
            panic!("the worker change publishes readiness");
        };
        assert_eq!(key, expected);
        proxy.into_recipient()
    }

    async fn replaced(&mut self, expected: Service) -> EstablishedRecipient<SupervisedWorker> {
        let DynamicLifecycle::Replaced { key, proxy, .. } = reply(&mut self.lifecycle).await else {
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
        } = reply(&mut self.lifecycle).await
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
            } = reply(&mut self.lifecycle).await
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
            exchange(&mut self.replacements, &self.directory, command).await,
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
        exchange(&mut self.cancellations, &self.directory, command).await
    }

    async fn phase(&mut self, expected: Service) -> Phase {
        let command = DynamicCommand::Query {
            key: expected,
            reply_to: self.queries.recipient(),
        };
        let (key, phase) = match exchange(&mut self.queries, &self.directory, command).await {
            QueryReply::Unknown { key } => (key, Phase::Unknown),
            QueryReply::Known { key, status } => (key, phase_of(&status)),
        };
        assert_eq!(key, expected);
        phase
    }

    async fn read(&mut self, proxy: &EstablishedRecipient<SupervisedWorker>) -> WorkerGeneration {
        let command = WorkerCommand::Read(self.reads.recipient());
        admit(&self.reads, proxy, command).await;
        // The worker answers, not the root, so `reply` does not apply.
        self.reads
            .receive()
            .await
            .expect("the ready worker answers through its proxy")
            .message
    }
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

/// Run one directory as the application root while `scenario` drives it and
/// requests its shutdown. Require
/// completed work and cleanup, no unread lifecycle publication, and a drained
/// actor graph. Yields each retained proxy's worker endings in creation order.
macro_rules! directed {
    ($exit:expr, replaced $replaced:expr, |$clients:ident, $application:ident| $scenario:block) => {{
        let scope = ApplicationScope::new();
        let lifecycle = scope.external::<Lifecycle>().expect("a lifecycle client");
        let diagnostics = scope.external::<Diagnostics>().expect("a diagnostic client");
        let supervisor = directory::new(directory::Config {
            entries: EntryCapacity::new(3).expect("a bounded service table"),
            startup: StartupLimit::new(1).expect("one active startup"),
            exit: $exit,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            lifecycle: lifecycle.recipient(),
            diagnostics: DiagnosticDisposition::deliver_to(diagnostics.recipient()),
        });
        let run = scope
            .with_topology(supervisor, directory_application::Topology::new())
            .run_with(|$application| async move {
                let mut $clients = Clients {
                    directory: $application.root().established_recipient(),
                    lifecycle,
                    starts: $application.external().expect("a start client"),
                    replacements: $application.external().expect("a replacement client"),
                    queries: $application.external().expect("a query client"),
                    cancellations: $application.external().expect("a cancellation client"),
                    reads: $application.external().expect("a worker client"),
                    diagnostics,
                };
                $scenario
                let termination = $application.termination().await;
                assert_drained(&mut $clients.lifecycle).await;
                only_departure_reports(&mut $clients.diagnostics, $replaced).await;
                termination
            });
        // One bound covers the scenario and the cleanup that follows it.
        let outcome = current_thread_host()
            .block_on(async { tokio::time::timeout(BOUND, run).await })
            .expect("the application and its cleanup finish")
            .unwrap_or_else(|_| panic!("the application enters the Tokio host"));
        let ApplicationParts {
            disposition: WorkOutcome::Completed {
                output,
                cleanup: Ok(()),
            },
            root: Ok(RootRetirement { retirement, .. }),
            notifications: Ok(ActorNotificationReceipts {
                termination: Ok(()),
                retirement: Ok(()),
            }),
            ..
        } = outcome.into_parts()
        else {
            panic!("the application completes its work, cleanup and root retirement");
        };
        assert_eq!(output, Ok(Exit::Normal));
        assert_eq!(ending(&retirement), Ending::Stopped);
        let ActorRetirement::Retained { custody, .. } = retirement else {
            panic!("the directory returns its custody");
        };
        assert!(custody.child_failures.is_empty());
        custody
            .descendants
            .into_iter()
            .map(|proxy| {
                assert_eq!(ending(&proxy.retirement), Ending::Stopped);
                let ActorRetirement::Retained { custody, .. } = *proxy.retirement else {
                    panic!("the proxy returns its custody");
                };
                custody
                    .descendants
                    .into_iter()
                    .map(|worker| ending(&worker.retirement))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>()
    }};
}

/// Replace a ready worker behind its proxy and yield the worker endings.
fn ready_replacement(departure_reports: usize) -> Vec<Vec<Ending>> {
    directed!(UnexpectedExit::KeepEmpty, replaced departure_reports, |clients, application| {
        let (_, proxy) = clients.ready(Service::Index, 1).await;
        let first = clients.read(&proxy).await;
        assert_eq!(first, WorkerGeneration(1));
        let _retained = clients.replace(Service::Index, submission(2)).await;
        let replacement = clients.replaced(Service::Index).await;
        assert_eq!(replacement, proxy);
        let second = clients.read(&proxy).await;
        assert_eq!(second, WorkerGeneration(2));
        let shutdown = application.shutdown();
        assert_eq!(shutdown, Ok(()));
        clients.retired_by_shutdown(&[Service::Index]).await;
    })
}

#[test]
fn replacing_a_ready_worker_keeps_its_proxy_and_routes_to_the_successor() {
    let workers = ready_replacement(1);
    assert_eq!(workers, [vec![Ending::Stopped, Ending::Stopped]]);
}

#[test]
#[ignore = "devrandom-labs/bombay-behavior#140: the predecessor's requested stop is reported as a rejected proxy outcome"]
fn replacing_a_ready_worker_raises_no_diagnostic() {
    let workers = ready_replacement(0);
    assert_eq!(workers, [vec![Ending::Stopped, Ending::Stopped]]);
}

#[test]
fn an_unexpected_stop_under_keep_empty_leaves_an_entry_that_replace_refills() {
    let workers = directed!(UnexpectedExit::KeepEmpty, replaced 0, |clients, application| {
        let (_, proxy) = clients.ready(Service::Index, 1).await;
        admit(&clients.reads, &proxy, WorkerCommand::Fail).await;
        let DynamicLifecycle::UnexpectedWorkerStopped {
            key,
            stopped,
            disposition,
            ..
        } = reply(&mut clients.lifecycle).await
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
        let shutdown = application.shutdown();
        assert_eq!(shutdown, Ok(()));
        clients.retired_by_shutdown(&[Service::Index]).await;
    });
    assert_eq!(workers, [vec![Ending::Failed, Ending::Stopped]]);
}

#[test]
fn an_unexpected_stop_under_retire_removes_the_entry() {
    let workers = directed!(UnexpectedExit::Retire, replaced 0, |clients, application| {
        let (_, proxy) = clients.ready(Service::Index, 1).await;
        admit(&clients.reads, &proxy, WorkerCommand::Fail).await;
        let DynamicLifecycle::UnexpectedWorkerStopped {
            key,
            stopped,
            disposition,
            ..
        } = reply(&mut clients.lifecycle).await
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
        let shutdown = application.shutdown();
        assert_eq!(shutdown, Ok(()));
        clients.retired_by_shutdown(&[]).await;
    });
    assert_eq!(workers, [vec![Ending::Failed]]);
}

#[test]
fn cancelling_a_held_start_is_pending_then_cancelled_then_stale() {
    let Held {
        activation,
        reached,
        decision,
    } = held();
    let workers = directed!(UnexpectedExit::KeepEmpty, replaced 0, |clients, application| {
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
        } = reply(&mut clients.lifecycle).await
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
        let shutdown = application.shutdown();
        assert_eq!(shutdown, Ok(()));
        clients.retired_by_shutdown(&[]).await;
    });
    assert_eq!(workers, [vec![Ending::Stopped]]);
}

/// `Search` holds the one startup slot, so every command here acts on another
/// key and `Logs`' replacement stays queued until it is cancelled.
#[test]
fn commands_on_other_keys_correlate_while_an_activation_is_held() {
    let Held {
        activation,
        reached,
        decision,
    } = held();
    let workers = directed!(UnexpectedExit::KeepEmpty, replaced 1, |clients, application| {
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
            exchange(&mut clients.queries, &clients.directory, query),
            exchange(&mut clients.replacements, &clients.directory, replace),
            exchange(&mut clients.cancellations, &clients.directory, cancel),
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
        let shutdown = application.shutdown();
        assert_eq!(shutdown, Ok(()));
        clients
            .retired_by_shutdown(&[Service::Index, Service::Search, Service::Logs])
            .await;
    });
    assert_eq!(
        workers,
        [
            vec![Ending::Stopped],
            vec![Ending::Stopped, Ending::Stopped],
            vec![Ending::Stopped]
        ]
    );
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
/// `expected` refusal and an empty entry, and yield the worker endings.
fn failed_replacement(
    initialization: Initialization,
    activation: Activation,
    expected: Refusal,
) -> Vec<Vec<Ending>> {
    directed!(UnexpectedExit::KeepEmpty, replaced 1, |clients, application| {
        let _initial = clients.ready(Service::Index, 1).await;
        let _retained = clients
            .replace(Service::Index, scripted(2, initialization, activation))
            .await;
        let DynamicLifecycle::ReplacementFailed { key, failure, .. } =
            reply(&mut clients.lifecycle).await
        else {
            panic!("the replacement never publishes readiness");
        };
        assert_eq!(key, Service::Index);
        let refusal = match failure {
            // The rejection's variants are not nameable downstream
            // (bombay-behavior#139).
            ReplacementFailure::WorkerCreationRejected { stopped: None, .. } => {
                Some(Refusal::Creation)
            }
            ReplacementFailure::WorkerUnavailable {
                drain: ProxyDrain::StartupRejected { .. },
            } => Some(Refusal::Startup),
            _ => None,
        };
        assert_eq!(refusal, Some(expected));
        let observed = clients.phase(Service::Index).await;
        assert_eq!(observed, Phase::Empty);
        let shutdown = application.shutdown();
        assert_eq!(shutdown, Ok(()));
        clients.retired_by_shutdown(&[Service::Index]).await;
    })
}

#[test]
fn a_replacement_failing_in_init_is_not_ready() {
    let workers = failed_replacement(Initialization::Fails, Activation::Ready, Refusal::Creation);
    assert_eq!(workers, [vec![Ending::Stopped]]);
}

#[test]
fn a_replacement_rejected_by_its_startup_plan_is_not_ready() {
    let workers = failed_replacement(
        Initialization::Succeeds,
        Activation::Rejected,
        Refusal::Startup,
    );
    assert_eq!(workers, [vec![Ending::Stopped, Ending::Stopped]]);
}

/// Queue `Search` behind the held activation, then shut down. The queued start
/// is interrupted by the shutdown transition itself, so receiving that report
/// proves a later release cannot overtake the shutdown.
async fn shut_down_behind_held_activation(clients: &mut Clients, shutdown: impl FnOnce()) {
    let _queued = clients.start(Service::Search, submission(7)).await;
    loop {
        match clients.phase(Service::Search).await {
            Phase::WaitingForStartup => break,
            Phase::CreatingProxy => {}
            phase => panic!("Search must queue behind the held activation, not be {phase:?}"),
        }
    }
    shutdown();
    let DynamicLifecycle::WorkerChangeInterrupted {
        key: Service::Search,
        interruption:
            WorkerChangeInterruption::SupervisorShutdown {
                change: WorkerChange::Start,
            },
        worker: InterruptedWorker::Submission(_),
        ..
    } = reply(&mut clients.lifecycle).await
    else {
        panic!("shutdown returns the queued start's submission");
    };
    clients
        .retired(Service::Search, EntryRetirement::Shutdown)
        .await;
}

#[test]
fn shutdown_while_a_start_is_held_drains_it_without_readiness() {
    let Held {
        activation,
        reached,
        decision,
    } = held();
    let workers = directed!(UnexpectedExit::KeepEmpty, replaced 0, |clients, application| {
        let _retained = clients
            .start(
                Service::Index,
                scripted(1, Initialization::Succeeds, activation),
            )
            .await;
        reached.await.expect("the start is activating");
        shut_down_behind_held_activation(&mut clients, || {
            let shutdown = application.shutdown();
            assert_eq!(shutdown, Ok(()));
        })
        .await;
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
        } = reply(&mut clients.lifecycle).await
        else {
            panic!("shutdown interrupts the held start");
        };
        assert_eq!(key, Service::Index);
        clients
            .retired(Service::Index, EntryRetirement::Shutdown)
            .await;
    });
    assert_eq!(workers, [vec![Ending::Stopped], vec![]]);
}

#[test]
#[ignore = "devrandom-labs/bombay-behavior#137: the proxy stops without a replacement outcome, so the drain never ends"]
fn shutdown_while_a_replacement_is_held_drains_the_replacement() {
    let Held {
        activation,
        reached,
        decision,
    } = held();
    let workers = directed!(UnexpectedExit::KeepEmpty, replaced 1, |clients, application| {
        let _initial = clients.ready(Service::Index, 1).await;
        let _retained = clients
            .replace(
                Service::Index,
                scripted(2, Initialization::Succeeds, activation),
            )
            .await;
        reached.await.expect("the replacement is activating");
        shut_down_behind_held_activation(&mut clients, || {
            let shutdown = application.shutdown();
            assert_eq!(shutdown, Ok(()));
        })
        .await;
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
        } = reply(&mut clients.lifecycle).await
        else {
            panic!("shutdown interrupts the held replacement");
        };
        assert_eq!(key, Service::Index);
        clients
            .retired(Service::Index, EntryRetirement::Shutdown)
            .await;
    });
    assert_eq!(workers, [vec![Ending::Stopped, Ending::Stopped], vec![]]);
}
