//! Live `Application` witnesses that one stable proxy outlives the restart of
//! its worker: the recipient issued before the failure reaches the replacement
//! (SUP-03), and external termination observers of the proxy and of the
//! supervisor wait through the restart and report at shutdown (SUP-08).

use core::time::Duration;

use crate::application_support::current_thread_host;
use crate::supervised_worker::{
    Ending, Initialization, SupervisedWorker, WorkerCommand, WorkerGeneration, ending,
};
use crate::supervisor_application;
use crate::templates::{Inbox, admit, assert_drained, exchange, reply};
use crate::worker::WorkerRole;
use bombay::actors::ActorExt as _;
use bombay::behavior::{EstablishedRecipient, InterpretEstablished, MessageProtocol};
use bombay::composition::replies::ExactReplies;
use bombay::diagnostic::DiagnosticDisposition;
use bombay::lifecycle::ActorDrainPolicy;
use bombay::prelude::{ActorRetirement, Crash, Exit, MailAddr, RootRetirement};
use bombay::supervisor::roster::{
    self, CapabilityResult, FailureReaction, FixedCommand, FixedLifecycle, FixedLifecycleEvent,
    Recovery, RecoveryPolicy, Strategy,
};
use bombay::worker::{
    ImmediateStartup, OrderedRoles, RestartLimit, RestartRelease, StartupLimit, WorkerSubmission,
};
use bombay::{
    ActorNotificationReceipts, ActorRef, ApplicationParts, ApplicationScope, ExternalActor,
    WorkOutcome, WorkerFactory,
};
use tokio::task::JoinHandle;

const BOUND: Duration = Duration::from_secs(5);

// `StableProxy` adds `StopOnShutdown` to each worker, so the worker is submitted bare.
type Submission = WorkerSubmission<SupervisedWorker, ImmediateStartup>;
type Command = FixedCommand<MailAddr, WorkerRole, SupervisedWorker, ExactReplies, ExactReplies>;
type Management = MessageProtocol<MailAddr, Command>;
type Lifecycle = Inbox<FixedLifecycle<WorkerRole, SupervisedWorker, ImmediateStartup>>;
type Capabilities = Inbox<CapabilityResult<WorkerRole, SupervisedWorker>>;
type Reads = Inbox<WorkerGeneration>;
type Proxy = EstablishedRecipient<SupervisedWorker>;
type Stopped = Result<Exit<MailAddr>, Crash>;

fn submission(generation: u32) -> Submission {
    WorkerSubmission::immediate(SupervisedWorker {
        generation: WorkerGeneration(generation),
        initialization: Initialization::Succeeds,
    })
}

/// Yields the endpoint behind a recipient; a recipient alone has no `termination()`.
struct ProxyEndpoint;

impl InterpretEstablished<SupervisedWorker> for ProxyEndpoint {
    type Output = ActorRef<SupervisedWorker>;

    fn interpret_established(&mut self, endpoint: ActorRef<SupervisedWorker>) -> Self::Output {
        endpoint
    }
}

async fn capability(
    capabilities: &mut ExternalActor<Capabilities>,
    supervisor: &EstablishedRecipient<Management>,
) -> Proxy {
    let command = FixedCommand::capability(WorkerRole::Primary, capabilities.recipient());
    let CapabilityResult::Ready { proxy, .. } = exchange(capabilities, supervisor, command).await
    else {
        panic!("the role is ready");
    };
    proxy
}

async fn generation(reads: &mut ExternalActor<Reads>, proxy: &Proxy) -> WorkerGeneration {
    admit(reads, proxy, WorkerCommand::Read(reads.recipient())).await;
    // The worker answers, not the root, so `reply` does not apply.
    reads
        .receive()
        .await
        .expect("the ready worker answers through its proxy")
        .message
}

/// Two observers of the proxy and one of the supervisor, all attached before the failure.
#[derive(Debug, PartialEq)]
struct Observed<Report> {
    proxy: [Report; 2],
    supervisor: Report,
}

/// What one observer task has learned of its subject so far.
#[derive(Debug, PartialEq)]
enum Observer {
    Waiting,
    Told,
}

fn glimpse(observer: &JoinHandle<Stopped>) -> Observer {
    if observer.is_finished() {
        Observer::Told
    } else {
        Observer::Waiting
    }
}

impl Observed<JoinHandle<Stopped>> {
    fn glimpse(&self) -> Observed<Observer> {
        let [first, second] = &self.proxy;
        Observed {
            proxy: [glimpse(first), glimpse(second)],
            supervisor: glimpse(&self.supervisor),
        }
    }

    async fn reports(self) -> Observed<Stopped> {
        let [first, second] = self.proxy;
        Observed {
            proxy: [
                first.await.expect("the first proxy observer is told"),
                second.await.expect("the second proxy observer is told"),
            ],
            supervisor: self
                .supervisor
                .await
                .expect("the supervisor observer is told"),
        }
    }
}

/// What the external clients saw around the one restart of `Primary`.
struct Restart {
    /// The capability issued before the failure, and the one issued after the restart.
    issued: Proxy,
    reissued: Proxy,
    /// Reads through `issued`, before the failure and after the restart.
    before: WorkerGeneration,
    after: WorkerGeneration,
    /// The observers before the failure, once the replacement had answered, then after shutdown.
    attached: Observed<Observer>,
    across: Observed<Observer>,
    settled: Observed<Stopped>,
}

/// One run: what its clients saw, and how the one proxy's workers ended, in construction order.
struct Witnessed {
    restart: Restart,
    workers: Vec<Ending>,
}

/// Fail the worker of `Primary` once under a supervisor that replaces it, then shut down.
#[expect(
    clippy::too_many_lines,
    reason = "one restart trace keeps the recipient, its observers and the drained graph together"
)]
fn restart_behind_one_proxy() -> Witnessed {
    let scope = ApplicationScope::new();
    let mut lifecycle = scope.external::<Lifecycle>().expect("a lifecycle client");
    let mut diagnostics = scope.external::<Inbox<_>>().expect("a diagnostic client");
    let supervisor = roster::new(
        |_: &WorkerRole| submission(1),
        OrderedRoles::new(WorkerRole::Primary, []).expect("the one-role roster is distinct"),
        roster::Config {
            startup: StartupLimit::new(1).expect("one worker fits the activation policy"),
            recovery: Recovery::permanent(
                WorkerFactory::new(|_: &WorkerRole| submission(2)),
                RecoveryPolicy {
                    strategy: Strategy::OneForOne,
                    limit: RestartLimit::new(1, Duration::from_secs(30)),
                    delay: RestartRelease::immediate(),
                },
            ),
            failure: FailureReaction::StopSupervisor,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(diagnostics.recipient()),
        },
    )
    .publish_lifecycle(lifecycle.recipient())
    .build()
    .unwrap_or_else(|_| panic!("the declared worker is prepared"));
    let run = scope
        .with_topology(
            supervisor.stop_on_shutdown(),
            supervisor_application::Topology::new(),
        )
        .run_with(|application| async move {
            let supervisor = application.root().established_recipient();
            let mut capabilities = application
                .external::<Capabilities>()
                .expect("a capability client");
            let mut reads = application.external::<Reads>().expect("a worker client");
            let started = reply(&mut lifecycle).await;
            assert!(matches!(
                started.event(),
                FixedLifecycleEvent::Started {
                    role: WorkerRole::Primary,
                    ..
                }
            ));

            let issued = capability(&mut capabilities, &supervisor).await;
            let endpoint = issued.clone().interpret(&mut ProxyEndpoint);
            // Each observer waits in its own task, so each registers its own waker.
            let observers = Observed {
                proxy: [
                    tokio::spawn(endpoint.termination()),
                    tokio::spawn(endpoint.termination()),
                ],
                supervisor: tokio::spawn(application.termination()),
            };
            // The read gives the observer tasks their first poll before the failure.
            let before = generation(&mut reads, &issued).await;
            let attached = observers.glimpse();

            admit(&reads, &issued, WorkerCommand::Fail).await;
            let stopped = reply(&mut lifecycle).await;
            let FixedLifecycleEvent::WorkerStoppedAfterAdmission {
                stopped, recovery, ..
            } = stopped.event()
            else {
                panic!("the failed worker enters an admitted recovery");
            };
            assert_eq!(stopped.outcome, Err(Crash::Failed));
            assert_eq!(recovery.get(), 1);
            let restarted = reply(&mut lifecycle).await;
            assert!(matches!(
                restarted.event(),
                FixedLifecycleEvent::Restarted {
                    role: WorkerRole::Primary,
                    ..
                }
            ));

            let after = generation(&mut reads, &issued).await;
            let reissued = capability(&mut capabilities, &supervisor).await;
            let across = observers.glimpse();

            admit(&capabilities, &supervisor, FixedCommand::shutdown()).await;
            let settled = observers.reports().await;
            assert_drained(&mut lifecycle).await;
            assert_drained(&mut diagnostics).await;
            Restart {
                issued,
                reissued,
                before,
                after,
                attached,
                across,
                settled,
            }
        });
    // One bound covers the scenario and the cleanup that follows it.
    let outcome = current_thread_host()
        .block_on(async { Box::pin(tokio::time::timeout(BOUND, run)).await })
        .expect("the application and its cleanup finish")
        .unwrap_or_else(|_| panic!("the application enters the Tokio host"));
    let ApplicationParts {
        disposition:
            WorkOutcome::Completed {
                output: restart,
                cleanup: Ok(()),
            },
        root: Ok(RootRetirement { retirement, .. }),
        notifications:
            Ok(ActorNotificationReceipts {
                termination: Ok(()),
                retirement: Ok(()),
            }),
        ..
    } = outcome.into_parts()
    else {
        panic!("the application completes its work, cleanup and root retirement");
    };
    assert_eq!(ending(&retirement), Ending::Stopped);
    let ActorRetirement::Retained { custody, .. } = retirement else {
        panic!("the supervisor returns its custody");
    };
    assert!(custody.child_failures.is_empty());
    let mut proxies = custody.descendants.into_iter();
    let proxy = proxies.next().expect("the one role retains its proxy");
    let second_proxy = proxies.next();
    assert!(second_proxy.is_none());
    assert_eq!(ending(&proxy.retirement), Ending::Stopped);
    let ActorRetirement::Retained { custody, .. } = *proxy.retirement else {
        panic!("the proxy returns its custody");
    };
    let workers = custody
        .descendants
        .into_iter()
        .map(|worker| ending(&worker.retirement))
        .collect();
    Witnessed { restart, workers }
}

#[test]
fn the_recipient_issued_before_a_failure_reaches_the_replacement() {
    let Witnessed { restart, workers } = restart_behind_one_proxy();
    assert_eq!(restart.before, WorkerGeneration(1));
    assert_eq!(restart.after, WorkerGeneration(2));
    assert_eq!(restart.reissued, restart.issued);
    assert_eq!(workers, [Ending::Failed, Ending::Stopped]);
}

#[test]
fn termination_observers_of_the_proxy_and_the_supervisor_outlive_a_restart() {
    let Witnessed { restart, .. } = restart_behind_one_proxy();
    let waiting = Observed {
        proxy: [Observer::Waiting, Observer::Waiting],
        supervisor: Observer::Waiting,
    };
    assert_eq!(restart.attached, waiting);
    assert_eq!(restart.across, waiting);
    assert_eq!(
        restart.settled,
        Observed {
            proxy: [Ok(Exit::Normal), Ok(Exit::Normal)],
            supervisor: Ok(Exit::Normal),
        }
    );
}
