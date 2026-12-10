//! Live `Application` witnesses that one stable proxy outlives the restart of
//! its worker: the recipient issued before the failure reaches the replacement
//! (SUP-03), and external termination observers of the proxy and of the
//! supervisor wait through the restart and report at shutdown (SUP-08).

use core::future::Future;
use core::pin::{Pin, pin};
use core::task::{Context, Poll, Waker};
use core::time::Duration;

use crate::application_support::current_thread_host;
use crate::supervised_worker::{
    Ending, Initialization, SupervisedWorker, WorkerCommand, WorkerGeneration, ending,
};
use crate::supervisor_application;
use crate::templates::{Inbox, admit, assert_drained, exchange, reply};
use crate::worker::WorkerRole;
use bombay::actors::ActorExt as _;
use bombay::behavior::{EstablishedRecipient, InterpretEstablished, MessageProtocol, Never};
use bombay::composition::replies::ExactReplies;
use bombay::diagnostic::DiagnosticDisposition;
use bombay::lifecycle::ActorDrainPolicy;
use bombay::prelude::{ActorRetirement, Crash, Exit, MailAddr, RootRetirement};
use bombay::supervisor::roster::{
    self, CapabilityResult, FailureReaction, FixedCommand, FixedDiagnostic, FixedLifecycle,
    FixedLifecycleEvent, Recovery, RecoveryPolicy, Strategy,
};
use bombay::worker::{
    ImmediateStartup, OrderedRoles, RestartLimit, RestartRelease, StartupLimit, WorkerSubmission,
};
use bombay::{
    ActorNotificationReceipts, ActorRef, ApplicationParts, ApplicationScope, ExternalActor,
    WorkOutcome, WorkerFactory,
};

const BOUND: Duration = Duration::from_secs(5);

// `StableProxy` adds `StopOnShutdown` to each worker, so the worker is submitted bare.
type Submission = WorkerSubmission<SupervisedWorker, ImmediateStartup>;
type Preparation = fn(&WorkerRole) -> Result<Submission, Never>;
type Source = WorkerFactory<WorkerRole, Preparation, Result<Submission, Never>>;
type Command = FixedCommand<MailAddr, WorkerRole, SupervisedWorker, ExactReplies, ExactReplies>;
type Management = MessageProtocol<MailAddr, Command>;
type Lifecycle = Inbox<FixedLifecycle<WorkerRole, SupervisedWorker, ImmediateStartup>>;
type Diagnostics = Inbox<
    FixedDiagnostic<
        WorkerRole,
        SupervisedWorker,
        ImmediateStartup,
        Source,
        ExactReplies,
        ExactReplies,
    >,
>;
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

/// What `observer` holds right now, without waiting for it.
fn glimpse<Observer: Future>(observer: Pin<&mut Observer>) -> Poll<Observer::Output> {
    observer.poll(&mut Context::from_waker(Waker::noop()))
}

/// The report `observer` already held at `glimpsed`, or the one it now waits for.
async fn report<Observer: Future>(
    glimpsed: Poll<Observer::Output>,
    observer: Pin<&mut Observer>,
) -> Observer::Output {
    match glimpsed {
        Poll::Ready(held) => held,
        Poll::Pending => observer.await,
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

/// What the external clients saw around the one restart of `Primary`.
struct Restart {
    /// The capability issued before the failure, and the one issued after the restart.
    issued: Proxy,
    reissued: Proxy,
    /// Reads through `issued`, before the failure and after the restart.
    before: WorkerGeneration,
    after: WorkerGeneration,
    /// The observers once attached, once the replacement had answered, then after shutdown.
    attached: Observed<Poll<Stopped>>,
    across: Observed<Poll<Stopped>>,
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
    let mut diagnostics = scope
        .external::<Diagnostics>()
        .expect("a diagnostic client");
    let replacement: Preparation = |_| Ok(submission(2));
    let supervisor = roster::new(
        |_: &WorkerRole| submission(1),
        OrderedRoles::new(WorkerRole::Primary, []).expect("the one-role roster is distinct"),
        roster::Config {
            startup: StartupLimit::new(1).expect("one worker fits the activation policy"),
            recovery: Recovery::permanent(
                WorkerFactory::new(replacement),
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
            let mut first = pin!(endpoint.termination());
            let mut second = pin!(endpoint.termination());
            let mut root = pin!(application.termination());
            let attached = Observed {
                proxy: [glimpse(first.as_mut()), glimpse(second.as_mut())],
                supervisor: glimpse(root.as_mut()),
            };
            let before = generation(&mut reads, &issued).await;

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
            let across = Observed {
                proxy: [glimpse(first.as_mut()), glimpse(second.as_mut())],
                supervisor: glimpse(root.as_mut()),
            };

            admit(&capabilities, &supervisor, FixedCommand::shutdown()).await;
            let settled = Observed {
                proxy: [
                    report(across.proxy[0], first).await,
                    report(across.proxy[1], second).await,
                ],
                supervisor: report(across.supervisor, root).await,
            };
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
    assert!(proxies.next().is_none());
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
        proxy: [Poll::Pending, Poll::Pending],
        supervisor: Poll::Pending,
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
