//! Live `App` witnesses that one stable proxy outlives the restart of its
//! worker: the recipient issued before the failure reaches the replacement
//! (SUP-03), and external termination observers of the proxy and of the
//! supervisor wait through the restart and report at shutdown (SUP-08).

use core::time::Duration;

use crate::application_support::{retired, within};
use crate::supervised_worker::{Initialization, SupervisedWorker, WorkerCommand, WorkerGeneration};
use crate::templates::{Inbox, admit, assert_drained, exchange, reply};
use crate::worker::WorkerRole;
use bombay::actors::ActorExt as _;
use bombay::behavior::{EstablishedRecipient, InterpretEstablished, MessageProtocol};
use bombay::composition::replies::ExactReplies;
use bombay::diagnostic::DiagnosticDisposition;
use bombay::lifecycle::ActorDrainPolicy;
use bombay::prelude::{Crash, Exit, MailAddr};
use bombay::supervisor::roster::{
    self, CapabilityResult, FailureReaction, FixedCommand, FixedLifecycle, FixedLifecycleEvent,
    Recovery, RecoveryPolicy, Strategy,
};
use bombay::worker::{
    ImmediateStartup, OrderedRoles, RestartLimit, RestartRelease, StartupLimit, WorkerSubmission,
};
use bombay::{
    ActorEndpoint, ActorFailureAssessment, ActorNotificationReceipts, App, ExternalActor,
    RetirementAssessment, RunningApp, WorkerFactory,
};
use tokio::task::JoinHandle;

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
    type Output = ActorEndpoint<SupervisedWorker>;

    fn interpret_established(&mut self, endpoint: ActorEndpoint<SupervisedWorker>) -> Self::Output {
        endpoint
    }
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
    /// How the first worker ended, as the supervisor published it.
    failed: Stopped,
    /// The observers before the failure, once the replacement had answered, then after shutdown.
    attached: Observed<Observer>,
    across: Observed<Observer>,
    settled: Observed<Stopped>,
}

/// One run: what its clients saw, and the failure assessment the runtime
/// joined for the supervisor, its one proxy and both worker constructions.
struct Witnessed {
    restart: Restart,
    failures: ActorFailureAssessment,
}

/// The external clients that address one running supervisor.
struct Clients {
    supervisor: EstablishedRecipient<Management>,
    lifecycle: ExternalActor<Lifecycle>,
    capabilities: ExternalActor<Capabilities>,
    reads: ExternalActor<Reads>,
}

impl Clients {
    async fn capability(&mut self) -> Proxy {
        let command = FixedCommand::capability(WorkerRole::Primary, self.capabilities.recipient());
        let CapabilityResult::Ready { proxy, .. } =
            exchange(&mut self.capabilities, &self.supervisor, command).await
        else {
            panic!("the role is ready");
        };
        proxy
    }

    async fn generation(&mut self, proxy: &Proxy) -> WorkerGeneration {
        let command = WorkerCommand::Read(self.reads.recipient());
        admit(&self.reads, proxy, command).await;
        // The worker answers, not the root, so `reply` does not apply.
        self.reads
            .receive()
            .await
            .expect("the ready worker answers through its proxy")
            .message
    }

    async fn started(&mut self) {
        let started = reply(&mut self.lifecycle).await;
        assert!(matches!(
            started.event(),
            FixedLifecycleEvent::Started {
                role: WorkerRole::Primary,
                ..
            }
        ));
    }

    /// Fail the worker behind `proxy` and yield how the supervisor published
    /// its end, once the one admitted replacement is running.
    async fn fail_and_restart(&mut self, proxy: &Proxy) -> Stopped {
        admit(&self.reads, proxy, WorkerCommand::Fail).await;
        let stopped = reply(&mut self.lifecycle).await;
        let FixedLifecycleEvent::WorkerStoppedAfterAdmission {
            stopped, recovery, ..
        } = stopped.event()
        else {
            panic!("the failed worker enters an admitted recovery");
        };
        assert_eq!(recovery.get(), 1);
        let restarted = reply(&mut self.lifecycle).await;
        assert!(matches!(
            restarted.event(),
            FixedLifecycleEvent::Restarted {
                role: WorkerRole::Primary,
                ..
            }
        ));
        stopped.outcome
    }

    /// Restart `Primary` once under observation, then shut the supervisor down.
    async fn restart_once(&mut self, root: &ActorEndpoint<Management>) -> Restart {
        self.started().await;
        let issued = self.capability().await;
        let endpoint = issued.clone().interpret(&mut ProxyEndpoint);
        // Each observer waits in its own task, so each registers its own waker.
        let observers = Observed {
            proxy: [
                tokio::spawn(endpoint.termination()),
                tokio::spawn(endpoint.termination()),
            ],
            supervisor: tokio::spawn(root.termination()),
        };
        // The read gives the observer tasks their first poll before the failure.
        let before = self.generation(&issued).await;
        let attached = observers.glimpse();

        let failed = self.fail_and_restart(&issued).await;
        let after = self.generation(&issued).await;
        let reissued = self.capability().await;
        let across = observers.glimpse();

        admit(
            &self.capabilities,
            &self.supervisor,
            FixedCommand::shutdown(),
        )
        .await;
        let settled = observers.reports().await;
        Restart {
            issued,
            reissued,
            before,
            after,
            failed,
            attached,
            across,
            settled,
        }
    }
}

/// Retire the application and yield the failure assessment the runtime joined
/// for the supervisor's whole actor graph.
async fn subtree_failures(
    app: RunningApp,
    root: &ActorEndpoint<Management>,
) -> ActorFailureAssessment {
    let report = retired(app).await;
    let [supervisor] = report.actors() else {
        panic!("the application launched exactly the supervisor");
    };
    assert_eq!(supervisor.address(), root.address());
    assert!(matches!(
        supervisor.notifications(),
        ActorNotificationReceipts {
            termination: Ok(()),
            retirement: Ok(()),
        }
    ));
    let retirement = supervisor.retirement();
    assert_eq!(retirement.retirement(), RetirementAssessment::Established);
    retirement.failures()
}

/// Fail the worker of `Primary` once under a supervisor that replaces it, then shut down.
async fn restart_behind_one_proxy() -> Witnessed {
    let app = App::begin();
    let lifecycle = app.external::<Lifecycle>().expect("a lifecycle client");
    let mut diagnostics = app.external::<Inbox<_>>().expect("a diagnostic client");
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
    let app = app.open().await.expect("the application opens");
    let mut app = app.ready().await.expect("the application starts");
    let root = app
        .launch(supervisor.stop_on_shutdown())
        .await
        .expect("the supervisor launches");
    let mut clients = Clients {
        supervisor: root.established_recipient(),
        lifecycle,
        capabilities: app.external().expect("a capability client"),
        reads: app.external().expect("a worker client"),
    };
    let restart = clients.restart_once(&root).await;
    assert_drained(&mut clients.lifecycle).await;
    assert_drained(&mut diagnostics).await;
    let failures = subtree_failures(app, &root).await;
    Witnessed { restart, failures }
}

#[tokio::test(flavor = "current_thread")]
async fn the_recipient_issued_before_a_failure_reaches_the_replacement() {
    // One bound covers the scenario and the retirement that follows it.
    let Witnessed { restart, failures } = within(restart_behind_one_proxy()).await;
    assert_eq!(restart.before, WorkerGeneration(1));
    assert_eq!(restart.after, WorkerGeneration(2));
    assert_eq!(restart.reissued, restart.issued);
    // The first construction failed and the second stopped at shutdown.
    assert_eq!(restart.failed, Err(Crash::Failed));
    assert_eq!(failures, ActorFailureAssessment::FailuresFound);
}

#[tokio::test(flavor = "current_thread")]
async fn termination_observers_of_the_proxy_and_the_supervisor_outlive_a_restart() {
    let Witnessed { restart, .. } = within(restart_behind_one_proxy()).await;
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
