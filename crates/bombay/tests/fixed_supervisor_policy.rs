//! Live `Application` witnesses for `FixedSupervisor` recovery eligibility,
//! failure reaction and restart limit (SUP-04, SUP-05).

mod application_support;
#[path = "application_support/supervised_worker.rs"]
mod supervised_worker;
#[path = "application_support/templates.rs"]
mod templates;

use std::num::NonZeroUsize;
use std::time::Duration;

use application_support::current_thread_host;
use bombay::actors::ActorExt as _;
use bombay::behavior::{EstablishedRecipient, MessageProtocol, Never};
use bombay::composition::replies::ExactReplies;
use bombay::diagnostic::DiagnosticDisposition;
use bombay::lifecycle::ActorDrainPolicy;
use bombay::prelude::{Crash, Exit, MailAddr, StopOnShutdown};
use bombay::supervisor::roster::{
    self, CapabilityResult, FailureReaction, FixedCommand, FixedDiagnostic, FixedLifecycle,
    FixedLifecycleEvent, FixedSnapshot, MemberStatus, Recovery, RecoveryDenialReason,
    RecoveryPolicy, Strategy,
};
use bombay::worker::{
    ImmediateStartup, OrderedRoles, RestartLimit, RestartRelease, StartupLimit, WorkerSubmission,
};
use bombay::{ApplicationParts, ApplicationScope, ExternalActor, WorkOutcome, WorkerFactory};
use supervised_worker::{SupervisedWorker, WorkerCommand, WorkerGeneration};
use templates::{Inbox, admit, exchange, reply};

const BOUND: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Role {
    Primary,
    Secondary,
}

type Managed = StopOnShutdown<SupervisedWorker>;
type Command = FixedCommand<MailAddr, Role, SupervisedWorker, ExactReplies, ExactReplies>;
type Management = MessageProtocol<MailAddr, Command>;
type Lifecycle = Inbox<FixedLifecycle<Role, Managed, ImmediateStartup>>;
type Statuses = Inbox<FixedSnapshot<SupervisedWorker>>;
type Capabilities = Inbox<CapabilityResult<Role, SupervisedWorker>>;
type Reads = Inbox<WorkerGeneration>;
type Submission = WorkerSubmission<Managed, ImmediateStartup>;

bombay::topology! {
    supervisor_application {
        root { Proxy => proxy; }
        proxy { Worker => worker; }
        worker {}
    }
}

fn submission(generation: u32) -> Submission {
    WorkerSubmission::immediate(
        SupervisedWorker {
            generation: WorkerGeneration(generation),
        }
        .stop_on_shutdown(),
    )
}

/// Replacements number from 2, so a read names which construction answered.
fn replacements() -> WorkerFactory<
    Role,
    impl FnMut(&Role) -> Result<Submission, Never> + Send,
    Result<Submission, Never>,
> {
    let mut generation = 1;
    WorkerFactory::new(move |_: &Role| {
        generation += 1;
        Ok(submission(generation))
    })
}

fn roles() -> OrderedRoles<Role> {
    OrderedRoles::new(Role::Primary, [Role::Secondary]).expect("the two roles are distinct")
}

fn one_for_one(maximum: u32) -> RecoveryPolicy {
    RecoveryPolicy {
        strategy: Strategy::OneForOne,
        limit: RestartLimit::new(maximum, Duration::from_secs(30)),
        delay: RestartRelease::immediate(),
    }
}

/// One published lifecycle message without its capabilities.
#[derive(Debug, PartialEq)]
enum Published {
    Started(Role),
    Admitted(Role, u64, Result<Exit<MailAddr>, Crash>),
    Restarted(Role, u64),
    Ineligible(Role, Result<Exit<MailAddr>, Crash>),
    Retired(Role),
}

async fn published(lifecycle: &mut ExternalActor<Lifecycle>) -> Published {
    let message = tokio::time::timeout(BOUND, reply(lifecycle))
        .await
        .expect("the supervisor publishes its lifecycle");
    match message.event() {
        FixedLifecycleEvent::Started { role, .. } => Published::Started(*role),
        FixedLifecycleEvent::WorkerStoppedAfterAdmission {
            role,
            stopped,
            recovery,
        } => Published::Admitted(*role, recovery.get(), stopped.outcome),
        FixedLifecycleEvent::Restarted { role, recovery, .. } => {
            Published::Restarted(*role, recovery.get())
        }
        FixedLifecycleEvent::WorkerStoppedIneligible { role, stopped } => {
            Published::Ineligible(*role, stopped.outcome)
        }
        FixedLifecycleEvent::MemberRetired { role } => Published::Retired(*role),
        FixedLifecycleEvent::Unavailable { .. } => panic!("every command reaches a ready worker"),
    }
}

/// Both roles announce readiness once, in either order.
async fn started(lifecycle: &mut ExternalActor<Lifecycle>) {
    let first = published(lifecycle).await;
    let second = published(lifecycle).await;
    assert!(matches!(
        (first, second),
        (
            Published::Started(Role::Primary),
            Published::Started(Role::Secondary)
        ) | (
            Published::Started(Role::Secondary),
            Published::Started(Role::Primary)
        )
    ));
}

/// The external clients that address one running supervisor.
struct Clients {
    supervisor: EstablishedRecipient<Management>,
    capabilities: ExternalActor<Capabilities>,
    statuses: ExternalActor<Statuses>,
    reads: ExternalActor<Reads>,
}

impl Clients {
    async fn proxy(&mut self, role: Role) -> EstablishedRecipient<SupervisedWorker> {
        let command = FixedCommand::capability(role, self.capabilities.recipient());
        let answer = tokio::time::timeout(
            BOUND,
            exchange(&mut self.capabilities, &self.supervisor, command),
        )
        .await
        .expect("the supervisor answers a capability query");
        let CapabilityResult::Ready { proxy, .. } = answer else {
            panic!("the role is ready");
        };
        proxy
    }

    async fn command(&mut self, role: Role, command: WorkerCommand) {
        let proxy = self.proxy(role).await;
        admit(&self.reads, &proxy, command).await;
    }

    async fn generation(&mut self, role: Role) -> WorkerGeneration {
        let proxy = self.proxy(role).await;
        let command = WorkerCommand::Read(self.reads.recipient());
        admit(&self.reads, &proxy, command).await;
        // The worker answers, not the root, so `reply` does not apply.
        tokio::time::timeout(BOUND, self.reads.receive())
            .await
            .expect("the ready worker answers through its proxy")
            .expect("the worker client stays open")
            .message
    }

    async fn members(&mut self) -> Vec<MemberStatus<SupervisedWorker>> {
        let command = FixedCommand::status(self.statuses.recipient());
        tokio::time::timeout(
            BOUND,
            exchange(&mut self.statuses, &self.supervisor, command),
        )
        .await
        .expect("the supervisor answers a status query")
        .members
    }

    async fn shut_down(&mut self) {
        admit(&self.statuses, &self.supervisor, FixedCommand::shutdown()).await;
    }
}

/// Run `supervisor` as the application root while `scenario` drives it, and
/// require the work and its cleanup to complete.
macro_rules! supervised {
    ($scope:ident, $supervisor:expr, |$clients:ident| $scenario:block) => {{
        let outcome = current_thread_host()
            .block_on(
                $scope
                    .with_topology(
                        $supervisor.stop_on_shutdown(),
                        supervisor_application::Topology::new(),
                    )
                    .run_with(|application| async move {
                        let mut $clients = Clients {
                            supervisor: application.root().established_recipient(),
                            capabilities: application.external().expect("a capability client"),
                            statuses: application.external().expect("a status client"),
                            reads: application.external().expect("a worker client"),
                        };
                        $scenario
                        tokio::time::timeout(BOUND, application.termination())
                            .await
                            .expect("the supervisor terminates")
                    }),
            )
            .unwrap_or_else(|_| panic!("the application enters the Tokio host"));
        let ApplicationParts { disposition, .. } = outcome.into_parts();
        let WorkOutcome::Completed {
            output,
            cleanup: Ok(()),
        } = disposition
        else {
            panic!("the application completes its work and cleanup");
        };
        assert_eq!(output, Ok(Exit::Normal));
    }};
}

/// Stop `Primary` and require one admitted replacement that answers reads.
async fn stop_and_replace(
    clients: &mut Clients,
    lifecycle: &mut ExternalActor<Lifecycle>,
    command: WorkerCommand,
    outcome: Result<Exit<MailAddr>, Crash>,
) {
    clients.command(Role::Primary, command).await;
    assert_eq!(
        published(lifecycle).await,
        Published::Admitted(Role::Primary, 1, outcome)
    );
    assert_eq!(
        published(lifecycle).await,
        Published::Restarted(Role::Primary, 1)
    );
    assert_eq!(clients.generation(Role::Primary).await, WorkerGeneration(2));
    assert_eq!(
        clients.generation(Role::Secondary).await,
        WorkerGeneration(1)
    );
}

/// Stop `Primary` and require the role to stay empty beside its live sibling.
async fn stop_and_leave_empty(
    clients: &mut Clients,
    lifecycle: &mut ExternalActor<Lifecycle>,
    command: WorkerCommand,
    outcome: Result<Exit<MailAddr>, Crash>,
) {
    clients.command(Role::Primary, command).await;
    assert_eq!(
        published(lifecycle).await,
        Published::Ineligible(Role::Primary, outcome)
    );
    assert!(matches!(
        clients.members().await.as_slice(),
        [MemberStatus::Empty, MemberStatus::Ready { .. }]
    ));
    assert_eq!(
        clients.generation(Role::Secondary).await,
        WorkerGeneration(1)
    );
}

/// Build one supervisor under `$recovery`, run `$stop` on its `Primary`, shut down.
macro_rules! recovery_case {
    ($recovery:expr, $stop:ident, $command:expr, $outcome:expr) => {{
        let scope = ApplicationScope::new();
        let mut lifecycle = scope.external::<Lifecycle>().expect("a lifecycle client");
        let supervisor = roster::new(
            |_: &Role| submission(1),
            roles(),
            roster::Config {
                startup: StartupLimit::new(2).expect("both workers may start together"),
                recovery: $recovery,
                failure: FailureReaction::StopSupervisor,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::terminate(),
            },
        )
        .publish_lifecycle(lifecycle.recipient())
        .build()
        .unwrap_or_else(|_| panic!("both workers are prepared"));
        supervised!(scope, supervisor, |clients| {
            started(&mut lifecycle).await;
            $stop(&mut clients, &mut lifecycle, $command, $outcome).await;
            clients.shut_down().await;
        });
    }};
}

#[test]
fn transient_recovery_leaves_a_normally_stopped_role_empty() {
    recovery_case!(
        Recovery::transient(replacements(), one_for_one(1)),
        stop_and_leave_empty,
        WorkerCommand::Stop,
        Ok(Exit::Normal)
    );
}

#[test]
fn transient_recovery_replaces_a_failed_worker() {
    recovery_case!(
        Recovery::transient(replacements(), one_for_one(1)),
        stop_and_replace,
        WorkerCommand::Fail,
        Err(Crash::Failed)
    );
}

#[test]
fn temporary_recovery_leaves_a_normally_stopped_role_empty() {
    recovery_case!(
        Recovery::temporary(),
        stop_and_leave_empty,
        WorkerCommand::Stop,
        Ok(Exit::Normal)
    );
}

#[test]
fn temporary_recovery_leaves_a_failed_role_empty() {
    recovery_case!(
        Recovery::temporary(),
        stop_and_leave_empty,
        WorkerCommand::Fail,
        Err(Crash::Failed)
    );
}

/// Fail `Primary` until its restart limit refuses, then check the reaction.
fn exhaust(maximum: u32, reaction: FailureReaction) {
    let scope = ApplicationScope::new();
    let mut lifecycle = scope.external::<Lifecycle>().expect("a lifecycle client");
    let mut diagnostics = scope
        .external::<MessageProtocol<MailAddr, _>>()
        .expect("a diagnostic client");
    let supervisor = roster::new(
        |_: &Role| submission(1),
        roles(),
        roster::Config {
            startup: StartupLimit::new(2).expect("both workers may start together"),
            recovery: Recovery::permanent(replacements(), one_for_one(maximum)),
            failure: reaction,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(diagnostics.recipient()),
        },
    )
    .publish_lifecycle(lifecycle.recipient())
    .build()
    .unwrap_or_else(|_| panic!("both workers are prepared"));
    supervised!(scope, supervisor, |clients| {
        started(&mut lifecycle).await;
        for recovery in 1..=maximum {
            clients.command(Role::Primary, WorkerCommand::Fail).await;
            let recovery = u64::from(recovery);
            assert_eq!(
                published(&mut lifecycle).await,
                Published::Admitted(Role::Primary, recovery, Err(Crash::Failed))
            );
            assert_eq!(
                published(&mut lifecycle).await,
                Published::Restarted(Role::Primary, recovery)
            );
        }
        assert_eq!(
            clients.generation(Role::Primary).await,
            WorkerGeneration(maximum + 1)
        );

        clients.command(Role::Primary, WorkerCommand::Fail).await;
        let diagnostic = tokio::time::timeout(BOUND, reply(&mut diagnostics))
            .await
            .expect("the refused recovery is reported");
        let FixedDiagnostic::RecoveryDenied(denied) = diagnostic else {
            panic!("the restart limit refuses the recovery");
        };
        assert_eq!(denied.role(), &Role::Primary);
        assert_eq!(denied.stopped().outcome, Err(Crash::Failed));
        assert_eq!(
            denied.reason(),
            &RecoveryDenialReason::RestartLimitReached {
                active: maximum,
                requested: NonZeroUsize::MIN,
                maximum,
            }
        );

        match reaction {
            FailureReaction::RetireMember => {
                assert_eq!(
                    published(&mut lifecycle).await,
                    Published::Retired(Role::Primary)
                );
                assert!(matches!(
                    clients.members().await.as_slice(),
                    [MemberStatus::Retired, MemberStatus::Ready { .. }]
                ));
                assert_eq!(
                    clients.generation(Role::Secondary).await,
                    WorkerGeneration(1)
                );
                clients.shut_down().await;
            }
            // The supervisor must terminate without being asked to.
            FailureReaction::StopSupervisor => {}
        }
    });
}

#[test]
fn a_zero_restart_limit_retires_the_member_at_its_first_failure() {
    exhaust(0, FailureReaction::RetireMember);
}

#[test]
fn an_exhausted_limit_retires_only_the_failed_member() {
    exhaust(1, FailureReaction::RetireMember);
}

#[test]
fn every_restart_inside_the_limit_is_admitted() {
    exhaust(2, FailureReaction::RetireMember);
}

#[test]
fn an_exhausted_limit_stops_the_supervisor_when_selected() {
    exhaust(1, FailureReaction::StopSupervisor);
}
