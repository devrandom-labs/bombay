//! Live `Application` witnesses for `FixedSupervisor` recovery eligibility,
//! failure reaction, restart limit, backoff, failed replacements and shutdown
//! during recovery (SUP-04, SUP-05, SUP-06, SUP-09).

mod application_support;
#[path = "application_support/supervised_worker.rs"]
mod supervised_worker;
#[path = "application_support/templates.rs"]
mod templates;

use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use application_support::current_thread_host;
use bombay::actors::ActorExt as _;
use bombay::behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, BehaviorSettlements,
    EstablishedDelivery, EstablishedRecipient, EventLayer, InitializationTurn, ItemSettlement,
    MessageProtocol, Never, Protocol, SendEffects as _, SendLayer, SettledItem, Step,
    delegate_transition, initialize,
};
use bombay::composition::replies::ExactReplies;
use bombay::diagnostic::DiagnosticDisposition;
use bombay::lifecycle::ActorDrainPolicy;
use bombay::prelude::{
    ActorRetirement, Completion, Crash, Exit, MailAddr, RootRetirement, StopOnShutdown,
};
use bombay::proxy::{ProxyDrain, ProxyOutcome, ReplacementOutcome, WorkerStartResult};
use bombay::supervisor::roster::{
    self, CapabilityResult, FailureReaction, FixedCommand, FixedDiagnostic, FixedLifecycle,
    FixedLifecycleEvent, FixedSnapshot, FixedSupervisor, FixedSupervisorEvent, MemberStatus,
    Recovery, RecoveryDenialReason, RecoveryPolicy, Strategy,
};
use bombay::worker::{OrderedRoles, RestartLimit, RestartRelease, StartupLimit, WorkerSubmission};
use bombay::{
    ActorNotificationReceipts, ApplicationParts, ApplicationScope, ExternalActor,
    RetirementOutcome, WorkOutcome, WorkerFactory,
};
use supervised_worker::{
    Activation, ActivationDecision, HeldActivation, Initialization, SupervisedWorker,
    WorkerCommand, WorkerGeneration,
};
use templates::{Inbox, Route, admit, assert_drained, assert_pending, exchange, reply};
use tokio::sync::oneshot;

const BOUND: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Role {
    Primary,
    Secondary,
}

type Managed = StopOnShutdown<SupervisedWorker>;
type Command = FixedCommand<MailAddr, Role, SupervisedWorker, ExactReplies, ExactReplies>;
type Management = MessageProtocol<MailAddr, Command>;
type Lifecycle = Inbox<FixedLifecycle<Role, Managed, Activation>>;
type Statuses = Inbox<FixedSnapshot<SupervisedWorker>>;
type Capabilities = Inbox<CapabilityResult<Role, SupervisedWorker>>;
type Reads = Inbox<WorkerGeneration>;
type Submission = WorkerSubmission<Managed, Activation>;

bombay::topology! {
    supervisor_application {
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
        }
        .stop_on_shutdown(),
        activation,
    )
}

fn submission(generation: u32) -> Submission {
    scripted(generation, Initialization::Succeeds, Activation::Ready)
}

/// One scripted replacement; the witnesses that use it admit no second recovery.
fn single_replacement(
    initialization: Initialization,
    activation: Activation,
) -> WorkerFactory<
    Role,
    impl FnMut(&Role) -> Result<Submission, Never> + Send,
    Result<Submission, Never>,
> {
    let mut activation = Some(activation);
    WorkerFactory::new(move |_: &Role| {
        let activation = activation.take().expect("one replacement is prepared");
        Ok(scripted(2, initialization, activation))
    })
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
    delayed(maximum, RestartRelease::immediate())
}

fn delayed(maximum: u32, delay: RestartRelease) -> RecoveryPolicy {
    RecoveryPolicy {
        strategy: Strategy::OneForOne,
        limit: RestartLimit::new(maximum, Duration::from_secs(30)),
        delay,
    }
}

fn backoff(delay: Duration) -> RestartRelease {
    RestartRelease::constant(delay).expect("the backoff is positive")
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
    let message = reply(lifecycle).await;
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
        let answer = exchange(&mut self.capabilities, &self.supervisor, command).await;
        let CapabilityResult::Ready { role: ready, proxy } = answer else {
            panic!("the role is ready");
        };
        assert_eq!(ready, role);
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
        self.reads
            .receive()
            .await
            .expect("the ready worker answers through its proxy")
            .message
    }

    async fn members(&mut self) -> Vec<MemberStatus<SupervisedWorker>> {
        let command = FixedCommand::status(self.statuses.recipient());
        exchange(&mut self.statuses, &self.supervisor, command)
            .await
            .members
    }

    async fn shut_down(&mut self) {
        admit(&self.statuses, &self.supervisor, FixedCommand::shutdown()).await;
    }
}

/// How one retained actor ended. Owner cancellation is not an accepted ending.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Ending {
    Stopped,
    Failed,
}

fn ending<Behaving, Descendant, Failures>(
    retirement: &ActorRetirement<Behaving, Descendant, Failures>,
) -> Ending
where
    Behaving: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
{
    let ActorRetirement::Retained { custody, outcome } = retirement else {
        panic!("every actor returns its custody");
    };
    assert!(custody.capability_failures.is_empty());
    assert!(custody.unread_owner_cancellation.is_none());
    match outcome {
        RetirementOutcome::Completed {
            completion: Completion::Stopped,
            ..
        } => Ending::Stopped,
        RetirementOutcome::BehaviorFailed { .. } => Ending::Failed,
        _ => panic!("every actor stops or fails by its own transition"),
    }
}

/// Run `supervisor` as the application root while `scenario` drives it. Require
/// completed work and cleanup, no unread publication in `$drained`, and a
/// drained actor graph. Yields each proxy's worker endings in role order.
macro_rules! supervised {
    ($scope:ident, $supervisor:expr, drains [$($drained:ident),+], |$clients:ident| $scenario:block) => {{
        let run = $scope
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
                let termination = application.termination().await;
                $(assert_drained(&mut $drained).await;)+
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
            panic!("the supervisor returns its custody");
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

/// Stop `Primary` and require one admitted replacement that answers reads.
async fn stop_and_replace(
    clients: &mut Clients,
    lifecycle: &mut ExternalActor<Lifecycle>,
    command: WorkerCommand,
    outcome: Result<Exit<MailAddr>, Crash>,
) {
    clients.command(Role::Primary, command).await;
    let admitted = published(lifecycle).await;
    assert_eq!(admitted, Published::Admitted(Role::Primary, 1, outcome));
    let restarted = published(lifecycle).await;
    assert_eq!(restarted, Published::Restarted(Role::Primary, 1));
    let replacement = clients.generation(Role::Primary).await;
    assert_eq!(replacement, WorkerGeneration(2));
    let sibling = clients.generation(Role::Secondary).await;
    assert_eq!(sibling, WorkerGeneration(1));
}

/// Stop `Primary` and require the role to stay empty beside its live sibling.
async fn stop_and_leave_empty(
    clients: &mut Clients,
    lifecycle: &mut ExternalActor<Lifecycle>,
    command: WorkerCommand,
    outcome: Result<Exit<MailAddr>, Crash>,
) {
    clients.command(Role::Primary, command).await;
    let ineligible = published(lifecycle).await;
    assert_eq!(ineligible, Published::Ineligible(Role::Primary, outcome));
    let members = clients.members().await;
    assert!(matches!(
        members.as_slice(),
        [MemberStatus::Empty, MemberStatus::Ready { .. }]
    ));
    let sibling = clients.generation(Role::Secondary).await;
    assert_eq!(sibling, WorkerGeneration(1));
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
        supervised!(scope, supervisor, drains[lifecycle], |clients| {
            started(&mut lifecycle).await;
            $stop(&mut clients, &mut lifecycle, $command, $outcome).await;
            clients.shut_down().await;
        })
    }};
}

#[test]
fn transient_recovery_leaves_a_normally_stopped_role_empty() {
    let workers = recovery_case!(
        Recovery::transient(replacements(), one_for_one(1)),
        stop_and_leave_empty,
        WorkerCommand::Stop,
        Ok(Exit::Normal)
    );
    assert_eq!(workers, [vec![Ending::Stopped], vec![Ending::Stopped]]);
}

#[test]
fn transient_recovery_replaces_a_failed_worker() {
    let workers = recovery_case!(
        Recovery::transient(replacements(), one_for_one(1)),
        stop_and_replace,
        WorkerCommand::Fail,
        Err(Crash::Failed)
    );
    assert_eq!(
        workers,
        [vec![Ending::Failed, Ending::Stopped], vec![Ending::Stopped]]
    );
}

#[test]
fn temporary_recovery_leaves_a_normally_stopped_role_empty() {
    let workers = recovery_case!(
        Recovery::temporary(),
        stop_and_leave_empty,
        WorkerCommand::Stop,
        Ok(Exit::Normal)
    );
    assert_eq!(workers, [vec![Ending::Stopped], vec![Ending::Stopped]]);
}

#[test]
fn temporary_recovery_leaves_a_failed_role_empty() {
    let workers = recovery_case!(
        Recovery::temporary(),
        stop_and_leave_empty,
        WorkerCommand::Fail,
        Err(Crash::Failed)
    );
    assert_eq!(workers, [vec![Ending::Failed], vec![Ending::Stopped]]);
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
    let workers = supervised!(
        scope,
        supervisor,
        drains[lifecycle, diagnostics],
        |clients| {
            started(&mut lifecycle).await;
            for recovery in 1..=maximum {
                clients.command(Role::Primary, WorkerCommand::Fail).await;
                let recovery = u64::from(recovery);
                let admitted = published(&mut lifecycle).await;
                assert_eq!(
                    admitted,
                    Published::Admitted(Role::Primary, recovery, Err(Crash::Failed))
                );
                let restarted = published(&mut lifecycle).await;
                assert_eq!(restarted, Published::Restarted(Role::Primary, recovery));
            }
            let latest = clients.generation(Role::Primary).await;
            assert_eq!(latest, WorkerGeneration(maximum + 1));

            clients.command(Role::Primary, WorkerCommand::Fail).await;
            let diagnostic = reply(&mut diagnostics).await;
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
                    let retired = published(&mut lifecycle).await;
                    assert_eq!(retired, Published::Retired(Role::Primary));
                    let members = clients.members().await;
                    assert!(matches!(
                        members.as_slice(),
                        [MemberStatus::Retired, MemberStatus::Ready { .. }]
                    ));
                    let sibling = clients.generation(Role::Secondary).await;
                    assert_eq!(sibling, WorkerGeneration(1));
                    clients.shut_down().await;
                }
                // The supervisor must drain and terminate without being asked to.
                FailureReaction::StopSupervisor => {}
            }
        }
    );
    // The original and every admitted replacement failed; the sibling drained.
    let failed = (0..=maximum).map(|_| Ending::Failed).collect::<Vec<_>>();
    assert_eq!(workers, [failed, vec![Ending::Stopped]]);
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

/// Build a supervisor that retires a failed member and reports diagnostics.
macro_rules! retiring_supervisor {
    ($source:expr, $policy:expr, $lifecycle:ident, $diagnostics:ident) => {
        roster::new(
            |_: &Role| submission(1),
            roles(),
            roster::Config {
                startup: StartupLimit::new(2).expect("both workers may start together"),
                recovery: Recovery::permanent($source, $policy),
                failure: FailureReaction::RetireMember,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::deliver_to($diagnostics.recipient()),
            },
        )
        .publish_lifecycle($lifecycle.recipient())
        .build()
        .unwrap_or_else(|_| panic!("both workers are prepared"))
    };
}

/// Fail `Primary` and require the publication of its one admitted recovery.
async fn fail_primary(clients: &mut Clients, lifecycle: &mut ExternalActor<Lifecycle>) {
    clients.command(Role::Primary, WorkerCommand::Fail).await;
    let admitted = published(lifecycle).await;
    assert_eq!(
        admitted,
        Published::Admitted(Role::Primary, 1, Err(Crash::Failed))
    );
}

type Preparation = fn(&Role) -> Result<Submission, Never>;
type Source = WorkerFactory<Role, Preparation, Result<Submission, Never>>;
type Diagnostics =
    Inbox<FixedDiagnostic<Role, Managed, Activation, Source, ExactReplies, ExactReplies>>;
type Supervisor = FixedSupervisor<
    Role,
    Managed,
    Activation,
    Source,
    EstablishedRecipient<Diagnostics>,
    EstablishedRecipient<Lifecycle>,
    ExactReplies,
    ExactReplies,
>;

fn second_generation() -> Source {
    let preparation: Preparation = |_| Ok(submission(2));
    WorkerFactory::new(preparation)
}

/// How often the supervisor receives one elapsed restart timer.
#[derive(Clone, Copy)]
enum ElapsedDelivery {
    Once,
    Twice,
}

/// What the supervisor did with its restart timer.
#[derive(Debug, PartialEq)]
enum TimerNotice {
    Scheduled,
    ElapsedReleasingReplacement,
    ElapsedReleasingNothing,
}

type Notices = Inbox<TimerNotice>;
type TimedSends = SendLayer<Vec<EstablishedDelivery<Notices>>, <Supervisor as Behavior>::Sends>;

/// The supervisor under test, reporting its restart timer to the test.
struct Timed {
    supervisor: Supervisor,
    delivery: ElapsedDelivery,
    notices: Route<TimerNotice>,
}

/// Require that a replayed timer requested only a diagnostic, and add it to `released`.
fn absorb_replay(
    released: &mut <Supervisor as Behavior>::Sends,
    Actions {
        sends,
        creates,
        become_,
    }: Actions<
        MailAddr,
        <Supervisor as Behavior>::Ph,
        <Supervisor as Behavior>::Sends,
        <Supervisor as Behavior>::Birth,
    >,
) {
    assert!(creates.is_empty());
    assert!(matches!(become_, Step::Continue));
    assert!(sends.proxy_observations.is_empty());
    assert!(sends.worker_preparations.is_empty());
    assert!(sends.proxy_operations.is_empty());
    assert!(sends.restart_schedules.is_empty());
    assert!(sends.lifecycle.is_empty());
    assert!(sends.status_replies.is_empty());
    assert!(sends.capability_replies.is_empty());
    released.diagnostics.append(sends.diagnostics);
}

impl BehaviorBase for Timed {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for Timed {
    type Protocol = <Supervisor as Behavior>::Protocol;
    // The empty owned lane is what lets `SendLayer` add the notice lane.
    type Event = EventLayer<Never, <Supervisor as Behavior>::Event>;
    type Sends = TimedSends;
    type Ph = <Supervisor as Behavior>::Ph;
    type Error = <Supervisor as Behavior>::Error;
    type Birth = <Supervisor as Behavior>::Birth;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        initialize(&mut self.supervisor)
            .map(|actions| actions.map_sends(|inner| SendLayer::new(Vec::new(), inner)))
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let event = match event {
            EventLayer::Inner(event) => event,
            EventLayer::Owned(never) => match never {},
        };
        let (actions, notice) = match event {
            FixedSupervisorEvent::RestartScheduleSettled(
                input @ SettledItem::Attempted(ItemSettlement::Accepted(_)),
            ) => {
                let actions = delegate_transition(
                    &mut self.supervisor,
                    FixedSupervisorEvent::RestartScheduleSettled(input),
                )?;
                (actions, Some(TimerNotice::Scheduled))
            }
            FixedSupervisorEvent::RestartElapsed(elapsed) => {
                let mut released = delegate_transition(
                    &mut self.supervisor,
                    FixedSupervisorEvent::RestartElapsed(elapsed),
                )?;
                let notice = if released.sends.proxy_operations.is_empty() {
                    TimerNotice::ElapsedReleasingNothing
                } else {
                    TimerNotice::ElapsedReleasingReplacement
                };
                if let ElapsedDelivery::Twice = self.delivery {
                    let replayed = delegate_transition(
                        &mut self.supervisor,
                        FixedSupervisorEvent::RestartElapsed(elapsed),
                    )?;
                    absorb_replay(&mut released.sends, replayed);
                }
                (released, Some(notice))
            }
            event => (delegate_transition(&mut self.supervisor, event)?, None),
        };
        let notices = notice
            .map(|notice| EstablishedDelivery::new(self.notices.clone(), notice))
            .into_iter()
            .collect();
        Ok(actions.map_sends(|inner| SendLayer::new(notices, inner)))
    }
}

#[test]
fn a_backoff_delays_the_replacement_while_the_sibling_serves() {
    const DELAY: Duration = Duration::from_millis(500);
    let scope = ApplicationScope::new();
    let mut lifecycle = scope.external::<Lifecycle>().expect("a lifecycle client");
    let mut diagnostics = scope
        .external::<Diagnostics>()
        .expect("a diagnostic client");
    let mut timer = scope.external::<Notices>().expect("a timer client");
    let supervisor = Timed {
        supervisor: retiring_supervisor!(
            second_generation(),
            delayed(1, backoff(DELAY)),
            lifecycle,
            diagnostics
        ),
        delivery: ElapsedDelivery::Once,
        notices: timer.recipient(),
    };
    let workers = supervised!(
        scope,
        supervisor,
        drains[lifecycle, diagnostics, timer],
        |clients| {
            started(&mut lifecycle).await;
            // Taken before the failure, so it can only overstate the wait it bounds.
            let failing = Instant::now();
            clients.command(Role::Primary, WorkerCommand::Fail).await;
            assert_eq!(reply(&mut timer).await, TimerNotice::Scheduled);
            let sibling = clients.generation(Role::Secondary).await;
            assert_eq!(sibling, WorkerGeneration(1));
            let members = clients.members().await;
            assert!(matches!(
                members.as_slice(),
                [MemberStatus::Recovering, MemberStatus::Ready { .. }]
            ));
            assert_pending(&mut lifecycle).await;
            let elapsed = reply(&mut timer).await;
            assert_eq!(elapsed, TimerNotice::ElapsedReleasingReplacement);
            let admitted = published(&mut lifecycle).await;
            assert!(failing.elapsed() >= DELAY);
            assert_eq!(
                admitted,
                Published::Admitted(Role::Primary, 1, Err(Crash::Failed))
            );
            let restarted = published(&mut lifecycle).await;
            assert_eq!(restarted, Published::Restarted(Role::Primary, 1));
            let replacement = clients.generation(Role::Primary).await;
            assert_eq!(replacement, WorkerGeneration(2));
            clients.shut_down().await;
        }
    );
    assert_eq!(
        workers,
        [vec![Ending::Failed, Ending::Stopped], vec![Ending::Stopped]]
    );
}

/// `TimerElapsed` documents that timer wrappers ignore a duplicate delivery.
/// The supervisor reports it as unexpected input and releases nothing twice.
#[test]
fn a_replayed_restart_timer_is_unexpected_input_and_replaces_once() {
    let scope = ApplicationScope::new();
    let mut lifecycle = scope.external::<Lifecycle>().expect("a lifecycle client");
    let mut diagnostics = scope
        .external::<Diagnostics>()
        .expect("a diagnostic client");
    let mut timer = scope.external::<Notices>().expect("a timer client");
    let supervisor = Timed {
        supervisor: retiring_supervisor!(
            second_generation(),
            delayed(1, backoff(Duration::from_millis(20))),
            lifecycle,
            diagnostics
        ),
        delivery: ElapsedDelivery::Twice,
        notices: timer.recipient(),
    };
    let workers = supervised!(
        scope,
        supervisor,
        drains[lifecycle, diagnostics, timer],
        |clients| {
            started(&mut lifecycle).await;
            fail_primary(&mut clients, &mut lifecycle).await;
            assert_eq!(reply(&mut timer).await, TimerNotice::Scheduled);
            let elapsed = reply(&mut timer).await;
            assert_eq!(elapsed, TimerNotice::ElapsedReleasingReplacement);
            let diagnostic = reply(&mut diagnostics).await;
            assert!(matches!(
                diagnostic,
                FixedDiagnostic::UnexpectedInput {
                    input: FixedSupervisorEvent::RestartElapsed(_)
                }
            ));
            let restarted = published(&mut lifecycle).await;
            assert_eq!(restarted, Published::Restarted(Role::Primary, 1));
            let replacement = clients.generation(Role::Primary).await;
            assert_eq!(replacement, WorkerGeneration(2));
            clients.shut_down().await;
        }
    );
    assert_eq!(
        workers,
        [vec![Ending::Failed, Ending::Stopped], vec![Ending::Stopped]]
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

/// Fail `Primary` into a replacement that never becomes ready, require the
/// `expected` refusal and a retired role, and yield the worker endings.
fn replacement_that_never_starts(
    initialization: Initialization,
    activation: Activation,
    expected: Refusal,
) -> Vec<Vec<Ending>> {
    let scope = ApplicationScope::new();
    let mut lifecycle = scope.external::<Lifecycle>().expect("a lifecycle client");
    let mut diagnostics = scope
        .external::<MessageProtocol<MailAddr, _>>()
        .expect("a diagnostic client");
    let supervisor = retiring_supervisor!(
        single_replacement(initialization, activation),
        one_for_one(1),
        lifecycle,
        diagnostics
    );
    supervised!(
        scope,
        supervisor,
        drains[lifecycle, diagnostics],
        |clients| {
            started(&mut lifecycle).await;
            fail_primary(&mut clients, &mut lifecycle).await;
            let diagnostic = reply(&mut diagnostics).await;
            let FixedDiagnostic::ProxyOutcomeFailed(failure) = diagnostic else {
                panic!("the replacement reports why it is not ready");
            };
            assert_eq!(failure.role(), &Role::Primary);
            let ProxyOutcome::Replacement {
                outcome: ReplacementOutcome::Resolved { result, .. },
            } = failure.outcome()
            else {
                panic!("the replacement start resolves");
            };
            let refusal = match result {
                // The rejection's variants are not nameable downstream
                // (bombay-behavior#139).
                WorkerStartResult::CreationRejected { stopped: None, .. } => Some(Refusal::Creation),
                WorkerStartResult::Unavailable {
                    drain: ProxyDrain::StartupRejected { .. },
                    ..
                } => Some(Refusal::Startup),
                _ => None,
            };
            assert_eq!(refusal, Some(expected));
            let retired = published(&mut lifecycle).await;
            assert_eq!(retired, Published::Retired(Role::Primary));
            let members = clients.members().await;
            assert!(matches!(
                members.as_slice(),
                [MemberStatus::Retired, MemberStatus::Ready { .. }]
            ));
            let sibling = clients.generation(Role::Secondary).await;
            assert_eq!(sibling, WorkerGeneration(1));
            clients.shut_down().await;
        }
    )
}

#[test]
fn a_replacement_failing_in_init_leaves_no_active_member() {
    let workers =
        replacement_that_never_starts(Initialization::Fails, Activation::Ready, Refusal::Creation);
    assert_eq!(workers, [vec![Ending::Failed], vec![Ending::Stopped]]);
}

#[test]
fn a_replacement_rejected_by_its_startup_plan_leaves_no_active_member() {
    let workers = replacement_that_never_starts(
        Initialization::Succeeds,
        Activation::Rejected,
        Refusal::Startup,
    );
    assert_eq!(
        workers,
        [vec![Ending::Failed, Ending::Stopped], vec![Ending::Stopped]]
    );
}

/// The backoff outlasts `BOUND`, so a drain that waited for it would time out.
#[test]
fn shutdown_during_a_backoff_drains_without_waiting_for_the_timer() {
    let scope = ApplicationScope::new();
    let mut lifecycle = scope.external::<Lifecycle>().expect("a lifecycle client");
    let mut diagnostics = scope
        .external::<MessageProtocol<MailAddr, _>>()
        .expect("a diagnostic client");
    let mut timer = scope.external::<Notices>().expect("a timer client");
    let supervisor = Timed {
        supervisor: retiring_supervisor!(
            second_generation(),
            delayed(1, backoff(BOUND.saturating_mul(2))),
            lifecycle,
            diagnostics
        ),
        delivery: ElapsedDelivery::Once,
        notices: timer.recipient(),
    };
    let workers = supervised!(
        scope,
        supervisor,
        drains[lifecycle, diagnostics, timer],
        |clients| {
            started(&mut lifecycle).await;
            clients.command(Role::Primary, WorkerCommand::Fail).await;
            assert_eq!(reply(&mut timer).await, TimerNotice::Scheduled);
            clients.shut_down().await;
        }
    );
    assert_eq!(workers, [vec![Ending::Failed], vec![Ending::Stopped]]);
}

/// A held activation and the two ends the test keeps.
struct Held {
    activation: Activation,
    reached: oneshot::Receiver<()>,
    decision: oneshot::Sender<ActivationDecision>,
}

fn held() -> Held {
    let (reached_sender, reached) = oneshot::channel();
    let (decision, decision_receiver) = oneshot::channel();
    Held {
        activation: Activation::Held(HeldActivation {
            reached: reached_sender,
            decision: decision_receiver,
        }),
        reached,
        decision,
    }
}

#[test]
#[ignore = "devrandom-labs/bombay-behavior#137: the proxy stops without a replacement outcome, so the drain never ends"]
fn shutdown_during_a_replacement_activation_drains_the_replacement() {
    let Held {
        activation,
        reached,
        decision,
    } = held();
    let scope = ApplicationScope::new();
    let mut lifecycle = scope.external::<Lifecycle>().expect("a lifecycle client");
    let mut diagnostics = scope
        .external::<MessageProtocol<MailAddr, _>>()
        .expect("a diagnostic client");
    let supervisor = retiring_supervisor!(
        single_replacement(Initialization::Succeeds, activation),
        one_for_one(1),
        lifecycle,
        diagnostics
    );
    let workers = supervised!(
        scope,
        supervisor,
        drains[lifecycle, diagnostics],
        |clients| {
            started(&mut lifecycle).await;
            clients.command(Role::Primary, WorkerCommand::Fail).await;
            reached.await.expect("the replacement is activating");
            clients.shut_down().await;
            // Answered after the shutdown command, so the release cannot overtake it.
            clients.members().await;
            decision
                .send(ActivationDecision::Ready)
                .unwrap_or_else(|_| panic!("the activation is still held"));
        }
    );
    assert_eq!(
        workers,
        [vec![Ending::Failed, Ending::Stopped], vec![Ending::Stopped]]
    );
}

/// A drain held open by the sibling's activation outlasts the primary's backoff,
/// so the restart timer elapses after shutdown has begun.
#[test]
#[ignore = "devrandom-labs/bombay-behavior#138: shutdown leaves the waiting restart timer, then rejects its delivery"]
fn a_restart_timer_elapsing_during_a_drain_is_not_unexpected_input() {
    const DELAY: Duration = Duration::from_millis(500);
    let Held {
        activation,
        reached,
        decision,
    } = held();
    let scope = ApplicationScope::new();
    let mut lifecycle = scope.external::<Lifecycle>().expect("a lifecycle client");
    let mut diagnostics = scope
        .external::<MessageProtocol<MailAddr, _>>()
        .expect("a diagnostic client");
    let mut secondary = Some(activation);
    let mut timer = scope.external::<Notices>().expect("a timer client");
    let supervisor = roster::new(
        move |role: &Role| match role {
            Role::Primary => submission(1),
            Role::Secondary => scripted(
                1,
                Initialization::Succeeds,
                secondary.take().expect("one sibling is prepared"),
            ),
        },
        roles(),
        roster::Config {
            startup: StartupLimit::new(2).expect("both workers may start together"),
            recovery: Recovery::permanent(second_generation(), delayed(1, backoff(DELAY))),
            failure: FailureReaction::RetireMember,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(diagnostics.recipient()),
        },
    )
    .publish_lifecycle(lifecycle.recipient())
    .build()
    .unwrap_or_else(|_| panic!("both workers are prepared"));
    let supervisor = Timed {
        supervisor,
        delivery: ElapsedDelivery::Once,
        notices: timer.recipient(),
    };
    let workers = supervised!(
        scope,
        supervisor,
        drains[lifecycle, diagnostics, timer],
        |clients| {
            let first = published(&mut lifecycle).await;
            assert_eq!(first, Published::Started(Role::Primary));
            reached.await.expect("the sibling is activating");
            clients.command(Role::Primary, WorkerCommand::Fail).await;
            assert_eq!(reply(&mut timer).await, TimerNotice::Scheduled);
            clients.shut_down().await;
            // A delivery before shutdown would release the replacement.
            let elapsed = reply(&mut timer).await;
            assert_eq!(elapsed, TimerNotice::ElapsedReleasingNothing);
            decision
                .send(ActivationDecision::Ready)
                .unwrap_or_else(|_| panic!("the activation is still held"));
        }
    );
    assert_eq!(workers, [vec![Ending::Failed], vec![Ending::Stopped]]);
}
