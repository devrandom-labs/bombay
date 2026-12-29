//! Live `App` witnesses for coordinated fixed-supervisor recovery: replacement
//! roles prepare in declaration order, a rejected role stops the supervisor,
//! and a joined retirement waits for the preparation its supervisor owns.

mod application_support;
use application_support::{retired, retired_clean, within};
use core::convert::Infallible;
use core::future::Future;
use core::task::{Context, Waker};
use core::time::Duration;
use std::sync::{Arc, Mutex, PoisonError};

use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::supervisor::roster::{
    self, CapabilityResult, FailureReaction, FixedCommand, FixedSupervisor, Recovery,
    RecoveryPolicy, Strategy,
};
use behavior_actors::worker::{
    OrderedRoles, RestartLimit, RestartRelease, StartupLimit, StartupPlan, WorkerSource,
    WorkerSubmission,
};
use behavior_actors::{Exit, ShutdownRequested, StopOnShutdown};
use bombay::actors::ActorExt as _;
use bombay::behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, Births, ChildCreationOutcome,
    CreateChild, CreationEvent, CreationSequence, CreationSettlement, Creations, EstablishedActor,
    EstablishedDelivery, EstablishedRecipient, Here, Ingress, InitializationTurn,
    InterpretEstablished, InterpretInstalledActor, ItemSettlement, MessageProtocol, Never,
    Protocol, SettledItem,
};
use bombay::composition::replies::ExactReplies;
use bombay::prelude::MailAddr;
use bombay::{
    ActorEndpoint, ActorFailureAssessment, ActorNotificationReceipts, App, ExternalActor,
    InstalledActor, RetirementAssessment, RunningApp, ShutdownError, ShutdownReport,
    WorkerPreparationSource, WorkerPreparationStart,
};
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::JoinHandle;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkerRole {
    Primary,
    Secondary,
}

enum WorkerCommand {
    Stop,
}

struct Worker;

#[bombay::actor]
impl Worker {
    fn receive(&mut self, message: WorkerCommand) -> BehaviorActed<Self> {
        match message {
            WorkerCommand::Stop => Ok(Actions::stop()),
        }
    }
}

type ManagedWorker = StopOnShutdown<Worker>;

struct ActivationNotice {
    role: WorkerRole,
    activated: mpsc::Sender<WorkerRole>,
}

impl StartupPlan for ActivationNotice {
    type Ready = ();
    type Rejection = Never;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Defer trait-port work and owned inputs until the future is polled."
    )]
    async fn start(self) -> Result<Self::Ready, Self::Rejection> {
        self.activated
            .try_send(self.role)
            .unwrap_or_else(|_| panic!("the application observes each activation"));
        Ok(())
    }
}

struct Workshop {
    prepared: Arc<Mutex<Vec<WorkerRole>>>,
    activated: mpsc::Sender<WorkerRole>,
    policy: PreparationPolicy,
    preparation: Option<PreparationRelease>,
}

struct PreparationRelease {
    reached: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
    resource: OwnedSemaphorePermit,
}

#[derive(Clone, Copy)]
enum PreparationPolicy {
    SubmitBoth,
    RejectSecondary,
}

#[derive(Debug, Eq, PartialEq)]
enum WorkshopRejection {
    WorkerUnavailable,
}

impl WorkerSource<WorkerRole, ManagedWorker, ActivationNotice> for Workshop {
    type WorkerRejection = WorkshopRejection;
    type SourceRejection = Never;
}

impl WorkerPreparationSource<WorkerRole, ManagedWorker, ActivationNotice> for Workshop {
    async fn prepare_first(
        &mut self,
        role: &WorkerRole,
    ) -> WorkerPreparationStart<ManagedWorker, ActivationNotice, WorkshopRejection, Never> {
        if let Some(PreparationRelease {
            reached,
            release,
            resource,
        }) = self.preparation.take()
        {
            reached
                .send(())
                .expect("the caller observes actual source work");
            release.await.expect("the actual source work stays held");
            drop(resource);
        }
        self.prepared
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(*role);
        WorkerPreparationStart::Submitted(WorkerSubmission::with_startup(
            Worker.stop_on_shutdown(),
            ActivationNotice {
                role: *role,
                activated: self.activated.clone(),
            },
        ))
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Defer trait-port work and owned inputs until the future is polled."
    )]
    async fn prepare_next(
        &mut self,
        role: &WorkerRole,
    ) -> Result<WorkerSubmission<ManagedWorker, ActivationNotice>, WorkshopRejection> {
        self.prepared
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(*role);
        match self.policy {
            PreparationPolicy::SubmitBoth => Ok(WorkerSubmission::with_startup(
                Worker.stop_on_shutdown(),
                ActivationNotice {
                    role: *role,
                    activated: self.activated.clone(),
                },
            )),
            PreparationPolicy::RejectSecondary => Err(WorkshopRejection::WorkerUnavailable),
        }
    }
}

type Supervisor = FixedSupervisor<
    WorkerRole,
    ManagedWorker,
    ActivationNotice,
    Workshop,
    Infallible,
    Infallible,
    ExactReplies,
    ExactReplies,
>;
type RootSupervisor = StopOnShutdown<Supervisor>;
type Management = <RootSupervisor as Behavior>::Protocol;
type Capability = MessageProtocol<MailAddr, CapabilityResult<WorkerRole, Worker>>;

fn prepared_supervisor(
    prepared: Arc<Mutex<Vec<WorkerRole>>>,
    activated: mpsc::Sender<WorkerRole>,
    policy: PreparationPolicy,
    preparation: Option<PreparationRelease>,
) -> Supervisor {
    let roles = OrderedRoles::new(WorkerRole::Primary, [WorkerRole::Secondary])
        .expect("the two declared roles are unique");
    let initial_activated = activated.clone();
    roster::new(
        move |role: &WorkerRole| {
            WorkerSubmission::with_startup(
                Worker.stop_on_shutdown(),
                ActivationNotice {
                    role: *role,
                    activated: initial_activated.clone(),
                },
            )
        },
        roles,
        roster::Config {
            startup: StartupLimit::new(2).expect("two workers fit the activation policy"),
            recovery: Recovery::permanent(
                Workshop {
                    prepared,
                    activated,
                    policy,
                    preparation,
                },
                RecoveryPolicy {
                    strategy: Strategy::OneForAll,
                    limit: RestartLimit::new(2, Duration::from_secs(30)),
                    delay: RestartRelease::immediate(),
                },
            ),
            failure: FailureReaction::StopSupervisor,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("both initial workers are prepared"))
}

/// A supervisor whose replacement preparation never holds.
fn unheld_supervisor(activated: mpsc::Sender<WorkerRole>) -> Supervisor {
    prepared_supervisor(
        Arc::new(Mutex::new(Vec::new())),
        activated,
        PreparationPolicy::SubmitBoth,
        None,
    )
}

/// What the scenario keeps of a supervisor-owned source whose first
/// replacement preparation holds one resource permit until released.
struct HeldSource {
    prepared: Arc<Mutex<Vec<WorkerRole>>>,
    resource: Arc<Semaphore>,
}

struct Holding {
    supervisor: Supervisor,
    started: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
    source: HeldSource,
}

fn holding_supervisor(activated: mpsc::Sender<WorkerRole>) -> Holding {
    let prepared = Arc::new(Mutex::new(Vec::new()));
    let resource = Arc::new(Semaphore::new(1));
    let permit = Arc::clone(&resource)
        .try_acquire_owned()
        .expect("one actual resource is held");
    let (reached, started) = oneshot::channel();
    let (release, released) = oneshot::channel();
    let supervisor = prepared_supervisor(
        Arc::clone(&prepared),
        activated,
        PreparationPolicy::SubmitBoth,
        Some(PreparationRelease {
            reached,
            release: released,
            resource: permit,
        }),
    );
    Holding {
        supervisor,
        started,
        release,
        source: HeldSource { prepared, resource },
    }
}

impl HeldSource {
    /// Require the permit back, both replacement roles prepared in declaration
    /// order, and the retired supervisor's own source dropped.
    fn assert_returned(&self) {
        assert_eq!(self.resource.available_permits(), 1);
        assert_eq!(
            *self.prepared.lock().unwrap_or_else(PoisonError::into_inner),
            [WorkerRole::Primary, WorkerRole::Secondary]
        );
        assert_eq!(Arc::strong_count(&self.prepared), 1);
    }
}

async fn application() -> RunningApp {
    let app = App::begin().open().await.expect("the application starts");
    app.ready().await.expect("the application starts")
}

/// Both declared roles activate once, in either order.
async fn both_activate(activations: &mut mpsc::Receiver<WorkerRole>) {
    let first = within(activations.recv())
        .await
        .expect("the first worker activates");
    let second = within(activations.recv())
        .await
        .expect("the second worker activates");
    assert_ne!(first, second);
}

/// One ready role: its stable proxy and the supervisor that answered for it.
struct ReadyRole {
    answered_by: MailAddr,
    proxy: EstablishedRecipient<Worker>,
}

async fn ready(
    caller: &mut ExternalActor<Capability>,
    supervisor: &EstablishedRecipient<Management>,
    role: WorkerRole,
) -> ReadyRole {
    caller
        .send(
            supervisor,
            FixedCommand::capability(role, caller.recipient()),
        )
        .await
        .expect("the supervisor accepts the capability query");
    let reply = within(caller.receive())
        .await
        .expect("the capability is returned");
    let CapabilityResult::Ready {
        role: answered,
        proxy,
    } = reply.message
    else {
        panic!("the queried role is ready")
    };
    assert_eq!(answered, role);
    ReadyRole {
        answered_by: reply.from,
        proxy,
    }
}

/// Stop the primary worker through its proxy; yields the answering supervisor.
async fn stop_primary(
    caller: &mut ExternalActor<Capability>,
    supervisor: &EstablishedRecipient<Management>,
) -> MailAddr {
    let ReadyRole { answered_by, proxy } = ready(caller, supervisor, WorkerRole::Primary).await;
    caller
        .send(&proxy, WorkerCommand::Stop)
        .await
        .expect("the primary worker accepts its stop command");
    answered_by
}

/// Require exactly one launched actor at `root` with both notification stages
/// delivered and an established retirement. Yields the failure assessment the
/// runtime joined for that actor and every descendant.
fn established_failures(report: &ShutdownReport, root: MailAddr) -> ActorFailureAssessment {
    let [launched] = report.actors() else {
        panic!("the application launched exactly one actor");
    };
    assert_eq!(launched.address(), root);
    assert!(matches!(
        launched.notifications(),
        ActorNotificationReceipts {
            termination: Ok(()),
            retirement: Ok(()),
        }
    ));
    let retirement = launched.retirement();
    assert_eq!(retirement.retirement(), RetirementAssessment::Established);
    retirement.failures()
}

#[tokio::test]
async fn coordinated_recovery_prepares_replacement_roles_in_declaration_order() {
    let prepared = Arc::new(Mutex::new(Vec::new()));
    let (activated, mut activations) = mpsc::channel(2);
    let supervisor = prepared_supervisor(
        Arc::clone(&prepared),
        activated,
        PreparationPolicy::SubmitBoth,
        None,
    );
    let mut app = application().await;
    let root = app
        .launch(supervisor.stop_on_shutdown())
        .await
        .expect("the supervisor launches");
    both_activate(&mut activations).await;

    let supervisor = root.established_recipient();
    let mut caller = app
        .external::<Capability>()
        .expect("the capability caller is established");
    let answered_by = stop_primary(&mut caller, &supervisor).await;
    assert_eq!(answered_by, root.address());
    both_activate(&mut activations).await;
    caller
        .send(&supervisor, FixedCommand::shutdown())
        .await
        .expect("the supervisor accepts shutdown");
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));

    let report = retired(app).await;
    assert_eq!(
        established_failures(&report, root.address()),
        ActorFailureAssessment::NoFailuresFound
    );
    assert_eq!(
        *prepared.lock().unwrap_or_else(PoisonError::into_inner),
        [WorkerRole::Primary, WorkerRole::Secondary]
    );
    // The retired supervisor released every activation observer, so exactly
    // two initial workers and two replacements ever activated.
    assert_eq!(activations.try_recv(), Err(TryRecvError::Disconnected));
}

#[tokio::test]
async fn coordinated_recovery_rejects_the_second_role_after_preparing_the_first() {
    let prepared = Arc::new(Mutex::new(Vec::new()));
    let (activated, mut activations) = mpsc::channel(2);
    let supervisor = prepared_supervisor(
        Arc::clone(&prepared),
        activated,
        PreparationPolicy::RejectSecondary,
        None,
    );
    let mut app = application().await;
    let root = app
        .launch(supervisor.stop_on_shutdown())
        .await
        .expect("the supervisor launches");
    both_activate(&mut activations).await;

    let mut caller = app
        .external::<Capability>()
        .expect("the capability caller is established");
    stop_primary(&mut caller, &root.established_recipient()).await;
    let termination = within(async {
        tokio::select! {
            Some(replacement) = activations.recv() => {
                panic!("a rejected second role cannot activate a replacement: {replacement:?}")
            }
            termination = root.termination() => termination,
        }
    })
    .await;
    assert_eq!(termination, Ok(Exit::Normal));

    let report = retired(app).await;
    assert_eq!(
        established_failures(&report, root.address()),
        ActorFailureAssessment::NoFailuresFound
    );
    assert_eq!(
        *prepared.lock().unwrap_or_else(PoisonError::into_inner),
        [WorkerRole::Primary, WorkerRole::Secondary]
    );
    assert_eq!(activations.try_recv(), Err(TryRecvError::Disconnected));
}

/// The application's shutdown, running beside the scenario that observes it.
type Retiring = JoinHandle<Result<ShutdownReport, ShutdownError>>;

#[tokio::test]
async fn joined_root_retirement_waits_for_owned_preparation_while_another_application_progresses() {
    let (activated, mut activations) = mpsc::channel(2);
    let Holding {
        supervisor,
        started,
        release,
        source,
    } = holding_supervisor(activated);
    let mut app = application().await;
    let root = app
        .launch(supervisor.stop_on_shutdown())
        .await
        .expect("the target supervisor launches");
    both_activate(&mut activations).await;
    let mut caller = app
        .external::<Capability>()
        .expect("the capability caller is established");
    let answered_by = stop_primary(&mut caller, &root.established_recipient()).await;
    assert_eq!(answered_by, root.address());
    within(started)
        .await
        .expect("the real supervisor-owned task reached its held work");

    let retiring: Retiring = tokio::spawn(app.shutdown_with_report());
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    assert!(
        !retiring.is_finished(),
        "joined retirement precedes no unfinished owned preparation"
    );
    assert_eq!(source.resource.available_permits(), 0);

    // A separately owned application on the same runtime keeps doing useful
    // work while the target's joined retirement stays absent.
    let mut independent = application().await;
    let (sibling_activated, mut sibling_activations) = mpsc::channel(2);
    let sibling = independent
        .launch(unheld_supervisor(sibling_activated).stop_on_shutdown())
        .await
        .expect("the independent supervisor launches");
    both_activate(&mut sibling_activations).await;
    let mut service = independent
        .external::<Capability>()
        .expect("the independent caller is established");
    let useful = ready(
        &mut service,
        &sibling.established_recipient(),
        WorkerRole::Primary,
    )
    .await;
    assert_eq!(useful.answered_by, sibling.address());
    assert!(
        !retiring.is_finished(),
        "joined retirement stays absent across independent useful progress"
    );
    assert_eq!(source.resource.available_permits(), 0);

    release
        .send(())
        .expect("the actual actor-owned source work still receives its release");
    let report = within(retiring)
        .await
        .expect("the shutdown task is joined")
        .unwrap_or_else(|error| panic!("the application joins the target: {error}"));
    assert_eq!(
        established_failures(&report, root.address()),
        ActorFailureAssessment::NoFailuresFound
    );
    source.assert_returned();
    let sibling_report = retired_clean(independent).await;
    assert_eq!(
        established_failures(&sibling_report, sibling.address()),
        ActorFailureAssessment::NoFailuresFound
    );
}

type PreparationExports = MessageProtocol<MailAddr, [EstablishedActor<RootSupervisor>; 2]>;

enum PreparationCommand {
    Export(EstablishedRecipient<PreparationExports>),
}

/// A parent that creates both supervisors as its children and exports their
/// established capabilities on request.
struct PreparationOwner {
    supervisors: Vec<RootSupervisor>,
    established: Vec<EstablishedActor<RootSupervisor>>,
}

impl Protocol for PreparationOwner {
    type Addr = MailAddr;
    type Msg = PreparationCommand;
}

impl BehaviorBase for PreparationOwner {
    type Base = Self;
    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for PreparationOwner {
    type Protocol = Self;
    type Event = CreationEvent<MailAddr, RootSupervisor, PreparationCommand>;
    type Sends = Vec<EstablishedDelivery<PreparationExports>>;
    type Birth = Births<RootSupervisor>;
    type Error = Never;
    type Ph = Never;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        let mut sequence = CreationSequence::new();
        let mut creations = Creations::empty();
        for supervisor in self.supervisors.drain(..) {
            let id = sequence.issue().expect("two original child requests fit");
            creations = creations.and(CreateChild::birth(id, supervisor));
        }
        Ok(Actions::create(creations))
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            CreationEvent::Settlements(settled) => {
                let CreationSettlement::Settled(children) = settled.into_settlement() else {
                    panic!("the original child traversal settles")
                };
                for child in &children {
                    let SettledItem::Attempted(ItemSettlement::Accepted(
                        ChildCreationOutcome::Established(committed),
                    )) = child
                    else {
                        panic!("the actual supervisors establish")
                    };
                    self.established.push(committed.actor());
                }
                Ok(Actions::cont())
            }
            CreationEvent::User(user) => {
                let PreparationCommand::Export(reply) = user.message;
                let [target, sibling] = self.established.as_slice() else {
                    panic!("both original supervisor capabilities exist")
                };
                Ok(Actions::send(vec![EstablishedDelivery::new(
                    reply,
                    [target.clone(), sibling.clone()],
                )]))
            }
        }
    }
}

/// The stop-and-report capability and the ordinary endpoint of one child
/// supervisor, interpreted from its established capability.
#[derive(Default)]
struct SupervisorService {
    target: Option<InstalledActor<RootSupervisor>>,
    endpoint: Option<ActorEndpoint<Management>>,
}

impl InterpretInstalledActor<RootSupervisor> for SupervisorService {
    type Output = Option<InstalledActor<RootSupervisor>>;
    fn interpret_actor(&mut self, installed: InstalledActor<RootSupervisor>) -> Self::Output {
        self.target.replace(installed)
    }
}

impl InterpretEstablished<Management> for SupervisorService {
    type Output = Option<ActorEndpoint<Management>>;
    fn interpret_established(&mut self, endpoint: ActorEndpoint<Management>) -> Self::Output {
        self.endpoint.replace(endpoint)
    }
}

/// The ordinary endpoint behind one exported child capability.
fn endpoint_of(child: &EstablishedActor<RootSupervisor>) -> ActorEndpoint<Management> {
    let mut service = SupervisorService::default();
    let previous = child.recipient().interpret(&mut service);
    assert!(previous.is_none());
    service
        .endpoint
        .expect("the exact ordinary termination endpoint")
}

/// The stop-and-report capability behind one exported child capability.
fn installed_of(child: &EstablishedActor<RootSupervisor>) -> InstalledActor<RootSupervisor> {
    let mut service = SupervisorService::default();
    let previous = child.clone().interpret_actor(&mut service);
    assert!(previous.is_none());
    service
        .target
        .expect("the exact child stop and report capability")
}

/// Ask the live parent for both children it retains; the parent itself answers.
async fn exported(
    exports: &mut ExternalActor<PreparationExports>,
    parent: &ActorEndpoint<PreparationOwner>,
) -> [EstablishedActor<RootSupervisor>; 2] {
    exports
        .send(
            &parent.established_recipient(),
            PreparationCommand::Export(exports.recipient()),
        )
        .await
        .unwrap_or_else(|_| panic!("the live parent accepts the export request"));
    let issued = within(exports.receive())
        .await
        .expect("actual creator Actions return both proofs");
    assert_eq!(issued.from, parent.address());
    issued.message
}

#[tokio::test]
async fn joined_child_retirement_waits_for_owned_preparation_while_parent_and_sibling_progress() {
    let (target_activated, mut target_activations) = mpsc::channel(2);
    let (sibling_activated, mut sibling_activations) = mpsc::channel(2);
    let Holding {
        supervisor,
        started,
        release,
        source,
    } = holding_supervisor(target_activated);
    let owner = PreparationOwner {
        supervisors: vec![
            supervisor.stop_on_shutdown(),
            unheld_supervisor(sibling_activated).stop_on_shutdown(),
        ],
        established: Vec::new(),
    };
    let mut app = application().await;
    let parent = app
        .launch(owner.stop_on_shutdown())
        .await
        .expect("the parent launches");
    both_activate(&mut target_activations).await;
    both_activate(&mut sibling_activations).await;
    let mut exports = app
        .external::<PreparationExports>()
        .expect("the export caller is established");
    let [target, sibling] = exported(&mut exports, &parent).await;
    let endpoint = endpoint_of(&target);
    let installed = installed_of(&target);
    let mut caller = app
        .external::<Capability>()
        .expect("the capability caller is established");
    let answered_by = stop_primary(&mut caller, &target.recipient()).await;
    assert_eq!(answered_by, endpoint.address());
    within(started)
        .await
        .expect("the real supervisor-owned task reached its held work");

    installed
        .request_shutdown(Ingress::<ShutdownRequested, Here>::new())
        .expect("the live child accepts its shutdown request");
    assert_eq!(within(endpoint.termination()).await, Ok(Exit::Normal));
    let mut independent = Box::pin(installed.retirement());
    let mut observation = Box::pin(installed.retirement());
    assert!(
        independent
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending(),
        "joined child report precedes no unfinished owned preparation"
    );
    assert_eq!(source.resource.available_permits(), 0);

    let sibling_reply = ready(&mut caller, &sibling.recipient(), WorkerRole::Primary).await;
    assert_ne!(sibling_reply.answered_by, endpoint.address());
    let [parent_target, parent_sibling] = exported(&mut exports, &parent).await;
    assert_eq!(endpoint_of(&parent_target).address(), endpoint.address());
    assert_eq!(
        endpoint_of(&parent_sibling).address(),
        sibling_reply.answered_by
    );
    assert!(
        observation
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending(),
        "joined child report stays absent across parent and sibling progress"
    );
    assert_eq!(source.resource.available_permits(), 0);

    release
        .send(())
        .expect("the actual actor-owned source work still receives its release");
    let report = within(observation).await;
    let replay = within(independent).await;
    assert_eq!(report.retirement(), RetirementAssessment::Established);
    assert_eq!(report.failures(), ActorFailureAssessment::NoFailuresFound);
    assert_eq!(report, replay);
    assert_eq!(source.resource.available_permits(), 1);

    let sibling_after = ready(&mut caller, &sibling.recipient(), WorkerRole::Secondary).await;
    assert_eq!(sibling_after.answered_by, sibling_reply.answered_by);
    drop((installed, target, sibling, parent_target, parent_sibling));
    let report = retired_clean(app).await;
    assert_eq!(within(parent.termination()).await, Ok(Exit::Normal));
    assert_eq!(
        established_failures(&report, parent.address()),
        ActorFailureAssessment::NoFailuresFound
    );
    source.assert_returned();
}
