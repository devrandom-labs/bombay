//! Live `App` adversarial witnesses for `KeyedPool` (`POOL-02`, `POOL-04`,
//! `POOL-06`, `POOL-07`, `POOL-09`, `POOL-10`) plus baseline affinity and
//! `UnknownSelectedRole` payload-custody recovery.

mod application_support;
use application_support::{retired_clean, within};
use behavior_actors::Exit;
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::router::{
    self, BindingCapacity, BindingCommand, BindingEvidence, BindingExpectation, BindingGeneration,
    BindingRejection, BindingReply, BindingRequestId, KeyedAdmissionRejection,
    KeyedAssignedReturnReason, KeyedCommand, KeyedDiagnostic, KeyedOutcome, KeyedPool,
    KeyedQueuedReturnReason,
};
use behavior_actors::pool::{
    Admission, Assignment, BacklogCapacity, Completion, FailOnInterruption, InterruptionPolicy,
    JobId, PoolFailureReaction, PoolRecovery, RecoveryPolicy, RetryOnInterruption, SubmissionId,
    pool_worker,
};
use behavior_actors::worker::{
    ImmediateStartup, OrderedRoles, RestartLimit, RestartRelease, StartupLimit, StartupPlan,
    WorkerSource, WorkerSubmission,
};
use bombay::actors::ActorExt;
use bombay::actors::external::{AsyncRequest, Outcome};
use bombay::behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EstablishedRecipient, EventLayer,
    InitializationTurn, InterpreterRequests, MessageProtocol, Never, NoBirths, OwnedItem,
    ReportToParent, SendLayer, User,
};
use bombay::prelude::MailAddr;
use bombay::testing::{CapabilityHost, PendingCapability, capability_host};
use bombay::{
    ActorEndpoint, ActorNotificationReceipts, App, ExternalActor, MailboxCapacity, RunningApp,
    ShutdownReport, WorkerFactory, WorkerPreparationSource, WorkerPreparationStart,
};
use core::cmp::Ordering as CmpOrdering;
use core::convert::Infallible;
use core::hash::{Hash, Hasher};
use core::time::Duration;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;
use tokio::sync::{mpsc, oneshot};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ShardRole {
    Primary,
    Replica,
}

#[derive(Clone, Debug)]
struct AccountKey {
    name: String,
    _custody: Option<Arc<()>>,
}

impl AccountKey {
    fn new(name: &str) -> Self {
        Self {
            name: String::from(name),
            _custody: None,
        }
    }

    fn with_custody(name: &str, token: Arc<()>) -> Self {
        Self {
            name: String::from(name),
            _custody: Some(token),
        }
    }

    fn as_str(&self) -> &str {
        self.name.as_str()
    }

    fn allocation(&self) -> usize {
        self.name.as_ptr() as usize
    }
}

impl PartialEq for AccountKey {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for AccountKey {}

impl Hash for AccountKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl PartialOrd for AccountKey {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for AccountKey {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        self.name.cmp(&other.name)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct KeyedJob {
    label: String,
    value: u16,
    custody: Option<Arc<()>>,
}

impl KeyedJob {
    fn new(label: &str, value: u16) -> Self {
        Self {
            label: String::from(label),
            value,
            custody: None,
        }
    }

    fn with_custody(label: &str, value: u16, token: Arc<()>) -> Self {
        Self {
            label: String::from(label),
            value,
            custody: Some(token),
        }
    }

    fn label_allocation(&self) -> usize {
        self.label.as_ptr() as usize
    }
}

fn select_primary_or_replica(key: &AccountKey) -> ShardRole {
    match key.as_str() {
        "unavailable-account" => ShardRole::Replica,
        _ => ShardRole::Primary,
    }
}

fn select_always_primary(_: &AccountKey) -> ShardRole {
    ShardRole::Primary
}

type KeySelector = fn(&AccountKey) -> ShardRole;

#[derive(Clone, Debug, Eq, PartialEq)]
enum HoldRequestKind {
    IdleExit,
    AssignedJob {
        role: ShardRole,
        label: String,
        value: u16,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkerVerdict {
    Complete(u16),
    CompleteAndStop(u16),
    StopWithoutCompleting,
    StopIdle,
}

impl OwnedItem for HoldRequestKind {
    type Accepted = WorkerVerdict;
    type Rejection = Never;
    type Prerequisite = Never;
}

type HoldOutcome = Outcome<HoldRequestKind, Never>;
type HoldTicket = PendingCapability<HoldRequestKind, Never>;
type HoldWorkerEvent = EventLayer<HoldOutcome, User<MailAddr, Assignment<KeyedJob>>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkerStartMode {
    ServeAssignments,
    StopWhenIdle,
}

struct HoldShardWorker {
    role: ShardRole,
    start_mode: WorkerStartMode,
    admitted: Arc<AtomicUsize>,
    active: Option<Assignment<KeyedJob>>,
    _custody: Option<Arc<()>>,
}

impl HoldShardWorker {
    fn new(role: ShardRole, admitted: Arc<AtomicUsize>) -> Self {
        Self {
            role,
            start_mode: WorkerStartMode::ServeAssignments,
            admitted,
            active: None,
            _custody: None,
        }
    }

    fn with_custody(role: ShardRole, admitted: Arc<AtomicUsize>, token: Option<Arc<()>>) -> Self {
        Self {
            role,
            start_mode: WorkerStartMode::ServeAssignments,
            admitted,
            active: None,
            _custody: token,
        }
    }

    fn stopping_while_idle(role: ShardRole, admitted: Arc<AtomicUsize>) -> Self {
        Self {
            role,
            start_mode: WorkerStartMode::StopWhenIdle,
            admitted,
            active: None,
            _custody: None,
        }
    }
}

impl BehaviorBase for HoldShardWorker {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for HoldShardWorker {
    type Protocol = MessageProtocol<MailAddr, Assignment<KeyedJob>>;
    type Event = HoldWorkerEvent;
    type Sends = SendLayer<
        InterpreterRequests<AsyncRequest<HoldRequestKind, Never>>,
        InterpreterRequests<ReportToParent<Completion<u16>>>,
    >;
    type Ph = Never;
    type Birth = NoBirths;
    type Error = Never;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        match self.start_mode {
            WorkerStartMode::StopWhenIdle => {
                Ok(Actions::cont().with_send(AsyncRequest::new(HoldRequestKind::IdleExit)))
            }
            WorkerStartMode::ServeAssignments => Ok(Actions::cont()),
        }
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Inner(User {
                message: assignment,
                ..
            }) => {
                self.admitted.fetch_add(1, Ordering::Relaxed);
                let request = HoldRequestKind::AssignedJob {
                    role: self.role,
                    label: assignment.payload().label.clone(),
                    value: assignment.payload().value,
                };
                self.active = Some(assignment);
                Ok(Actions::cont().with_send(AsyncRequest::new(request)))
            }
            EventLayer::Owned(Outcome::Completed(WorkerVerdict::Complete(result))) => {
                let assignment = self
                    .active
                    .take()
                    .expect("a completed hold corresponds to one active assignment");
                Ok(Actions::cont().with_send(assignment.complete(result)))
            }
            EventLayer::Owned(Outcome::Completed(WorkerVerdict::CompleteAndStop(result))) => {
                let assignment = self
                    .active
                    .take()
                    .expect("a completed hold corresponds to one active assignment");
                Ok(Actions::stop().with_send(assignment.complete(result)))
            }
            EventLayer::Owned(Outcome::Completed(WorkerVerdict::StopWithoutCompleting)) => {
                let _uncompleted = self.active.take();
                Ok(Actions::stop())
            }
            EventLayer::Owned(Outcome::Completed(WorkerVerdict::StopIdle)) => Ok(Actions::stop()),
            EventLayer::Owned(
                Outcome::Rejected { reason, .. } | Outcome::Uncertain { reason, .. },
            ) => match reason {},
        }
    }
}

struct ImmediateShardWorker;

#[pool_worker(addr = MailAddr, result = u16)]
#[allow(
    clippy::unused_self,
    clippy::unnecessary_wraps,
    reason = "the pool-worker contract is a state-capable, fallible Behavior fold"
)]
impl ImmediateShardWorker {
    fn transition(&mut self, assignment: Assignment<KeyedJob>) -> WorkerActed<Self> {
        let value = assignment.payload().value;
        Ok(Actions::cont().with_send(assignment.complete(value)))
    }
}

struct ActivationSignal {
    role: ShardRole,
    generation: usize,
    activations: mpsc::Sender<ActivatedWorker>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ActivatedWorker {
    role: ShardRole,
    generation: usize,
}

impl StartupPlan for ActivationSignal {
    type Ready = ();
    type Rejection = Never;

    async fn start(self) -> Result<Self::Ready, Self::Rejection> {
        let _sent = self
            .activations
            .send(ActivatedWorker {
                role: self.role,
                generation: self.generation,
            })
            .await;
        Ok(())
    }
}

struct HeldPreparationSource {
    admitted: Arc<AtomicUsize>,
    prepared: Option<oneshot::Sender<ShardRole>>,
    release: Option<oneshot::Receiver<()>>,
    activations: Option<mpsc::Sender<ActivatedWorker>>,
    worker_custody: Option<Arc<()>>,
}

impl WorkerSource<ShardRole, HoldShardWorker, ActivationSignal> for HeldPreparationSource {
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

impl WorkerPreparationSource<ShardRole, HoldShardWorker, ActivationSignal>
    for HeldPreparationSource
{
    async fn prepare_first(
        &mut self,
        role: &ShardRole,
    ) -> WorkerPreparationStart<HoldShardWorker, ActivationSignal, Never, Never> {
        if let Some(prepared) = self.prepared.take() {
            let _notified = prepared.send(*role);
        }
        if let Some(release) = self.release.take() {
            let _released = release.await;
        }
        let activations = self
            .activations
            .clone()
            .expect("held preparation carries an activation sender");
        WorkerPreparationStart::Submitted(WorkerSubmission::with_startup(
            HoldShardWorker::with_custody(
                *role,
                Arc::clone(&self.admitted),
                self.worker_custody.take(),
            ),
            ActivationSignal {
                role: *role,
                generation: 2,
                activations,
            },
        ))
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the worker preparation trait is async; single-role held test prepares once"
    )]
    async fn prepare_next(
        &mut self,
        _: &ShardRole,
    ) -> Result<WorkerSubmission<HoldShardWorker, ActivationSignal>, Never> {
        panic!("held preparation source is expected to prepare strictly one replacement")
    }
}

struct HeldPreparationConfig<Diagnostics, Policy> {
    roles: OrderedRoles<ShardRole>,
    admitted: Arc<AtomicUsize>,
    replica_mode: WorkerStartMode,
    interruption: Policy,
    backlog: usize,
    prep_held_tx: oneshot::Sender<ShardRole>,
    prep_release_rx: oneshot::Receiver<()>,
    activations: mpsc::Sender<ActivatedWorker>,
    replacement_custody: Option<Arc<()>>,
    diagnostics: DiagnosticDisposition<Diagnostics>,
}

type KeyedCustomerOutcome = KeyedOutcome<AccountKey, ShardRole, KeyedJob, u16>;
type KeyedCustomerProtocol = MessageProtocol<MailAddr, KeyedCustomerOutcome>;
type KeyedBindingCommand = BindingCommand<MailAddr, AccountKey, ShardRole>;
type KeyedBindingReply = BindingReply<MailAddr, AccountKey, ShardRole>;
type KeyedBindingProtocol = MessageProtocol<MailAddr, KeyedBindingReply>;
type KeyedCommandProtocol =
    MessageProtocol<MailAddr, KeyedCommand<MailAddr, AccountKey, ShardRole, KeyedJob, u16>>;
type HoldReplacementFactory = WorkerFactory<
    ShardRole,
    Box<dyn FnMut(&ShardRole) -> WorkerSubmission<HoldShardWorker, ActivationSignal> + Send>,
    WorkerSubmission<HoldShardWorker, ActivationSignal>,
>;
type HeldPrepDiagnostic = KeyedDiagnostic<
    ShardRole,
    HoldShardWorker,
    ActivationSignal,
    HeldPreparationSource,
    AccountKey,
    KeyedJob,
    u16,
>;
type HeldPrepDiagnostics = MessageProtocol<MailAddr, HeldPrepDiagnostic>;

struct AcceptedJob {
    job: JobId,
    binding: BindingEvidence<ShardRole>,
}

struct RejectedSubmission {
    submission: u64,
    key: &'static str,
    label: &'static str,
    value: u16,
    expected_reason: KeyedAdmissionRejection,
}

async fn next_outcome(customer: &mut ExternalActor<KeyedCustomerProtocol>) -> KeyedCustomerOutcome {
    within(customer.receive())
        .await
        .expect("keyed pool delivers customer outcome")
        .message
}

async fn next_binding_reply(
    bindings: &mut ExternalActor<KeyedBindingProtocol>,
) -> KeyedBindingReply {
    within(bindings.receive())
        .await
        .expect("keyed pool delivers binding reply")
        .message
}

async fn next_ticket(requests: &mut mpsc::Receiver<HoldTicket>) -> HoldTicket {
    within(requests.recv())
        .await
        .expect("worker submits its async hold gate")
}

async fn next_assigned_ticket(
    requests: &mut mpsc::Receiver<HoldTicket>,
    expected_role: ShardRole,
    expected_label: &str,
    expected_value: u16,
) -> HoldTicket {
    let ticket = next_ticket(requests).await;
    assert_eq!(
        *ticket.operation(),
        HoldRequestKind::AssignedJob {
            role: expected_role,
            label: String::from(expected_label),
            value: expected_value,
        }
    );
    ticket
}

async fn expect_activated(
    activation_rx: &mut mpsc::Receiver<ActivatedWorker>,
    role: ShardRole,
    generation: usize,
) {
    let started = within(activation_rx.recv()).await;
    assert_eq!(started, Some(ActivatedWorker { role, generation }));
}

async fn submit_accepted_key(
    customer: &mut ExternalActor<KeyedCustomerProtocol>,
    pool: &EstablishedRecipient<KeyedCommandProtocol>,
    submission: u64,
    key: AccountKey,
    job_payload: KeyedJob,
    expected_role: ShardRole,
) -> AcceptedJob {
    customer
        .send(
            pool,
            KeyedCommand::submit(
                SubmissionId::new(submission),
                key,
                job_payload,
                customer.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("submit keyed job");
    let outcome = next_outcome(customer).await;
    let KeyedOutcome::Accepted {
        submission: accepted_submission,
        job,
        binding,
    } = outcome
    else {
        panic!("expected Accepted outcome for submission {submission}");
    };
    assert_eq!(accepted_submission, SubmissionId::new(submission));
    assert_eq!(binding.role(), &expected_role);
    AcceptedJob { job, binding }
}

async fn submit_accepted(
    customer: &mut ExternalActor<KeyedCustomerProtocol>,
    pool: &EstablishedRecipient<KeyedCommandProtocol>,
    submission: u64,
    key: &str,
    job_payload: KeyedJob,
    expected_role: ShardRole,
) -> AcceptedJob {
    submit_accepted_key(
        customer,
        pool,
        submission,
        AccountKey::new(key),
        job_payload,
        expected_role,
    )
    .await
}

async fn expect_completed(
    customer: &mut ExternalActor<KeyedCustomerProtocol>,
    expected_job: &JobId,
    expected_binding: &BindingEvidence<ShardRole>,
    expected_result: u16,
) {
    let outcome = next_outcome(customer).await;
    let KeyedOutcome::Completed {
        job,
        binding,
        worker_result,
    } = outcome
    else {
        panic!("expected Completed outcome");
    };
    assert_eq!(job, *expected_job);
    assert_eq!(binding.role(), expected_binding.role());
    assert_eq!(binding.generation(), expected_binding.generation());
    assert_eq!(worker_result, expected_result);
}

async fn submit_rejected_preserving_pointers(
    customer: &mut ExternalActor<KeyedCustomerProtocol>,
    pool: &EstablishedRecipient<KeyedCommandProtocol>,
    spec: RejectedSubmission,
) {
    let key = AccountKey::new(spec.key);
    let key_ptr = key.allocation();
    let job = KeyedJob::new(spec.label, spec.value);
    let label_ptr = job.label_allocation();
    customer
        .send(
            pool,
            KeyedCommand::submit(
                SubmissionId::new(spec.submission),
                key,
                job,
                customer.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("submit rejected keyed job");
    let outcome = next_outcome(customer).await;
    let KeyedOutcome::Rejected {
        submission,
        key: returned_key,
        payload,
        reason,
    } = outcome
    else {
        panic!(
            "expected Rejected outcome for submission {}",
            spec.submission
        );
    };
    assert_eq!(submission, SubmissionId::new(spec.submission));
    assert_eq!(reason, spec.expected_reason);
    assert_eq!(returned_key.as_str(), spec.key);
    assert_eq!(returned_key.allocation(), key_ptr);
    assert_eq!(payload.label, spec.label);
    assert_eq!(payload.label_allocation(), label_ptr);
    assert_eq!(payload.value, spec.value);
}

async fn expect_rebalanced(
    bindings: &mut ExternalActor<KeyedBindingProtocol>,
    pool: &EstablishedRecipient<KeyedCommandProtocol>,
    request_id: u64,
    key: &str,
    expected_prior: &BindingEvidence<ShardRole>,
    target: ShardRole,
) -> BindingEvidence<ShardRole> {
    bindings
        .send(
            pool,
            KeyedCommand::rebalance(
                BindingRequestId::new(request_id),
                AccountKey::new(key),
                BindingExpectation::Exact(expected_prior.generation().clone()),
                target,
                bindings.recipient(),
            ),
        )
        .await
        .expect("send rebalance command");
    let reply = next_binding_reply(bindings).await;
    let BindingReply::Rebalanced {
        request,
        prior,
        current,
    } = reply
    else {
        panic!("expected Rebalanced reply for request {request_id}");
    };
    assert_eq!(request, BindingRequestId::new(request_id));
    assert_eq!(prior.role(), expected_prior.role());
    assert_eq!(prior.generation(), expected_prior.generation());
    assert_eq!(current.role(), &target);
    assert_ne!(current.generation(), expected_prior.generation());
    current
}

async fn expect_unbound(
    bindings: &mut ExternalActor<KeyedBindingProtocol>,
    pool: &EstablishedRecipient<KeyedCommandProtocol>,
    request_id: u64,
    key: &str,
    expected_binding: &BindingEvidence<ShardRole>,
) {
    bindings
        .send(
            pool,
            KeyedCommand::unbind(
                BindingRequestId::new(request_id),
                AccountKey::new(key),
                BindingExpectation::Exact(expected_binding.generation().clone()),
                bindings.recipient(),
            ),
        )
        .await
        .expect("send unbind command");
    let reply = next_binding_reply(bindings).await;
    let BindingReply::Unbound {
        request,
        key: removed_key,
        removed,
    } = reply
    else {
        panic!("expected Unbound reply for request {request_id}");
    };
    assert_eq!(request, BindingRequestId::new(request_id));
    assert_eq!(removed_key.as_str(), key);
    assert_eq!(removed.role(), expected_binding.role());
    assert_eq!(removed.generation(), expected_binding.generation());
}

enum BindingOp {
    Rebalance(ShardRole),
    Unbind,
}

struct RejectedBindingCheck {
    request_id: u64,
    key: &'static str,
    expected: BindingExpectation,
    op: BindingOp,
    expected_reason: BindingRejection,
}

async fn expect_binding_rejected(
    bindings: &mut ExternalActor<KeyedBindingProtocol>,
    pool: &EstablishedRecipient<KeyedCommandProtocol>,
    check: RejectedBindingCheck,
) -> KeyedBindingCommand {
    let key = AccountKey::new(check.key);
    let key_ptr = key.allocation();
    let command = match check.op {
        BindingOp::Rebalance(target) => KeyedCommand::rebalance(
            BindingRequestId::new(check.request_id),
            key,
            check.expected.clone(),
            target,
            bindings.recipient(),
        ),
        BindingOp::Unbind => KeyedCommand::unbind(
            BindingRequestId::new(check.request_id),
            key,
            check.expected.clone(),
            bindings.recipient(),
        ),
    };
    bindings
        .send(pool, command)
        .await
        .expect("send rejected binding command");
    let reply = next_binding_reply(bindings).await;
    let BindingReply::Rejected {
        command: returned_command,
        reason,
    } = reply
    else {
        panic!(
            "expected Rejected binding reply for request {}",
            check.request_id
        );
    };
    assert_eq!(
        returned_command.request(),
        BindingRequestId::new(check.request_id)
    );
    assert_eq!(returned_command.key().as_str(), check.key);
    assert_eq!(returned_command.key().allocation(), key_ptr);
    assert_eq!(returned_command.expectation(), &check.expected);
    assert_eq!(reason, check.expected_reason);
    returned_command
}

fn assert_diagnostic_owns_token<Diagnostic>(diagnostic: Diagnostic, token: &Arc<()>, label: &str) {
    assert_eq!(
        Arc::strong_count(token),
        2,
        "{label} diagnostic must retain exclusive ownership of its custody token"
    );
    drop(diagnostic);
    assert_eq!(
        Arc::strong_count(token),
        1,
        "dropping {label} diagnostic must release its custody token"
    );
}

fn assert_single_pool_retired(report: &ShutdownReport, pool: MailAddr) {
    let [retired] = report.actors() else {
        panic!("expected strictly one launched root actor in shutdown report");
    };
    assert_eq!(retired.address(), pool);
    assert!(matches!(
        retired.notifications(),
        ActorNotificationReceipts {
            termination: Ok(()),
            retirement: Ok(()),
        }
    ));
}

async fn shutdown_pool_cleanly(
    app: RunningApp,
    root: ActorEndpoint<KeyedCommandProtocol>,
    customer: &mut ExternalActor<KeyedCustomerProtocol>,
    bindings: Option<&mut ExternalActor<KeyedBindingProtocol>>,
) {
    let pool_recipient = root.established_recipient();
    customer
        .send(&pool_recipient, KeyedCommand::shutdown())
        .await
        .expect("shutdown pool");
    let exit = within(root.termination()).await;
    assert_eq!(exit, Ok(Exit::Normal));
    customer.close_admission();
    let extra_customer = customer.receive().await;
    assert!(
        extra_customer.is_none(),
        "no unexpected customer outcomes should remain after shutdown"
    );
    if let Some(bindings) = bindings {
        bindings.close_admission();
        let extra_binding = bindings.receive().await;
        assert!(
            extra_binding.is_none(),
            "no unexpected binding replies should remain after shutdown"
        );
    }
    let report = retired_clean(app).await;
    assert_single_pool_retired(&report, root.address());
}

fn build_replacement_keyed_pool<Policy: InterruptionPolicy<KeyedJob>>(
    roles: OrderedRoles<ShardRole>,
    interruption: Policy,
    admitted: &Arc<AtomicUsize>,
    activations: mpsc::Sender<ActivatedWorker>,
) -> KeyedPool<
    ShardRole,
    HoldShardWorker,
    ActivationSignal,
    HoldReplacementFactory,
    KeySelector,
    Infallible,
    AccountKey,
    KeyedJob,
    u16,
    Policy,
> {
    let initial_admitted = Arc::clone(admitted);
    let initial_activations = activations.clone();
    let replacement_admitted = Arc::clone(admitted);
    let replacement_generation = Arc::new(AtomicUsize::new(1));
    let replacement_source: HoldReplacementFactory =
        WorkerFactory::new(Box::new(move |role: &ShardRole| {
            let generation = replacement_generation.fetch_add(1, Ordering::Relaxed) + 1;
            WorkerSubmission::with_startup(
                HoldShardWorker::new(*role, Arc::clone(&replacement_admitted)),
                ActivationSignal {
                    role: *role,
                    generation,
                    activations: activations.clone(),
                },
            )
        }));
    router::new(
        move |role: &ShardRole| {
            WorkerSubmission::with_startup(
                HoldShardWorker::new(*role, Arc::clone(&initial_admitted)),
                ActivationSignal {
                    role: *role,
                    generation: 1,
                    activations: initial_activations.clone(),
                },
            )
        },
        roles,
        select_always_primary as KeySelector,
        router::Config {
            startup: StartupLimit::new(1).expect("serial startup preserves role order"),
            recovery: PoolRecovery::permanent(
                replacement_source,
                RecoveryPolicy {
                    limit: RestartLimit::new(2, Duration::from_secs(30)),
                    delay: RestartRelease::immediate(),
                    failure: PoolFailureReaction::RetireRole,
                },
            ),
            backlog: BacklogCapacity::new(8),
            dwell: None,
            bindings: BindingCapacity::new(8).expect("positive binding capacity"),
            interruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .unwrap_or_else(|_| panic!("replacement keyed pool builds cleanly"))
}

fn build_held_preparation_keyed_pool<Diagnostics, Policy: InterruptionPolicy<KeyedJob>>(
    config: HeldPreparationConfig<Diagnostics, Policy>,
) -> KeyedPool<
    ShardRole,
    HoldShardWorker,
    ActivationSignal,
    HeldPreparationSource,
    KeySelector,
    Diagnostics,
    AccountKey,
    KeyedJob,
    u16,
    Policy,
> {
    let initial_admitted = Arc::clone(&config.admitted);
    let source_admitted = Arc::clone(&config.admitted);
    let initial_activations = config.activations.clone();
    let replica_mode = config.replica_mode;
    router::new(
        move |role: &ShardRole| {
            let worker = match role {
                ShardRole::Primary => HoldShardWorker::new(*role, Arc::clone(&initial_admitted)),
                ShardRole::Replica => match replica_mode {
                    WorkerStartMode::ServeAssignments => {
                        HoldShardWorker::new(*role, Arc::clone(&initial_admitted))
                    }
                    WorkerStartMode::StopWhenIdle => {
                        HoldShardWorker::stopping_while_idle(*role, Arc::clone(&initial_admitted))
                    }
                },
            };
            WorkerSubmission::with_startup(
                worker,
                ActivationSignal {
                    role: *role,
                    generation: 1,
                    activations: initial_activations.clone(),
                },
            )
        },
        config.roles,
        select_always_primary as KeySelector,
        router::Config {
            startup: StartupLimit::new(1).expect("serial startup preserves deterministic order"),
            recovery: PoolRecovery::permanent(
                HeldPreparationSource {
                    admitted: source_admitted,
                    prepared: Some(config.prep_held_tx),
                    release: Some(config.prep_release_rx),
                    activations: Some(config.activations),
                    worker_custody: config.replacement_custody,
                },
                RecoveryPolicy {
                    limit: RestartLimit::new(1, Duration::from_secs(30)),
                    delay: RestartRelease::immediate(),
                    failure: PoolFailureReaction::RetireRole,
                },
            ),
            backlog: BacklogCapacity::new(config.backlog),
            dwell: None,
            bindings: BindingCapacity::new(8).expect("positive binding capacity"),
            interruption: config.interruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: config.diagnostics,
        },
    )
    .unwrap_or_else(|_| panic!("held-preparation keyed pool builds"))
}

// ---------------------------------------------------------------------------
// Baseline affinity, UnknownSelectedRole payload custody & exact unbind
// ---------------------------------------------------------------------------

#[tokio::test]
async fn keyed_pool_preserves_affinity_unknown_role_payload_and_exact_unbind() {
    let pool = router::new(
        |_: &ShardRole| WorkerSubmission::immediate(ImmediateShardWorker),
        OrderedRoles::new(ShardRole::Primary, []).expect("single declared role"),
        select_primary_or_replica as KeySelector,
        router::Config {
            startup: StartupLimit::new(1).expect("one startup slot"),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(8),
            dwell: None,
            bindings: BindingCapacity::new(2).expect("two retained bindings"),
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .unwrap_or_else(|_| panic!("baseline keyed pool builds"));

    let app = App::begin().open().await.expect("application starts");
    let mut app = app.ready().await.expect("application starts");
    let root = app.launch(pool).await.expect("keyed pool launches");
    let pool_recipient = root.established_recipient();
    let mut customer = app
        .external::<KeyedCustomerProtocol>()
        .expect("customer mailbox established");
    let mut bindings = app
        .external::<KeyedBindingProtocol>()
        .expect("binding mailbox established");

    let mut jobs = Vec::new();
    let mut first_binding: Option<BindingEvidence<ShardRole>> = None;

    for (submission_id, value) in [(7_u64, 13_u16), (11_u64, 29_u16)] {
        let accepted = submit_accepted(
            &mut customer,
            &pool_recipient,
            submission_id,
            "account",
            KeyedJob::new("affinity-hit", value),
            ShardRole::Primary,
        )
        .await;
        expect_completed(&mut customer, &accepted.job, &accepted.binding, value).await;
        jobs.push(accepted.job);
        match &first_binding {
            Some(prior) => assert_eq!(accepted.binding.generation(), prior.generation()),
            None => first_binding = Some(accepted.binding),
        }
        submit_rejected_preserving_pointers(
            &mut customer,
            &pool_recipient,
            RejectedSubmission {
                submission: submission_id + 100,
                key: "unavailable-account",
                label: "owned-rejected-payload",
                value: 55,
                expected_reason: KeyedAdmissionRejection::UnknownSelectedRole,
            },
        )
        .await;
    }

    assert_ne!(jobs[0], jobs[1]);
    let retained = first_binding.expect("first submission established a binding");
    expect_unbound(&mut bindings, &pool_recipient, 19, "account", &retained).await;
    shutdown_pool_cleanly(app, root, &mut customer, Some(&mut bindings)).await;
}

// ---------------------------------------------------------------------------
// POOL-02: Worker replacement preserves BindingGeneration & fences stale gen
// ---------------------------------------------------------------------------

async fn verify_stale_binding_fences(
    bindings: &mut ExternalActor<KeyedBindingProtocol>,
    pool_recipient: &EstablishedRecipient<KeyedCommandProtocol>,
    first_binding: &BindingEvidence<ShardRole>,
) {
    let gen1: BindingGeneration = first_binding.generation().clone();
    let current = expect_rebalanced(
        bindings,
        pool_recipient,
        1,
        "acct",
        first_binding,
        ShardRole::Replica,
    )
    .await;
    let gen2 = current.generation().clone();

    let _ = expect_binding_rejected(
        bindings,
        pool_recipient,
        RejectedBindingCheck {
            request_id: 2,
            key: "acct",
            expected: BindingExpectation::Exact(gen1.clone()),
            op: BindingOp::Rebalance(ShardRole::Primary),
            expected_reason: BindingRejection::StaleExpectation {
                actual: BindingExpectation::Exact(gen2.clone()),
            },
        },
    )
    .await;
    let _ = expect_binding_rejected(
        bindings,
        pool_recipient,
        RejectedBindingCheck {
            request_id: 3,
            key: "acct",
            expected: BindingExpectation::Exact(gen1),
            op: BindingOp::Unbind,
            expected_reason: BindingRejection::StaleExpectation {
                actual: BindingExpectation::Exact(gen2.clone()),
            },
        },
    )
    .await;

    expect_unbound(bindings, pool_recipient, 4, "acct", &current).await;
    let _ = expect_binding_rejected(
        bindings,
        pool_recipient,
        RejectedBindingCheck {
            request_id: 5,
            key: "acct",
            expected: BindingExpectation::Exact(gen2),
            op: BindingOp::Unbind,
            expected_reason: BindingRejection::StaleExpectation {
                actual: BindingExpectation::Absent,
            },
        },
    )
    .await;
}

#[tokio::test]
async fn keyed_pool_worker_replacement_preserves_binding_generation_and_fences_stale_expectations()
{
    let CapabilityHost {
        sender,
        mut requests,
    } = capability_host::<HoldRequestKind, Never>(
        MailboxCapacity::new(8).expect("positive capability host capacity"),
    );
    let admitted = Arc::new(AtomicUsize::new(0));
    let (activation_tx, mut activation_rx) = mpsc::channel(8);
    let pool = build_replacement_keyed_pool(
        OrderedRoles::new(ShardRole::Primary, [ShardRole::Replica])
            .expect("two distinct shard roles"),
        FailOnInterruption,
        &admitted,
        activation_tx,
    );

    let app = App::begin().open().await.expect("application starts");
    let mut app = app.ready().await.expect("application starts");
    let root = app
        .launch(pool.with_interpreter(move || sender.clone()))
        .await
        .expect("keyed pool launches");
    expect_activated(&mut activation_rx, ShardRole::Primary, 1).await;
    expect_activated(&mut activation_rx, ShardRole::Replica, 1).await;

    let pool_recipient = root.established_recipient();
    let mut customer = app
        .external::<KeyedCustomerProtocol>()
        .expect("customer mailbox established");
    let mut bindings = app
        .external::<KeyedBindingProtocol>()
        .expect("binding mailbox established");

    let first = submit_accepted(
        &mut customer,
        &pool_recipient,
        1,
        "acct",
        KeyedJob::new("before-replacement", 10),
        ShardRole::Primary,
    )
    .await;
    let ticket1 =
        next_assigned_ticket(&mut requests, ShardRole::Primary, "before-replacement", 10).await;
    ticket1
        .complete(WorkerVerdict::CompleteAndStop(10))
        .unwrap_or_else(|_| panic!("complete job 1 and stop gen-1 worker"));
    expect_completed(&mut customer, &first.job, &first.binding, 10).await;
    expect_activated(&mut activation_rx, ShardRole::Primary, 2).await;

    let second = submit_accepted(
        &mut customer,
        &pool_recipient,
        2,
        "acct",
        KeyedJob::new("after-replacement", 20),
        ShardRole::Primary,
    )
    .await;
    assert_eq!(second.binding.generation(), first.binding.generation());
    let ticket2 =
        next_assigned_ticket(&mut requests, ShardRole::Primary, "after-replacement", 20).await;
    ticket2
        .complete(WorkerVerdict::Complete(20))
        .unwrap_or_else(|_| panic!("complete job 2 on replacement worker"));
    expect_completed(&mut customer, &second.job, &second.binding, 20).await;
    assert_eq!(admitted.load(Ordering::Relaxed), 2);

    verify_stale_binding_fences(&mut bindings, &pool_recipient, &first.binding).await;
    shutdown_pool_cleanly(app, root, &mut customer, Some(&mut bindings)).await;
}

// ---------------------------------------------------------------------------
// POOL-04: BindingCapacity saturation and unbind release without capacity leak
// ---------------------------------------------------------------------------

#[tokio::test]
async fn keyed_pool_binding_capacity_saturation_rejects_and_unbind_releases_without_leak() {
    let pool = router::new(
        |_: &ShardRole| WorkerSubmission::immediate(ImmediateShardWorker),
        OrderedRoles::new(ShardRole::Primary, []).expect("single role"),
        select_always_primary as KeySelector,
        router::Config {
            startup: StartupLimit::new(1).expect("one activation"),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(4),
            dwell: None,
            bindings: BindingCapacity::new(1).expect("one binding slot"),
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .unwrap_or_else(|_| panic!("capacity-1 keyed pool builds"));

    let app = App::begin().open().await.expect("application starts");
    let mut app = app.ready().await.expect("application starts");
    let root = app.launch(pool).await.expect("keyed pool launches");
    let pool_recipient = root.established_recipient();
    let mut customer = app
        .external::<KeyedCustomerProtocol>()
        .expect("customer mailbox established");
    let mut bindings = app
        .external::<KeyedBindingProtocol>()
        .expect("binding mailbox established");

    let alpha = submit_accepted(
        &mut customer,
        &pool_recipient,
        1,
        "alpha",
        KeyedJob::new("alpha-job", 11),
        ShardRole::Primary,
    )
    .await;
    expect_completed(&mut customer, &alpha.job, &alpha.binding, 11).await;

    submit_rejected_preserving_pointers(
        &mut customer,
        &pool_recipient,
        RejectedSubmission {
            submission: 2,
            key: "beta",
            label: "beta-rejected",
            value: 22,
            expected_reason: KeyedAdmissionRejection::BindingCapacityExhausted,
        },
    )
    .await;

    let gamma_command = expect_binding_rejected(
        &mut bindings,
        &pool_recipient,
        RejectedBindingCheck {
            request_id: 10,
            key: "gamma",
            expected: BindingExpectation::Absent,
            op: BindingOp::Rebalance(ShardRole::Primary),
            expected_reason: BindingRejection::BindingCapacityExhausted,
        },
    )
    .await;

    expect_unbound(&mut bindings, &pool_recipient, 11, "alpha", &alpha.binding).await;

    let beta = submit_accepted(
        &mut customer,
        &pool_recipient,
        3,
        "beta",
        KeyedJob::new("beta-accepted", 33),
        ShardRole::Primary,
    )
    .await;
    assert_ne!(beta.binding.generation(), alpha.binding.generation());
    expect_completed(&mut customer, &beta.job, &beta.binding, 33).await;

    expect_unbound(&mut bindings, &pool_recipient, 12, "beta", &beta.binding).await;

    bindings
        .send(&pool_recipient, KeyedCommand::binding(gamma_command))
        .await
        .expect("retry preserved gamma binding command");
    let gamma_bound = next_binding_reply(&mut bindings).await;
    let BindingReply::Bound { request, current } = gamma_bound else {
        panic!("replayed gamma binding command must succeed after unbind");
    };
    assert_eq!(request, BindingRequestId::new(10));
    assert_eq!(current.role(), &ShardRole::Primary);

    expect_unbound(&mut bindings, &pool_recipient, 13, "gamma", &current).await;
    shutdown_pool_cleanly(app, root, &mut customer, Some(&mut bindings)).await;
}

// ---------------------------------------------------------------------------
// POOL-06: RetryOnInterruption vs FailOnInterruption
// ---------------------------------------------------------------------------

#[tokio::test]
async fn keyed_pool_interruption_retry_completes_under_original_binding_evidence() {
    let CapabilityHost {
        sender,
        mut requests,
    } = capability_host::<HoldRequestKind, Never>(
        MailboxCapacity::new(8).expect("positive capability host capacity"),
    );
    let admitted = Arc::new(AtomicUsize::new(0));
    let (activation_tx, mut activation_rx) = mpsc::channel(4);
    let pool = build_replacement_keyed_pool(
        OrderedRoles::new(ShardRole::Primary, []).expect("single role"),
        RetryOnInterruption,
        &admitted,
        activation_tx,
    );

    let app = App::begin().open().await.expect("application starts");
    let mut app = app.ready().await.expect("application starts");
    let root = app
        .launch(pool.with_interpreter(move || sender.clone()))
        .await
        .expect("retry keyed pool launches");
    expect_activated(&mut activation_rx, ShardRole::Primary, 1).await;

    let pool_recipient = root.established_recipient();
    let mut customer = app
        .external::<KeyedCustomerProtocol>()
        .expect("customer mailbox established");

    let first = submit_accepted(
        &mut customer,
        &pool_recipient,
        1,
        "acct",
        KeyedJob::new("retry-me", 42),
        ShardRole::Primary,
    )
    .await;
    let ticket1 = next_assigned_ticket(&mut requests, ShardRole::Primary, "retry-me", 42).await;
    assert_eq!(admitted.load(Ordering::Relaxed), 1);

    ticket1
        .complete(WorkerVerdict::StopWithoutCompleting)
        .unwrap_or_else(|_| panic!("stop admitted gen-1 worker without completion"));
    expect_activated(&mut activation_rx, ShardRole::Primary, 2).await;

    let ticket2 = next_assigned_ticket(&mut requests, ShardRole::Primary, "retry-me", 42).await;
    assert_eq!(admitted.load(Ordering::Relaxed), 2);
    ticket2
        .complete(WorkerVerdict::Complete(42))
        .unwrap_or_else(|_| panic!("complete retried job on gen-2 worker"));
    expect_completed(&mut customer, &first.job, &first.binding, 42).await;

    let follow_up = submit_accepted(
        &mut customer,
        &pool_recipient,
        2,
        "acct",
        KeyedJob::new("post-retry", 84),
        ShardRole::Primary,
    )
    .await;
    assert_eq!(follow_up.binding.generation(), first.binding.generation());
    let ticket3 = next_assigned_ticket(&mut requests, ShardRole::Primary, "post-retry", 84).await;
    ticket3
        .complete(WorkerVerdict::Complete(84))
        .unwrap_or_else(|_| panic!("complete follow-up job"));
    expect_completed(&mut customer, &follow_up.job, &follow_up.binding, 84).await;
    assert_eq!(admitted.load(Ordering::Relaxed), 3);

    shutdown_pool_cleanly(app, root, &mut customer, None).await;
}

#[tokio::test]
async fn keyed_pool_interruption_fail_fails_assigned_and_serves_next_job_with_same_generation() {
    let CapabilityHost {
        sender,
        mut requests,
    } = capability_host::<HoldRequestKind, Never>(
        MailboxCapacity::new(8).expect("positive capability host capacity"),
    );
    let admitted = Arc::new(AtomicUsize::new(0));
    let (activation_tx, mut activation_rx) = mpsc::channel(4);
    let pool = build_replacement_keyed_pool(
        OrderedRoles::new(ShardRole::Primary, []).expect("single role"),
        FailOnInterruption,
        &admitted,
        activation_tx,
    );

    let app = App::begin().open().await.expect("application starts");
    let mut app = app.ready().await.expect("application starts");
    let root = app
        .launch(pool.with_interpreter(move || sender.clone()))
        .await
        .expect("fail keyed pool launches");
    expect_activated(&mut activation_rx, ShardRole::Primary, 1).await;

    let pool_recipient = root.established_recipient();
    let mut customer = app
        .external::<KeyedCustomerProtocol>()
        .expect("customer mailbox established");

    let first = submit_accepted(
        &mut customer,
        &pool_recipient,
        1,
        "acct",
        KeyedJob::new("fail-me", 66),
        ShardRole::Primary,
    )
    .await;
    let ticket1 = next_assigned_ticket(&mut requests, ShardRole::Primary, "fail-me", 66).await;
    assert_eq!(admitted.load(Ordering::Relaxed), 1);

    ticket1
        .complete(WorkerVerdict::StopWithoutCompleting)
        .unwrap_or_else(|_| panic!("stop admitted gen-1 worker without completion"));

    let outcome = next_outcome(&mut customer).await;
    let KeyedOutcome::AssignedFailed {
        job: failed_job,
        binding: failed_binding,
        reason,
    } = outcome
    else {
        panic!("FailOnInterruption must report AssignedFailed");
    };
    assert_eq!(failed_job, first.job);
    assert_eq!(failed_binding.role(), &ShardRole::Primary);
    assert_eq!(failed_binding.generation(), first.binding.generation());
    assert_eq!(reason, KeyedAssignedReturnReason::WorkerStopped);

    expect_activated(&mut activation_rx, ShardRole::Primary, 2).await;

    let second = submit_accepted(
        &mut customer,
        &pool_recipient,
        2,
        "acct",
        KeyedJob::new("follow-up", 77),
        ShardRole::Primary,
    )
    .await;
    assert_eq!(second.binding.generation(), first.binding.generation());
    let ticket2 = next_assigned_ticket(&mut requests, ShardRole::Primary, "follow-up", 77).await;
    ticket2
        .complete(WorkerVerdict::Complete(77))
        .unwrap_or_else(|_| panic!("complete follow-up job"));
    expect_completed(&mut customer, &second.job, &second.binding, 77).await;
    assert_eq!(admitted.load(Ordering::Relaxed), 2);

    shutdown_pool_cleanly(app, root, &mut customer, None).await;
}

// ---------------------------------------------------------------------------
// POOL-07: Stale worker generation completion fence
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct StaleFenceResult {
    value: u16,
    _custody: Option<Arc<()>>,
}

enum StaleGenMode {
    StashAndStop,
    ReplayStaleThenGenuine { stale_token: Option<Arc<()>> },
}

struct StaleFenceWorker {
    mode: StaleGenMode,
    stashed: Arc<Mutex<Option<Assignment<u8>>>>,
}

#[pool_worker(addr = MailAddr, result = StaleFenceResult)]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the pool-worker contract is a fallible Behavior fold"
)]
impl StaleFenceWorker {
    fn transition(&mut self, assignment: Assignment<u8>) -> WorkerActed<Self> {
        match &mut self.mode {
            StaleGenMode::StashAndStop => {
                let mut slot = self.stashed.lock();
                *slot = Some(assignment);
                drop(slot);
                Ok(Actions::stop())
            }
            StaleGenMode::ReplayStaleThenGenuine { stale_token } => {
                let stale = {
                    let mut slot = self.stashed.lock();
                    slot.take()
                        .expect("gen 1 stashed its assignment before stopping")
                };
                let genuine_value = u16::from(*assignment.payload());
                Ok(Actions::cont()
                    .with_send(stale.complete(StaleFenceResult {
                        value: 999,
                        _custody: stale_token.take(),
                    }))
                    .with_send(assignment.complete(StaleFenceResult {
                        value: genuine_value,
                        _custody: None,
                    })))
            }
        }
    }
}

type StaleOutcomes =
    MessageProtocol<MailAddr, KeyedOutcome<AccountKey, ShardRole, u8, StaleFenceResult>>;
type StaleFactory = WorkerFactory<
    ShardRole,
    Box<dyn FnMut(&ShardRole) -> WorkerSubmission<StaleFenceWorker, ImmediateStartup> + Send>,
    WorkerSubmission<StaleFenceWorker, ImmediateStartup>,
>;
type StaleDiagnostic = KeyedDiagnostic<
    ShardRole,
    StaleFenceWorker,
    ImmediateStartup,
    StaleFactory,
    AccountKey,
    u8,
    StaleFenceResult,
>;
type StaleDiagnostics = MessageProtocol<MailAddr, StaleDiagnostic>;
type StaleKeyedPool = KeyedPool<
    ShardRole,
    StaleFenceWorker,
    ImmediateStartup,
    StaleFactory,
    KeySelector,
    EstablishedRecipient<StaleDiagnostics>,
    AccountKey,
    u8,
    StaleFenceResult,
    RetryOnInterruption,
>;

fn build_stale_fence_keyed_pool(
    stashed: &Arc<Mutex<Option<Assignment<u8>>>>,
    stale_token: Arc<()>,
    diagnostics: EstablishedRecipient<StaleDiagnostics>,
) -> StaleKeyedPool {
    let gen1_stash = Arc::clone(stashed);
    let gen2_stash = Arc::clone(stashed);
    let mut one_shot_token = Some(stale_token);
    let replacement_source: StaleFactory = WorkerFactory::new(Box::new(move |_: &ShardRole| {
        WorkerSubmission::immediate(StaleFenceWorker {
            mode: StaleGenMode::ReplayStaleThenGenuine {
                stale_token: one_shot_token.take(),
            },
            stashed: Arc::clone(&gen2_stash),
        })
    }));
    router::new(
        move |_: &ShardRole| {
            WorkerSubmission::immediate(StaleFenceWorker {
                mode: StaleGenMode::StashAndStop,
                stashed: Arc::clone(&gen1_stash),
            })
        },
        OrderedRoles::new(ShardRole::Primary, []).expect("single role"),
        select_always_primary as KeySelector,
        router::Config {
            startup: StartupLimit::new(1).expect("one activation"),
            recovery: PoolRecovery::permanent(
                replacement_source,
                RecoveryPolicy {
                    limit: RestartLimit::new(2, Duration::from_secs(30)),
                    delay: RestartRelease::immediate(),
                    failure: PoolFailureReaction::RetireRole,
                },
            ),
            backlog: BacklogCapacity::new(4),
            dwell: None,
            bindings: BindingCapacity::new(4).expect("positive binding capacity"),
            interruption: RetryOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(diagnostics),
        },
    )
    .unwrap_or_else(|_| panic!("stale-fence keyed pool builds"))
}

#[tokio::test]
async fn keyed_pool_fences_stale_worker_generation_completion_to_diagnostics() {
    let stashed = Arc::new(Mutex::new(None));
    let stale_token = Arc::new(());
    let binding_token = Arc::new(());
    let app = App::begin().open().await.expect("application starts");
    let mut app = app.ready().await.expect("application starts");
    let mut diagnostics = app
        .external::<StaleDiagnostics>()
        .expect("diagnostics mailbox established");
    let mut customer = app
        .external::<StaleOutcomes>()
        .expect("customer mailbox established");

    let pool =
        build_stale_fence_keyed_pool(&stashed, Arc::clone(&stale_token), diagnostics.recipient());
    let root = app
        .launch(pool)
        .await
        .expect("stale-fence keyed pool launches");
    let pool_recipient = root.established_recipient();

    customer
        .send(
            &pool_recipient,
            KeyedCommand::submit(
                SubmissionId::new(1),
                AccountKey::with_custody("acct", Arc::clone(&binding_token)),
                77_u8,
                customer.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("submit job");
    let accepted = within(customer.receive())
        .await
        .expect("accepted outcome")
        .message;
    let KeyedOutcome::Accepted {
        submission,
        job,
        binding,
    } = accepted
    else {
        panic!("expected Accepted outcome");
    };
    assert_eq!(submission, SubmissionId::new(1));
    assert_eq!(binding.role(), &ShardRole::Primary);

    // Before shutdown, the diagnostic exclusively owns the fenced stale gen-1 completion token.
    let fenced: StaleDiagnostic = within(diagnostics.receive())
        .await
        .expect("diagnostic mailbox receives fenced stale gen-1 completion")
        .message;
    assert_diagnostic_owns_token(fenced, &stale_token, "stale gen-1 completion");

    let completed = within(customer.receive())
        .await
        .expect("completed outcome")
        .message;
    let KeyedOutcome::Completed {
        job: completed_job,
        binding: completed_binding,
        worker_result,
    } = completed
    else {
        panic!("expected genuine Completed outcome");
    };
    assert_eq!(completed_job, job);
    assert_eq!(completed_binding.role(), binding.role());
    assert_eq!(completed_binding.generation(), binding.generation());
    assert_eq!(worker_result.value, 77);

    customer
        .send(&pool_recipient, KeyedCommand::shutdown())
        .await
        .expect("shutdown pool");
    let removed: StaleDiagnostic = within(diagnostics.receive())
        .await
        .expect("shutdown emits BindingRemoved diagnostic for retained acct binding")
        .message;
    assert_diagnostic_owns_token(removed, &binding_token, "shutdown BindingRemoved");

    let exit = within(root.termination()).await;
    assert_eq!(exit, Ok(Exit::Normal));

    customer.close_admission();
    let extra_customer = customer.receive().await;
    assert!(
        extra_customer.is_none(),
        "stale gen-1 completion must never reach customer"
    );
    diagnostics.close_admission();
    let extra_diagnostic = diagnostics.receive().await;
    assert!(
        extra_diagnostic.is_none(),
        "only the stale completion and shutdown BindingRemoved diagnostics should be emitted"
    );

    let report = retired_clean(app).await;
    assert_single_pool_retired(&report, root.address());
}

// ---------------------------------------------------------------------------
// POOL-09: Rebalance & unbind races during in-flight completion & replacement
// ---------------------------------------------------------------------------

#[tokio::test]
async fn keyed_pool_rebalance_during_inflight_preserves_admitted_evidence_and_routes_new_work() {
    let CapabilityHost {
        sender,
        mut requests,
    } = capability_host::<HoldRequestKind, Never>(
        MailboxCapacity::new(8).expect("positive capability host capacity"),
    );
    let admitted = Arc::new(AtomicUsize::new(0));
    let (activation_tx, mut activation_rx) = mpsc::channel(4);
    let pool = build_replacement_keyed_pool(
        OrderedRoles::new(ShardRole::Primary, [ShardRole::Replica])
            .expect("Primary and Replica roles"),
        FailOnInterruption,
        &admitted,
        activation_tx,
    );

    let app = App::begin().open().await.expect("application starts");
    let mut app = app.ready().await.expect("application starts");
    let root = app
        .launch(pool.with_interpreter(move || sender.clone()))
        .await
        .expect("two-role keyed pool launches");
    expect_activated(&mut activation_rx, ShardRole::Primary, 1).await;
    expect_activated(&mut activation_rx, ShardRole::Replica, 1).await;

    let pool_recipient = root.established_recipient();
    let mut customer = app
        .external::<KeyedCustomerProtocol>()
        .expect("customer mailbox established");
    let mut bindings = app
        .external::<KeyedBindingProtocol>()
        .expect("binding mailbox established");

    let first = submit_accepted(
        &mut customer,
        &pool_recipient,
        1,
        "acct",
        KeyedJob::new("inflight-primary", 11),
        ShardRole::Primary,
    )
    .await;
    let ticket1 =
        next_assigned_ticket(&mut requests, ShardRole::Primary, "inflight-primary", 11).await;

    // While job 1 is held in flight on Primary (gen 1), rebalance "acct" to Replica (gen 2).
    let current = expect_rebalanced(
        &mut bindings,
        &pool_recipient,
        1,
        "acct",
        &first.binding,
        ShardRole::Replica,
    )
    .await;

    // Job 2 on "acct" routes to Replica under gen 2 and completes ahead of held job 1.
    let second = submit_accepted(
        &mut customer,
        &pool_recipient,
        2,
        "acct",
        KeyedJob::new("routed-replica", 22),
        ShardRole::Replica,
    )
    .await;
    assert_eq!(second.binding.generation(), current.generation());
    let ticket2 =
        next_assigned_ticket(&mut requests, ShardRole::Replica, "routed-replica", 22).await;
    ticket2
        .complete(WorkerVerdict::Complete(22))
        .unwrap_or_else(|_| panic!("complete job 2 on Replica"));
    expect_completed(&mut customer, &second.job, &second.binding, 22).await;

    // Releasing job 1 completes with its original admitted BindingEvidence (Primary, gen 1).
    ticket1
        .complete(WorkerVerdict::Complete(11))
        .unwrap_or_else(|_| panic!("complete job 1 on Primary"));
    expect_completed(&mut customer, &first.job, &first.binding, 11).await;

    let _ = expect_binding_rejected(
        &mut bindings,
        &pool_recipient,
        RejectedBindingCheck {
            request_id: 2,
            key: "acct",
            expected: BindingExpectation::Exact(first.binding.generation().clone()),
            op: BindingOp::Unbind,
            expected_reason: BindingRejection::StaleExpectation {
                actual: BindingExpectation::Exact(current.generation().clone()),
            },
        },
    )
    .await;

    assert_eq!(admitted.load(Ordering::Relaxed), 2);
    shutdown_pool_cleanly(app, root, &mut customer, Some(&mut bindings)).await;
}

async fn rebind_and_serve_replica_mid_replacement(
    customer: &mut ExternalActor<KeyedCustomerProtocol>,
    bindings: &mut ExternalActor<KeyedBindingProtocol>,
    requests: &mut mpsc::Receiver<HoldTicket>,
    pool_recipient: &EstablishedRecipient<KeyedCommandProtocol>,
    stale_gen: &BindingGeneration,
) -> BindingEvidence<ShardRole> {
    bindings
        .send(
            pool_recipient,
            KeyedCommand::rebalance(
                BindingRequestId::new(3),
                AccountKey::new("acct"),
                BindingExpectation::Absent,
                ShardRole::Replica,
                bindings.recipient(),
            ),
        )
        .await
        .expect("bind acct to Replica mid-replacement");
    let BindingReply::Bound { request, current } = next_binding_reply(bindings).await else {
        panic!("absent rebind during replacement must succeed");
    };
    assert_eq!(request, BindingRequestId::new(3));
    assert_eq!(current.role(), &ShardRole::Replica);
    assert_ne!(current.generation(), stale_gen);

    let _ = expect_binding_rejected(
        bindings,
        pool_recipient,
        RejectedBindingCheck {
            request_id: 4,
            key: "acct",
            expected: BindingExpectation::Exact(stale_gen.clone()),
            op: BindingOp::Rebalance(ShardRole::Primary),
            expected_reason: BindingRejection::StaleExpectation {
                actual: BindingExpectation::Exact(current.generation().clone()),
            },
        },
    )
    .await;

    let second = submit_accepted(
        customer,
        pool_recipient,
        2,
        "acct",
        KeyedJob::new("replica-while-primary-replaces", 22),
        ShardRole::Replica,
    )
    .await;
    assert_eq!(second.binding.generation(), current.generation());
    let ticket2 = next_assigned_ticket(
        requests,
        ShardRole::Replica,
        "replica-while-primary-replaces",
        22,
    )
    .await;
    ticket2
        .complete(WorkerVerdict::Complete(22))
        .unwrap_or_else(|_| panic!("complete job 2 on Replica"));
    expect_completed(customer, &second.job, &second.binding, 22).await;
    current
}

#[tokio::test]
async fn keyed_pool_unbind_during_inflight_and_worker_replacement_preserves_admitted_evidence() {
    let CapabilityHost {
        sender,
        mut requests,
    } = capability_host::<HoldRequestKind, Never>(
        MailboxCapacity::new(8).expect("positive capability host capacity"),
    );
    let admitted = Arc::new(AtomicUsize::new(0));
    let (prep_held_tx, prep_held_rx) = oneshot::channel();
    let (prep_release_tx, prep_release_rx) = oneshot::channel();
    let (activation_tx, mut activation_rx) = mpsc::channel(8);

    let pool = build_held_preparation_keyed_pool(HeldPreparationConfig {
        roles: OrderedRoles::new(ShardRole::Primary, [ShardRole::Replica])
            .expect("Primary and Replica roles"),
        admitted: Arc::clone(&admitted),
        replica_mode: WorkerStartMode::ServeAssignments,
        interruption: RetryOnInterruption,
        backlog: 4,
        prep_held_tx,
        prep_release_rx,
        activations: activation_tx,
        replacement_custody: None,
        diagnostics: DiagnosticDisposition::terminate(),
    });

    let app = App::begin().open().await.expect("application starts");
    let mut app = app.ready().await.expect("application starts");
    let root = app
        .launch(pool.with_interpreter(move || sender.clone()))
        .await
        .expect("held-replacement keyed pool launches");
    expect_activated(&mut activation_rx, ShardRole::Primary, 1).await;
    expect_activated(&mut activation_rx, ShardRole::Replica, 1).await;

    let pool_recipient = root.established_recipient();
    let mut customer = app
        .external::<KeyedCustomerProtocol>()
        .expect("customer mailbox established");
    let mut bindings = app
        .external::<KeyedBindingProtocol>()
        .expect("binding mailbox established");

    let label = "inflight-across-unbind-and-restart";
    let first = submit_accepted(
        &mut customer,
        &pool_recipient,
        1,
        "acct",
        KeyedJob::new(label, 11),
        ShardRole::Primary,
    )
    .await;
    let ticket1 = next_assigned_ticket(&mut requests, ShardRole::Primary, label, 11).await;

    // Unbind "acct" while job 1 is held in flight on Primary (gen 1) and fence stale gen 1.
    expect_unbound(&mut bindings, &pool_recipient, 1, "acct", &first.binding).await;
    let stale_check = RejectedBindingCheck {
        request_id: 2,
        key: "acct",
        expected: BindingExpectation::Exact(first.binding.generation().clone()),
        op: BindingOp::Unbind,
        expected_reason: BindingRejection::StaleExpectation {
            actual: BindingExpectation::Absent,
        },
    };
    let _ = expect_binding_rejected(&mut bindings, &pool_recipient, stale_check).await;

    // Stop Primary gen 1 without completing; replacement pauses in HeldPreparationSource.
    ticket1
        .complete(WorkerVerdict::StopWithoutCompleting)
        .unwrap_or_else(|_| panic!("stop Primary gen 1 to trigger replacement"));
    let preparing_role = within(prep_held_rx)
        .await
        .expect("Primary replacement pauses in held preparation");
    assert_eq!(preparing_role, ShardRole::Primary);

    let current = rebind_and_serve_replica_mid_replacement(
        &mut customer,
        &mut bindings,
        &mut requests,
        &pool_recipient,
        first.binding.generation(),
    )
    .await;

    // Release Primary gen 2; RetryOnInterruption completes job 1 under original (Primary, gen 1).
    prep_release_tx
        .send(())
        .unwrap_or_else(|()| panic!("release Primary replacement preparation"));
    expect_activated(&mut activation_rx, ShardRole::Primary, 2).await;
    let ticket1_retry = next_assigned_ticket(&mut requests, ShardRole::Primary, label, 11).await;
    ticket1_retry
        .complete(WorkerVerdict::Complete(11))
        .unwrap_or_else(|_| panic!("complete retried job 1 on Primary gen 2"));
    expect_completed(&mut customer, &first.job, &first.binding, 11).await;
    assert_eq!(admitted.load(Ordering::Relaxed), 3);

    // Confirm completing job 1 under (Primary, gen 1) left "acct" bound to (Replica, gen 2).
    expect_unbound(&mut bindings, &pool_recipient, 5, "acct", &current).await;
    shutdown_pool_cleanly(app, root, &mut customer, Some(&mut bindings)).await;
}

// ---------------------------------------------------------------------------
// POOL-10: KeyedPool shutdown with queued + in-flight jobs & Retiring fence
// ---------------------------------------------------------------------------

async fn park_replica_after_ready(
    requests: &mut mpsc::Receiver<HoldTicket>,
    prep_held_rx: oneshot::Receiver<ShardRole>,
    activation_rx: &mut mpsc::Receiver<ActivatedWorker>,
) {
    // StartupLimit(1) with [Replica, Primary] ensures Primary activates strictly after
    // KeyedPool has processed Replica's WorkerStartupReady (Replica is deterministically Ready).
    expect_activated(activation_rx, ShardRole::Replica, 1).await;
    expect_activated(activation_rx, ShardRole::Primary, 1).await;

    let replica_idle = next_ticket(requests).await;
    assert_eq!(*replica_idle.operation(), HoldRequestKind::IdleExit);
    replica_idle
        .complete(WorkerVerdict::StopIdle)
        .unwrap_or_else(|_| panic!("stop ready Replica to park replacement preparation"));
    let preparing_role = within(prep_held_rx)
        .await
        .expect("Replica enters held replacement preparation");
    assert_eq!(preparing_role, ShardRole::Replica);
}

async fn expect_shutdown_returns(
    customer: &mut ExternalActor<KeyedCustomerProtocol>,
    queued: &AcceptedJob,
    inflight: &AcceptedJob,
) {
    let KeyedOutcome::ReturnedQueued {
        job: returned_queued_job,
        binding: returned_queued_binding,
        payload: returned_queued_payload,
        reason: returned_queued_reason,
    } = next_outcome(customer).await
    else {
        panic!("queued job must return as ReturnedQueued on shutdown");
    };
    assert_eq!(returned_queued_job, queued.job);
    assert_eq!(returned_queued_binding.role(), &ShardRole::Primary);
    assert_eq!(
        returned_queued_binding.generation(),
        queued.binding.generation()
    );
    assert_eq!(returned_queued_payload, KeyedJob::new("queued-two", 22));
    assert_eq!(
        returned_queued_reason,
        KeyedQueuedReturnReason::PoolShutdown
    );

    let KeyedOutcome::AssignedFailed {
        job: failed_job,
        binding: failed_binding,
        reason: failed_reason,
    } = next_outcome(customer).await
    else {
        panic!("in-flight job must end as AssignedFailed on shutdown");
    };
    assert_eq!(failed_job, inflight.job);
    assert_eq!(failed_binding.role(), &ShardRole::Primary);
    assert_eq!(failed_binding.generation(), inflight.binding.generation());
    assert_eq!(failed_reason, KeyedAssignedReturnReason::PoolShutdown);
}

struct RetiringDrainWitness {
    ticket1: HoldTicket,
    prep_release_tx: oneshot::Sender<()>,
    replacement_token: Arc<()>,
}

async fn verify_retiring_fence_and_drain(
    customer: &mut ExternalActor<KeyedCustomerProtocol>,
    diagnostics: &mut ExternalActor<HeldPrepDiagnostics>,
    root: &ActorEndpoint<KeyedCommandProtocol>,
    witness: RetiringDrainWitness,
) {
    let pool_recipient = root.established_recipient();
    let retiring_submit_token = Arc::new(());
    customer
        .send(
            &pool_recipient,
            KeyedCommand::submit(
                SubmissionId::new(3),
                AccountKey::new("acct"),
                KeyedJob::with_custody("during-retiring", 33, Arc::clone(&retiring_submit_token)),
                customer.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("submit job 3 while pool is Retiring");
    let fenced: HeldPrepDiagnostic = within(diagnostics.receive())
        .await
        .expect("Retiring submission must be fenced into diagnostics")
        .message;
    assert_diagnostic_owns_token(fenced, &retiring_submit_token, "Retiring submission");

    witness
        .ticket1
        .complete(WorkerVerdict::StopWithoutCompleting)
        .unwrap_or_else(|_| panic!("release Primary in-flight hold during shutdown drain"));
    witness
        .prep_release_tx
        .send(())
        .unwrap_or_else(|()| panic!("release Replica held preparation"));
    let cancelled: HeldPrepDiagnostic = within(diagnostics.receive())
        .await
        .expect("released preparation during Retiring reports WorkerReplacementFailed")
        .message;
    assert_diagnostic_owns_token(
        cancelled,
        &witness.replacement_token,
        "cancelled Replica replacement",
    );

    let exit = within(root.termination()).await;
    assert_eq!(exit, Ok(Exit::Normal));

    customer.close_admission();
    let extra_customer = customer.receive().await;
    assert!(
        extra_customer.is_none(),
        "Retiring must never produce spurious Accepted or late Completed outcomes"
    );
    diagnostics.close_admission();
    let extra_diagnostic = diagnostics.receive().await;
    assert!(
        extra_diagnostic.is_none(),
        "strictly BindingRemoved, fenced Retiring submit, and cancelled replacement diagnostics expected"
    );
}

#[tokio::test]
async fn keyed_pool_shutdown_returns_queued_fails_inflight_and_fences_retiring_submissions() {
    let CapabilityHost {
        sender,
        mut requests,
    } = capability_host::<HoldRequestKind, Never>(
        MailboxCapacity::new(8).expect("positive capability host capacity"),
    );
    let admitted = Arc::new(AtomicUsize::new(0));
    let (prep_held_tx, prep_held_rx) = oneshot::channel();
    let (prep_release_tx, prep_release_rx) = oneshot::channel();
    let (activation_tx, mut activation_rx) = mpsc::channel(8);
    let binding_token = Arc::new(());
    let replacement_token = Arc::new(());

    let app = App::begin().open().await.expect("application starts");
    let mut app = app.ready().await.expect("application starts");
    let mut diagnostics = app
        .external::<HeldPrepDiagnostics>()
        .expect("diagnostics mailbox established");
    let mut customer = app
        .external::<KeyedCustomerProtocol>()
        .expect("customer mailbox established");

    let pool = build_held_preparation_keyed_pool(HeldPreparationConfig {
        roles: OrderedRoles::new(ShardRole::Replica, [ShardRole::Primary])
            .expect("Replica then Primary startup order"),
        admitted: Arc::clone(&admitted),
        replica_mode: WorkerStartMode::StopWhenIdle,
        interruption: FailOnInterruption,
        backlog: 2,
        prep_held_tx,
        prep_release_rx,
        activations: activation_tx,
        replacement_custody: Some(Arc::clone(&replacement_token)),
        diagnostics: DiagnosticDisposition::deliver_to(diagnostics.recipient()),
    });
    let root = app
        .launch(pool.with_interpreter(move || sender.clone()))
        .await
        .expect("shutdown keyed pool launches");
    park_replica_after_ready(&mut requests, prep_held_rx, &mut activation_rx).await;

    let pool_recipient = root.established_recipient();
    let inflight = submit_accepted_key(
        &mut customer,
        &pool_recipient,
        1,
        AccountKey::with_custody("acct", Arc::clone(&binding_token)),
        KeyedJob::new("inflight-one", 11),
        ShardRole::Primary,
    )
    .await;
    let ticket1 = next_assigned_ticket(&mut requests, ShardRole::Primary, "inflight-one", 11).await;
    let queued = submit_accepted(
        &mut customer,
        &pool_recipient,
        2,
        "acct",
        KeyedJob::new("queued-two", 22),
        ShardRole::Primary,
    )
    .await;
    assert_eq!(queued.binding.generation(), inflight.binding.generation());

    customer
        .send(&pool_recipient, KeyedCommand::shutdown())
        .await
        .expect("send KeyedCommand::shutdown");
    let removed: HeldPrepDiagnostic = within(diagnostics.receive())
        .await
        .expect("shutdown emits BindingRemoved diagnostic")
        .message;
    assert_diagnostic_owns_token(removed, &binding_token, "shutdown BindingRemoved");
    expect_shutdown_returns(&mut customer, &queued, &inflight).await;

    verify_retiring_fence_and_drain(
        &mut customer,
        &mut diagnostics,
        &root,
        RetiringDrainWitness {
            ticket1,
            prep_release_tx,
            replacement_token,
        },
    )
    .await;

    let report = retired_clean(app).await;
    let extra_activation = activation_rx.recv().await;
    assert!(
        extra_activation.is_none(),
        "Replica gen 2 must never activate after preparation completes during Retiring"
    );
    assert_eq!(admitted.load(Ordering::Relaxed), 1);
    assert_single_pool_retired(&report, root.address());
}
