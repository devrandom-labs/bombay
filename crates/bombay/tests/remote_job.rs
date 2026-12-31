//! Layer 4 end-to-end mTLS job delivery, two-process crash/reconnect (`C-05`),
//! bounded backlog draining (`OUT-02`), crash-safe job rows (`OUT-04`),
//! single-apply recipient deduplication (`OUT-05`), true `Network::router` outage/reconnect,
//! and Law 2 defect-inversion integration tests (`#868`).
#![cfg(all(feature = "remote", feature = "durable"))]

mod network_support;

use core::convert::Infallible;
use core::future::{Future, pending, ready};
use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use core::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use core::time::Duration;
use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;

use bombay::durable::{
    Decision, DurableStoreBackend, Entities, EntityRef, Handled, Hosted, IntakeStart, JobChange,
    JobDraft, JobQueue, JobQueueHosting, JobSource, JobStatus, Namespace, ProjectedEvent,
    StoreConfig,
};
use bombay::ports::identity::{
    AdvertisedProtocol, AdvertisementEndpoint, AdvertisementLimits, AdvertisementRouteInput,
    AdvertisementVersion, AuthorityTime, AuthorizationDenial, CompatibilityRequirement,
    DeploymentId, DiscoveryEpoch, EvidenceClaims, ForwardingSupport, IdentityAssurance,
    NodeAdvertisement, NodeAdvertisementInput, NodeAid, ProtectionInput, ProtocolName,
    RequestBinding, RouteCache, RouteCacheConfig, RouteResolution, RouteTime, RouteUpdateOutcome,
    RuntimeSessionId, TenantId, VerificationFailure, VerificationInput,
};
use bombay::ports::job::{
    DiscardReason, IdempotencyKey, JobAttempt, JobDelivery, JobId, JobOrigin, JobOutcome, JobPhase,
    JobQueueName, JobQueueSchema, JobTimings, JobWorker, ManualPersistentClock, Occurrence,
    PersistentTimestamp, PriorAttempt, RetryPolicy,
};
use bombay::prelude::*;
use bombay::remote::{
    InboundJobDelivery, JobDeliveryOutcome, JobPeerResolver, JobResponder, MeshControl, Network,
    ResolvedJobPeer, ZenohJobError, ZenohJobTransport, job_protocol_name,
};
use bombay::testing::SimulatedMeshIdentity;
use bombay_durable_drivers::fjall::FjallStore;
use bombay_durable_drivers::memory::InMemoryStore;
use bombay_durable_drivers::tempdir;
use mnesis::{AggregateState, DomainEvent, Events, Handle};
use mnesis_store::{RawEventStore, Store};
use network_support::network::endpoints;
use network_support::network::reserve_localhost_addresses;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::spawn_blocking;
use tokio::time::{Instant, sleep, timeout};

const SENDER_AID: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const RECIPIENT_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const ROUTER_AID: &str = "EHJvdXRlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECRET: u64 = 0x8681;
const TEST_BOUND: Duration = Duration::from_secs(45);
const TRANSPORT_TIMEOUT: Duration = Duration::from_millis(800);
const PROBE_TIMEOUT: Duration = Duration::from_millis(400);
/// Longer than any call timeout, so an attempt ends with the transport's own answer.
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(20);
/// Longest a law waits for the queue to end the attempts it is due to run.
const PATIENCE: Duration = Duration::from_secs(20);
/// Longer than any retry delay of a law, jitter included.
const PAST_RETRY: Duration = Duration::from_secs(1);
const POLL_PAUSE: Duration = Duration::from_millis(5);
/// The first instant of every manual clock.
const START: PersistentTimestamp = PersistentTimestamp::from_unix_millis(1_000_000);
const LOG_CAPACITY: usize = 1_024;
const DENY_ALLOW: u8 = 0;
const DENY_FORBIDDEN: u8 = 1;

const ENV_CHILD_ROLE: &str = "BOMBAY_JOB_CHILD_ROLE";
const ENV_CHILD_MODE: &str = "BOMBAY_JOB_CHILD_MODE";
const ENV_CHILD_ADDR: &str = "BOMBAY_JOB_CHILD_ADDR";
const ENV_CHILD_STORE: &str = "BOMBAY_JOB_CHILD_STORE";

// =============================================================================
// Origin and Recipient Families
// =============================================================================

/// What one job asks of its recipient.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
enum Order {
    /// Asks whether the route answers. A responder applies nothing for it.
    Probe,
    Credit(u64),
    /// Asks for more than the recipient ever holds, so its aggregate rejects it.
    Overdraw,
}

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
enum OriginEvent {
    /// Each order becomes one job, in this order.
    Placed(Vec<Order>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct OriginState {
    placements: u64,
}

impl AggregateState for OriginState {
    type Event = OriginEvent;

    fn initial() -> Self {
        Self { placements: 0 }
    }

    fn apply(self, OriginEvent::Placed(_): &OriginEvent) -> Self {
        Self {
            placements: self.placements.saturating_add(1),
        }
    }
}

#[mnesis::aggregate(state = OriginState, error = Infallible, id = String)]
struct OriginAccount;

struct PlaceOrders(Vec<Order>);

impl Handle<PlaceOrders> for OriginAccount {
    fn handle(
        _state: &OriginState,
        PlaceOrders(orders): PlaceOrders,
    ) -> Result<Option<Events<OriginEvent>>, Infallible> {
        Ok(Some(Events::new(OriginEvent::Placed(orders))))
    }
}

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
enum LedgerEvent {
    Credited(u64),
    Debited(u64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct AccountState {
    balance: u64,
    applied: u64,
}

impl AggregateState for AccountState {
    type Event = LedgerEvent;

    fn initial() -> Self {
        Self {
            balance: 0,
            applied: 0,
        }
    }

    fn apply(self, event: &LedgerEvent) -> Self {
        match event {
            LedgerEvent::Credited(amount) => Self {
                balance: self.balance.saturating_add(*amount),
                applied: self.applied.saturating_add(1),
            },
            LedgerEvent::Debited(amount) => Self {
                balance: self.balance.saturating_sub(*amount),
                applied: self.applied.saturating_add(1),
            },
        }
    }
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("insufficient balance {balance} for debit {requested}")]
struct InsufficientBalance {
    balance: u64,
    requested: u64,
}

#[mnesis::aggregate(state = AccountState, error = InsufficientBalance, id = String)]
struct RecipientAccount;

struct Credit(u64);
struct Debit(u64);

impl Handle<Credit> for RecipientAccount {
    fn handle(
        _state: &AccountState,
        command: Credit,
    ) -> Result<Option<Events<LedgerEvent>>, InsufficientBalance> {
        Ok(Some(Events::new(LedgerEvent::Credited(command.0))))
    }
}

impl Handle<Debit> for RecipientAccount {
    fn handle(
        state: &AccountState,
        command: Debit,
    ) -> Result<Option<Events<LedgerEvent>>, InsufficientBalance> {
        if state.balance < command.0 {
            return Err(InsufficientBalance {
                balance: state.balance,
                requested: command.0,
            });
        }
        Ok(Some(Events::new(LedgerEvent::Debited(command.0))))
    }
}

fn aid(qb64: &str) -> NodeAid {
    qb64.parse().expect("valid test node AID")
}

fn deployment(name: &str) -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from(name)).expect("valid deployment")
}

fn protocol_name(name: &str) -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from(name)).expect("valid protocol")
}

fn namespace(dep: &str, family: &str, controller: NodeAid) -> Namespace {
    Namespace::new(
        deployment(dep),
        TenantId::default(),
        protocol_name(family),
        controller.into(),
    )
}

// =============================================================================
// Queues and the Sending Application
// =============================================================================

struct RecipientQueue;

impl JobQueueSchema for RecipientQueue {
    const NAME: &'static str = "recipient";
    type Payload = Order;
}

struct AckOnlyQueue;

impl JobQueueSchema for AckOnlyQueue {
    const NAME: &'static str = "ackonly";
    type Payload = Order;
}

struct RejectQueue;

impl JobQueueSchema for RejectQueue {
    const NAME: &'static str = "rejectlaw2";
    type Payload = Order;
}

struct EphemeralQueue;

impl JobQueueSchema for EphemeralQueue {
    const NAME: &'static str = "ephemeral";
    type Payload = Order;
}

struct RestrictedQueue;

impl JobQueueSchema for RestrictedQueue {
    const NAME: &'static str = "restricted";
    type Payload = Order;
}

fn queue_name<Q: JobQueueSchema>() -> JobQueueName {
    JobQueueName::new(Q::NAME).expect("a valid queue name")
}

struct PlacedOrders;

impl<Q: JobQueueSchema<Payload = Order>> JobSource<Q> for PlacedOrders {
    type Event = OriginEvent;

    fn changes(
        &self,
        event: &ProjectedEvent<OriginEvent>,
    ) -> impl IntoIterator<Item = JobChange<Q>> {
        let OriginEvent::Placed(orders) = &event.event;
        orders
            .iter()
            .map(|order| JobChange::Enqueue(JobDraft::new(*order)))
            .collect::<Vec<_>>()
    }
}

#[derive(Clone)]
struct SinglePeerResolver {
    target: NodeAid,
}

impl SinglePeerResolver {
    fn recipient() -> Self {
        Self {
            target: aid(RECIPIENT_AID),
        }
    }
}

impl<Q: JobQueueSchema> JobPeerResolver<Q> for SinglePeerResolver {
    type Error = Infallible;

    fn resolve(
        &self,
        _attempt: &JobAttempt<Q::Payload>,
    ) -> impl Future<Output = Result<ResolvedJobPeer, Infallible>> + Send {
        ready(Ok(ResolvedJobPeer::new(self.target.clone())))
    }
}

type SenderTransport = ZenohJobTransport<SimulatedMeshIdentity, SinglePeerResolver>;
type SendError = ZenohJobError<Infallible>;

/// How one attempt ended, as its worker saw it.
#[derive(Clone, Debug, Eq, PartialEq)]
enum Sent {
    Reported(JobOutcome),
    /// The request left this node and nothing says what it did.
    Uncertain,
    /// The transport failed before the request left this node.
    Unsent,
    /// The queue dropped the attempt before it ended.
    Dropped,
}

#[derive(Clone, Debug)]
struct SeenAttempt {
    id: JobId,
    order: Order,
    number: u32,
    prior: PriorAttempt,
    sent: Sent,
}

/// Reports its attempt when it is dropped, so also when the queue drops the attempt.
struct AttemptReport<'log> {
    log: &'log mpsc::Sender<SeenAttempt>,
    seen: SeenAttempt,
}

impl Drop for AttemptReport<'_> {
    fn drop(&mut self) {
        // A law that has seen enough no longer listens.
        let _listening = self.log.try_send(self.seen.clone());
    }
}

/// What the worker tells its queue about a request whose outcome it does not know.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LostAttempt {
    /// The transport's own error.
    Conserved,
    /// The simulated defect: a `Retry`, as if the recipient had answered.
    ReportedAsRetry,
}

/// The production transport, with a record of every attempt.
struct ObservedTransport {
    transport: SenderTransport,
    lost: LostAttempt,
    log: mpsc::Sender<SeenAttempt>,
}

impl<Q: JobQueueSchema<Payload = Order>> JobWorker<Q> for ObservedTransport {
    type Error = SendError;

    async fn run(&self, attempt: JobAttempt<Order>) -> Result<JobOutcome, SendError> {
        let mut report = AttemptReport {
            log: &self.log,
            seen: SeenAttempt {
                id: *attempt.delivery().id(),
                order: *attempt.payload(),
                number: attempt.attempt().get(),
                prior: attempt.prior(),
                sent: Sent::Dropped,
            },
        };
        let ended = JobWorker::<Q>::run(&self.transport, attempt).await;
        report.seen.sent = match &ended {
            Ok(outcome) => Sent::Reported(outcome.clone()),
            Err(ZenohJobError::Uncertain(_)) => Sent::Uncertain,
            Err(
                ZenohJobError::Resolver(_)
                | ZenohJobError::Protection(_)
                | ZenohJobError::Transport(_),
            ) => Sent::Unsent,
        };
        match (ended, self.lost) {
            (Err(ZenohJobError::Uncertain(_)), LostAttempt::ReportedAsRetry) => {
                Ok(JobOutcome::Retry)
            }
            (ended, _) => ended,
        }
    }
}

/// One start of the sending application. Its clock stands still until the law moves it, so a
/// failed attempt is not tried again before the law says so.
struct SenderHosting<'law, Backend> {
    dep: &'law str,
    network: Network,
    store: Store<Backend>,
    clock: &'law ManualPersistentClock,
    call_timeout: Duration,
    attempt_timeout: Duration,
    lost: LostAttempt,
    retry: RetryPolicy,
    max_running: NonZeroUsize,
}

/// The running sending application, whose origin events feed queue `Q`.
struct Sender<Q: JobQueueSchema> {
    origins: Entities<OriginAccount>,
    queue: JobQueue<Q>,
    probe: SenderTransport,
    clock: ManualPersistentClock,
    attempts: mpsc::Receiver<SeenAttempt>,
}

fn deadline_after(bound: Duration) -> Instant {
    Instant::now()
        .checked_add(bound)
        .expect("a law ends in representable time")
}

impl<Q: JobQueueSchema> Sender<Q> {
    /// Probe queue `Route` until its recipient answers. A probe is no job of the sender's
    /// queue, so it costs none of them an attempt.
    async fn await_route_ready<Route: JobQueueSchema<Payload = Order>>(&self) {
        let queue = queue_name::<Route>();
        let origin =
            JobOrigin::Caller(IdempotencyKey::new(*b"probe").expect("a valid idempotency key"));
        let id = JobId::from_bytes([0xA5; 32]);
        let mut payload = Vec::new();
        ciborium::into_writer(&Order::Probe, &mut payload).expect("encode the probe");
        let delivery = JobDelivery::received(queue, origin, id, Occurrence::Single, payload);
        let deadline = deadline_after(Duration::from_secs(12));
        while Instant::now() < deadline {
            let attempt = JobAttempt::new(
                delivery.clone(),
                Order::Probe,
                NonZeroU32::MIN,
                PriorAttempt::Resolved,
            );
            let answered = JobWorker::<Route>::run(&self.probe, attempt).await;
            if matches!(answered, Ok(JobOutcome::Done)) {
                return;
            }
            sleep(Duration::from_millis(25)).await;
        }
        panic!(
            "job route `{}` did not become ready within 12s",
            Route::NAME
        );
    }

    /// Commit one event that asks for one job per order.
    async fn place(&self, account: &str, orders: Vec<Order>) {
        let decision = self
            .origins
            .get(account)
            .handle(PlaceOrders(orders))
            .await
            .expect("the origin commits its orders");
        assert!(matches!(decision, Decision::Changed(_)));
    }

    async fn next_attempt(&mut self) -> SeenAttempt {
        timeout(PATIENCE, self.attempts.recv())
            .await
            .expect("the queue ends a due attempt in time")
            .expect("the worker outlives the law")
    }

    async fn take_attempts(&mut self, wanted: usize) -> Vec<SeenAttempt> {
        let mut taken = Vec::with_capacity(wanted);
        while taken.len() < wanted {
            taken.push(self.next_attempt().await);
        }
        taken
    }

    /// The attempts that ended since the last look.
    fn ended_attempts(&mut self) -> Vec<SeenAttempt> {
        core::iter::from_fn(|| self.attempts.try_recv().ok()).collect()
    }

    fn pass_retry_delay(&self) {
        let _now = self
            .clock
            .advance(PAST_RETRY)
            .expect("the law's clock advances");
    }

    /// The job's row once no attempt runs and none is due.
    async fn at_rest(&self, id: &JobId) -> JobStatus {
        let deadline = deadline_after(PATIENCE);
        loop {
            let status = self
                .queue
                .status(id)
                .await
                .expect("read the job's row")
                .expect("the job's row is kept");
            let fields = status.row().fields();
            let open = match fields.phase {
                JobPhase::Running { .. } => true,
                JobPhase::Scheduled => fields.attention <= self.clock.clock().now(),
                JobPhase::Done | JobPhase::Discarded(_) => false,
            };
            if !open {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "the job never came to rest: {fields:?}"
            );
            sleep(POLL_PAUSE).await;
        }
    }

    async fn all_at_rest(&self, ids: &[JobId]) -> Vec<JobStatus> {
        let mut statuses = Vec::with_capacity(ids.len());
        for id in ids {
            statuses.push(self.at_rest(id).await);
        }
        statuses
    }

    /// Pass one retry delay after another until every job is done.
    async fn drain(&self, ids: &[JobId], pause: Duration) {
        let deadline = deadline_after(PATIENCE);
        loop {
            let statuses = self.all_at_rest(ids).await;
            if statuses
                .iter()
                .all(|status| status.row().fields().phase == JobPhase::Done)
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the backlog did not drain: {statuses:?}"
            );
            self.pass_retry_delay();
            sleep(pause).await;
        }
    }
}

/// Run `work` beside a sending application that must start and stop cleanly.
async fn with_sender<Q, Backend, Output>(
    hosting: SenderHosting<'_, Backend>,
    work: impl AsyncFnOnce(Sender<Q>) -> Output,
) -> Output
where
    Q: JobQueueSchema<Payload = Order>,
    Backend: DurableStoreBackend,
{
    let SenderHosting {
        dep,
        network,
        store,
        clock,
        call_timeout,
        attempt_timeout,
        lost,
        retry,
        max_running,
    } = hosting;
    let sender_aid = aid(SENDER_AID);
    let (log, attempts) = mpsc::channel(LOG_CAPACITY);
    let timings = JobTimings::standard(attempt_timeout).expect("a positive attempt timeout");
    let reading = clock.clock();
    let mut app = App::begin()
        .store(StoreConfig::new(store).namespace(namespace(dep, "origin", sender_aid.clone())))
        .test_identity(SimulatedMeshIdentity::new(
            sender_aid,
            deployment(dep),
            network,
            SECRET,
        ))
        .open()
        .await
        .expect("start sender app");
    let origin_accounts = app.entity(OriginAccount).await.expect("start sender app");
    let mesh = app.mesh_control();
    let transport = mesh
        .job_transport(SinglePeerResolver::recipient())
        .with_timeout(call_timeout)
        .expect("a positive call timeout");
    let queue = app
        .job_queue(
            JobQueueHosting::<Q, _>::new(
                ObservedTransport {
                    transport,
                    lost,
                    log,
                },
                timings,
            )
            .fed_by(&origin_accounts, PlacedOrders)
            .intake_start(IntakeStart::Beginning)
            .retry(retry)
            .max_running(max_running)
            .clock(reading),
        )
        .await
        .expect("start sender app");
    let app = app.ready().await.expect("start sender app");
    let output = work(Sender {
        origins: origin_accounts,
        queue,
        probe: mesh
            .job_transport(SinglePeerResolver::recipient())
            .with_timeout(PROBE_TIMEOUT)
            .expect("a positive probe timeout"),
        clock: clock.clone(),
        attempts,
    })
    .await;
    app.shutdown().await.expect("shutdown sender");
    output
}

fn attempt_for(seen: &[SeenAttempt], order: Order) -> &SeenAttempt {
    seen.iter()
        .find(|attempt| attempt.order == order)
        .expect("the queue ran this order")
}

fn kept_order(status: &JobStatus) -> Option<Order> {
    status
        .payload()
        .map(|bytes| ciborium::from_reader(bytes).expect("decode the kept payload"))
}

/// The job waits for its next attempt and still holds its order.
fn assert_waiting(status: &JobStatus, attempts: u32, order: Order) {
    let fields = status.row().fields();
    assert_eq!(
        (&fields.phase, fields.attempt, kept_order(status)),
        (&JobPhase::Scheduled, attempts, Some(order))
    );
}

/// The job spent its budget. It is kept with its order and is not reported done.
fn assert_exhausted(status: &JobStatus, attempts: u32, order: Order) {
    let fields = status.row().fields();
    assert_eq!(
        (&fields.phase, fields.attempt, kept_order(status)),
        (
            &JobPhase::Discarded(DiscardReason::AttemptsExhausted),
            attempts,
            Some(order)
        )
    );
}

// =============================================================================
// Recipients
// =============================================================================

struct ToggleDenyIdentity {
    inner: SimulatedMeshIdentity,
    mode: Arc<AtomicU8>,
    denials_observed: Arc<AtomicUsize>,
}

impl MeshIdentity for ToggleDenyIdentity {
    type Error = <SimulatedMeshIdentity as MeshIdentity>::Error;

    fn node_aid(&self) -> &NodeAid {
        self.inner.node_aid()
    }

    fn deployment(&self) -> &DeploymentId {
        self.inner.deployment()
    }

    fn tenant(&self) -> &TenantId {
        self.inner.tenant()
    }

    fn network(&self) -> &Network {
        self.inner.network()
    }

    fn assurance(&self) -> IdentityAssurance {
        self.inner.assurance()
    }

    fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, Self::Error>> + Send + 'a {
        self.inner.protect(input)
    }

    fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<Self::Error>>> + Send + 'a
    {
        self.inner.verify(input)
    }

    fn authorize_inbound(
        &self,
        _claims: &EvidenceClaims,
        request: &RequestBinding,
    ) -> Result<(), AuthorizationDenial> {
        if self.mode.load(Ordering::Acquire) == DENY_FORBIDDEN
            && request.scope.protocol.as_str() == "job/restricted"
        {
            self.denials_observed.fetch_add(1, Ordering::AcqRel);
            return Err(AuthorizationDenial::Forbidden);
        }
        Ok(())
    }
}

fn order_of(delivery: &InboundJobDelivery) -> Option<Order> {
    ciborium::from_reader(delivery.delivery().payload()).ok()
}

/// Apply the delivery through the production recipient deduplication.
async fn apply(
    entity: &EntityRef<RecipientAccount>,
    delivery: &InboundJobDelivery,
) -> JobDeliveryOutcome {
    let handled = match order_of(delivery) {
        None => return JobDeliveryOutcome::Rejected,
        Some(Order::Probe) => return JobDeliveryOutcome::Committed,
        Some(Order::Credit(amount)) => entity.handle_job(delivery.delivery(), Credit(amount)).await,
        Some(Order::Overdraw) => entity.handle_job(delivery.delivery(), Debit(10_000)).await,
    };
    match handled {
        Ok(Handled::Decided(Decision::Changed(_) | Decision::NoOp(_))) => {
            JobDeliveryOutcome::Committed
        }
        Ok(Handled::Recorded(_)) => JobDeliveryOutcome::Recorded,
        Ok(Handled::Decided(Decision::Rejected(_))) => JobDeliveryOutcome::Rejected,
        Err(_) => JobDeliveryOutcome::Uncertain,
    }
}

struct DurableRecipientResponder {
    entity: EntityRef<RecipientAccount>,
}

impl JobResponder for DurableRecipientResponder {
    async fn deliver(&self, delivery: InboundJobDelivery) -> JobDeliveryOutcome {
        apply(&self.entity, &delivery).await
    }
}

struct ScriptedResponder {
    outcome: JobDeliveryOutcome,
    calls: Arc<AtomicUsize>,
    stall_first: AtomicBool,
    release_stall: Option<Arc<Notify>>,
}

impl ScriptedResponder {
    /// Never answers its first delivery before `release`; every later one gets `outcome`.
    fn stalling_first(
        outcome: JobDeliveryOutcome,
        calls: &Arc<AtomicUsize>,
        release: &Arc<Notify>,
    ) -> Self {
        Self {
            outcome,
            calls: Arc::clone(calls),
            stall_first: AtomicBool::new(true),
            release_stall: Some(Arc::clone(release)),
        }
    }
}

impl JobResponder for ScriptedResponder {
    async fn deliver(&self, delivery: InboundJobDelivery) -> JobDeliveryOutcome {
        if order_of(&delivery) == Some(Order::Probe) {
            return JobDeliveryOutcome::Committed;
        }
        self.calls.fetch_add(1, Ordering::AcqRel);
        if self.stall_first.swap(false, Ordering::AcqRel)
            && let Some(release) = &self.release_stall
        {
            release.notified().await;
            return JobDeliveryOutcome::Uncertain;
        }
        self.outcome
    }
}

/// Ensures any spawned OS child is killed and reaped on every normal or panic exit.
struct ChildReaper {
    child: Option<Child>,
}

impl ChildReaper {
    fn new(child: Child) -> Self {
        Self { child: Some(child) }
    }

    fn kill_and_wait(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _killed = child.kill();
            let _status = child.wait();
        }
    }

    fn wait_success(&mut self) {
        if let Some(mut child) = self.child.take() {
            let status = child.wait().expect("wait child exit");
            assert!(status.success(), "child exited unsuccessfully: {status}");
        }
    }
}

impl Drop for ChildReaper {
    fn drop(&mut self) {
        self.kill_and_wait();
    }
}

struct InFlightGuard {
    counter: Arc<AtomicUsize>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}

/// One-shot 3-arrival concurrency barrier that opens permanently once `peak == 3` is observed
/// so the final wave (`13 % 3 == 1`) drains without deadlocking.
struct BarrierThreeResponder {
    entity: EntityRef<RecipientAccount>,
    in_flight: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
    recorded: Arc<AtomicUsize>,
    opened_tx: watch::Sender<bool>,
    opened_rx: watch::Receiver<bool>,
}

impl JobResponder for BarrierThreeResponder {
    async fn deliver(&self, delivery: InboundJobDelivery) -> JobDeliveryOutcome {
        if order_of(&delivery) == Some(Order::Probe) {
            return JobDeliveryOutcome::Committed;
        }
        let current = self.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
        let _guard = InFlightGuard {
            counter: Arc::clone(&self.in_flight),
        };
        self.peak.fetch_max(current, Ordering::AcqRel);

        if current >= 3 {
            let _notified = self.opened_tx.send(true);
        } else if !*self.opened_rx.borrow() {
            let mut rx = self.opened_rx.clone();
            let _awaited = timeout(Duration::from_secs(15), rx.wait_for(|&open| open)).await;
        }

        let outcome = apply(&self.entity, &delivery).await;
        if outcome == JobDeliveryOutcome::Recorded {
            self.recorded.fetch_add(1, Ordering::AcqRel);
        }
        outcome
    }
}

struct CommitThenStallResponder {
    entity: EntityRef<RecipientAccount>,
}

fn emit_stdout_line(line: &str) {
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{line}").expect("write marker");
    stdout.flush().expect("flush marker");
}

impl JobResponder for CommitThenStallResponder {
    async fn deliver(&self, delivery: InboundJobDelivery) -> JobDeliveryOutcome {
        let amount = match order_of(&delivery) {
            Some(Order::Probe) => return JobDeliveryOutcome::Committed,
            Some(Order::Credit(amount)) => amount,
            other => panic!("the crash law sends only credits, not {other:?}"),
        };
        let handled = self
            .entity
            .handle_job(delivery.delivery(), Credit(amount))
            .await
            .expect("commit before kill");
        assert!(matches!(handled, Handled::Decided(Decision::Changed(_))));
        emit_stdout_line("COMMITTED_BEFORE_KILL");
        pending::<JobDeliveryOutcome>().await
    }
}

async fn read_marker_async(
    mut reader: BufReader<std::process::ChildStdout>,
    prefix: &'static str,
) -> (BufReader<std::process::ChildStdout>, String) {
    spawn_blocking(move || {
        let mut line = String::new();
        loop {
            line.clear();
            let read = reader.read_line(&mut line).expect("read child stdout line");
            assert!(
                read > 0,
                "child closed stdout before emitting expected marker `{prefix}`"
            );
            let trimmed = line.trim();
            if trimmed.starts_with(prefix) {
                return (reader, trimmed.to_owned());
            }
        }
    })
    .await
    .expect("join stdout reader")
}

// =============================================================================
// Separate OS Child Entrypoint for Test 2 (`C-05` Two-Process Crash/Reconnect)
// =============================================================================

#[ignore = "spawned explicitly by two_node_os_mtls_crash_reconnect_job_drain_and_dedup"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn job_recipient_child_worker() {
    if std::env::var(ENV_CHILD_ROLE).ok().as_deref() != Some("recipient") {
        return;
    }
    let mode = std::env::var(ENV_CHILD_MODE).expect("child mode env");
    let addr = std::env::var(ENV_CHILD_ADDR).expect("child listen addr env");
    let store_path = std::env::var(ENV_CHILD_STORE).expect("child store path env");

    let dep = "job-two-proc";
    let recipient_aid = aid(RECIPIENT_AID);
    let recipient_ns = namespace(dep, "recipient", recipient_aid.clone());
    let network = Network::peer(Some(endpoints(vec![addr])), None);
    let identity = SimulatedMeshIdentity::new(recipient_aid, deployment(dep), network, SECRET)
        .with_discovery_epoch(DiscoveryEpoch::Volatile);

    let store = FjallStore::builder(Path::new(&store_path))
        .open()
        .expect("child open fjall store")
        .into_store();
    let mut app = App::begin()
        .store(store)
        .test_identity(identity)
        .open()
        .await
        .expect("child start recipient app");
    let recipient_accounts = app
        .entity(RecipientAccount.namespace(recipient_ns))
        .await
        .expect("child start recipient app");
    let app_mesh = app.mesh_control();
    let app = app.ready().await.expect("child start recipient app");
    let entity = recipient_accounts.get("acct-1".to_owned());
    // Warm up Fjall stream handle before signalling READY so Phase A commit is instant.
    let _warmed = entity.state().await.expect("warm entity state");

    if mode == "commit_then_stall" {
        let _exposure = app_mesh
            .expose_jobs(
                &queue_name::<RecipientQueue>(),
                CommitThenStallResponder {
                    entity: recipient_accounts.get("acct-1".to_owned()),
                },
            )
            .await
            .expect("child expose commit_then_stall");
        emit_stdout_line("READY");
        // Wait until killed by parent after COMMITTED_BEFORE_KILL.
        pending::<()>().await;
    } else if mode == "barrier3" {
        let in_flight = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let recorded = Arc::new(AtomicUsize::new(0));
        let (opened_tx, opened_rx) = watch::channel(false);
        let exposure = app_mesh
            .expose_jobs(
                &queue_name::<RecipientQueue>(),
                BarrierThreeResponder {
                    entity: recipient_accounts.get("acct-1".to_owned()),
                    in_flight,
                    peak: Arc::clone(&peak),
                    recorded: Arc::clone(&recorded),
                    opened_tx,
                    opened_rx,
                },
            )
            .await
            .expect("child expose barrier3");
        emit_stdout_line("READY");

        // Wait until parent closes stdin to request clean summary + shutdown.
        spawn_blocking(|| {
            let mut buf = [0u8; 16];
            drop(std::io::stdin().read(&mut buf));
        })
        .await
        .expect("wait stdin EOF");

        let final_state = entity.state().await.expect("child read final state");
        emit_stdout_line(&format!(
            "SUMMARY peak={} applied={} balance={} recorded={}",
            peak.load(Ordering::Acquire),
            final_state.applied,
            final_state.balance,
            recorded.load(Ordering::Acquire),
        ));

        exposure.withdraw().await.expect("child withdraw exposure");
        app.shutdown().await.expect("child shutdown");
    } else {
        panic!("unknown child mode: {mode}");
    }
}

// =============================================================================
// Test 1: End-to-End mTLS Law 2 Classification & Exposure Lifecycle
// =============================================================================

/// A running recipient, its accounts and its mesh control.
struct Recipient {
    app: RunningApp,
    accounts: Entities<RecipientAccount>,
    mesh: MeshControl<SimulatedMeshIdentity>,
}

async fn start_recipient(dep: &str, network: Network) -> Recipient {
    let recipient_aid = aid(RECIPIENT_AID);
    let mut app = App::begin()
        .store(Store::new(InMemoryStore::new()))
        .test_identity(SimulatedMeshIdentity::new(
            recipient_aid.clone(),
            deployment(dep),
            network,
            SECRET,
        ))
        .open()
        .await
        .expect("start recipient app");
    let accounts = app
        .entity(RecipientAccount.namespace(namespace(dep, "recipient", recipient_aid)))
        .await
        .expect("start recipient app");
    let mesh = app.mesh_control();
    let app = app.ready().await.expect("start recipient app");
    Recipient {
        app,
        accounts,
        mesh,
    }
}

fn recipient_listening(addr: &str) -> Network {
    Network::peer(Some(endpoints(vec![addr.to_owned()])), None)
}

fn sender_connecting(addr: &str) -> Network {
    Network::peer(None, Some(endpoints(vec![addr.to_owned()])))
}

fn retry_policy(max_attempts: u32, min_millis: u64, max_millis: u64) -> RetryPolicy {
    RetryPolicy::new(
        Duration::from_millis(min_millis),
        Duration::from_millis(max_millis),
        2.0,
        NonZeroU32::new(max_attempts).expect("a positive attempt budget"),
    )
    .expect("ordered retry delays")
}

/// Two attempts per job, over a fresh store.
fn two_attempts<'law>(
    dep: &'law str,
    addr: &str,
    clock: &'law ManualPersistentClock,
) -> SenderHosting<'law, InMemoryStore> {
    SenderHosting {
        dep,
        network: sender_connecting(addr),
        store: Store::new(InMemoryStore::new()),
        clock,
        call_timeout: TRANSPORT_TIMEOUT,
        attempt_timeout: ATTEMPT_TIMEOUT,
        lost: LostAttempt::Conserved,
        retry: retry_policy(2, 10, 50),
        max_running: NonZeroUsize::new(16).expect("16"),
    }
}

struct LawMesh<'law> {
    dep: &'law str,
    addr: &'law str,
    recipient: &'law MeshControl<SimulatedMeshIdentity>,
}

async fn verify_initial_commit_and_reject_cycle(
    mesh: &LawMesh<'_>,
    recipient_entity: &EntityRef<RecipientAccount>,
) {
    let clock = ManualPersistentClock::starting_at(START);
    with_sender::<RecipientQueue, _, _>(
        two_attempts(mesh.dep, mesh.addr, &clock),
        async |mut sender| {
            sender.await_route_ready::<RecipientQueue>().await;
            sender
                .place("o-1", vec![Order::Credit(50), Order::Overdraw])
                .await;
            let seen = sender.take_attempts(2).await;

            let committed = attempt_for(&seen, Order::Credit(50));
            assert_eq!(committed.sent, Sent::Reported(JobOutcome::Done));
            let done = sender.at_rest(&committed.id).await;
            assert_eq!(done.row().fields().phase, JobPhase::Done);
            assert_eq!(done.row().fields().attempt, 1);
            assert_eq!(done.payload(), None);

            let rejected = attempt_for(&seen, Order::Overdraw);
            assert_eq!(rejected.sent, Sent::Reported(JobOutcome::Retry));
            let waiting = sender.at_rest(&rejected.id).await;
            assert_waiting(&waiting, 1, Order::Overdraw);
            assert_eq!(waiting.row().fields().prior, PriorAttempt::Resolved);
        },
    )
    .await;
    let recipient_state = recipient_entity.state().await.expect("state");
    assert_eq!(
        recipient_state,
        AccountState {
            balance: 50,
            applied: 1,
        }
    );
}

async fn verify_transport_accepted_semantics(mesh: &LawMesh<'_>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let exposure = mesh
        .recipient
        .expose_jobs(
            &queue_name::<AckOnlyQueue>(),
            ScriptedResponder {
                outcome: JobDeliveryOutcome::TransportAccepted,
                calls: Arc::clone(&calls),
                stall_first: AtomicBool::new(false),
                release_stall: None,
            },
        )
        .await
        .expect("expose ackonly");
    let clock = ManualPersistentClock::starting_at(START);
    with_sender::<AckOnlyQueue, _, _>(
        two_attempts(mesh.dep, mesh.addr, &clock),
        async |mut sender| {
            sender.await_route_ready::<AckOnlyQueue>().await;
            sender.place("o-ack", vec![Order::Credit(1)]).await;
            let seen = sender.next_attempt().await;
            assert_eq!(seen.sent, Sent::Reported(JobOutcome::Retry));
            assert_eq!(calls.load(Ordering::Acquire), 1);
            // An accepted frame proves no commit, so the job is not done.
            assert_waiting(&sender.at_rest(&seen.id).await, 1, Order::Credit(1));
        },
    )
    .await;
    exposure.withdraw().await.expect("withdraw ackonly");
}

async fn verify_unresolved_rejected_keeps_the_job(mesh: &LawMesh<'_>) {
    let release_stall = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let exposure = mesh
        .recipient
        .expose_jobs(
            &queue_name::<RejectQueue>(),
            ScriptedResponder::stalling_first(JobDeliveryOutcome::Rejected, &calls, &release_stall),
        )
        .await
        .expect("expose rejectlaw2");
    let clock = ManualPersistentClock::starting_at(START);
    with_sender::<RejectQueue, _, _>(
        two_attempts(mesh.dep, mesh.addr, &clock),
        async |mut sender| {
            sender.await_route_ready::<RejectQueue>().await;
            sender.place("o-reject", vec![Order::Credit(1)]).await;
            let lost = sender.next_attempt().await;
            assert_eq!((lost.number, &lost.sent), (1, &Sent::Uncertain));
            assert_waiting(&sender.at_rest(&lost.id).await, 1, Order::Credit(1));
            assert_eq!(calls.load(Ordering::Acquire), 1);
            release_stall.notify_one();

            sender.pass_retry_delay();
            let rejected = sender.next_attempt().await;
            assert_eq!(
                (rejected.id, rejected.number, &rejected.sent),
                (lost.id, 2, &Sent::Reported(JobOutcome::Retry))
            );
            assert_eq!(calls.load(Ordering::Acquire), 2);
            assert_exhausted(&sender.at_rest(&lost.id).await, 2, Order::Credit(1));
        },
    )
    .await;
    exposure.withdraw().await.expect("withdraw rejectlaw2");
}

async fn verify_unadvertised_protocol_keeps_the_job(mesh: &LawMesh<'_>) {
    let release_stall = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let ephemeral = mesh
        .recipient
        .expose_jobs(
            &queue_name::<EphemeralQueue>(),
            ScriptedResponder::stalling_first(
                JobDeliveryOutcome::Committed,
                &calls,
                &release_stall,
            ),
        )
        .await
        .expect("expose ephemeral");
    let clock = ManualPersistentClock::starting_at(START);
    with_sender::<EphemeralQueue, _, _>(
        two_attempts(mesh.dep, mesh.addr, &clock),
        async |mut sender| {
            sender.await_route_ready::<EphemeralQueue>().await;
            sender.place("o-pna", vec![Order::Credit(1)]).await;
            let lost = sender.next_attempt().await;
            assert_eq!((lost.number, &lost.sent), (1, &Sent::Uncertain));
            assert_waiting(&sender.at_rest(&lost.id).await, 1, Order::Credit(1));
            assert_eq!(calls.load(Ordering::Acquire), 1);
            release_stall.notify_one();
            ephemeral.withdraw().await.expect("withdraw ephemeral");
            // The node still answers on its other queue, so only this protocol is gone.
            sender.await_route_ready::<RecipientQueue>().await;

            sender.pass_retry_delay();
            let refused = sender.next_attempt().await;
            assert_eq!(
                (refused.id, refused.number, &refused.sent),
                (lost.id, 2, &Sent::Reported(JobOutcome::Retry))
            );
            assert_eq!(calls.load(Ordering::Acquire), 1);
            assert_exhausted(&sender.at_rest(&lost.id).await, 2, Order::Credit(1));
        },
    )
    .await;
}

/// A running node that hosts no actor and denies on command, and its mesh control.
struct DenyingRecipient {
    app: RunningApp,
    mesh: MeshControl<ToggleDenyIdentity>,
}

async fn start_deny_recipient(
    dep: &str,
    addr: &str,
    deny_mode: &Arc<AtomicU8>,
    denials_observed: &Arc<AtomicUsize>,
) -> DenyingRecipient {
    let app = App::begin()
        .test_identity(ToggleDenyIdentity {
            inner: SimulatedMeshIdentity::new(
                aid(RECIPIENT_AID),
                deployment(dep),
                recipient_listening(addr),
                SECRET,
            ),
            mode: Arc::clone(deny_mode),
            denials_observed: Arc::clone(denials_observed),
        })
        .open()
        .await
        .expect("start deny recipient");
    let mesh = app.mesh_control();
    let app = app.ready().await.expect("start deny recipient");
    DenyingRecipient { app, mesh }
}

async fn verify_authorization_denial_keeps_the_job() {
    let dep = "job-deny";
    let [addr] = reserve_localhost_addresses::<1>();
    let deny_mode = Arc::new(AtomicU8::new(DENY_ALLOW));
    let denials_observed = Arc::new(AtomicUsize::new(0));
    let recipient = start_deny_recipient(dep, &addr, &deny_mode, &denials_observed).await;
    let release_stall = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let exposure = recipient
        .mesh
        .expose_jobs(
            &queue_name::<RestrictedQueue>(),
            ScriptedResponder::stalling_first(
                JobDeliveryOutcome::Committed,
                &calls,
                &release_stall,
            ),
        )
        .await
        .expect("expose restricted");
    let denied_and_called = || {
        (
            denials_observed.load(Ordering::Acquire),
            calls.load(Ordering::Acquire),
        )
    };
    let clock = ManualPersistentClock::starting_at(START);
    with_sender::<RestrictedQueue, _, _>(two_attempts(dep, &addr, &clock), async |mut sender| {
        sender.await_route_ready::<RestrictedQueue>().await;
        sender.place("o-deny", vec![Order::Credit(1)]).await;
        let lost = sender.next_attempt().await;
        assert_eq!((lost.number, &lost.sent), (1, &Sent::Uncertain));
        assert_waiting(&sender.at_rest(&lost.id).await, 1, Order::Credit(1));
        assert_eq!(denied_and_called(), (0, 1));
        release_stall.notify_one();

        deny_mode.store(DENY_FORBIDDEN, Ordering::Release);
        sender.pass_retry_delay();
        let denied = sender.next_attempt().await;
        assert_eq!(
            (denied.id, denied.number, &denied.sent),
            (lost.id, 2, &Sent::Reported(JobOutcome::Retry))
        );
        assert_eq!(denied_and_called(), (1, 1));
        assert_exhausted(&sender.at_rest(&lost.id).await, 2, Order::Credit(1));

        // A job denied on its first attempt has nothing unresolved behind it.
        sender.place("o-deny-fresh", vec![Order::Credit(2)]).await;
        let fresh = sender.next_attempt().await;
        assert_eq!(
            (fresh.number, &fresh.sent),
            (1, &Sent::Reported(JobOutcome::Retry))
        );
        assert_eq!(denied_and_called(), (2, 1));
        let waiting = sender.at_rest(&fresh.id).await;
        assert_waiting(&waiting, 1, Order::Credit(2));
        assert_eq!(waiting.row().fields().prior, PriorAttempt::Resolved);
    })
    .await;
    exposure.withdraw().await.expect("withdraw restricted");
    recipient
        .app
        .shutdown()
        .await
        .expect("shutdown deny recipient");
}

async fn verify_reexpose_after_withdraw(
    mesh: &LawMesh<'_>,
    recipient_entity: &EntityRef<RecipientAccount>,
) {
    let re_exposed = mesh
        .recipient
        .expose_jobs(
            &queue_name::<RecipientQueue>(),
            DurableRecipientResponder {
                entity: recipient_entity.clone(),
            },
        )
        .await
        .expect("re-expose recipient");
    let clock = ManualPersistentClock::starting_at(START);
    with_sender::<RecipientQueue, _, _>(
        two_attempts(mesh.dep, mesh.addr, &clock),
        async |mut sender| {
            sender.await_route_ready::<RecipientQueue>().await;
            sender.place("o-re", vec![Order::Credit(25)]).await;
            let seen = sender.next_attempt().await;
            assert_eq!(seen.sent, Sent::Reported(JobOutcome::Done));
            let done = sender.at_rest(&seen.id).await;
            assert_eq!(done.row().fields().phase, JobPhase::Done);
        },
    )
    .await;
    let state_after = recipient_entity.state().await.expect("state");
    assert_eq!(
        state_after,
        AccountState {
            balance: 75,
            applied: 2,
        }
    );
    re_exposed.withdraw().await.expect("withdraw re-exposed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn end_to_end_mtls_law2_classification_and_exposure_lifecycle() {
    timeout(TEST_BOUND, async {
        let dep = "job-law2";
        let [addr] = reserve_localhost_addresses::<1>();
        let recipient_node = start_recipient(dep, recipient_listening(&addr)).await;
        let recipient_entity = recipient_node.accounts.get("r-1".to_owned());
        let durable_exposure = recipient_node
            .mesh
            .expose_jobs(
                &queue_name::<RecipientQueue>(),
                DurableRecipientResponder {
                    entity: recipient_entity.clone(),
                },
            )
            .await
            .expect("expose recipient queue");
        let mesh = LawMesh {
            dep,
            addr: &addr,
            recipient: &recipient_node.mesh,
        };

        verify_initial_commit_and_reject_cycle(&mesh, &recipient_entity).await;
        verify_transport_accepted_semantics(&mesh).await;
        verify_unresolved_rejected_keeps_the_job(&mesh).await;
        verify_unadvertised_protocol_keeps_the_job(&mesh).await;
        durable_exposure.withdraw().await.expect("withdraw durable");
        verify_reexpose_after_withdraw(&mesh, &recipient_entity).await;
        verify_authorization_denial_keeps_the_job().await;

        drop(recipient_entity);
        recipient_node
            .app
            .shutdown()
            .await
            .expect("shutdown recipient");
    })
    .await
    .expect("test 1 completed within bound");
}

// =============================================================================
// Test 2: `C-05` Two-Process mTLS Crash/Reconnect + `OUT-02` + `OUT-04` + `OUT-05`
// =============================================================================

fn spawn_recipient_child(exe: &Path, mode: &str, addr: &str, store_path: &Path) -> Child {
    Command::new(exe)
        .args([
            "--exact",
            "job_recipient_child_worker",
            "--ignored",
            "--nocapture",
        ])
        .env_remove("RUST_LOG")
        .env("LLVM_PROFILE_FILE", "/dev/null")
        .env(ENV_CHILD_ROLE, "recipient")
        .env(ENV_CHILD_MODE, mode)
        .env(ENV_CHILD_ADDR, addr)
        .env(ENV_CHILD_STORE, store_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn recipient child")
}

struct TwoNodeFixture<'law> {
    dep: &'law str,
    addr: &'law str,
    exe: &'law Path,
    recipient_dir: &'law Path,
    sender_dir: &'law Path,
    clock: &'law ManualPersistentClock,
}

impl TwoNodeFixture<'_> {
    /// Open the sender's store and host its queue with three slots.
    fn sender(&self, call_timeout: Duration) -> SenderHosting<'_, FjallStore> {
        SenderHosting {
            dep: self.dep,
            network: sender_connecting(self.addr),
            store: FjallStore::builder(self.sender_dir)
                .open()
                .expect("open sender fjall")
                .into_store(),
            clock: self.clock,
            call_timeout,
            attempt_timeout: ATTEMPT_TIMEOUT,
            lost: LostAttempt::Conserved,
            retry: retry_policy(8, 50, 200),
            max_running: NonZeroUsize::new(3).expect("3"),
        }
    }
}

/// Twelve new jobs and the lost one are tried once while the recipient is down.
async fn run_phase_b_outage(sender: &mut Sender<RecipientQueue>, lost: JobId) -> Vec<JobId> {
    sender.pass_retry_delay();
    for amount in (2_u64..=13).map(|index| index * 10) {
        sender.place("o-1", vec![Order::Credit(amount)]).await;
    }
    let seen = sender.take_attempts(13).await;
    let ids: BTreeSet<JobId> = seen.iter().map(|attempt| attempt.id).collect();
    assert_eq!(ids.len(), 13);
    assert!(
        seen.iter()
            .all(|attempt| attempt.sent != Sent::Reported(JobOutcome::Done)),
        "no job is done while its recipient is down: {seen:?}"
    );
    let (again, fresh): (Vec<&SeenAttempt>, Vec<&SeenAttempt>) =
        seen.iter().partition(|attempt| attempt.id == lost);
    assert_eq!(again.len(), 1);
    assert_eq!((again[0].number, again[0].order), (2, Order::Credit(10)));
    assert_eq!(fresh.len(), 12);
    for attempt in fresh {
        assert_eq!((attempt.number, attempt.prior), (1, PriorAttempt::Resolved));
        assert_ne!(
            attempt.sent,
            Sent::Uncertain,
            "a job whose recipient is unknown is never sent"
        );
    }
    for attempt in &seen {
        assert_waiting(
            &sender.at_rest(&attempt.id).await,
            attempt.number,
            attempt.order,
        );
    }
    ids.into_iter().collect()
}

async fn run_phase_a_and_b_crash_outage(fixture: &TwoNodeFixture<'_>) -> Vec<JobId> {
    let mut child1 = spawn_recipient_child(
        fixture.exe,
        "commit_then_stall",
        fixture.addr,
        fixture.recipient_dir,
    );
    let child1_stdout = BufReader::new(child1.stdout.take().expect("child1 stdout"));
    let mut reaper1 = ChildReaper::new(child1);
    let (child1_stdout, ready_line) = read_marker_async(child1_stdout, "READY").await;
    assert_eq!(ready_line, "READY");

    with_sender::<RecipientQueue, _, _>(
        fixture.sender(Duration::from_millis(1_500)),
        async |mut sender| {
            sender.await_route_ready::<RecipientQueue>().await;
            sender.place("o-1", vec![Order::Credit(10)]).await;
            let (_child1_stdout, committed_line) =
                read_marker_async(child1_stdout, "COMMITTED_BEFORE_KILL").await;
            assert_eq!(committed_line, "COMMITTED_BEFORE_KILL");
            reaper1.kill_and_wait();

            let lost = sender.next_attempt().await;
            assert_eq!((lost.number, &lost.sent), (1, &Sent::Uncertain));
            assert_waiting(&sender.at_rest(&lost.id).await, 1, Order::Credit(10));
            run_phase_b_outage(&mut sender, lost.id).await
        },
    )
    .await
}

async fn verify_persisted_recipient_state(dep: &str, recipient_dir: &Path) {
    let verify_store = FjallStore::builder(recipient_dir)
        .open()
        .expect("reopen recipient fjall for verification")
        .into_store();
    let mut verify_app = App::begin()
        .store(verify_store)
        .open()
        .await
        .expect("start verify app");
    let recipient_accounts = verify_app
        .entity(RecipientAccount.namespace(namespace(dep, "recipient", aid(RECIPIENT_AID))))
        .await
        .expect("start verify app");
    let verify_app = verify_app.ready().await.expect("start verify app");
    let persisted_state = recipient_accounts
        .get("acct-1".to_owned())
        .state()
        .await
        .expect("read persisted recipient state");
    assert_eq!(
        persisted_state,
        AccountState {
            balance: 910,
            applied: 13,
        }
    );
    verify_app.shutdown().await.expect("shutdown verify app");
}

async fn run_phase_c_reconnect_and_verify(fixture: &TwoNodeFixture<'_>, backlog: &[JobId]) {
    let mut child2 =
        spawn_recipient_child(fixture.exe, "barrier3", fixture.addr, fixture.recipient_dir);
    let child2_stdin = child2.stdin.take().expect("child2 stdin");
    let child2_stdout = BufReader::new(child2.stdout.take().expect("child2 stdout"));
    let mut reaper2 = ChildReaper::new(child2);
    let (child2_stdout, ready_line_2) = read_marker_async(child2_stdout, "READY").await;
    assert_eq!(ready_line_2, "READY");

    with_sender::<RecipientQueue, _, _>(
        fixture.sender(Duration::from_secs(3)),
        async |mut sender| {
            // The clock still stands before every retry, so no job runs until the route answers.
            sender.await_route_ready::<RecipientQueue>().await;
            sender.pass_retry_delay();
            sender.drain(backlog, Duration::from_millis(25)).await;
            let done: Vec<JobId> = sender
                .ended_attempts()
                .into_iter()
                .filter(|attempt| attempt.sent == Sent::Reported(JobOutcome::Done))
                .map(|attempt| attempt.id)
                .collect();
            assert_eq!(done.len(), 13);
            assert_eq!(
                done.iter().collect::<BTreeSet<_>>(),
                backlog.iter().collect::<BTreeSet<_>>()
            );
        },
    )
    .await;

    drop(child2_stdin);
    let (_child2_stdout, summary_line) = read_marker_async(child2_stdout, "SUMMARY ").await;
    reaper2.wait_success();
    assert_eq!(
        summary_line,
        "SUMMARY peak=3 applied=13 balance=910 recorded=1"
    );
    verify_persisted_recipient_state(fixture.dep, fixture.recipient_dir).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_node_os_mtls_crash_reconnect_job_drain_and_dedup() {
    timeout(TEST_BOUND, async {
        let [addr] = reserve_localhost_addresses::<1>();
        let recipient_dir = tempdir().expect("recipient tempdir");
        let sender_dir = tempdir().expect("sender tempdir");
        let clock = ManualPersistentClock::starting_at(START);
        let exe = std::env::current_exe().expect("current test binary path");
        let fixture = TwoNodeFixture {
            dep: "job-two-proc",
            addr: &addr,
            exe: &exe,
            recipient_dir: recipient_dir.path(),
            sender_dir: sender_dir.path(),
            clock: &clock,
        };
        let backlog = run_phase_a_and_b_crash_outage(&fixture).await;
        run_phase_c_reconnect_and_verify(&fixture, &backlog).await;
    })
    .await
    .expect("two-process crash/reconnect test completed within bound");
}

// =============================================================================
// Test 3: True `Network::router` mTLS Outage & Reconnect (`C-05` Router Drop)
// =============================================================================

async fn start_mtls_router(dep: &str, addr: String) -> RunningApp {
    let app = App::begin()
        .test_identity(SimulatedMeshIdentity::new(
            aid(ROUTER_AID),
            deployment(dep),
            Network::router(endpoints(vec![addr])),
            SECRET,
        ))
        .open()
        .await
        .expect("start router");
    app.ready().await.expect("start router")
}

fn router_client(router_addr: &str) -> Network {
    Network::client(endpoints(vec![router_addr.to_owned()]))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn network_router_mtls_outage_and_reconnect_drains_backlog_without_double_apply() {
    timeout(
        TEST_BOUND,
        Box::pin(async {
            let dep = "job-router";
            let [router_addr] = reserve_localhost_addresses::<1>();
            let router_1 = start_mtls_router(dep, router_addr.clone()).await;
            let recipient_node = start_recipient(dep, router_client(&router_addr)).await;
            let recipient = recipient_node.accounts.get("r-router".to_owned());
            let exposure = recipient_node
                .mesh
                .expose_jobs(
                    &queue_name::<RecipientQueue>(),
                    DurableRecipientResponder {
                        entity: recipient.clone(),
                    },
                )
                .await
                .expect("expose recipient over router");
            let clock = ManualPersistentClock::starting_at(START);
            let hosting = SenderHosting {
                network: router_client(&router_addr),
                retry: retry_policy(20, 20, 100),
                ..two_attempts(dep, &router_addr, &clock)
            };
            let router_2 = with_sender::<RecipientQueue, _, _>(hosting, async |mut sender| {
                sender.await_route_ready::<RecipientQueue>().await;
                sender.place("o-router", vec![Order::Credit(100)]).await;
                let baseline = sender.next_attempt().await;
                assert_eq!(baseline.sent, Sent::Reported(JobOutcome::Done));

                router_1.shutdown().await.expect("drop router");
                for amount in [10, 20, 30, 40, 50] {
                    sender.place("o-router", vec![Order::Credit(amount)]).await;
                }
                let outage = sender.take_attempts(5).await;
                assert!(
                    outage
                        .iter()
                        .all(|attempt| attempt.sent != Sent::Reported(JobOutcome::Done)),
                    "no job is done without a router: {outage:?}"
                );
                let backlog: Vec<JobId> = outage.iter().map(|attempt| attempt.id).collect();

                let router_2 = start_mtls_router(dep, router_addr.clone()).await;
                sender.drain(&backlog, Duration::from_millis(100)).await;
                let done = sender
                    .ended_attempts()
                    .iter()
                    .filter(|attempt| attempt.sent == Sent::Reported(JobOutcome::Done))
                    .count();
                assert_eq!(done, 5);
                router_2
            })
            .await;
            let final_state = recipient.state().await.expect("recipient final state");
            assert_eq!(
                final_state,
                AccountState {
                    balance: 250,
                    applied: 6,
                }
            );

            exposure.withdraw().await.expect("withdraw exposure");
            drop(recipient);
            recipient_node
                .app
                .shutdown()
                .await
                .expect("shutdown recipient");
            router_2.shutdown().await.expect("shutdown router 2");
        }),
    )
    .await
    .expect("router outage/reconnect test completed within bound");
}

// =============================================================================
// Test 4: Law 2 & Volatile Reconnect Defect Inversions
// =============================================================================

#[test]
fn defect_inversion_omitting_invalidate_route_pins_stale_volatile_runtime() {
    let dep = deployment("job-inv");
    let tenant = TenantId::default();
    let target = aid(RECIPIENT_AID);
    let protocol = job_protocol_name(&queue_name::<RecipientQueue>()).expect("protocol");
    let endpoint = AdvertisementEndpoint::try_from(
        format!("bombay/v1/job-inv/{RECIPIENT_AID}").into_boxed_str(),
    )
    .expect("endpoint");
    let rt1 = RuntimeSessionId::try_from(Box::from("rt-before-crash")).expect("rt1");
    let rt2 = RuntimeSessionId::try_from(Box::from("rt-after-crash")).expect("rt2");

    let make_adv = |runtime: RuntimeSessionId| {
        NodeAdvertisement::new(
            NodeAdvertisementInput {
                deployment: dep.clone(),
                tenant: tenant.clone(),
                node: target.clone(),
                runtime,
                version: AdvertisementVersion {
                    epoch: DiscoveryEpoch::Volatile,
                    sequence: 0,
                },
                wire_version: NonZeroU64::MIN,
                route: AdvertisementRouteInput::Direct {
                    endpoints: vec![endpoint.clone()],
                    protocols: vec![AdvertisedProtocol {
                        protocol: protocol.clone(),
                        schema_version: NonZeroU64::MIN,
                    }],
                    forwarding: ForwardingSupport::Disabled,
                },
                ttl_millis: NonZeroU64::new(30_000).expect("ttl"),
                expires_at: AuthorityTime(u64::MAX),
            },
            AdvertisementLimits::standard(),
        )
        .expect("valid adv")
    };

    let now = RouteTime {
        monotonic_millis: 100,
        authority: AuthorityTime(1),
    };
    let requirement = CompatibilityRequirement {
        deployment: &dep,
        tenant: &tenant,
        wire_version: NonZeroU64::MIN,
        protocol: &protocol,
        schema_version: NonZeroU64::MIN,
    };

    // Defect simulation: WITHOUT `invalidate`, `rt1` remains pinned and `rt2` is refused as collision!
    let mut cache_without_invalidation =
        RouteCache::new(dep.clone(), tenant.clone(), RouteCacheConfig::standard());
    let without_rt1 = cache_without_invalidation
        .apply_advertisement(make_adv(rt1.clone()), AuthorityTime(u64::MAX), now)
        .outcome;
    assert_eq!(without_rt1, RouteUpdateOutcome::Accepted);
    let without_rt2 = cache_without_invalidation
        .apply_advertisement(make_adv(rt2.clone()), AuthorityTime(u64::MAX), now)
        .outcome;
    assert_ne!(
        without_rt2,
        RouteUpdateOutcome::Accepted,
        "defect inversion: without invalidate_route, volatile restart rt2 cannot displace pinned rt1"
    );

    // Real behavior: WITH `invalidate`, `rt2` is admitted immediately after crash/restart.
    let mut cache_with_invalidation =
        RouteCache::new(dep.clone(), tenant.clone(), RouteCacheConfig::standard());
    let with_rt1 = cache_with_invalidation
        .apply_advertisement(make_adv(rt1.clone()), AuthorityTime(u64::MAX), now)
        .outcome;
    assert_eq!(with_rt1, RouteUpdateOutcome::Accepted);
    cache_with_invalidation.invalidate(&target, &rt1);
    let with_rt2 = cache_with_invalidation
        .apply_advertisement(make_adv(rt2.clone()), AuthorityTime(u64::MAX), now)
        .outcome;
    assert_eq!(with_rt2, RouteUpdateOutcome::Accepted);
    let resolved_after = cache_with_invalidation.resolve(&target, &requirement, now);
    assert!(matches!(
        resolved_after,
        RouteResolution::Ready { advertisement, .. } if advertisement.runtime() == &rt2
    ));
}

/// Lose the first attempt of a job to a silent recipient, let the recipient reject the second,
/// and return the second attempt as its worker saw it.
async fn attempt_after_a_lost_one(
    dep: &str,
    lost: LostAttempt,
    timeouts: AttemptTimeouts,
    first_end: Sent,
) -> SeenAttempt {
    let [addr] = reserve_localhost_addresses::<1>();
    let recipient_node = start_recipient(dep, recipient_listening(&addr)).await;
    let release_stall = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let exposure = recipient_node
        .mesh
        .expose_jobs(
            &queue_name::<RejectQueue>(),
            ScriptedResponder::stalling_first(JobDeliveryOutcome::Rejected, &calls, &release_stall),
        )
        .await
        .expect("expose rejectlaw2");
    let clock = ManualPersistentClock::starting_at(START);
    let hosting = SenderHosting {
        lost,
        call_timeout: timeouts.call,
        attempt_timeout: timeouts.attempt,
        ..two_attempts(dep, &addr, &clock)
    };
    let second = with_sender::<RejectQueue, _, _>(hosting, async |mut sender| {
        sender.await_route_ready::<RejectQueue>().await;
        sender.place("o-lost", vec![Order::Credit(1)]).await;
        let first = sender.next_attempt().await;
        assert_eq!(
            (first.number, first.prior, &first.sent),
            (1, PriorAttempt::Resolved, &first_end)
        );
        assert_waiting(&sender.at_rest(&first.id).await, 1, Order::Credit(1));
        release_stall.notify_one();

        sender.pass_retry_delay();
        let second = sender.next_attempt().await;
        assert_eq!(second.id, first.id);
        assert_exhausted(&sender.at_rest(&first.id).await, 2, Order::Credit(1));
        second
    })
    .await;
    assert_eq!(calls.load(Ordering::Acquire), 2);
    exposure.withdraw().await.expect("withdraw rejectlaw2");
    recipient_node
        .app
        .shutdown()
        .await
        .expect("shutdown recipient");
    second
}

/// Which of the two limits on one attempt ends it.
struct AttemptTimeouts {
    call: Duration,
    attempt: Duration,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn defect_inversion_reporting_a_lost_attempt_would_erase_prior_unresolved() {
    timeout(TEST_BOUND, async {
        // Defect simulation: a worker that reports `Retry` for a request nobody answered tells
        // the next attempt that nothing is unresolved.
        let reported = attempt_after_a_lost_one(
            "job-inv-reported",
            LostAttempt::ReportedAsRetry,
            AttemptTimeouts {
                call: TRANSPORT_TIMEOUT,
                attempt: ATTEMPT_TIMEOUT,
            },
            Sent::Uncertain,
        )
        .await;
        assert_eq!(
            (reported.number, reported.prior, reported.sent),
            (2, PriorAttempt::Resolved, Sent::Reported(JobOutcome::Retry))
        );

        // Real behavior: an attempt that ends at its deadline reported nothing, and the next
        // one is told so.
        let conserved = attempt_after_a_lost_one(
            "job-inv-conserved",
            LostAttempt::Conserved,
            AttemptTimeouts {
                call: ATTEMPT_TIMEOUT,
                attempt: TRANSPORT_TIMEOUT,
            },
            Sent::Dropped,
        )
        .await;
        assert_eq!(
            (conserved.number, conserved.prior, conserved.sent),
            (
                2,
                PriorAttempt::Unresolved,
                Sent::Reported(JobOutcome::Retry)
            )
        );
    })
    .await
    .expect("lost attempt inversion completed within bound");
}
