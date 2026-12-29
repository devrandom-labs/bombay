//! Adversarial integration suite for `U7-2c`: `App::saga*` (`SagaHosting<S, ...>`),
//! `DurableStoreBackend`, fenced single-owner cursor takeover, and `0x05` `PolicyInbox` receipts.
#![cfg(feature = "durable")]

mod application_support;

use core::convert::Infallible;
use core::fmt;
use core::future::{Future, pending, ready};
use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use core::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use application_support::{retired, retired_clean, within};
use bombay::durable::{
    AssignedKeys, CustomSnapshots, Decision, Entities, EntityError, EntityRef, PayloadRouter,
    PrepareError, SagaJobs, StoreConfig, StoreFaultEscalation,
};
use bombay::entity::{DirectoryConfig, EntityCapacity};
use bombay::placement::{InMemoryPlacementAuthority, StaticMembership};
use bombay::ports::identity::{DeploymentId, PrincipalAid, ProtocolName, TenantId};
use bombay::ports::job::ManualPersistentClock;
use bombay::prelude::*;
use bombay::{ActorFailureAssessment, JobQueueRefusal, RetirementAssessment};
use bombay_durable_drivers::fjall::FjallStore;
use bombay_durable_drivers::memory::{
    InMemoryAllPos, InMemorySnapshotStore, InMemoryStore, InMemoryStoreError,
};
use bombay_durable_drivers::tempdir;
use futures_util::TryStreamExt;
use mnesis::{AggregateState, DomainEvent, Events, Handle, Id, Message, React, Saga, Version};
use mnesis_store::bytes::Bytes;
use mnesis_store::checkpoint::{
    CheckpointError, CheckpointHydrated, CheckpointStore, CheckpointWrite,
};
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandWrite,
    GuardedCommit, GuardedWrite, InboxError, PolicyChange, PolicyInbox, PolicyRead, PolicyRevision,
    PolicyValue,
};
use mnesis_store::state::{Hydrated, SnapshotStore};
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, ScopedTableBatch, StateTableStore,
    TableBatchesError, TableError,
};
use mnesis_store::{
    AllWatermarkStore, AppendError, PendingBatch, PersistedEnvelope, RawEventStore, SchemaVersion,
    Store, StreamKey, WakeSource, pending_envelope,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{Notify, watch};

const CTRL_A: &str = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const FAULT_NONE: u8 = 0;
const FAULT_READ_ALL: u8 = 1;
const FAULT_COMMIT_CKPT: u8 = 2;
const FAULT_PAUSE_HYDRATE: u8 = 3;
const FAULT_PAUSE_READ_ALL: u8 = 4;
const FAULT_TRANSFER_AUTHORITY: u8 = 5;
const FAULT_UNCERTAIN_REACTION_ONCE: u8 = 6;
const FAULT_PREDECESSOR_FLUSH_ONCE: u8 = 7;
/// The next authority transfer, which is a saga cursor's claim, arms [`FAULT_READ_ALL`].
const FAULT_READ_ALL_AFTER_CLAIM: u8 = 8;
/// The next authority transfer, which is a saga cursor's claim, arms [`FAULT_PAUSE_READ_ALL`].
const FAULT_PAUSE_READ_ALL_AFTER_CLAIM: u8 = 9;
/// What the key of every job queue's intake checkpoint starts with.
const INTAKE_CHECKPOINT_PREFIX: &[u8] = b"bombay/durable/job-intake/v1\0";
/// What the stream key of every named family on a dedicated store starts with.
const FAMILY_STREAM_PREFIX: &[u8] = b"bombay/durable/family/v1\0";

static REACTION_COUNTS: OnceLock<Mutex<BTreeMap<String, usize>>> = OnceLock::new();

fn reaction_counts() -> &'static Mutex<BTreeMap<String, usize>> {
    REACTION_COUNTS.get_or_init(|| Mutex::new(BTreeMap::new()))
}

fn record_reaction_key(key: &str) {
    let mut guard = reaction_counts().lock();
    let count = guard.entry(key.to_owned()).or_insert(0);
    *count = count.saturating_add(1);
}

fn reset_reactions_for_prefix(prefix: &str) {
    let mut guard = reaction_counts().lock();
    guard.retain(|key, _| !key.starts_with(prefix));
}

fn reactions_for_prefix(prefix: &str) -> usize {
    let guard = reaction_counts().lock();
    guard
        .iter()
        .filter(|(key, _)| key.starts_with(prefix))
        .map(|(_, count)| *count)
        .sum()
}

macro_rules! await_ready {
    ($cond:expr) => {
        within(async {
            while !($cond) {
                tokio::task::yield_now().await;
            }
        })
        .await
    };
}

const fn assert_clone_and_debug<Val: Clone + fmt::Debug + Send + Sync + 'static>() {}
const fn assert_durable_backend<Backend: DurableStoreBackend>() {}

fn pname(raw: &str) -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from(raw)).expect("protocol name")
}

/// The durable key format of entity `id` of `family` on a dedicated store.
fn family_stream(family: &str, id: &str) -> StreamKey {
    let family_len = u64::try_from(family.len()).expect("family len");
    let key = [
        FAMILY_STREAM_PREFIX,
        &family_len.to_be_bytes(),
        family.as_bytes(),
        id.as_bytes(),
    ]
    .concat();
    StreamKey::from_bytes(key)
}

fn count_of(counter: &AtomicUsize) -> usize {
    counter.load(Ordering::Acquire)
}

fn make_ns(dep: &str, tenant: &str, family: &str, ctrl: &str) -> Namespace {
    let d = DeploymentId::try_from(Box::<str>::from(dep)).expect("deployment");
    let t = TenantId::try_from(Box::<str>::from(tenant)).expect("tenant");
    let c = ctrl.parse::<PrincipalAid>().expect("controller");
    Namespace::new(d, t, pname(family), c)
}

async fn retire_ok(app: RunningApp) {
    let report = retired_clean(app).await;
    assert_eq!(
        report.internal_failures(),
        ActorFailureAssessment::NoFailuresFound
    );
}

fn startup_err<Started>(res: Result<Started, StartupError>) -> StartupError {
    let Err(err) = res else {
        panic!("expected StartupError");
    };
    err
}

fn update_framed_sha256(hasher: &mut Sha256, component: &[u8]) {
    let len = u64::try_from(component.len()).expect("component len");
    hasher.update(len.to_be_bytes());
    hasher.update(component);
}

fn expected_reaction_command_key(
    origin_stream: &StreamKey,
    envelope: &PersistedEnvelope,
) -> CommandKey {
    let raw = origin_stream.as_bytes();
    let version_bytes = envelope.version().as_u64().to_be_bytes();

    let mut id_hasher = Sha256::new();
    id_hasher.update(b"bombay/durable/saga-react/v1\0");
    update_framed_sha256(&mut id_hasher, raw);
    id_hasher.update(version_bytes);
    let mut id: [u8; 32] = id_hasher.finalize().into();
    id[0] = 0x05;

    let mut fp_hasher = Sha256::new();
    fp_hasher.update(b"bombay/durable/saga-react-origin/v1\0");
    update_framed_sha256(&mut fp_hasher, raw);
    fp_hasher.update(version_bytes);
    update_framed_sha256(&mut fp_hasher, envelope.event_type().as_bytes());
    update_framed_sha256(&mut fp_hasher, envelope.payload());

    CommandKey {
        id,
        fingerprint: fp_hasher.finalize().into(),
    }
}

async fn read_first_envelope<B: RawEventStore>(
    store: &Store<B>,
    stream: &StreamKey,
) -> PersistedEnvelope {
    let reader = store
        .raw()
        .read_stream(stream, Version::INITIAL)
        .await
        .expect("open origin stream");
    let mut pinned = core::pin::pin!(reader);
    pinned
        .try_next()
        .await
        .expect("read origin stream")
        .expect("first persisted envelope")
}

// =============================================================================
// Upstream Aggregates: OrderLedger ("orders") & PaymentLedger ("payments")
// =============================================================================

#[derive(Clone, Debug, Deserialize, Serialize, DomainEvent, PartialEq, Eq)]
enum OrderEvent {
    OrderPlaced { order_id: String, cents: u64 },
    OrderNoteAdded { note: String },
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct OrderState {
    cents: u64,
    notes: u64,
}

impl AggregateState for OrderState {
    type Event = OrderEvent;

    fn initial() -> Self {
        Self::default()
    }

    fn apply(mut self, event: &OrderEvent) -> Self {
        match event {
            OrderEvent::OrderPlaced { cents, .. } => {
                self.cents = self.cents.saturating_add(*cents);
            }
            OrderEvent::OrderNoteAdded { .. } => {
                self.notes = self.notes.saturating_add(1);
            }
        }
        self
    }
}

#[mnesis::aggregate(state = OrderState, error = Infallible, id = String)]
struct OrderLedger;

struct PlaceOrder {
    order_id: String,
    cents: u64,
}

struct AddOrderNote {
    note: String,
}

impl Handle<PlaceOrder> for OrderLedger {
    fn handle(_: &OrderState, cmd: PlaceOrder) -> Result<Option<Events<OrderEvent>>, Infallible> {
        Ok(Some(Events::new(OrderEvent::OrderPlaced {
            order_id: cmd.order_id,
            cents: cmd.cents,
        })))
    }
}

impl Handle<AddOrderNote> for OrderLedger {
    fn handle(_: &OrderState, cmd: AddOrderNote) -> Result<Option<Events<OrderEvent>>, Infallible> {
        Ok(Some(Events::new(OrderEvent::OrderNoteAdded {
            note: cmd.note,
        })))
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, DomainEvent, PartialEq, Eq)]
enum PaymentEvent {
    PaymentSettled { order_id: String, cents: u64 },
    PaymentAuditLogged { entry: String },
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct PaymentState {
    settled_cents: u64,
    settlements: u64,
}

impl AggregateState for PaymentState {
    type Event = PaymentEvent;

    fn initial() -> Self {
        Self::default()
    }

    fn apply(mut self, event: &PaymentEvent) -> Self {
        if let PaymentEvent::PaymentSettled { cents, .. } = event {
            self.settled_cents = self.settled_cents.saturating_add(*cents);
            self.settlements = self.settlements.saturating_add(1);
        }
        self
    }
}

#[mnesis::aggregate(state = PaymentState, error = Infallible, id = String)]
struct PaymentLedger;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct CapturePayment {
    order_id: String,
    cents: u64,
}

impl Handle<CapturePayment> for PaymentLedger {
    fn handle(
        _: &PaymentState,
        cmd: CapturePayment,
    ) -> Result<Option<Events<PaymentEvent>>, Infallible> {
        Ok(Some(Events::new(PaymentEvent::PaymentSettled {
            order_id: cmd.order_id,
            cents: cmd.cents,
        })))
    }
}

// =============================================================================
// Hosted Sagas: FulfillmentSaga, AuditSaga, and Correlated InvoiceFollowUpSaga
// =============================================================================

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
enum FulfillmentStage {
    #[default]
    AwaitingOrder,
    PaymentRequested,
    OrderCompleted,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct FulfillmentState {
    stage: FulfillmentStage,
    cents: u64,
    transitions: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize, DomainEvent, PartialEq, Eq)]
enum FulfillmentEvent {
    PaymentRequested { order_id: String, cents: u64 },
    OrderCompleted { order_id: String, cents: u64 },
}

impl AggregateState for FulfillmentState {
    type Event = FulfillmentEvent;

    fn initial() -> Self {
        Self::default()
    }

    fn apply(mut self, event: &FulfillmentEvent) -> Self {
        match event {
            FulfillmentEvent::PaymentRequested { cents, .. } => {
                self.stage = FulfillmentStage::PaymentRequested;
                self.cents = *cents;
            }
            FulfillmentEvent::OrderCompleted { cents, .. } => {
                self.stage = FulfillmentStage::OrderCompleted;
                self.cents = *cents;
            }
        }
        self.transitions = self.transitions.saturating_add(1);
        self
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
enum FulfillmentIntent {
    ChargeOrder { order_id: String, cents: u64 },
}

impl Message for FulfillmentIntent {}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("zero-value order `{order_id}` refused")]
struct ZeroOrderRefused {
    order_id: String,
}

#[mnesis::aggregate(state = FulfillmentState, error = ZeroOrderRefused, id = String)]
struct FulfillmentSaga;

impl Saga for FulfillmentSaga {
    type CorrelationKey = String;
    type Command = FulfillmentIntent;

    fn intent_for(event: &FulfillmentEvent) -> Option<FulfillmentIntent> {
        match event {
            FulfillmentEvent::PaymentRequested { order_id, cents } => {
                Some(FulfillmentIntent::ChargeOrder {
                    order_id: order_id.clone(),
                    cents: *cents,
                })
            }
            FulfillmentEvent::OrderCompleted { .. } => None,
        }
    }
}

impl React<OrderEvent> for FulfillmentSaga {
    fn correlate(event: &OrderEvent) -> Option<String> {
        match event {
            OrderEvent::OrderPlaced { order_id, .. } => Some(order_id.clone()),
            OrderEvent::OrderNoteAdded { .. } => None,
        }
    }

    fn react(
        state: &FulfillmentState,
        event: &OrderEvent,
    ) -> Result<Option<Events<FulfillmentEvent>>, ZeroOrderRefused> {
        let OrderEvent::OrderPlaced { order_id, cents } = event else {
            return Ok(None);
        };
        record_reaction_key(order_id);
        if *cents == 0 {
            return Err(ZeroOrderRefused {
                order_id: order_id.clone(),
            });
        }
        if state.stage != FulfillmentStage::AwaitingOrder {
            return Ok(None);
        }
        Ok(Some(Events::new(FulfillmentEvent::PaymentRequested {
            order_id: order_id.clone(),
            cents: *cents,
        })))
    }
}

impl React<PaymentEvent> for FulfillmentSaga {
    fn correlate(event: &PaymentEvent) -> Option<String> {
        match event {
            PaymentEvent::PaymentSettled { order_id, .. } => Some(order_id.clone()),
            PaymentEvent::PaymentAuditLogged { .. } => None,
        }
    }

    fn react(
        state: &FulfillmentState,
        event: &PaymentEvent,
    ) -> Result<Option<Events<FulfillmentEvent>>, ZeroOrderRefused> {
        let PaymentEvent::PaymentSettled { order_id, cents } = event else {
            return Ok(None);
        };
        record_reaction_key(order_id);
        if state.stage != FulfillmentStage::PaymentRequested {
            return Ok(None);
        }
        Ok(Some(Events::new(FulfillmentEvent::OrderCompleted {
            order_id: order_id.clone(),
            cents: *cents,
        })))
    }
}

#[mnesis::aggregate(state = FulfillmentState, error = ZeroOrderRefused, id = String)]
struct AuditSaga;

impl Saga for AuditSaga {
    type CorrelationKey = String;
    type Command = FulfillmentIntent;

    fn intent_for(_: &FulfillmentEvent) -> Option<FulfillmentIntent> {
        None
    }
}

impl React<OrderEvent> for AuditSaga {
    fn correlate(event: &OrderEvent) -> Option<String> {
        <FulfillmentSaga as React<OrderEvent>>::correlate(event)
    }

    fn react(
        state: &FulfillmentState,
        event: &OrderEvent,
    ) -> Result<Option<Events<FulfillmentEvent>>, ZeroOrderRefused> {
        let OrderEvent::OrderPlaced { order_id, cents } = event else {
            return Ok(None);
        };
        if state.stage != FulfillmentStage::AwaitingOrder {
            return Ok(None);
        }
        Ok(Some(Events::new(FulfillmentEvent::OrderCompleted {
            order_id: order_id.clone(),
            cents: *cents,
        })))
    }
}

// =============================================================================
// Correlated Saga (`CorrelationKey = u64 != Id = String`)
// =============================================================================

#[derive(Clone, Debug, Deserialize, Serialize, DomainEvent, PartialEq, Eq)]
enum BillingEvent {
    InvoiceIssued { invoice_no: u64, cents: u64 },
    SystemHeartbeat { tick: u64 },
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct BillingLedgerState(u64);

impl AggregateState for BillingLedgerState {
    type Event = BillingEvent;

    fn initial() -> Self {
        Self(0)
    }

    fn apply(self, event: &BillingEvent) -> Self {
        match event {
            BillingEvent::InvoiceIssued { cents, .. } => Self(self.0.saturating_add(*cents)),
            BillingEvent::SystemHeartbeat { .. } => self,
        }
    }
}

#[mnesis::aggregate(state = BillingLedgerState, error = Infallible, id = String)]
struct BillingLedger;

impl Handle<BillingEvent> for BillingLedger {
    fn handle(
        _: &BillingLedgerState,
        event: BillingEvent,
    ) -> Result<Option<Events<BillingEvent>>, Infallible> {
        Ok(Some(Events::new(event)))
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct FollowUpState {
    total_cents: u64,
    notices: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize, DomainEvent, PartialEq, Eq)]
enum FollowUpEvent {
    FollowUpScheduled { invoice_no: u64, cents: u64 },
}

impl AggregateState for FollowUpState {
    type Event = FollowUpEvent;

    fn initial() -> Self {
        Self::default()
    }

    fn apply(mut self, event: &FollowUpEvent) -> Self {
        let FollowUpEvent::FollowUpScheduled { cents, .. } = event;
        self.total_cents = self.total_cents.saturating_add(*cents);
        self.notices = self.notices.saturating_add(1);
        self
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct SendFollowUpNotice {
    invoice_no: u64,
}

impl Message for SendFollowUpNotice {}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("invoice `{invoice_no}` amount cannot be zero")]
struct InvalidInvoiceAmount {
    invoice_no: u64,
}

#[mnesis::aggregate(state = FollowUpState, error = InvalidInvoiceAmount, id = String)]
struct InvoiceFollowUpSaga;

impl Saga for InvoiceFollowUpSaga {
    type CorrelationKey = u64;
    type Command = SendFollowUpNotice;

    fn intent_for(event: &FollowUpEvent) -> Option<SendFollowUpNotice> {
        let FollowUpEvent::FollowUpScheduled { invoice_no, .. } = event;
        Some(SendFollowUpNotice {
            invoice_no: *invoice_no,
        })
    }
}

impl React<BillingEvent> for InvoiceFollowUpSaga {
    fn correlate(event: &BillingEvent) -> Option<u64> {
        match event {
            BillingEvent::InvoiceIssued { invoice_no, .. } => Some(*invoice_no),
            BillingEvent::SystemHeartbeat { .. } => None,
        }
    }

    fn react(
        _: &FollowUpState,
        event: &BillingEvent,
    ) -> Result<Option<Events<FollowUpEvent>>, InvalidInvoiceAmount> {
        let BillingEvent::InvoiceIssued { invoice_no, cents } = event else {
            return Ok(None);
        };
        record_reaction_key(&format!("inv-{invoice_no}"));
        if *cents == 0 {
            return Err(InvalidInvoiceAmount {
                invoice_no: *invoice_no,
            });
        }
        Ok(Some(Events::new(FollowUpEvent::FollowUpScheduled {
            invoice_no: *invoice_no,
            cents: *cents,
        })))
    }
}

struct DirectoryCorrelator {
    table: BTreeMap<u64, String>,
    resolve_calls: Arc<AtomicUsize>,
}

impl DirectoryCorrelator {
    fn new(entries: &[(u64, &str)], resolve_calls: &Arc<AtomicUsize>) -> Self {
        let mut table = BTreeMap::new();
        for (invoice_no, account_id) in entries {
            table.insert(*invoice_no, (*account_id).to_owned());
        }
        Self {
            table,
            resolve_calls: Arc::clone(resolve_calls),
        }
    }
}

impl SagaCorrelator<InvoiceFollowUpSaga> for DirectoryCorrelator {
    fn resolve(&self, key: &u64) -> Option<String> {
        self.resolve_calls.fetch_add(1, Ordering::AcqRel);
        self.table.get(key).cloned()
    }
}

// =============================================================================
// Job Queues & Workers, Custom Router, Probe Actor, Subsystem & StartupBuilder
// =============================================================================

struct FulfillmentJobs;

impl JobQueueSchema for FulfillmentJobs {
    const NAME: &'static str = "fulfillment-jobs";
    type Payload = FulfillmentIntent;
}

struct AuditJobs;

impl JobQueueSchema for AuditJobs {
    const NAME: &'static str = "audit-jobs";
    type Payload = FulfillmentIntent;
}

struct InvoiceJobs;

impl JobQueueSchema for InvoiceJobs {
    const NAME: &'static str = "invoice-jobs";
    type Payload = SendFollowUpNotice;
}

/// The queue of one saga with no other source.
type SagaQueue<S, Q, Worker> =
    JobQueueHosting<Q, Worker, (FedBy<S, SagaJobs<S, PayloadRouter>>, ())>;

/// A queue that also takes up the commands of events already in the store.
fn queue_of<Q: JobQueueSchema, Worker: JobWorker<Q>>(worker: Worker) -> JobQueueHosting<Q, Worker> {
    let timings = JobTimings::standard(Duration::from_secs(30)).expect("a whole attempt timeout");
    JobQueueHosting::new(worker, timings).intake_start(IntakeStart::Beginning)
}

fn fulfillment_queue<Worker: JobWorker<FulfillmentJobs>>(
    worker: Worker,
) -> JobQueueHosting<FulfillmentJobs, Worker> {
    queue_of(worker)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WorkerGate {
    Blocked,
    Open,
}

#[derive(Clone)]
struct LoopbackPaymentWorker {
    payments: Arc<OnceLock<Entities<PaymentLedger>>>,
    dispatched: Arc<Mutex<Vec<FulfillmentIntent>>>,
    arrived: Arc<Notify>,
    gate_rx: watch::Receiver<WorkerGate>,
}

impl LoopbackPaymentWorker {
    fn open() -> (Self, watch::Sender<WorkerGate>, Arc<Notify>) {
        Self::with_gate(WorkerGate::Open)
    }

    fn blocked() -> (Self, watch::Sender<WorkerGate>, Arc<Notify>) {
        Self::with_gate(WorkerGate::Blocked)
    }

    fn with_gate(initial: WorkerGate) -> (Self, watch::Sender<WorkerGate>, Arc<Notify>) {
        let (gate_tx, gate_rx) = watch::channel(initial);
        let arrived = Arc::new(Notify::new());
        let worker = Self {
            payments: Arc::default(),
            dispatched: Arc::default(),
            arrived: Arc::clone(&arrived),
            gate_rx,
        };
        (worker, gate_tx, arrived)
    }

    fn attach_payments(&self, entities: Entities<PaymentLedger>) {
        let _attached = self.payments.set(entities);
    }

    fn dispatched_count(&self) -> usize {
        let guard = self.dispatched.lock();
        guard.len()
    }

    /// The orders whose charge this worker ran, in the order it ran them.
    fn dispatched_orders(&self) -> Vec<String> {
        let guard = self.dispatched.lock();
        guard
            .iter()
            .map(|FulfillmentIntent::ChargeOrder { order_id, .. }| order_id.clone())
            .collect()
    }
}

impl JobWorker<FulfillmentJobs> for LoopbackPaymentWorker {
    type Error = EntityError<PaymentLedger>;

    async fn run(&self, attempt: JobAttempt<FulfillmentIntent>) -> Result<JobOutcome, Self::Error> {
        self.arrived.notify_one();
        let mut gate = self.gate_rx.clone();
        while *gate.borrow_and_update() == WorkerGate::Blocked {
            if gate.changed().await.is_err() {
                break;
            }
        }
        let intent = attempt.payload().clone();
        {
            let mut guard = self.dispatched.lock();
            guard.push(intent.clone());
        }
        if let Some(payments) = self.payments.get() {
            let FulfillmentIntent::ChargeOrder { order_id, cents } = intent;
            let target = payments.get(order_id.clone());
            let _delivered = target
                .handle_job(attempt.delivery(), CapturePayment { order_id, cents })
                .await?;
        }
        Ok(JobOutcome::Done)
    }
}

#[derive(Clone, Copy, Default)]
struct NoopWorker;

impl<Q: JobQueueSchema> JobWorker<Q> for NoopWorker {
    type Error = Infallible;

    fn run(
        &self,
        _attempt: JobAttempt<Q::Payload>,
    ) -> impl Future<Output = Result<JobOutcome, Infallible>> + Send {
        ready(Ok(JobOutcome::Done))
    }
}

/// Keeps one live charge per order.
#[derive(Clone, Copy, Debug)]
struct ChargePerOrderRouter;

impl SagaRouter<FulfillmentSaga, FulfillmentJobs> for ChargePerOrderRouter {
    fn route(&self, command: FulfillmentIntent) -> JobDraft<FulfillmentJobs> {
        let FulfillmentIntent::ChargeOrder { order_id, .. } = &command;
        let key = UniqueKey::new(order_id.as_bytes()).expect("a valid unique key");
        JobDraft::new(command).unique(key)
    }
}

#[derive(Clone, Debug, Default)]
struct ProbeActor(Option<SagaRef<FulfillmentSaga>>);

#[bombay::actor]
impl ProbeActor {
    fn observed_processed(&self) -> u64 {
        self.0.as_ref().map_or(0, SagaRef::processed_count)
    }
}

// =============================================================================
// Fault-Injecting DurableStoreBackend Wrapper
// =============================================================================

/// A store that injects one fault. Checkpoint faults hit the saga cursor alone and leave the
/// checkpoint of the queue's intake untouched.
struct FaultyStore {
    inner: InMemoryStore,
    mode: Arc<AtomicU8>,
    paused: Arc<Notify>,
    conflicts_injected: Arc<AtomicUsize>,
}

impl FaultyStore {
    fn new(mode: Arc<AtomicU8>) -> Self {
        Self::with_pause(mode, Arc::new(Notify::new()))
    }

    fn with_pause(mode: Arc<AtomicU8>, paused: Arc<Notify>) -> Self {
        Self {
            inner: InMemoryStore::new(),
            mode,
            paused,
            conflicts_injected: Arc::default(),
        }
    }
}

fn is_intake_checkpoint(id: &impl Id) -> bool {
    id.as_ref().starts_with(INTAKE_CHECKPOINT_PREFIX)
}

type MemPos = InMemoryAllPos;
type Batch<'a> = PendingBatch<'a>;
type MemRes<Val> = Result<Val, InMemoryStoreError>;
type MemApp<Val> = Result<Val, AppendError<InMemoryStoreError>>;
type MemInbox<Val> = Result<Val, InboxError<InMemoryStoreError>>;
type AuthRes = MemInbox<AuthorityChange>;
type CmdRes = MemApp<CommandCommit<MemPos>>;
type PolRes = MemInbox<PolicyRead<MemPos>>;
type OptRev = Option<PolicyRevision>;
type PolChg = MemInbox<PolicyChange>;
type GrdRes = MemApp<GuardedCommit<MemPos>>;
type HydRes = MemRes<CheckpointHydrated<Vec<u8>, MemPos>>;
type CkptW<'a> = CheckpointWrite<'a, Vec<u8>, MemPos>;
type CkptRes = Result<NonZeroU64, CheckpointError<InMemoryStoreError>>;

impl RawEventStore for FaultyStore {
    type Error = InMemoryStoreError;
    type Stream = <InMemoryStore as RawEventStore>::Stream;
    type AllStream = <InMemoryStore as RawEventStore>::AllStream;
    type AllPosition = MemPos;

    async fn append(&self, k: &StreamKey, e: Option<Version>, b: Batch<'_>) -> MemApp<MemPos> {
        self.inner.append(k, e, b).await
    }

    async fn read_stream(&self, k: &StreamKey, from: Version) -> MemRes<Self::Stream> {
        self.inner.read_stream(k, from).await
    }

    async fn read_all(&self, from: Option<MemPos>) -> MemRes<Self::AllStream> {
        match self.mode.load(Ordering::Acquire) {
            FAULT_READ_ALL => return Err(InMemoryStoreError::GlobalSeqOverflow),
            FAULT_PAUSE_READ_ALL => {
                self.paused.notify_one();
                pending::<()>().await;
            }
            _ => {}
        }
        self.inner.read_all(from).await
    }
}

impl WakeSource for FaultyStore {
    type Registration = <InMemoryStore as WakeSource>::Registration;
    type Error = <InMemoryStore as WakeSource>::Error;

    fn register(&self, s: Option<&[u8]>) -> Result<Self::Registration, Self::Error> {
        self.inner.register(s)
    }

    fn wake(&self, s: &[u8]) {
        self.inner.wake(s);
    }
}

impl CommandInbox for FaultyStore {
    async fn transfer_authority(&self, s: &StreamKey, e: Option<NonZeroU64>) -> AuthRes {
        let armed = match self.mode.load(Ordering::Acquire) {
            FAULT_TRANSFER_AUTHORITY => {
                return Err(InboxError::from_store(
                    InMemoryStoreError::GlobalSeqOverflow,
                ));
            }
            FAULT_READ_ALL_AFTER_CLAIM => Some(FAULT_READ_ALL),
            FAULT_PAUSE_READ_ALL_AFTER_CLAIM => Some(FAULT_PAUSE_READ_ALL),
            _ => None,
        };
        let changed = self.inner.transfer_authority(s, e).await;
        if let Some(fault) = armed {
            self.mode.store(fault, Ordering::Release);
        }
        changed
    }

    async fn lookup_command(
        &self,
        s: &StreamKey,
        k: CommandKey,
    ) -> MemInbox<CommandLookup<MemPos>> {
        self.inner.lookup_command(s, k).await
    }

    async fn commit_command(&self, s: &StreamKey, w: CommandWrite<'_>) -> CmdRes {
        self.inner.commit_command(s, w).await
    }
}

impl PolicyInbox for FaultyStore {
    async fn read_policy(&self, s: &StreamKey, k: Option<CommandKey>) -> PolRes {
        self.inner.read_policy(s, k).await
    }

    async fn compare_policy(&self, s: &StreamKey, e: OptRev, v: PolicyValue) -> PolChg {
        self.inner.compare_policy(s, e, v).await
    }

    async fn commit_guarded(&self, s: &StreamKey, e: OptRev, w: GuardedWrite<'_>) -> GrdRes {
        if w.key.id[0] == 0x05
            && self
                .mode
                .compare_exchange(
                    FAULT_UNCERTAIN_REACTION_ONCE,
                    FAULT_NONE,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
        {
            let _committed = self.inner.commit_guarded(s, e, w).await?;
            return Err(AppendError::Store(InMemoryStoreError::GlobalSeqOverflow));
        }
        self.inner.commit_guarded(s, e, w).await
    }
}

impl SnapshotStore<Vec<u8>, Version> for FaultyStore {
    type Error = InMemoryStoreError;

    async fn hydrate(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
    ) -> MemRes<Hydrated<Vec<u8>, Version>> {
        SnapshotStore::<Vec<u8>, Version>::hydrate(&self.inner, id, schema_version).await
    }

    async fn commit(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
        position: Version,
        state: &Vec<u8>,
    ) -> MemRes<()> {
        SnapshotStore::<Vec<u8>, Version>::commit(&self.inner, id, schema_version, position, state)
            .await
    }
}

impl CheckpointStore<Vec<u8>, MemPos> for FaultyStore {
    type Error = InMemoryStoreError;

    async fn hydrate_checkpoint(&self, id: &impl Id, v: NonZeroU32) -> HydRes {
        if self.mode.load(Ordering::Acquire) == FAULT_PAUSE_HYDRATE && !is_intake_checkpoint(id) {
            self.paused.notify_one();
            pending::<()>().await;
        }
        CheckpointStore::<Vec<u8>, MemPos>::hydrate_checkpoint(&self.inner, id, v).await
    }

    async fn commit_checkpoint(&self, id: &impl Id, w: CkptW<'_>) -> CkptRes {
        if is_intake_checkpoint(id) {
            return self.inner.commit_checkpoint(id, w).await;
        }
        if self.mode.load(Ordering::Acquire) == FAULT_COMMIT_CKPT {
            return Err(CheckpointError::Store(InMemoryStoreError::CorruptVersion));
        }
        if self
            .mode
            .compare_exchange(
                FAULT_PREDECESSOR_FLUSH_ONCE,
                FAULT_NONE,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
        {
            let pred = CheckpointWrite {
                expected: w.expected,
                schema_version: w.schema_version,
                position: w.position,
                state: w.state,
                mode: w.mode,
            };
            let _bumped = self.inner.commit_checkpoint(id, pred).await?;
            self.conflicts_injected.fetch_add(1, Ordering::AcqRel);
        }
        self.inner.commit_checkpoint(id, w).await
    }
}

impl AllWatermarkStore for FaultyStore {
    async fn await_readable_head(&self) -> MemRes<Option<MemPos>> {
        self.inner.await_readable_head().await
    }
}

impl StateTableStore for FaultyStore {
    type Error = InMemoryStoreError;

    async fn get_entry(
        &self,
        table: &impl Id,
        key: &TableKey,
    ) -> Result<Option<TableEntry>, TableError<Self::Error>> {
        self.inner.get_entry(table, key).await
    }

    async fn scan_entries(
        &self,
        table: &impl Id,
        range: &TableRange,
        limit: ScanLimit,
    ) -> Result<TablePage, TableError<Self::Error>> {
        self.inner.scan_entries(table, range, limit).await
    }

    async fn scan_expired_entries(
        &self,
        table: &impl Id,
        as_of: ExpiryTick,
        after: Option<&ExpiredCursor>,
        limit: ScanLimit,
    ) -> Result<ExpiredPage, TableError<Self::Error>> {
        self.inner
            .scan_expired_entries(table, as_of, after, limit)
            .await
    }

    async fn commit_table_batch(
        &self,
        table: &impl Id,
        batch: &TableBatch,
    ) -> Result<CommittedBatch, TableError<Self::Error>> {
        self.inner.commit_table_batch(table, batch).await
    }

    async fn commit_table_batches(
        &self,
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<Vec<CommittedBatch>, TableBatchesError<Self::Error>> {
        self.inner.commit_table_batches(tables).await
    }

    fn point_lock_keys(&self) -> Option<NonZeroUsize> {
        self.inner.point_lock_keys()
    }
}

impl AtomicProjectionStore<MemPos> for FaultyStore {
    async fn commit_checkpoint_with_tables(
        &self,
        checkpoint_id: &impl Id,
        checkpoint: CkptW<'_>,
        tables_to_clear: &[&StreamKey],
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<NonZeroU64, AtomicCheckpointError<InMemoryStoreError>> {
        self.inner
            .commit_checkpoint_with_tables(checkpoint_id, checkpoint, tables_to_clear, tables)
            .await
    }
}

// =============================================================================
// Shared Test Operations
// =============================================================================

async fn place_order(entity: EntityRef<OrderLedger>, order_id: &str, cents: u64) {
    let cmd = PlaceOrder {
        order_id: order_id.to_owned(),
        cents,
    };
    let res = within(entity.handle(cmd)).await;
    assert!(matches!(res, Ok(Decision::Changed(_))));
}

async fn append_raw<B: RawEventStore>(
    s: &Store<B>,
    key: &StreamKey,
    kind: &'static str,
    raw: &[u8],
) {
    let env = pending_envelope(Version::INITIAL)
        .event_type(kind)
        .payload(Bytes::copy_from_slice(raw))
        .schema_version(SchemaVersion::INITIAL)
        .build()
        .expect("envelope");
    let batch = PendingBatch::from_parts(&env, &[]);
    let _pos = s.raw().append(key, None, batch).await.expect("raw append");
}

fn assert_probe_retired(report: &ShutdownReport) {
    let ret = report
        .actors()
        .iter()
        .find(|r| r.actor().contains("ProbeActor"))
        .expect("ProbeActor retired")
        .retirement();
    assert_eq!(ret.retirement(), RetirementAssessment::Established);
    assert_eq!(ret.failures(), ActorFailureAssessment::NoFailuresFound);
}

fn fail_closed_cfg<Backend>(store: Store<Backend>) -> StoreConfig<Backend> {
    StoreConfig::new(store).fault_escalation(StoreFaultEscalation::FailClosedShutdown)
}

fn assert_error_shapes(prep: Option<&PrepareError>, ent: Option<&EntityError<FulfillmentSaga>>) {
    if let Some(PrepareError::Event(cause)) = prep {
        assert_ne!(cause.to_string(), "");
    }
    if let Some(EntityError::UncertainReaction {
        origin_stream,
        origin_version,
        cause,
    }) = ent
    {
        assert_ne!(origin_stream.as_bytes(), b"");
        assert!(origin_version.as_u64() >= 1);
        assert_ne!(format!("{cause:?}"), "");
    }
}

#[test]
fn public_saga_exports_variants_router_correlator_and_error_shapes() {
    assert_durable_backend::<InMemoryStore>();
    assert_durable_backend::<FjallStore>();
    assert_durable_backend::<FaultyStore>();
    assert_clone_and_debug::<SagaRef<FulfillmentSaga>>();
    assert_clone_and_debug::<SagaCursorView>();
    assert_clone_and_debug::<SagaRefusalSummary>();
    assert_clone_and_debug::<SagaCursorStatus>();
    assert_clone_and_debug::<IdentityCorrelator>();
    assert_clone_and_debug::<PayloadRouter>();
    assert_error_shapes(None, None);

    let cad = SagaHosting::<FulfillmentSaga>::DEFAULT_CHECKPOINT_CADENCE;
    assert_eq!(cad.get(), 64);
    let id_corr = IdentityCorrelator;
    assert_eq!(
        SagaCorrelator::<FulfillmentSaga>::resolve(&id_corr, &"ord-9".to_owned()),
        Some("ord-9".to_owned())
    );

    let fam = pname("fulfillment");
    let cmd = FulfillmentIntent::ChargeOrder {
        order_id: "ord-9".to_owned(),
        cents: 50,
    };
    let routed: JobDraft<FulfillmentJobs> =
        SagaRouter::<FulfillmentSaga, _>::route(&PayloadRouter, cmd.clone());
    assert_eq!(
        format!("{routed:?}"),
        format!("{:?}", JobDraft::<FulfillmentJobs>::new(cmd.clone()))
    );
    let order_key = UniqueKey::new(b"ord-9".as_slice()).expect("unique key");
    assert_eq!(
        format!("{:?}", ChargePerOrderRouter.route(cmd.clone())),
        format!(
            "{:?}",
            JobDraft::<FulfillmentJobs>::new(cmd).unique(order_key)
        )
    );

    assert_ne!(SagaCursorStatus::CatchingUp, SagaCursorStatus::Active);
    assert_ne!(SagaCursorStatus::Superseded, SagaCursorStatus::Failed);
    let summary = SagaRefusalSummary {
        origin_stream: StreamKey::from_slice(b"orders/ord-9"),
        origin_version: Version::INITIAL,
        detail: Arc::from("zero-value order"),
    };
    let view = SagaCursorView {
        status: SagaCursorStatus::Active,
        processed_count: 4,
        rejected_count: 1,
        unmapped_correlation_count: 2,
        last_refusal: Some(summary.clone()),
    };
    assert_eq!(view.clone().last_refusal, Some(summary));

    let clock = ManualPersistentClock::starting_at(PersistentTimestamp::from_unix_millis(1_000));
    let configured = SagaHosting::new(FulfillmentSaga, fam.clone())
        .on_queue_with(
            fulfillment_queue(NoopWorker).clock(clock.clock()),
            ChargePerOrderRouter,
        )
        .checkpoint_every(NonZeroU64::MIN)
        .capacity(EntityCapacity::standard())
        .directory(DirectoryConfig::default())
        .idle_passivate_after(Duration::from_secs(10))
        .snapshot_every(NonZeroU64::MIN)
        .react_from_family::<OrderEvent, 0>(pname("orders"));
    assert_eq!(configured.family(), &fam);
}

// =============================================================================
// Scenario 1: End-to-End Multi-Family Choreography Across DurableStoreBackend
// =============================================================================

async fn seed_initial_order<B: DurableStoreBackend>(store: Store<B>, order_id: &str) {
    let mut app = within(App::begin().store(store).open())
        .await
        .expect("app starts");
    let handles = within(app.entity(OrderLedger.family(pname("orders"))))
        .await
        .expect("app starts");
    let app = within(app.ready()).await.expect("app starts");
    place_order(handles.get(order_id), order_id, 450).await;
    retire_ok(app).await;
}

async fn assert_barrier_caught_up(saga: &SagaRef<FulfillmentSaga>, first_id: &str) {
    assert_ne!(format!("{:?}", saga.clone()), "");
    assert_eq!(saga.status(), SagaCursorStatus::Active);
    assert_eq!(saga.processed_count(), 1);
    assert_eq!(saga.rejected_count(), 0);
    assert_eq!(saga.unmapped_correlation_count(), 0);
    assert_eq!(saga.last_refusal(), None);
    assert!(saga.failure().is_none());
    let cursor = saga.cursor();
    let reader: &SnapshotReader<SagaCursorView> = saga.cursor_reader();
    assert!(reader.is_current(&cursor));
    assert_eq!(cursor.status, SagaCursorStatus::Active);
    let via_entities = within(saga.entities().get(first_id).state())
        .await
        .expect("read via entities()");
    let via_entity = within(saga.entity(first_id).state())
        .await
        .expect("read via entity()");
    assert_eq!(via_entities, via_entity);
    assert_eq!(
        via_entity,
        FulfillmentState {
            stage: FulfillmentStage::PaymentRequested,
            cents: 450,
            transitions: 1,
        }
    );
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn verify_choreography_on_backend<B: DurableStoreBackend>(store: Store<B>, prefix: &str) {
    let first_id = format!("{prefix}-1");
    let second_id = format!("{prefix}-2");
    seed_initial_order(store.clone(), &first_id).await;
    let (worker, gate_tx, arrived) = LoopbackPaymentWorker::blocked();

    let mut app = within(App::begin().store(store.clone()).open())
        .await
        .expect("app starts");
    let orders = within(app.entity(OrderLedger.family(pname("orders"))))
        .await
        .expect("app starts");
    let payments = within(app.entity(PaymentLedger.family(pname("payments"))))
        .await
        .expect("app starts");
    worker.attach_payments(payments.clone());
    let saga: SagaRef<FulfillmentSaga> = within(
        app.saga(
            SagaHosting::new(FulfillmentSaga, pname("fulfillment"))
                .on_queue_with(fulfillment_queue(worker.clone()), ChargePerOrderRouter)
                .idle_passivate_after(Duration::from_secs(30))
                .snapshot_every(NonZeroU64::MIN)
                .react_from_family::<OrderEvent, 0>(pname("orders"))
                .react_from_family_events::<PaymentEvent, 0>(
                    pname("payments"),
                    &["PaymentSettled"],
                ),
        ),
    )
    .await
    .expect("app starts");
    let probe: ActorRef<ProbeActor> = within(app.actor(ProbeActor(Some(saga.clone()))))
        .await
        .expect("app starts");
    let app = within(app.ready()).await.expect("app starts");
    assert_barrier_caught_up(&saga, &first_id).await;
    assert_eq!(within(probe.observed_processed()).await.expect("probe"), 1);

    within(arrived.notified()).await;
    let _opened = gate_tx.send_replace(WorkerGate::Open);
    await_ready!(saga.processed_count() == 2);
    assert_completed_order_and_payment(&payments, &saga, &worker, &first_id).await;
    verify_filtered_noise_and_second_order(&store, &orders, &saga, &worker, &first_id, &second_id)
        .await;
    retire_ok(app).await;
}

async fn assert_completed_order_and_payment(
    payments: &Entities<PaymentLedger>,
    saga: &SagaRef<FulfillmentSaga>,
    worker: &LoopbackPaymentWorker,
    first_id: &str,
) {
    let completed = within(saga.entity(first_id).state()).await.expect("ord-1");
    assert_eq!(
        completed,
        FulfillmentState {
            stage: FulfillmentStage::OrderCompleted,
            cents: 450,
            transitions: 2,
        }
    );
    let paid = within(payments.get(first_id).state())
        .await
        .expect("payment ord-1");
    assert_eq!(
        paid,
        PaymentState {
            settled_cents: 450,
            settlements: 1,
        }
    );
    assert_eq!(worker.dispatched_count(), 1);
}

async fn verify_filtered_noise_and_second_order<B: DurableStoreBackend>(
    store: &Store<B>,
    orders: &Entities<OrderLedger>,
    saga: &SagaRef<FulfillmentSaga>,
    worker: &LoopbackPaymentWorker,
    first_id: &str,
    second_id: &str,
) {
    let audit_stream = family_stream("payments", "audit-noise");
    append_raw(store, &audit_stream, "PaymentAuditLogged", b"corrupt-json").await;
    let note_res = within(orders.get(first_id).handle(AddOrderNote {
        note: "gift-wrap".to_owned(),
    }))
    .await;
    assert!(matches!(note_res, Ok(Decision::Changed(_))));

    place_order(orders.get(second_id), second_id, 300).await;
    await_ready!(
        within(saga.entity(second_id).state())
            .await
            .expect("ord-2")
            .stage
            == FulfillmentStage::OrderCompleted
    );
    assert_eq!(saga.unmapped_correlation_count(), 0);
    assert_eq!(saga.rejected_count(), 0);
    assert_eq!(worker.dispatched_count(), 2);
}

async fn verify_custom_snapshots_and_the_open_phase(store: Store<InMemoryStore>, first_id: &str) {
    type AuditReactions = (SagaReactionArm<OrderEvent>, ());
    type CustomSnap = InMemorySnapshotStore<FulfillmentState, Version>;
    type AuditHosting = SagaHosting<
        AuditSaga,
        SagaQueue<AuditSaga, AuditJobs, NoopWorker>,
        AuditReactions,
        IdentityCorrelator,
        CustomSnapshots<CustomSnap>,
    >;

    let snap_store = InMemorySnapshotStore::<FulfillmentState, Version>::new();
    let mut app = within(App::begin().store(store).open())
        .await
        .expect("open app");
    within(app.entity(OrderLedger.family(pname("orders"))))
        .await
        .expect("open app");
    let fulfilment: SagaRef<FulfillmentSaga> = within(
        app.saga(
            SagaHosting::new(FulfillmentSaga, pname("built-fulfillment"))
                .on_queue(fulfillment_queue(NoopWorker))
                .react_from_family::<OrderEvent, 0>(pname("orders")),
        ),
    )
    .await
    .expect("open app");
    let hosting: AuditHosting = SagaHosting::new(AuditSaga, pname("audit-saga"))
        .on_queue(queue_of::<AuditJobs, _>(NoopWorker))
        .snapshot_every_with(NonZeroU64::MIN, snap_store)
        .react_from_family::<OrderEvent, 0>(pname("orders"));
    let audit: SagaRef<AuditSaga> = within(app.saga(hosting)).await.expect("open app");
    assert_eq!(fulfilment.status(), SagaCursorStatus::Active);
    assert_eq!(audit.status(), SagaCursorStatus::Active);
    let app = within(app.ready()).await.expect("ready app");
    assert_eq!(
        within(audit.entity(first_id).state())
            .await
            .expect("audit ord-1")
            .stage,
        FulfillmentStage::OrderCompleted
    );
    retire_ok(app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_family_choreography_catch_up_job_delivery_and_deferred_wiring_across_backends() {
    let mem = Store::new(InMemoryStore::new());
    verify_choreography_on_backend(mem.clone(), "choreo-mem").await;
    verify_custom_snapshots_and_the_open_phase(mem, "choreo-mem-1").await;

    let dir = tempdir().expect("tempdir");
    let fj_one = FjallStore::builder(dir.path()).open().expect("open fjall");
    verify_choreography_on_backend(Store::new(fj_one.clone()), "choreo-fjall").await;
    fj_one.flush().await.expect("flush fjall");
    fj_one.close().await.expect("close fjall");

    reset_reactions_for_prefix("choreo-fjall-");
    let fj_two = FjallStore::builder(dir.path())
        .open()
        .expect("reopen fjall");
    let (reopen_tx, _gate, _arrived) = LoopbackPaymentWorker::open();
    let mut reopened = within(App::begin().store(Store::new(fj_two.clone())).open())
        .await
        .expect("app starts");
    within(reopened.entity(OrderLedger.family(pname("orders"))))
        .await
        .expect("app starts");
    let fulfillment_saga = within(
        reopened.saga(
            SagaHosting::new(FulfillmentSaga, pname("fulfillment"))
                .on_queue(fulfillment_queue(reopen_tx.clone()))
                .snapshot_every(NonZeroU64::MIN)
                .react_from_family::<OrderEvent, 0>(pname("orders"))
                .react_from_family_events::<PaymentEvent, 0>(
                    pname("payments"),
                    &["PaymentSettled"],
                ),
        ),
    )
    .await
    .expect("app starts");
    let reopened = within(reopened.ready()).await.expect("app starts");
    assert_eq!(reactions_for_prefix("choreo-fjall-"), 0);
    assert_eq!(reopen_tx.dispatched_count(), 0);
    let persisted = within(fulfillment_saga.entity("choreo-fjall-2").state())
        .await
        .expect("rehydrated choreo-fjall-2");
    assert_eq!(persisted.stage, FulfillmentStage::OrderCompleted);
    drop(fulfillment_saga);
    retire_ok(reopened).await;
    fj_two.close().await.expect("close reopened fjall");
}

// =============================================================================
// Scenario 2: Crash-Safe 0x05 PolicyInbox Deduplication & UncertainReaction Retry
// =============================================================================

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn verify_crash_replay_0x05_deduplication() {
    let store = Store::new(InMemoryStore::new());
    let cad = NonZeroU64::new(64).expect("64");
    let (tx_one, _gate_one, _arr_one) = LoopbackPaymentWorker::open();
    let mut app_one = within(App::begin().store(store.clone()).open())
        .await
        .expect("app starts");
    let handles = within(app_one.entity(OrderLedger.family(pname("orders"))))
        .await
        .expect("app starts");
    let saga_one = within(
        app_one.saga(
            SagaHosting::new(FulfillmentSaga, pname("fulfillment"))
                .on_queue(fulfillment_queue(tx_one.clone()))
                .checkpoint_every(cad)
                .react_from_family::<OrderEvent, 0>(pname("orders")),
        ),
    )
    .await
    .expect("app starts");
    let app_one = within(app_one.ready()).await.expect("app starts");
    place_order(handles.get("crash05-ord"), "crash05-ord", 700).await;
    await_ready!(saga_one.processed_count() == 1);
    await_ready!(tx_one.dispatched_count() == 1);

    let origin_stream = family_stream("orders", "crash05-ord");
    let saga_stream = family_stream("fulfillment", "crash05-ord");
    let persisted = read_first_envelope(&store, &origin_stream).await;
    let exact_key = expected_reaction_command_key(&origin_stream, &persisted);
    assert_eq!(exact_key.id[0], 0x05);
    let recorded = store
        .raw()
        .lookup_command(&saga_stream, exact_key)
        .await
        .expect("lookup exact 0x05 receipt");
    assert!(matches!(recorded, CommandLookup::Recorded(_)));

    let tampered_key = CommandKey {
        id: exact_key.id,
        fingerprint: [0; 32],
    };
    let mismatch = store
        .raw()
        .lookup_command(&saga_stream, tampered_key)
        .await
        .expect("lookup tampered 0x05 receipt");
    assert!(matches!(mismatch, CommandLookup::FingerprintMismatch));

    drop(saga_one);
    drop(app_one);
    reset_reactions_for_prefix("crash05-");
    verify_successor_replays_from_receipt(store, cad).await;
    assert_eq!(tx_one.dispatched_orders(), ["crash05-ord"]);
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn verify_successor_replays_from_receipt(store: Store<InMemoryStore>, cad: NonZeroU64) {
    let (tx_two, _gate_two, _arr_two) = LoopbackPaymentWorker::open();
    let mut app_two = within(App::begin().store(store).open())
        .await
        .expect("app starts");
    let handles = within(app_two.entity(OrderLedger.family(pname("orders"))))
        .await
        .expect("app starts");
    let saga_two = within(
        app_two.saga(
            SagaHosting::new(FulfillmentSaga, pname("fulfillment"))
                .on_queue(fulfillment_queue(tx_two.clone()))
                .checkpoint_every(cad)
                .react_from_family::<OrderEvent, 0>(pname("orders")),
        ),
    )
    .await
    .expect("app starts");
    let app_two = within(app_two.ready()).await.expect("app starts");
    assert_eq!(saga_two.status(), SagaCursorStatus::Active);
    assert_eq!(saga_two.processed_count(), 1);
    assert_eq!(reactions_for_prefix("crash05-"), 0);
    assert_eq!(tx_two.dispatched_count(), 0);
    assert_eq!(
        within(saga_two.entity("crash05-ord").version())
            .await
            .expect("version"),
        Some(Version::INITIAL)
    );
    place_order(handles.get("crash05-fresh"), "crash05-fresh", 150).await;
    await_ready!(saga_two.processed_count() == 2);
    await_ready!(tx_two.dispatched_count() == 1);
    assert_eq!(reactions_for_prefix("crash05-"), 1);
    retire_ok(app_two).await;
}

async fn verify_uncertain_reaction_retry_recovery() {
    let mode = Arc::new(AtomicU8::new(FAULT_NONE));
    let faulty = Store::new(FaultyStore::new(Arc::clone(&mode)));
    let (tx_unc, _gate_unc, _arr_unc) = LoopbackPaymentWorker::open();
    let mut unc_app = within(App::begin().store(fail_closed_cfg(faulty)).open())
        .await
        .expect("app starts");
    let handles = within(unc_app.entity(OrderLedger.family(pname("orders"))))
        .await
        .expect("app starts");
    let unc_saga = within(
        unc_app.saga(
            SagaHosting::new(FulfillmentSaga, pname("fulfillment"))
                .on_queue(fulfillment_queue(tx_unc.clone()))
                .react_from_family::<OrderEvent, 0>(pname("orders")),
        ),
    )
    .await
    .expect("app starts");
    let unc_app = within(unc_app.ready()).await.expect("app starts");
    mode.store(FAULT_UNCERTAIN_REACTION_ONCE, Ordering::Release);
    place_order(handles.get("unc05-ord"), "unc05-ord", 500).await;
    await_ready!(unc_saga.processed_count() == 1);
    await_ready!(tx_unc.dispatched_count() == 1);
    assert_eq!(unc_saga.status(), SagaCursorStatus::Active);
    assert!(!unc_app.shutdown_signal().is_triggered());
    assert_eq!(
        within(unc_saga.entity("unc05-ord").version())
            .await
            .expect("unc05-ord version"),
        Some(Version::INITIAL)
    );
    retire_ok(unc_app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crash_without_shutdown_deduplicates_via_0x05_receipt_and_recovers_uncertain_reaction() {
    verify_crash_replay_0x05_deduplication().await;
    verify_uncertain_reaction_retry_recovery().await;
}

// =============================================================================
// Scenario 3: Fenced Single-Owner Cursor Takeover vs Same-Epoch Predecessor Flush
// =============================================================================

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn verify_true_cursor_takeover() {
    let store = Store::new(InMemoryStore::new());
    let cad_two = NonZeroU64::new(2).expect("2");
    let (tx_one, _gate_one, _arr_one) = LoopbackPaymentWorker::open();
    let (tx_two, _gate_two, _arr_two) = LoopbackPaymentWorker::open();

    let mut owner_one = within(App::begin().store(fail_closed_cfg(store.clone())).open())
        .await
        .expect("app starts");
    let handles = within(owner_one.entity(OrderLedger.family(pname("orders"))))
        .await
        .expect("app starts");
    let saga_one = within(
        owner_one.saga(
            SagaHosting::new(FulfillmentSaga, pname("fulfillment"))
                .on_queue(fulfillment_queue(tx_one.clone()))
                .checkpoint_every(cad_two)
                .react_from_family::<OrderEvent, 0>(pname("orders")),
        ),
    )
    .await
    .expect("app starts");
    let owner_one = within(owner_one.ready()).await.expect("app starts");
    assert_eq!(saga_one.status(), SagaCursorStatus::Active);

    let mut owner_two = within(App::begin().store(fail_closed_cfg(store.clone())).open())
        .await
        .expect("app starts");
    let saga_two = within(
        owner_two.saga(
            SagaHosting::new(FulfillmentSaga, pname("fulfillment"))
                .on_queue(fulfillment_queue(tx_two.clone()))
                .checkpoint_every(NonZeroU64::MIN)
                .react_from_family::<OrderEvent, 0>(pname("orders")),
        ),
    )
    .await
    .expect("app starts");
    let owner_two = within(owner_two.ready()).await.expect("app starts");
    assert_eq!(saga_two.status(), SagaCursorStatus::Active);

    place_order(handles.get("fence-post-1"), "fence-post-1", 100).await;
    place_order(handles.get("fence-post-2"), "fence-post-2", 200).await;
    assert_takeover_fenced(&saga_one, &saga_two, &tx_one, &tx_two).await;
    assert!(!owner_one.shutdown_signal().is_triggered());
    retire_ok(owner_one).await;

    let charged_before = tx_two.dispatched_count();
    verify_successor_processes_later_order(store, &saga_two, &tx_two).await;
    assert_eq!(
        tx_two.dispatched_orders().split_off(charged_before),
        ["takeover-3"]
    );
    assert_eq!(tx_one.dispatched_count() + tx_two.dispatched_count(), 3);
    retire_ok(owner_two).await;
}

async fn assert_takeover_fenced(
    saga_one: &SagaRef<FulfillmentSaga>,
    saga_two: &SagaRef<FulfillmentSaga>,
    tx_one: &LoopbackPaymentWorker,
    tx_two: &LoopbackPaymentWorker,
) {
    await_ready!(saga_one.status() == SagaCursorStatus::Superseded);
    await_ready!(saga_two.processed_count() == 2);
    // Every host runs jobs of the queue, so either owner may charge an order, and only one does.
    await_ready!(tx_one.dispatched_count() + tx_two.dispatched_count() == 2);
    let mut charged = [tx_one.dispatched_orders(), tx_two.dispatched_orders()].concat();
    charged.sort_unstable();
    assert_eq!(charged, ["fence-post-1", "fence-post-2"]);
    assert!(saga_one.failure().is_none());
    assert_eq!(saga_two.status(), SagaCursorStatus::Active);
}

async fn verify_successor_processes_later_order(
    store: Store<InMemoryStore>,
    saga_two: &SagaRef<FulfillmentSaga>,
    tx_two: &LoopbackPaymentWorker,
) {
    let mut writer = within(App::begin().store(store).open())
        .await
        .expect("app starts");
    let handles = within(writer.entity(OrderLedger.family(pname("orders"))))
        .await
        .expect("app starts");
    let writer = within(writer.ready()).await.expect("app starts");
    place_order(handles.get("takeover-3"), "takeover-3", 300).await;
    retire_ok(writer).await;

    await_ready!(saga_two.processed_count() == 3);
    await_ready!(tx_two.dispatched_orders().last().map(String::as_str) == Some("takeover-3"));
    assert_eq!(saga_two.status(), SagaCursorStatus::Active);
    assert_eq!(
        within(saga_two.entity("takeover-3").state())
            .await
            .expect("takeover-3")
            .stage,
        FulfillmentStage::PaymentRequested
    );
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn verify_same_epoch_predecessor_flush_reload() {
    let mode = Arc::new(AtomicU8::new(FAULT_NONE));
    let faulty = FaultyStore::new(Arc::clone(&mode));
    let conflicts = Arc::clone(&faulty.conflicts_injected);
    let store = Store::new(faulty);
    seed_initial_order(store.clone(), "reload-1").await;

    let cad_two = NonZeroU64::new(2).expect("2");
    let mut app = within(App::begin().store(fail_closed_cfg(store.clone())).open())
        .await
        .expect("app starts");
    let orders = within(app.entity(OrderLedger.family(pname("orders"))))
        .await
        .expect("app starts");
    let payment_ledgers = within(app.entity(PaymentLedger.family(pname("payments"))))
        .await
        .expect("app starts");
    let saga = within(
        app.saga(
            SagaHosting::new(FulfillmentSaga, pname("fulfillment"))
                .on_queue(fulfillment_queue(NoopWorker))
                .checkpoint_every(cad_two)
                .react_from_family::<OrderEvent, 0>(pname("orders"))
                .react_from_family_events::<PaymentEvent, 0>(
                    pname("payments"),
                    &["PaymentSettled"],
                ),
        ),
    )
    .await
    .expect("app starts");
    let app = within(app.ready()).await.expect("app starts");
    assert_eq!(saga.status(), SagaCursorStatus::Active);

    // Bump ONLY the entity stream epoch on reload-1 (cursor lock stream stays at claimed_epoch == 1)
    // AND arm a predecessor checkpoint revision bump without advancing the cursor lock epoch.
    let ord_one_saga_stream = family_stream("fulfillment", "reload-1");
    let _entity_epoch_bump = store
        .raw()
        .transfer_authority(&ord_one_saga_stream, Some(NonZeroU64::MIN))
        .await
        .expect("bump single entity epoch");
    mode.store(FAULT_PREDECESSOR_FLUSH_ONCE, Ordering::Release);

    let pay_res = within(payment_ledgers.get("reload-1").handle(CapturePayment {
        order_id: "reload-1".to_owned(),
        cents: 450,
    }))
    .await;
    assert!(matches!(pay_res, Ok(Decision::Changed(_))));
    place_order(orders.get("reload-2"), "reload-2", 210).await;

    await_ready!(count_of(&conflicts) == 1);
    place_order(orders.get("reload-3"), "reload-3", 310).await;
    place_order(orders.get("reload-4"), "reload-4", 410).await;
    verify_reloaded_cursor_caught_up(&saga).await;
    retire_ok(app).await;
}

async fn verify_reloaded_cursor_caught_up(saga: &SagaRef<FulfillmentSaga>) {
    await_ready!(
        within(saga.entity("reload-4").state())
            .await
            .expect("reload-4")
            .stage
            == FulfillmentStage::PaymentRequested
    );
    assert_eq!(
        within(saga.entity("reload-1").state())
            .await
            .expect("reload-1 refreshed")
            .stage,
        FulfillmentStage::OrderCompleted
    );
    assert_eq!(saga.status(), SagaCursorStatus::Active);
    assert!(saga.failure().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fenced_cursor_takeover_retires_superseded_owner_cleanly_while_same_epoch_flush_reloads() {
    verify_true_cursor_takeover().await;
    verify_same_epoch_predecessor_flush_reload().await;
}

// =============================================================================
// Scenario 4: Custom SagaCorrelator, Unmapped & Domain Refusals, Immediate Flush
// =============================================================================

async fn emit_billing(entity: EntityRef<BillingLedger>, event: BillingEvent) {
    let res = within(entity.handle(event)).await;
    assert!(matches!(res, Ok(Decision::Changed(_))));
}

type InvoiceHosting = SagaHosting<
    InvoiceFollowUpSaga,
    SagaQueue<InvoiceFollowUpSaga, InvoiceJobs, NoopWorker>,
    (SagaReactionArm<BillingEvent>, ()),
    DirectoryCorrelator,
>;

fn invoice_hosting(entries: &[(u64, &str)], resolves: &Arc<AtomicUsize>) -> InvoiceHosting {
    let corr = DirectoryCorrelator::new(entries, resolves);
    SagaHosting::correlated(InvoiceFollowUpSaga, pname("invoice-followup"), corr)
        .on_queue(queue_of::<InvoiceJobs, _>(NoopWorker))
        .checkpoint_every(NonZeroU64::new(64).expect("64"))
        .react_from_family::<BillingEvent, 0>(pname("billing"))
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn verify_skip_and_unmapped_immediate_flush(store: Store<InMemoryStore>) {
    let resolves_one = Arc::default();
    let mut app_one = within(App::begin().store(store).open())
        .await
        .expect("app starts");
    let handles = within(app_one.entity(BillingLedger.family(pname("billing"))))
        .await
        .expect("app starts");
    let saga_one = within(app_one.saga(invoice_hosting(&[(1001, "acct-alpha")], &resolves_one)))
        .await
        .expect("app starts");
    let app_one = within(app_one.ready()).await.expect("app starts");

    emit_billing(
        handles.get("hb-1"),
        BillingEvent::SystemHeartbeat { tick: 1 },
    )
    .await;
    emit_billing(
        handles.get("inv-1001"),
        BillingEvent::InvoiceIssued {
            invoice_no: 1001,
            cents: 250,
        },
    )
    .await;
    await_ready!(saga_one.processed_count() == 1);
    assert_eq!(saga_one.unmapped_correlation_count(), 0);
    assert_eq!(saga_one.rejected_count(), 0);
    assert_eq!(saga_one.last_refusal(), None);

    let unmapped_stream = family_stream("billing", "inv-9999");
    emit_billing(
        handles.get("inv-9999"),
        BillingEvent::InvoiceIssued {
            invoice_no: 9999,
            cents: 500,
        },
    )
    .await;
    await_ready!(saga_one.unmapped_correlation_count() == 1);
    assert_eq!(saga_one.rejected_count(), 0);
    let refusal = saga_one.last_refusal().expect("unmapped refusal summary");
    assert_eq!(refusal.origin_stream, unmapped_stream);
    assert_eq!(refusal.origin_version, Version::INITIAL);
    assert!(!refusal.detail.is_empty());

    // Drop without shutdown() under checkpoint_every(64) to prove immediate refusal flush.
    drop(saga_one);
    drop(app_one);
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn verify_domain_rejection_immediate_flush(store: Store<InMemoryStore>) {
    let resolves_two = Arc::default();
    let mut app_two = within(App::begin().store(store.clone()).open())
        .await
        .expect("app starts");
    let handles = within(app_two.entity(BillingLedger.family(pname("billing"))))
        .await
        .expect("app starts");
    let saga_two = within(app_two.saga(invoice_hosting(
        &[(1001, "acct-alpha"), (9999, "acct-late")],
        &resolves_two,
    )))
    .await
    .expect("app starts");
    let app_two = within(app_two.ready()).await.expect("app starts");
    assert_eq!(count_of(&resolves_two), 0);
    assert_eq!(
        within(saga_two.entity("acct-late").version())
            .await
            .expect("acct-late untouched"),
        None
    );

    let zero_stream = family_stream("billing", "inv-zero");
    let baseline_rej = saga_two.rejected_count();
    emit_billing(
        handles.get("inv-zero"),
        BillingEvent::InvoiceIssued {
            invoice_no: 1001,
            cents: 0,
        },
    )
    .await;
    await_ready!(saga_two.rejected_count() == baseline_rej + 1);
    let rej_refusal = saga_two.last_refusal().expect("domain rejection summary");
    assert_eq!(rej_refusal.origin_stream, zero_stream);
    assert_eq!(rej_refusal.origin_version, Version::INITIAL);
    assert!(rej_refusal.detail.contains("1001"));
    assert_eq!(
        within(saga_two.entity("acct-alpha").state())
            .await
            .expect("acct-alpha")
            .total_cents,
        250
    );

    drop(saga_two);
    drop(app_two);
    reset_reactions_for_prefix("inv-");
    verify_reopen_after_rejection_skips_refused(store).await;
}

async fn verify_reopen_after_rejection_skips_refused(store: Store<InMemoryStore>) {
    let resolves_three = Arc::default();
    let mut app_three = within(App::begin().store(store).open())
        .await
        .expect("app starts");
    let handles = within(app_three.entity(BillingLedger.family(pname("billing"))))
        .await
        .expect("app starts");
    let saga_three =
        within(app_three.saga(invoice_hosting(&[(1001, "acct-alpha")], &resolves_three)))
            .await
            .expect("app starts");
    let app_three = within(app_three.ready()).await.expect("app starts");
    assert_eq!(reactions_for_prefix("inv-"), 0);
    emit_billing(
        handles.get("inv-next"),
        BillingEvent::InvoiceIssued {
            invoice_no: 1001,
            cents: 75,
        },
    )
    .await;
    await_ready!(
        within(saga_three.entity("acct-alpha").state())
            .await
            .expect("acct-alpha updated")
            .total_cents
            == 325
    );
    assert_eq!(reactions_for_prefix("inv-"), 1);
    retire_ok(app_three).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn correlated_saga_skips_none_records_unmapped_and_domain_rejections_and_flushes_immediately()
{
    let store = Store::new(InMemoryStore::new());
    verify_skip_and_unmapped_immediate_flush(store.clone()).await;
    verify_domain_rejection_immediate_flush(store).await;
}

// =============================================================================
// Scenario 5: Startup Validation Guards, Tenant Isolation, Cancellation & Faults
// =============================================================================

async fn verify_without_reactions_guard(s: &Store<InMemoryStore>) {
    let mut app = within(App::begin().store(s.clone()).open())
        .await
        .expect("the application opens");
    let no_react_err = startup_err(
        within(
            app.saga(
                SagaHosting::new(FulfillmentSaga, pname("no-react"))
                    .on_queue(fulfillment_queue(NoopWorker)),
            ),
        )
        .await,
    );
    let StartupError::SagaWithoutReactions {
        saga,
        family,
        started,
    } = no_react_err
    else {
        panic!("expected SagaWithoutReactions, got {no_react_err:?}");
    };
    assert!(saga.contains("FulfillmentSaga") && family == pname("no-react"));
    assert!(started.actors().is_empty());

    let mut app = within(App::begin().store(s.clone()).open())
        .await
        .expect("the application opens");
    within(app.actor(ProbeActor::default()))
        .await
        .expect("the earlier registrations start");
    let def_no_react = startup_err(
        within(app.saga({
            SagaHosting::new(FulfillmentSaga, pname("no-react-def"))
                .on_queue(fulfillment_queue(NoopWorker))
        }))
        .await,
    );
    let StartupError::SagaWithoutReactions {
        started: def_started,
        ..
    } = def_no_react
    else {
        panic!("expected deferred SagaWithoutReactions");
    };
    assert_probe_retired(&def_started);
}

async fn verify_duplicate_reaction_guards(s: &Store<InMemoryStore>) {
    let dup_fam = SagaHosting::new(FulfillmentSaga, pname("dup-a"))
        .on_queue(fulfillment_queue(NoopWorker))
        .react_from_family::<OrderEvent, 0>(pname("orders"))
        .react_from_family::<OrderEvent, 0>(pname("orders"));
    let mut app = within(App::begin().store(s.clone()).open())
        .await
        .expect("the application opens");
    let dup_err = startup_err(within(app.saga(dup_fam)).await);
    let StartupError::DuplicateSagaReaction {
        saga: dup_s,
        family: dup_f,
        source_family,
        ..
    } = dup_err
    else {
        panic!("expected DuplicateSagaReaction, got {dup_err:?}");
    };
    assert!(dup_s.contains("FulfillmentSaga"));
    assert_eq!((dup_f, source_family), (pname("dup-a"), pname("orders")));

    let overlap = SagaHosting::new(FulfillmentSaga, pname("dup-b"))
        .on_queue(fulfillment_queue(NoopWorker))
        .react_from_family::<OrderEvent, 0>(pname("orders"))
        .react_from_family_events::<OrderEvent, 0>(pname("orders"), &["OrderPlaced"]);
    let mut app = within(App::begin().store(s.clone()).open())
        .await
        .expect("the application opens");
    assert!(matches!(
        startup_err(within(app.saga(overlap)).await),
        StartupError::DuplicateSagaReaction { .. }
    ));

    let mut app = within(App::begin().store(s.clone()).open())
        .await
        .expect("the application opens");
    within(app.actor(ProbeActor::default()))
        .await
        .expect("the earlier registrations start");
    let empty_ev = startup_err(
        within(app.saga({
            SagaHosting::new(FulfillmentSaga, pname("empty-ev"))
                .on_queue(fulfillment_queue(NoopWorker))
                .react_from_family_events::<OrderEvent, 0>(pname("orders"), &[])
        }))
        .await,
    );
    let StartupError::DuplicateSagaReaction {
        source_family: empty_src,
        started: empty_started,
        ..
    } = empty_ev
    else {
        panic!("expected DuplicateSagaReaction on empty slice, got {empty_ev:?}");
    };
    assert_eq!(empty_src, pname("orders"));
    assert_probe_retired(&empty_started);
}

async fn verify_assigned_placement_guard(s: &Store<InMemoryStore>) {
    let ns = make_ns("prod", "tenant-a", "orders", CTRL_A);
    let auth = InMemoryPlacementAuthority::standard(StaticMembership::standard());
    for keys in [AssignedKeys::Shared, AssignedKeys::Existing] {
        let cfg = StoreConfig::new(s.clone()).assigned(ns.clone(), auth.clone(), keys);
        let mut app = within(App::begin().store(cfg).open())
            .await
            .expect("the application opens");
        within(app.actor(ProbeActor::default()))
            .await
            .expect("the earlier registrations start");
        let err = startup_err(
            within(app.saga({
                SagaHosting::new(FulfillmentSaga, pname("placed"))
                    .on_queue(fulfillment_queue(NoopWorker))
                    .react_from_family::<OrderEvent, 0>(pname("orders"))
            }))
            .await,
        );
        let StartupError::SagaAssignedPlacementUnsupported {
            saga,
            family,
            started,
        } = err
        else {
            panic!("expected SagaAssignedPlacementUnsupported, got {err:?}");
        };
        assert!(saga.contains("FulfillmentSaga") && family == pname("placed"));
        assert_probe_retired(&started);
    }
}

async fn verify_stream_collision_and_duplicate_actor_guards(s: &Store<InMemoryStore>) {
    let mut app = within(App::begin().store(s.clone()).open())
        .await
        .expect("the application opens");
    within(app.actor(ProbeActor::default()))
        .await
        .expect("the earlier registrations start");
    within(app.entity(OrderLedger.family(pname("orders"))))
        .await
        .expect("the earlier registrations start");
    let collide_agg = startup_err(
        within(app.saga({
            SagaHosting::new(FulfillmentSaga, pname("orders"))
                .on_queue(fulfillment_queue(NoopWorker))
                .react_from_family::<PaymentEvent, 0>(pname("payments"))
        }))
        .await,
    );
    let StartupError::SharedStreamSpace {
        first,
        second,
        started,
    } = collide_agg
    else {
        panic!("expected SharedStreamSpace, got {collide_agg:?}");
    };
    assert!(first.contains("OrderLedger") && second.contains("FulfillmentSaga"));
    assert_probe_retired(&started);

    let mut app = within(App::begin().store(s.clone()).open())
        .await
        .expect("the application opens");
    within(
        app.saga(
            SagaHosting::new(FulfillmentSaga, pname("shared-fam"))
                .on_queue(fulfillment_queue(NoopWorker))
                .react_from_family::<OrderEvent, 0>(pname("orders")),
        ),
    )
    .await
    .expect("the earlier registrations start");
    let collide_saga = startup_err(
        within(
            app.saga(
                SagaHosting::new(AuditSaga, pname("shared-fam"))
                    .on_queue(queue_of::<AuditJobs, _>(NoopWorker))
                    .react_from_family::<OrderEvent, 0>(pname("orders")),
            ),
        )
        .await,
    );
    assert!(matches!(
        collide_saga,
        StartupError::SharedStreamSpace { .. }
    ));

    let mut app = within(App::begin().store(s.clone()).open())
        .await
        .expect("the application opens");
    within(
        app.saga(
            SagaHosting::new(FulfillmentSaga, pname("fam-one"))
                .on_queue(fulfillment_queue(NoopWorker))
                .react_from_family::<OrderEvent, 0>(pname("orders")),
        ),
    )
    .await
    .expect("the earlier registrations start");
    let dup_actor = startup_err(
        within(
            app.saga(
                SagaHosting::new(FulfillmentSaga, pname("fam-two"))
                    .on_queue(queue_of::<AuditJobs, _>(NoopWorker))
                    .react_from_family::<OrderEvent, 0>(pname("orders")),
            ),
        )
        .await,
    );
    let StartupError::DuplicateActor { actor, .. } = dup_actor else {
        panic!("expected DuplicateActor, got {dup_actor:?}");
    };
    assert!(actor.contains("FulfillmentSaga"));
}

async fn catchup_io_refusal(fault: u8) -> StartupError {
    let f_store = Store::new(FaultyStore::new(Arc::new(AtomicU8::new(fault))));
    let mut app = within(App::begin().store(f_store).open())
        .await
        .expect("the application opens");
    within(app.actor(ProbeActor::default()))
        .await
        .expect("the probe starts");
    startup_err(
        within(
            app.saga(
                SagaHosting::new(FulfillmentSaga, pname("catchup-io"))
                    .on_queue(fulfillment_queue(NoopWorker))
                    .react_from_family::<OrderEvent, 0>(pname("orders")),
            ),
        )
        .await,
    )
}

async fn verify_startup_catchup_io_errors() {
    for fault in [FAULT_TRANSFER_AUTHORITY, FAULT_READ_ALL_AFTER_CLAIM] {
        let err = catchup_io_refusal(fault).await;
        let StartupError::Saga {
            saga,
            family,
            error,
            started,
        } = err
        else {
            panic!("expected StartupError::Saga, got {err:?}");
        };
        assert!(saga.contains("FulfillmentSaga") && family == pname("catchup-io"));
        assert!(error.is::<InMemoryStoreError>());
        assert_probe_retired(&started);
    }

    // The queue of the saga catches up before the cursor is claimed, and names itself.
    let queue_err = catchup_io_refusal(FAULT_READ_ALL).await;
    let StartupError::JobQueue {
        queue,
        refusal: JobQueueRefusal::CatchUp(cause),
        started: queue_started,
    } = queue_err
    else {
        panic!("expected StartupError::JobQueue, got {queue_err:?}");
    };
    assert!(queue.contains("FulfillmentJobs"));
    assert!(cause.is::<InMemoryStoreError>());
    assert_probe_retired(&queue_started);
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn verify_multi_tenant_namespace_isolation() {
    let store = Store::new(InMemoryStore::new());
    let ns_a = make_ns("prod", "tenant-a", "default", CTRL_A);
    let ns_b = make_ns("prod", "tenant-b", "default", CTRL_A);

    let mut seed_b = within(
        App::begin()
            .store(StoreConfig::new(store.clone()).namespace(ns_b))
            .open(),
    )
    .await
    .expect("app starts");
    let handles = within(seed_b.entity(OrderLedger.family(pname("orders"))))
        .await
        .expect("app starts");
    let seed_b = within(seed_b.ready()).await.expect("app starts");
    place_order(handles.get("ord-b"), "ord-b", 999).await;
    retire_ok(seed_b).await;

    let mut seed_a = within(
        App::begin()
            .store(StoreConfig::new(store.clone()).namespace(ns_a.clone()))
            .open(),
    )
    .await
    .expect("app starts");
    let handles = within(seed_a.entity(OrderLedger.family(pname("orders"))))
        .await
        .expect("app starts");
    let seed_a = within(seed_a.ready()).await.expect("app starts");
    place_order(handles.get("ord-a"), "ord-a", 125).await;
    retire_ok(seed_a).await;

    let mut app_a = within(
        App::begin()
            .store(StoreConfig::new(store).namespace(ns_a))
            .open(),
    )
    .await
    .expect("app starts");
    let saga_a = within(
        app_a.saga(
            SagaHosting::new(FulfillmentSaga, pname("fulfillment"))
                .on_queue(fulfillment_queue(NoopWorker))
                .react_from_family::<OrderEvent, 0>(pname("orders")),
        ),
    )
    .await
    .expect("app starts");
    let app_a = within(app_a.ready()).await.expect("app starts");
    assert_eq!(saga_a.processed_count(), 1);
    assert_eq!(
        within(saga_a.entity("ord-a").state())
            .await
            .expect("ord-a")
            .cents,
        125
    );
    assert_eq!(
        within(saga_a.entity("ord-b").version())
            .await
            .expect("ord-b isolated"),
        None
    );
    retire_ok(app_a).await;
}

#[derive(Clone, Copy)]
enum FaultShutdownCheck {
    UncleanShutdown,
    ReportFailures,
}

async fn verify_cancellable_catch_up_barrier() {
    let mut app = within(App::begin().store(InMemoryStore::new()).open())
        .await
        .expect("the application opens");
    within(app.actor(ProbeActor::default()))
        .await
        .expect("the probe starts");
    app.stop_handle().stop();
    let cancelled = within(
        app.saga(
            SagaHosting::new(FulfillmentSaga, pname("pre-cancelled"))
                .on_queue(fulfillment_queue(NoopWorker))
                .react_from_family::<OrderEvent, 0>(pname("orders")),
        ),
    )
    .await;
    let StartupError::Stopped { actor, started } = startup_err(cancelled) else {
        panic!("expected StartupError::Stopped");
    };
    assert!(actor.contains("FulfillmentJobs"));
    assert_probe_retired(&started);

    let held_reads = [
        (FAULT_PAUSE_READ_ALL, "FulfillmentJobs"),
        (FAULT_PAUSE_HYDRATE, "FulfillmentSaga"),
        (FAULT_PAUSE_READ_ALL_AFTER_CLAIM, "FulfillmentSaga"),
    ];
    for (pause_mode, catching_up) in held_reads {
        let paused = Arc::new(Notify::new());
        let reached = Arc::clone(&paused);
        let mode = Arc::new(AtomicU8::new(pause_mode));
        let store = Store::new(FaultyStore::with_pause(mode, paused));
        let mut app = within(App::begin().store(store).open())
            .await
            .expect("the application opens");
        within(app.actor(ProbeActor::default()))
            .await
            .expect("the probe starts");
        let stop = app.stop_handle();
        let hosting = SagaHosting::new(FulfillmentSaga, pname("paused-catchup"))
            .on_queue(fulfillment_queue(NoopWorker))
            .react_from_family::<OrderEvent, 0>(pname("orders"));
        let (start_res, ()) = tokio::join!(within(app.saga(hosting)), async {
            within(reached.notified()).await;
            stop.stop();
        });
        let StartupError::Stopped {
            actor: stopped_actor,
            started: report,
        } = startup_err(start_res)
        else {
            panic!("expected StartupError::Stopped");
        };
        assert!(stopped_actor.contains(catching_up));
        assert_probe_retired(&report);
    }
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn verify_live_store_fault_escalation() {
    let cases = [
        (FAULT_READ_ALL, FaultShutdownCheck::UncleanShutdown),
        (FAULT_COMMIT_CKPT, FaultShutdownCheck::ReportFailures),
    ];
    for (fault, check) in cases {
        let mode = Arc::new(AtomicU8::new(FAULT_NONE));
        let f_store = Store::new(FaultyStore::new(Arc::clone(&mode)));
        let mut app = within(App::begin().store(fail_closed_cfg(f_store.clone())).open())
            .await
            .expect("app starts");
        within(app.entity(OrderLedger.family(pname("orders"))))
            .await
            .expect("app starts");
        let saga = within(
            app.saga(
                SagaHosting::new(FulfillmentSaga, pname("live-fault"))
                    .on_queue(
                        fulfillment_queue(NoopWorker)
                            .fault_escalation(StoreFaultEscalation::ReturnErrorOnly),
                    )
                    .checkpoint_every(NonZeroU64::MIN)
                    .react_from_family::<OrderEvent, 0>(pname("orders")),
            ),
        )
        .await
        .expect("app starts");
        let app = within(app.ready()).await.expect("app starts");
        let ord_stream = family_stream("orders", "ord-fault");
        let raw = serde_json::to_vec(&OrderEvent::OrderPlaced {
            order_id: "ord-fault".to_owned(),
            cents: 50,
        })
        .expect("json");
        mode.store(fault, Ordering::Release);
        append_raw(&f_store, &ord_stream, "OrderPlaced", &raw).await;

        within(app.stopped()).await;
        await_ready!(saga.status() == SagaCursorStatus::Failed);
        assert!(
            saga.failure()
                .expect("store fault cause")
                .is::<InMemoryStoreError>()
        );
        match check {
            FaultShutdownCheck::ReportFailures => {
                let report = retired(app).await;
                assert_eq!(
                    report.internal_failures(),
                    ActorFailureAssessment::FailuresFound
                );
            }
            FaultShutdownCheck::UncleanShutdown => {
                let res = within(app.shutdown()).await;
                assert!(matches!(res, Err(ShutdownError::Unclean { .. })));
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_validation_guards_tenant_isolation_cancellable_catch_up_and_fault_escalation() {
    let store = Store::new(InMemoryStore::new());
    verify_without_reactions_guard(&store).await;
    verify_duplicate_reaction_guards(&store).await;
    verify_assigned_placement_guard(&store).await;
    verify_stream_collision_and_duplicate_actor_guards(&store).await;
    verify_startup_catchup_io_errors().await;
    verify_multi_tenant_namespace_isolation().await;
    verify_cancellable_catch_up_barrier().await;
    verify_live_store_fault_escalation().await;
}
