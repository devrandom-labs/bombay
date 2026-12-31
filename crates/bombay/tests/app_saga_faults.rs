//! R3 Round-1 Red-Team adversarial regression suite (`U7-2c`):
//! - `H1`: Resident capacity eviction (`> 32` keys & `EntityCapacity::new(1, 1)`, `idle_passivate_after = None`).
//! - `M1 + L1`: job payload `Serialize`, saga event `Encode`, active-arm `Decode`, and `S::react` panic
//!   isolation under `FailClosedShutdown`.
//! - `Judge B M3`: a cursor takeover runs every charge once while the superseded owner stays open.
//! - `Judge A M2`: Cross-binary `StoreConfig::namespace` default-family cursor normalization.
#![cfg(feature = "durable")]

mod application_support;

use core::convert::Infallible;
use core::future::{Future, ready};
use core::num::{NonZeroU64, NonZeroUsize};
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::Arc;

use application_support::{retired_clean, within};
use bombay::durable::{Decision, EntityRef, Namespace, StoreConfig, StoreFaultEscalation};
use bombay::entity::{DirectoryConfig, EntityCapacity};
use bombay::ports::identity::{DeploymentId, PrincipalAid, ProtocolName, TenantId};
use bombay::prelude::*;
use bombay::{ActorFailureAssessment, FollowerEndKind};
use bombay_durable_drivers::memory::InMemoryStore;
use mnesis::{AggregateState, DomainEvent, Events, Handle, Message, React, Saga, Version};
use mnesis_store::bytes::Bytes;
use mnesis_store::{
    Decode, Encode, JsonCodec, PendingBatch, PersistedEnvelope, RawEventStore, SchemaVersion,
    Store, StreamKey, pending_envelope,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize, Serializer, de::DeserializeOwned, ser};

const CTRL_A: &str = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
/// What the stream key of every named family on a dedicated store starts with.
const FAMILY_STREAM_PREFIX: &[u8] = b"bombay/durable/family/v1\0";
/// The charge no job payload can hold.
const PAYLOAD_ENCODE_SENTINEL_CENTS: u64 = 999_991;
/// The charge no saga event can hold.
const EVENT_ENCODE_SENTINEL_CENTS: u64 = 999_983;
const PANIC_SENTINEL_ID: &str = "panic-sentinel-ord";
const NORM_REJECTED_ID: &str = "norm-rejected";
const CAPACITY_STEP_TIMEOUT: Duration = Duration::from_millis(1500);

static NORM_REJECTED_EVALS: AtomicUsize = AtomicUsize::new(0);
static PAYLOAD_REFUSALS: AtomicUsize = AtomicUsize::new(0);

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

// =============================================================================
// Domain Fixtures: OrderLedger & FulfillmentSaga
// =============================================================================

#[derive(Clone, Debug, Deserialize, Serialize, DomainEvent, PartialEq, Eq)]
enum OrderEvent {
    OrderPlaced { order_id: String, cents: u64 },
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct OrderState(u64);

impl AggregateState for OrderState {
    type Event = OrderEvent;

    fn initial() -> Self {
        Self(0)
    }

    fn apply(self, event: &OrderEvent) -> Self {
        let OrderEvent::OrderPlaced { cents, .. } = event;
        Self(self.0.saturating_add(*cents))
    }
}

#[mnesis::aggregate(state = OrderState, error = Infallible, id = String)]
struct OrderLedger;

struct PlaceOrder {
    order_id: String,
    cents: u64,
}

impl Handle<PlaceOrder> for OrderLedger {
    fn handle(_: &OrderState, cmd: PlaceOrder) -> Result<Option<Events<OrderEvent>>, Infallible> {
        Ok(Some(Events::new(OrderEvent::OrderPlaced {
            order_id: cmd.order_id,
            cents: cmd.cents,
        })))
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
enum FulfillmentStage {
    #[default]
    AwaitingOrder,
    PaymentRequested,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct FulfillmentState {
    stage: FulfillmentStage,
    cents: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize, DomainEvent, PartialEq, Eq)]
enum FulfillmentEvent {
    PaymentRequested { order_id: String, cents: u64 },
}

impl AggregateState for FulfillmentState {
    type Event = FulfillmentEvent;

    fn initial() -> Self {
        Self::default()
    }

    fn apply(mut self, event: &FulfillmentEvent) -> Self {
        let FulfillmentEvent::PaymentRequested { cents, .. } = event;
        self.stage = FulfillmentStage::PaymentRequested;
        self.cents = *cents;
        self
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
enum FulfillmentIntent {
    ChargeOrder {
        order_id: String,
        #[serde(serialize_with = "refuse_sentinel_cents")]
        cents: u64,
    },
}

#[allow(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde hands every field over by reference"
)]
fn refuse_sentinel_cents<Ser: Serializer>(
    cents: &u64,
    serializer: Ser,
) -> Result<Ser::Ok, Ser::Error> {
    if *cents == PAYLOAD_ENCODE_SENTINEL_CENTS {
        PAYLOAD_REFUSALS.fetch_add(1, Ordering::AcqRel);
        return Err(ser::Error::custom("synthetic job payload encode failure"));
    }
    serializer.serialize_u64(*cents)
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
        let FulfillmentEvent::PaymentRequested { order_id, cents } = event;
        Some(FulfillmentIntent::ChargeOrder {
            order_id: order_id.clone(),
            cents: *cents,
        })
    }
}

impl React<OrderEvent> for FulfillmentSaga {
    fn correlate(event: &OrderEvent) -> Option<String> {
        let OrderEvent::OrderPlaced { order_id, .. } = event;
        Some(order_id.clone())
    }

    fn react(
        state: &FulfillmentState,
        event: &OrderEvent,
    ) -> Result<Option<Events<FulfillmentEvent>>, ZeroOrderRefused> {
        let OrderEvent::OrderPlaced { order_id, cents } = event;
        assert_ne!(order_id, PANIC_SENTINEL_ID, "boom in saga react");
        if order_id == NORM_REJECTED_ID {
            NORM_REJECTED_EVALS.fetch_add(1, Ordering::AcqRel);
        }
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

// =============================================================================
// Job Queue, Recording Worker & Faulty Event Codec
// =============================================================================

struct FulfillmentJobs;

impl JobQueueSchema for FulfillmentJobs {
    const NAME: &'static str = "fulfillment-jobs";
    type Payload = FulfillmentIntent;
}

/// The queue of the saga, which also takes up the commands of events already in the store.
fn fulfillment_queue<Worker: JobWorker<FulfillmentJobs>>(
    worker: Worker,
) -> JobQueueHosting<FulfillmentJobs, Worker> {
    let timings = JobTimings::standard(Duration::from_secs(30)).expect("a whole attempt timeout");
    JobQueueHosting::new(worker, timings).intake_start(IntakeStart::Beginning)
}

#[derive(Clone, Default)]
struct LoopbackPaymentWorker {
    dispatched_ids: Arc<Mutex<Vec<String>>>,
}

impl LoopbackPaymentWorker {
    fn dispatched_ids(&self) -> Vec<String> {
        let guard = self.dispatched_ids.lock();
        guard.clone()
    }

    fn dispatched_count(&self) -> usize {
        let guard = self.dispatched_ids.lock();
        guard.len()
    }
}

/// The orders both workers charged, sorted, with one entry for every charge that ran.
fn charged_by_either(one: &LoopbackPaymentWorker, two: &LoopbackPaymentWorker) -> Vec<String> {
    let mut charged = [one.dispatched_ids(), two.dispatched_ids()].concat();
    charged.sort_unstable();
    charged
}

impl JobWorker<FulfillmentJobs> for LoopbackPaymentWorker {
    type Error = Infallible;

    fn run(
        &self,
        attempt: JobAttempt<FulfillmentIntent>,
    ) -> impl Future<Output = Result<JobOutcome, Infallible>> + Send {
        let FulfillmentIntent::ChargeOrder { order_id, .. } = attempt.payload();
        self.dispatched_ids.lock().push(order_id.clone());
        ready(Ok(JobOutcome::Done))
    }
}

#[derive(Clone, Copy, Default)]
struct NoopWorker;

impl JobWorker<FulfillmentJobs> for NoopWorker {
    type Error = Infallible;

    fn run(
        &self,
        _attempt: JobAttempt<FulfillmentIntent>,
    ) -> impl Future<Output = Result<JobOutcome, Infallible>> + Send {
        ready(Ok(JobOutcome::Done))
    }
}

#[derive(Debug, thiserror::Error)]
enum FaultyEventEncodeError {
    #[error("synthetic saga event encode failure")]
    Synthetic,
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

#[derive(Clone, Copy, Debug, Default)]
struct FaultyEventCodec;

impl<Val> Decode<Val> for FaultyEventCodec
where
    Val: DeserializeOwned + Send + Sync + 'static,
{
    type Output<'a>
        = Val
    where
        Self: 'a;
    type Error = serde_json::Error;

    fn decode<'a>(&'a self, env: &'a PersistedEnvelope) -> Result<Val, Self::Error> {
        Decode::<Val>::decode(&JsonCodec::default(), env)
    }
}

impl Encode<OrderEvent> for FaultyEventCodec {
    type Error = serde_json::Error;

    fn encode(&self, event: &OrderEvent) -> Result<Bytes, Self::Error> {
        Encode::<OrderEvent>::encode(&JsonCodec::default(), event)
    }
}

impl Encode<FulfillmentEvent> for FaultyEventCodec {
    type Error = FaultyEventEncodeError;

    fn encode(&self, event: &FulfillmentEvent) -> Result<Bytes, Self::Error> {
        let FulfillmentEvent::PaymentRequested { cents, .. } = event;
        if *cents == EVENT_ENCODE_SENTINEL_CENTS {
            return Err(FaultyEventEncodeError::Synthetic);
        }
        Ok(Encode::<FulfillmentEvent>::encode(
            &JsonCodec::default(),
            event,
        )?)
    }
}

async fn place_order(entity: EntityRef<OrderLedger>, order_id: &str, cents: u64) {
    let res = within(entity.handle(PlaceOrder {
        order_id: order_id.to_owned(),
        cents,
    }))
    .await;
    assert!(matches!(res, Ok(Decision::Changed(_))));
}

// =============================================================================
// 1. H1: Resident Capacity Eviction (> 32 distinct keys & EntityCapacity(1, 1))
// =============================================================================

fn wide_orders_capacity() -> EntityCapacity {
    let hydrations = NonZeroUsize::new(8).expect("8");
    let residents = NonZeroUsize::new(64).expect("64");
    EntityCapacity::new(hydrations, residents).expect("wide OrderLedger capacity")
}

async fn seed_capacity_orders(store: Store<InMemoryStore>, count: u64) {
    let mut seeder = within(App::begin().store(store).open())
        .await
        .expect("app starts");
    let handles = within(
        seeder.entity(
            OrderLedger
                .family(pname("orders"))
                .capacity(wide_orders_capacity()),
        ),
    )
    .await
    .expect("app starts");
    let seeder = within(seeder.ready()).await.expect("app starts");
    for idx in 0..count {
        let id = format!("cap-{idx:02}");
        place_order(handles.get(&id), &id, 100 + idx).await;
    }
    retire_ok(seeder).await;
}

async fn verify_rehydrated_evicted_origin(store: Store<InMemoryStore>) {
    let two = NonZeroUsize::new(2).expect("2");
    let mut reopened = within(App::begin().store(store).open())
        .await
        .expect("app starts");
    let fulfillment_saga = within(
        reopened.saga(
            SagaHosting::new(FulfillmentSaga, pname("fulfillment"))
                .on_queue(fulfillment_queue(NoopWorker))
                .capacity(EntityCapacity::new(two, two).expect("valid (2, 2) capacity"))
                .react_from_family::<OrderEvent, 0>(pname("orders")),
        ),
    )
    .await
    .expect("app starts");
    let reopened = within(reopened.ready()).await.expect("app starts");
    let first_state = within(fulfillment_saga.entity("cap-00").state())
        .await
        .expect("cap-00 rehydrated");
    assert_eq!(
        first_state,
        FulfillmentState {
            stage: FulfillmentStage::PaymentRequested,
            cents: 100,
        }
    );
    retire_ok(reopened).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn h1_resident_capacity_eviction_catches_up_35_and_follows_40_keys_under_capacity_one() {
    let store = Store::new(InMemoryStore::new());
    seed_capacity_orders(store.clone(), 35).await;

    let one = NonZeroUsize::MIN;
    let tight_capacity = EntityCapacity::new(one, one).expect("valid (1, 1) capacity");
    let hosting = SagaHosting::new(FulfillmentSaga, pname("fulfillment"))
        .on_queue(fulfillment_queue(NoopWorker))
        .directory(DirectoryConfig::default())
        .capacity(tight_capacity)
        .react_from_family::<OrderEvent, 0>(pname("orders"));

    let mut app = tokio::time::timeout(
        CAPACITY_STEP_TIMEOUT,
        App::begin().store(store.clone()).open(),
    )
    .await
    .expect("H1: catch-up of 35 keys under EntityCapacity(1, 1) must not stall")
    .expect("app starts");
    let handles = tokio::time::timeout(
        CAPACITY_STEP_TIMEOUT,
        app.entity(
            OrderLedger
                .family(pname("orders"))
                .capacity(wide_orders_capacity()),
        ),
    )
    .await
    .expect("H1: catch-up of 35 keys under EntityCapacity(1, 1) must not stall")
    .expect("app starts");
    let saga = tokio::time::timeout(CAPACITY_STEP_TIMEOUT, app.saga(hosting))
        .await
        .expect("H1: catch-up of 35 keys under EntityCapacity(1, 1) must not stall")
        .expect("app starts");
    let app = tokio::time::timeout(CAPACITY_STEP_TIMEOUT, app.ready())
        .await
        .expect("H1: catch-up of 35 keys under EntityCapacity(1, 1) must not stall")
        .expect("app starts");

    assert_eq!(saga.status(), SagaCursorStatus::Active);
    assert_eq!(saga.processed_count(), 35);

    for idx in 35..40_u64 {
        let id = format!("cap-{idx:02}");
        place_order(handles.get(&id), &id, 100 + idx).await;
    }
    tokio::time::timeout(CAPACITY_STEP_TIMEOUT, async {
        while saga.processed_count() < 40 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("H1: live tail of 40 keys under EntityCapacity(1, 1) must not stall");
    assert_eq!(saga.processed_count(), 40);

    let last_state = within(saga.entity("cap-39").state()).await.expect("cap-39");
    assert_eq!(
        last_state,
        FulfillmentState {
            stage: FulfillmentStage::PaymentRequested,
            cents: 139,
        }
    );
    retire_ok(app).await;
    verify_rehydrated_evicted_origin(store).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn h1_read_only_entity_lookup_does_not_stall_saga_cursor_at_capacity_one() {
    let store = Store::new(InMemoryStore::new());
    let one = NonZeroUsize::MIN;
    let tight = EntityCapacity::new(one, one).expect("valid (1, 1) capacity");

    let mut app_one = within(App::begin().store(store.clone()).open())
        .await
        .expect("app starts");
    let handles = within(
        app_one.entity(
            OrderLedger
                .family(pname("orders"))
                .capacity(wide_orders_capacity()),
        ),
    )
    .await
    .expect("app starts");
    let saga_one = within(
        app_one.saga(
            SagaHosting::new(FulfillmentSaga, pname("fulfillment"))
                .on_queue(fulfillment_queue(NoopWorker))
                .capacity(tight)
                .react_from_family::<OrderEvent, 0>(pname("orders")),
        ),
    )
    .await
    .expect("app starts");
    let app_one = within(app_one.ready()).await.expect("app starts");
    place_order(handles.get("read-stall-1"), "read-stall-1", 150).await;
    await_ready!(saga_one.processed_count() == 1);
    retire_ok(app_one).await;

    // Reopen with EntityCapacity(1, 1) and idle_passivate_after = None: cursor's own LRU is empty.
    let mut app_two = within(App::begin().store(store).open())
        .await
        .expect("app starts");
    let handles = within(
        app_two.entity(
            OrderLedger
                .family(pname("orders"))
                .capacity(wide_orders_capacity()),
        ),
    )
    .await
    .expect("app starts");
    let saga_two = within(
        app_two.saga(
            SagaHosting::new(FulfillmentSaga, pname("fulfillment"))
                .on_queue(fulfillment_queue(NoopWorker))
                .capacity(tight)
                .react_from_family::<OrderEvent, 0>(pname("orders")),
        ),
    )
    .await
    .expect("app starts");
    let app_two = within(app_two.ready()).await.expect("app starts");
    assert_eq!(saga_two.processed_count(), 1);

    // Read-only lookup activates "read-stall-1" into the single resident slot outside the cursor.
    let old_state = within(saga_two.entity("read-stall-1").state())
        .await
        .expect("read old state");
    assert_eq!(
        old_state,
        FulfillmentState {
            stage: FulfillmentStage::PaymentRequested,
            cents: 150,
        }
    );

    place_order(handles.get("read-stall-2"), "read-stall-2", 250).await;
    tokio::time::timeout(CAPACITY_STEP_TIMEOUT, async {
        while saga_two.processed_count() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("H1: read-activated resident must not stall saga cursor at EntityCapacity(1, 1)");
    assert_eq!(saga_two.processed_count(), 2);
    assert_eq!(saga_two.status(), SagaCursorStatus::Active);
    retire_ok(app_two).await;
}

// =============================================================================
// 2. M1 + L1: Codec (Job Payload + Saga Event Encode + Active Decode) & Panic Isolation
// =============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m1_intent_encode_error_isolates_sibling_aggregate_and_shuts_down_cleanly() {
    let store = Store::new(InMemoryStore::new());
    let cfg = StoreConfig::new(store).fault_escalation(StoreFaultEscalation::FailClosedShutdown);
    let worker = LoopbackPaymentWorker::default();

    let hosting = SagaHosting::new(FulfillmentSaga, pname("fulfillment"))
        .on_queue(fulfillment_queue(worker.clone()))
        .react_from_family::<OrderEvent, 0>(pname("orders"));
    let mut app = within(App::begin().store(cfg).open())
        .await
        .expect("app starts");
    let orders = within(app.entity(OrderLedger.family(pname("orders"))))
        .await
        .expect("app starts");
    let saga = within(app.saga(hosting)).await.expect("app starts");
    let app = within(app.ready()).await.expect("app starts");

    place_order(orders.get("ok-ord"), "ok-ord", 120).await;
    await_ready!(saga.processed_count() == 1);
    await_ready!(worker.dispatched_count() == 1);

    place_order(
        orders.get("bad-intent"),
        "bad-intent",
        PAYLOAD_ENCODE_SENTINEL_CENTS,
    )
    .await;
    await_ready!(PAYLOAD_REFUSALS.load(Ordering::Acquire) == 1);
    assert!(!app.shutdown_signal().is_triggered());

    // Neither the sibling OrderLedger aggregate nor the saga's cursor is poisoned by the payload.
    place_order(orders.get("still-writable"), "still-writable", 80).await;
    await_ready!(saga.processed_count() == 3);
    assert_eq!(saga.status(), SagaCursorStatus::Active);
    let report = retired_clean(app).await;
    assert_eq!(
        report.internal_failures(),
        ActorFailureAssessment::NoFailuresFound,
        "M1a: a refused job payload must leave shutdown clean"
    );

    // The queue's intake alone ended, at the event whose job it could not write.
    let read_side: Vec<_> = report
        .followers()
        .iter()
        .filter(|follower| follower.end() == Some(FollowerEndKind::ReadSide))
        .map(|follower| follower.label().contains("FulfillmentJobs"))
        .collect();
    assert_eq!(read_side, [true]);
    assert_eq!(PAYLOAD_REFUSALS.load(Ordering::Acquire), 1);
    assert_eq!(worker.dispatched_ids(), ["ok-ord"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m1_event_encode_error_isolates_sibling_aggregate_and_shuts_down_cleanly() {
    let store = Store::new(InMemoryStore::new());
    let cfg = StoreConfig::new(store)
        .codec(FaultyEventCodec)
        .fault_escalation(StoreFaultEscalation::FailClosedShutdown);

    let hosting = SagaHosting::new(FulfillmentSaga, pname("fulfillment"))
        .on_queue(fulfillment_queue(NoopWorker))
        .react_from_family::<OrderEvent, 0>(pname("orders"));
    let mut app = within(App::begin().store(cfg).open())
        .await
        .expect("app starts");
    let orders = within(app.entity(OrderLedger.family(pname("orders"))))
        .await
        .expect("app starts");
    let saga = within(app.saga(hosting)).await.expect("app starts");
    let app = within(app.ready()).await.expect("app starts");

    place_order(orders.get("ok-ord"), "ok-ord", 120).await;
    await_ready!(saga.processed_count() == 1);

    place_order(
        orders.get("bad-event"),
        "bad-event",
        EVENT_ENCODE_SENTINEL_CENTS,
    )
    .await;
    await_ready!(saga.status() == SagaCursorStatus::Failed);
    assert!(saga.failure().is_some());
    assert!(!app.shutdown_signal().is_triggered());

    // Sibling OrderLedger aggregate MUST NOT be poisoned by codec failure.
    place_order(orders.get("still-writable"), "still-writable", 80).await;
    within(app.shutdown())
        .await
        .expect("M1a: saga event codec failure must leave shutdown clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m1_active_arm_decode_error_isolates_sibling_aggregate_and_shuts_down_cleanly() {
    let store = Store::new(InMemoryStore::new());
    let cfg =
        StoreConfig::new(store.clone()).fault_escalation(StoreFaultEscalation::FailClosedShutdown);

    let hosting = SagaHosting::new(FulfillmentSaga, pname("fulfillment"))
        .on_queue(fulfillment_queue(NoopWorker))
        .react_from_family::<OrderEvent, 0>(pname("orders"));
    let mut app = within(App::begin().store(cfg).open())
        .await
        .expect("app starts");
    let orders = within(app.entity(OrderLedger.family(pname("orders"))))
        .await
        .expect("app starts");
    let saga = within(app.saga(hosting)).await.expect("app starts");
    let app = within(app.ready()).await.expect("app starts");

    let corrupt_stream = family_stream("orders", "corrupt-ord");
    let env = pending_envelope(Version::INITIAL)
        .event_type("OrderPlaced")
        .payload(Bytes::from_static(b"not-valid-json"))
        .schema_version(SchemaVersion::INITIAL)
        .build()
        .expect("envelope");
    let batch = PendingBatch::from_parts(&env, &[]);
    let _appended = store
        .raw()
        .append(&corrupt_stream, None, batch)
        .await
        .expect("append corrupt event");

    await_ready!(saga.status() == SagaCursorStatus::Failed);
    assert!(saga.failure().is_some());
    assert!(!app.shutdown_signal().is_triggered());

    place_order(orders.get("after-decode-err"), "after-decode-err", 95).await;
    within(app.shutdown())
        .await
        .expect("M1b: active reaction decode error must leave shutdown clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l1_react_callback_panic_isolates_sibling_aggregate_and_reports_unclean_shutdown() {
    let store = Store::new(InMemoryStore::new());
    let cfg = StoreConfig::new(store).fault_escalation(StoreFaultEscalation::FailClosedShutdown);

    let hosting = SagaHosting::new(FulfillmentSaga, pname("fulfillment"))
        .on_queue(fulfillment_queue(NoopWorker))
        .react_from_family::<OrderEvent, 0>(pname("orders"));
    let mut app = within(App::begin().store(cfg).open())
        .await
        .expect("app starts");
    let orders = within(app.entity(OrderLedger.family(pname("orders"))))
        .await
        .expect("app starts");
    let saga = within(app.saga(hosting)).await.expect("app starts");
    let app = within(app.ready()).await.expect("app starts");

    place_order(orders.get(PANIC_SENTINEL_ID), PANIC_SENTINEL_ID, 50).await;
    await_ready!(saga.status() == SagaCursorStatus::Failed);
    let panic_detail = saga.failure().expect("panic cause").to_string();
    assert!(
        panic_detail.contains("boom in saga react"),
        "expected panic message, got {panic_detail}"
    );
    assert!(!app.shutdown_signal().is_triggered());

    // StoreFaultMonitor MUST NOT be tripped by a user callback panic.
    place_order(orders.get("after-panic-ord"), "after-panic-ord", 65).await;
    let shutdown_res = within(app.shutdown()).await;
    assert!(matches!(shutdown_res, Err(ShutdownError::Unclean { .. })));
}

// =============================================================================
// 3. Judge B M3: Cursor Takeover While The Superseded Owner Still Runs Jobs
// =============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m3_cursor_takeover_runs_each_charge_once_while_superseded_owner_stays_open() {
    let store = Store::new(InMemoryStore::new());
    let tx_one = LoopbackPaymentWorker::default();
    let tx_two = LoopbackPaymentWorker::default();

    let mut owner_one = within(App::begin().store(StoreConfig::new(store.clone())).open())
        .await
        .expect("app starts");
    let handles = within(owner_one.entity(OrderLedger.family(pname("orders"))))
        .await
        .expect("app starts");
    let saga_one = within(
        owner_one.saga(
            SagaHosting::new(FulfillmentSaga, pname("fulfillment"))
                .on_queue(fulfillment_queue(tx_one.clone()))
                .checkpoint_every(NonZeroU64::MIN)
                .react_from_family::<OrderEvent, 0>(pname("orders")),
        ),
    )
    .await
    .expect("app starts");
    let owner_one = within(owner_one.ready()).await.expect("app starts");
    place_order(handles.get("pre-fence-1"), "pre-fence-1", 110).await;
    await_ready!(tx_one.dispatched_count() == 1);
    assert_eq!(tx_one.dispatched_ids(), vec!["pre-fence-1".to_owned()]);

    // owner_two takes over cursor ownership while owner_one's RunningApp stays alive.
    let mut owner_two = within(App::begin().store(StoreConfig::new(store.clone())).open())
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

    place_order(handles.get("fence-post-1"), "fence-post-1", 210).await;
    place_order(handles.get("fence-post-2"), "fence-post-2", 310).await;

    await_ready!(saga_one.status() == SagaCursorStatus::Superseded);
    await_ready!(saga_two.processed_count() == 3);
    // Every host runs jobs of the queue, so either worker may run a charge, and only one does.
    let charged = ["fence-post-1", "fence-post-2", "pre-fence-1"];
    await_ready!(charged_by_either(&tx_one, &tx_two).len() == 3);

    // Give both owners ticks while still unretired to detect any repeated charge.
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(charged_by_either(&tx_one, &tx_two), charged);
    for id in charged {
        assert_eq!(
            within(saga_two.entity(id).version())
                .await
                .expect("version"),
            Some(Version::INITIAL),
            "{id} is charged for by one saga event"
        );
    }

    retire_ok(owner_one).await;
    retire_ok(owner_two).await;
}

// =============================================================================
// 4. Judge A M2: Cross-Binary StoreConfig::namespace Default-Family Normalization
// =============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m2_cross_binary_store_namespace_default_family_fences_and_inherits_checkpoint() {
    NORM_REJECTED_EVALS.store(0, Ordering::Release);
    let store = Store::new(InMemoryStore::new());
    let ns_node_one = make_ns("prod", "tenant-a", "orders-default", CTRL_A);
    let ns_node_two = make_ns("prod", "tenant-a", "worker-default", CTRL_A);
    let tx_one = LoopbackPaymentWorker::default();
    let tx_two = LoopbackPaymentWorker::default();

    let mut node_one = within(
        App::begin()
            .store(StoreConfig::new(store.clone()).namespace(ns_node_one))
            .open(),
    )
    .await
    .expect("app starts");
    let handles = within(node_one.entity(OrderLedger.family(pname("orders"))))
        .await
        .expect("app starts");
    let saga_one = within(
        node_one.saga(
            SagaHosting::new(FulfillmentSaga, pname("fulfillment-saga"))
                .on_queue(fulfillment_queue(tx_one.clone()))
                .checkpoint_every(NonZeroU64::MIN)
                .react_from_family::<OrderEvent, 0>(pname("orders")),
        ),
    )
    .await
    .expect("app starts");
    let node_one = within(node_one.ready()).await.expect("app starts");

    place_order(handles.get("norm-1"), "norm-1", 100).await;
    place_order(handles.get("norm-2"), "norm-2", 200).await;
    place_order(handles.get(NORM_REJECTED_ID), NORM_REJECTED_ID, 0).await;
    await_ready!(saga_one.processed_count() == 2 && saga_one.rejected_count() == 1);
    await_ready!(tx_one.dispatched_count() == 2);
    assert_eq!(NORM_REJECTED_EVALS.load(Ordering::Acquire), 1);

    // Second binary shares (deployment, tenant, controller) with a different fallback namespace.family.
    let mut node_two = within(
        App::begin()
            .store(StoreConfig::new(store).namespace(ns_node_two))
            .open(),
    )
    .await
    .expect("app starts");
    let saga_two = within(
        node_two.saga(
            SagaHosting::new(FulfillmentSaga, pname("fulfillment-saga"))
                .on_queue(fulfillment_queue(tx_two.clone()))
                .checkpoint_every(NonZeroU64::MIN)
                .react_from_family::<OrderEvent, 0>(pname("orders")),
        ),
    )
    .await
    .expect("app starts");
    let node_two = within(node_two.ready()).await.expect("app starts");
    assert_eq!(saga_two.processed_count(), 2);
    assert_eq!(saga_two.rejected_count(), 1);
    assert_eq!(tx_two.dispatched_count(), 0);
    assert_eq!(
        NORM_REJECTED_EVALS.load(Ordering::Acquire),
        1,
        "M2: node_two must inherit node_one checkpoint instead of replaying from genesis"
    );

    // Emit one more event so node_one observes the cursor fence and node_two advances to 3.
    place_order(handles.get("norm-3"), "norm-3", 300).await;
    await_ready!(saga_one.status() == SagaCursorStatus::Superseded);
    await_ready!(saga_two.processed_count() == 3);
    // Both binaries host one queue, so the job of the last charge runs once, on either of them.
    await_ready!(charged_by_either(&tx_one, &tx_two).len() >= 3);
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(saga_two.rejected_count(), 1);
    assert_eq!(
        charged_by_either(&tx_one, &tx_two),
        ["norm-1", "norm-2", "norm-3"]
    );

    retire_ok(node_one).await;
    retire_ok(node_two).await;
}
