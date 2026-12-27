//! R3 Round-1 Red-Team adversarial regression suite (`U7-2c`):
//! - `H1`: Resident capacity eviction (`> 32` keys & `EntityCapacity::new(1, 1)`, `idle_passivate_after = None`).
//! - `M1 + L1`: `IntentEncode`, active-arm `Decode`, and `S::react` panic isolation under `FailClosedShutdown`.
//! - `Judge B M3`: Deterministic two-transport relay takeover fence while superseded owner stays open.
//! - `Judge A M2`: Cross-binary `StoreConfig::namespace` default-family cursor normalization.
#![cfg(feature = "durable")]

mod application_support;

use core::convert::Infallible;
use core::num::{NonZeroU64, NonZeroUsize};
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::Arc;

use application_support::{retired_clean, within};
use bombay::ActorFailureAssessment;
use bombay::durable::{
    Decision, EntityRef, Namespace, OutboxStreamAddressing, StoreConfig, StoreFaultEscalation,
};
use bombay::entity::{DirectoryConfig, EntityCapacity};
use bombay::ports::identity::{DeploymentId, PrincipalAid, ProtocolName, TenantId};
use bombay::ports::outbox::{
    OutboxDispatch, OutboxTransportPort, PublicationConfirmation, PublicationOutcome,
};
use bombay::prelude::*;
use bombay_durable_drivers::memory::InMemoryStore;
use mnesis::{AggregateState, DomainEvent, Events, Handle, Message, React, Saga, Version};
use mnesis_store::bytes::Bytes;
use mnesis_store::{
    Decode, Encode, JsonCodec, PendingBatch, PersistedEnvelope, RawEventStore, SchemaVersion,
    Store, pending_envelope,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize, de::DeserializeOwned};

const CTRL_A: &str = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const INTENT_ENCODE_SENTINEL_CENTS: u64 = 999_991;
const PANIC_SENTINEL_ID: &str = "panic-sentinel-ord";
const NORM_REJECTED_ID: &str = "norm-rejected";
const CAPACITY_STEP_TIMEOUT: Duration = Duration::from_millis(1500);

static NORM_REJECTED_EVALS: AtomicUsize = AtomicUsize::new(0);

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

fn make_ns(dep: &str, tenant: &str, family: &str, ctrl: &str) -> Namespace {
    let d = DeploymentId::try_from(Box::<str>::from(dep)).expect("deployment");
    let t = TenantId::try_from(Box::<str>::from(tenant)).expect("tenant");
    let c = ctrl.parse::<PrincipalAid>().expect("controller");
    Namespace::new(d, t, pname(family), c)
}

async fn start_ok<Actors: Registrations, Store: Send>(
    app: App<Actors, Store>,
) -> RunningApp<Actors, Store> {
    within(app.start()).await.expect("app starts")
}

async fn retire_ok<Actors: Registrations, Store>(app: RunningApp<Actors, Store>) {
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
// Recording Transport & Faulty Intent Codec
// =============================================================================

#[derive(Debug, thiserror::Error)]
#[error("transport failure")]
struct TransportFailure;

#[derive(Clone, Default)]
struct LoopbackPaymentTransport {
    dispatched_ids: Arc<Mutex<Vec<String>>>,
}

impl LoopbackPaymentTransport {
    fn dispatched_ids(&self) -> Vec<String> {
        let guard = self.dispatched_ids.lock();
        guard.clone()
    }

    fn dispatched_count(&self) -> usize {
        let guard = self.dispatched_ids.lock();
        guard.len()
    }
}

impl OutboxTransportPort for LoopbackPaymentTransport {
    type Error = TransportFailure;

    fn publish(
        &self,
        dispatch: &OutboxDispatch,
    ) -> impl core::future::Future<Output = Result<PublicationOutcome, Self::Error>> + Send {
        let decoded: FulfillmentIntent =
            serde_json::from_slice(dispatch.intent().payload()).expect("valid intent json");
        let FulfillmentIntent::ChargeOrder { order_id, .. } = decoded;
        {
            let mut guard = self.dispatched_ids.lock();
            guard.push(order_id);
        }
        core::future::ready(Ok(PublicationOutcome::Confirmed(
            PublicationConfirmation::ExternalEffectConfirmed,
        )))
    }
}

#[derive(Clone, Copy, Default)]
struct NoopTransport;

impl OutboxTransportPort for NoopTransport {
    type Error = TransportFailure;

    fn publish(
        &self,
        _dispatch: &OutboxDispatch,
    ) -> impl core::future::Future<Output = Result<PublicationOutcome, Self::Error>> + Send {
        core::future::ready(Ok(PublicationOutcome::Confirmed(
            PublicationConfirmation::ExternalEffectConfirmed,
        )))
    }
}

#[derive(Debug, thiserror::Error)]
#[error("synthetic intent encode failure")]
struct SyntheticIntentEncodeError;

#[derive(Clone, Copy, Debug, Default)]
struct FaultyIntentCodec;

impl<Val> Decode<Val> for FaultyIntentCodec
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

impl Encode<OrderEvent> for FaultyIntentCodec {
    type Error = serde_json::Error;

    fn encode(&self, event: &OrderEvent) -> Result<Bytes, Self::Error> {
        Encode::<OrderEvent>::encode(&JsonCodec::default(), event)
    }
}

impl Encode<FulfillmentEvent> for FaultyIntentCodec {
    type Error = serde_json::Error;

    fn encode(&self, event: &FulfillmentEvent) -> Result<Bytes, Self::Error> {
        Encode::<FulfillmentEvent>::encode(&JsonCodec::default(), event)
    }
}

impl Encode<FulfillmentIntent> for FaultyIntentCodec {
    type Error = SyntheticIntentEncodeError;

    fn encode(&self, intent: &FulfillmentIntent) -> Result<Bytes, Self::Error> {
        let FulfillmentIntent::ChargeOrder { cents, .. } = intent;
        if *cents == INTENT_ENCODE_SENTINEL_CENTS {
            return Err(SyntheticIntentEncodeError);
        }
        let encoded = serde_json::to_vec(intent).expect("valid intent json");
        Ok(Bytes::from(encoded))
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
    let seeder = start_ok(
        App::new().store(store).actor(
            OrderLedger
                .family(pname("orders"))
                .capacity(wide_orders_capacity()),
        ),
    )
    .await;
    for idx in 0..count {
        let id = format!("cap-{idx:02}");
        place_order(seeder.entity(&id), &id, 100 + idx).await;
    }
    retire_ok(seeder).await;
}

async fn verify_rehydrated_evicted_origin(store: Store<InMemoryStore>) {
    let two = NonZeroUsize::new(2).expect("2");
    let reopened = start_ok(
        App::new().store(store).saga(
            SagaHosting::new(FulfillmentSaga, pname("fulfillment"), NoopTransport)
                .capacity(EntityCapacity::new(two, two).expect("valid (2, 2) capacity"))
                .react_from_family::<OrderEvent, 0>(pname("orders")),
        ),
    )
    .await;
    let first_state = within(
        reopened
            .saga::<FulfillmentSaga, _>()
            .entity("cap-00")
            .state(),
    )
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
    let hosting = SagaHosting::new(FulfillmentSaga, pname("fulfillment"), NoopTransport)
        .directory(DirectoryConfig::default())
        .capacity(tight_capacity)
        .react_from_family::<OrderEvent, 0>(pname("orders"));

    let app = tokio::time::timeout(
        CAPACITY_STEP_TIMEOUT,
        App::new()
            .store(store.clone())
            .actor(
                OrderLedger
                    .family(pname("orders"))
                    .capacity(wide_orders_capacity()),
            )
            .saga(hosting)
            .start(),
    )
    .await
    .expect("H1: catch-up of 35 keys under EntityCapacity(1, 1) must not stall")
    .expect("app starts");

    let saga: SagaRef<FulfillmentSaga> = app.saga();
    assert_eq!(saga.status(), SagaCursorStatus::Active);
    assert_eq!(saga.processed_count(), 35);

    for idx in 35..40_u64 {
        let id = format!("cap-{idx:02}");
        place_order(app.entity(&id), &id, 100 + idx).await;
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

    let app_one = start_ok(
        App::new()
            .store(store.clone())
            .actor(
                OrderLedger
                    .family(pname("orders"))
                    .capacity(wide_orders_capacity()),
            )
            .saga(
                SagaHosting::new(FulfillmentSaga, pname("fulfillment"), NoopTransport)
                    .capacity(tight)
                    .react_from_family::<OrderEvent, 0>(pname("orders")),
            ),
    )
    .await;
    let saga_one: SagaRef<FulfillmentSaga> = app_one.saga();
    place_order(app_one.entity("read-stall-1"), "read-stall-1", 150).await;
    await_ready!(saga_one.processed_count() == 1);
    retire_ok(app_one).await;

    // Reopen with EntityCapacity(1, 1) and idle_passivate_after = None: cursor's own LRU is empty.
    let app_two = start_ok(
        App::new()
            .store(store)
            .actor(
                OrderLedger
                    .family(pname("orders"))
                    .capacity(wide_orders_capacity()),
            )
            .saga(
                SagaHosting::new(FulfillmentSaga, pname("fulfillment"), NoopTransport)
                    .capacity(tight)
                    .react_from_family::<OrderEvent, 0>(pname("orders")),
            ),
    )
    .await;
    let saga_two: SagaRef<FulfillmentSaga> = app_two.saga();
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

    place_order(app_two.entity("read-stall-2"), "read-stall-2", 250).await;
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
// 2. M1 + L1: Codec (IntentEncode + Active Decode) & Panic Isolation
// =============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m1_intent_encode_error_isolates_sibling_aggregate_and_shuts_down_cleanly() {
    let store = Store::new(InMemoryStore::new());
    let cfg = StoreConfig::new(store)
        .codec(FaultyIntentCodec)
        .fault_escalation(StoreFaultEscalation::FailClosedShutdown);

    let hosting = SagaHosting::new(FulfillmentSaga, pname("fulfillment"), NoopTransport)
        .react_from_family::<OrderEvent, 0>(pname("orders"));
    let builder = App::new()
        .store(cfg)
        .actor(OrderLedger.family(pname("orders")))
        .saga(hosting);
    let app = start_ok(builder).await;
    let saga: SagaRef<FulfillmentSaga> = app.saga();

    place_order(app.entity("ok-ord"), "ok-ord", 120).await;
    await_ready!(saga.processed_count() == 1);

    place_order(
        app.entity("bad-intent"),
        "bad-intent",
        INTENT_ENCODE_SENTINEL_CENTS,
    )
    .await;
    await_ready!(saga.status() == SagaCursorStatus::Failed);
    assert!(saga.failure().is_some());
    assert!(!app.shutdown_signal().is_triggered());

    // Sibling OrderLedger aggregate MUST NOT be poisoned by codec failure.
    place_order(app.entity("still-writable"), "still-writable", 80).await;
    within(app.shutdown())
        .await
        .expect("M1a: IntentEncode codec failure must leave shutdown clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m1_active_arm_decode_error_isolates_sibling_aggregate_and_shuts_down_cleanly() {
    let store = Store::new(InMemoryStore::new());
    let cfg =
        StoreConfig::new(store.clone()).fault_escalation(StoreFaultEscalation::FailClosedShutdown);

    let hosting = SagaHosting::new(FulfillmentSaga, pname("fulfillment"), NoopTransport)
        .react_from_family::<OrderEvent, 0>(pname("orders"));
    let builder = App::new()
        .store(cfg)
        .actor(OrderLedger.family(pname("orders")))
        .saga(hosting);
    let app = start_ok(builder).await;
    let saga: SagaRef<FulfillmentSaga> = app.saga();

    let corrupt_stream = OutboxStreamAddressing::DedicatedFamily(pname("orders"))
        .stream_key_for_entity_id(b"corrupt-ord");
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

    place_order(app.entity("after-decode-err"), "after-decode-err", 95).await;
    within(app.shutdown())
        .await
        .expect("M1b: active reaction decode error must leave shutdown clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l1_react_callback_panic_isolates_sibling_aggregate_and_reports_unclean_shutdown() {
    let store = Store::new(InMemoryStore::new());
    let cfg = StoreConfig::new(store).fault_escalation(StoreFaultEscalation::FailClosedShutdown);

    let hosting = SagaHosting::new(FulfillmentSaga, pname("fulfillment"), NoopTransport)
        .react_from_family::<OrderEvent, 0>(pname("orders"));
    let builder = App::new()
        .store(cfg)
        .actor(OrderLedger.family(pname("orders")))
        .saga(hosting);
    let app = start_ok(builder).await;
    let saga: SagaRef<FulfillmentSaga> = app.saga();

    place_order(app.entity(PANIC_SENTINEL_ID), PANIC_SENTINEL_ID, 50).await;
    await_ready!(saga.status() == SagaCursorStatus::Failed);
    let panic_detail = saga.failure().expect("panic cause").to_string();
    assert!(
        panic_detail.contains("boom in saga react"),
        "expected panic message, got {panic_detail}"
    );
    assert!(!app.shutdown_signal().is_triggered());

    // StoreFaultMonitor MUST NOT be tripped by a user callback panic.
    place_order(app.entity("after-panic-ord"), "after-panic-ord", 65).await;
    let shutdown_res = within(app.shutdown()).await;
    assert!(matches!(shutdown_res, Err(ShutdownError::Unclean { .. })));
}

// =============================================================================
// 3. Judge B M3: Deterministic Two-Transport Relay Takeover Fence
// =============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m3_two_transport_relay_takeover_fences_superseded_owner_transport() {
    let store = Store::new(InMemoryStore::new());
    let tx_one = LoopbackPaymentTransport::default();
    let tx_two = LoopbackPaymentTransport::default();

    let owner_one = start_ok(
        App::new()
            .store(StoreConfig::new(store.clone()))
            .actor(OrderLedger.family(pname("orders")))
            .saga(
                SagaHosting::new(FulfillmentSaga, pname("fulfillment"), tx_one.clone())
                    .checkpoint_every(NonZeroU64::MIN)
                    .react_from_family::<OrderEvent, 0>(pname("orders")),
            ),
    )
    .await;
    let saga_one: SagaRef<FulfillmentSaga> = owner_one.saga();
    place_order(owner_one.entity("pre-fence-1"), "pre-fence-1", 110).await;
    await_ready!(tx_one.dispatched_count() == 1);
    assert_eq!(tx_one.dispatched_ids(), vec!["pre-fence-1".to_owned()]);

    // owner_two takes over cursor ownership while owner_one's RunningApp stays alive.
    let owner_two = start_ok(
        App::new().store(StoreConfig::new(store.clone())).saga(
            SagaHosting::new(FulfillmentSaga, pname("fulfillment"), tx_two.clone())
                .checkpoint_every(NonZeroU64::MIN)
                .react_from_family::<OrderEvent, 0>(pname("orders")),
        ),
    )
    .await;
    let saga_two: SagaRef<FulfillmentSaga> = owner_two.saga();

    place_order(owner_one.entity("fence-post-1"), "fence-post-1", 210).await;
    place_order(owner_one.entity("fence-post-2"), "fence-post-2", 310).await;

    await_ready!(saga_one.status() == SagaCursorStatus::Superseded);
    await_ready!(saga_two.processed_count() == 3);
    await_ready!(tx_two.dispatched_count() == 2);

    // Give owner_one's background tasks ticks while still unretired to detect any leaked relay send.
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(tx_one.dispatched_ids(), vec!["pre-fence-1".to_owned()]);
    assert_eq!(
        tx_two.dispatched_ids(),
        vec!["fence-post-1".to_owned(), "fence-post-2".to_owned()]
    );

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
    let tx_one = LoopbackPaymentTransport::default();
    let tx_two = LoopbackPaymentTransport::default();

    let node_one = start_ok(
        App::new()
            .store(StoreConfig::new(store.clone()).namespace(ns_node_one))
            .actor(OrderLedger.family(pname("orders")))
            .saga(
                SagaHosting::new(FulfillmentSaga, pname("fulfillment-saga"), tx_one.clone())
                    .checkpoint_every(NonZeroU64::MIN)
                    .react_from_family::<OrderEvent, 0>(pname("orders")),
            ),
    )
    .await;
    let saga_one: SagaRef<FulfillmentSaga> = node_one.saga();

    place_order(node_one.entity("norm-1"), "norm-1", 100).await;
    place_order(node_one.entity("norm-2"), "norm-2", 200).await;
    place_order(node_one.entity(NORM_REJECTED_ID), NORM_REJECTED_ID, 0).await;
    await_ready!(saga_one.processed_count() == 2 && saga_one.rejected_count() == 1);
    await_ready!(tx_one.dispatched_count() == 2);
    assert_eq!(NORM_REJECTED_EVALS.load(Ordering::Acquire), 1);

    // Second binary shares (deployment, tenant, controller) with a different fallback namespace.family.
    let node_two = start_ok(
        App::new()
            .store(StoreConfig::new(store).namespace(ns_node_two))
            .saga(
                SagaHosting::new(FulfillmentSaga, pname("fulfillment-saga"), tx_two.clone())
                    .checkpoint_every(NonZeroU64::MIN)
                    .react_from_family::<OrderEvent, 0>(pname("orders")),
            ),
    )
    .await;
    let saga_two: SagaRef<FulfillmentSaga> = node_two.saga();
    assert_eq!(saga_two.processed_count(), 2);
    assert_eq!(saga_two.rejected_count(), 1);
    assert_eq!(tx_two.dispatched_count(), 0);
    assert_eq!(
        NORM_REJECTED_EVALS.load(Ordering::Acquire),
        1,
        "M2: node_two must inherit node_one checkpoint instead of replaying from genesis"
    );

    // Emit one more event so node_one observes the cursor fence and node_two advances to 3.
    place_order(node_one.entity("norm-3"), "norm-3", 300).await;
    await_ready!(saga_one.status() == SagaCursorStatus::Superseded);
    await_ready!(saga_two.processed_count() == 3);
    await_ready!(tx_two.dispatched_count() == 1);
    assert_eq!(saga_two.rejected_count(), 1);
    assert_eq!(tx_one.dispatched_count(), 2);

    retire_ok(node_one).await;
    retire_ok(node_two).await;
}
