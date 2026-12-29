//! Adversarial integration suite for `U7-2b`: `App::projection(ProjectionHosting<P>)`.
#![cfg(feature = "durable")]

mod application_support;

use core::convert::Infallible;
use core::error::Error as CoreError;
use core::fmt;
use core::future::pending;
use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use core::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::collections::BTreeSet;
use std::sync::Arc;

use application_support::{retired, retired_clean, within};
use bombay::durable::{
    AssignedKeys, Decision, Entities, EntityRef, IntoEventStore, Namespace, NoMigration,
    SharedError, StoreConfig, StoreFaultEscalation,
};
use bombay::entity::EntityId;
use bombay::placement::{InMemoryPlacementAuthority, StaticMembership};
use bombay::ports::identity::{DeploymentId, PrincipalAid, ProtocolName, TenantId};
use bombay::prelude::*;
use bombay::{ActorFailureAssessment, RetirementAssessment};
use bombay_durable_drivers::fjall::FjallStore;
use bombay_durable_drivers::memory::{InMemoryAllPos, InMemoryStore, InMemoryStoreError};
use bombay_durable_drivers::tempdir;
use mnesis::{AggregateState, DomainEvent, Events, Handle, Id, Version};
use mnesis_store::bytes::Bytes;
use mnesis_store::checkpoint::{
    CheckpointError, CheckpointHydrated, CheckpointRejection, CheckpointStore, CheckpointWrite,
};
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandWrite,
    GuardedCommit, GuardedWrite, InboxError, PolicyChange, PolicyInbox, PolicyRead, PolicyRevision,
    PolicyValue,
};
use mnesis_store::projection::Projector;
use mnesis_store::state::{Hydrated, SnapshotStore};
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, ScopedTableBatch, StateTableStore,
    TableBatchesError, TableError,
};
use mnesis_store::{
    AllWatermarkStore, AppendError, CodecSnapshotStoreError, JsonCodec, PendingBatch,
    RawEventStore, SchemaVersion, Store, StreamKey, WakeSource, pending_envelope,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use tokio::sync::Notify;

const CTRL_A: &str = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CTRL_B: &str = "EG5vZGUAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SINGLE: ProjectionOwner = ProjectionOwner::SingleProcess;
const FAULT_NONE: u8 = 0;
const FAULT_READ_ALL: u8 = 1;
const FAULT_COMMIT: u8 = 2;
const FAULT_PAUSE_HYDRATE: u8 = 3;
const FAULT_PAUSE_READ_ALL: u8 = 4;
const PANIC_SENTINEL: u64 = 999_999;
static DECODE_PANIC_ARMED: AtomicBool = AtomicBool::new(false);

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
/// An application that hosts one projection.
struct Reading<P: Projector> {
    app: RunningApp,
    proj: ProjectionRef<P>,
}

/// An application that hosts the orders and one projection.
struct Serving<P: Projector> {
    app: RunningApp,
    orders: Entities<OrderLedger>,
    proj: ProjectionRef<P>,
}

macro_rules! run_app {
    ($s:expr, $p:expr) => {{
        let mut app = within(App::begin().store($s).open())
            .await
            .expect("app starts");
        let proj = within(app.projection($p)).await.expect("app starts");
        let app = within(app.ready()).await.expect("app starts");
        Reading { app, proj }
    }};
    ($s:expr, $a:expr, $p:expr) => {{
        let mut app = within(App::begin().store($s).open())
            .await
            .expect("app starts");
        let orders = within(app.entity($a)).await.expect("app starts");
        let proj = within(app.projection($p)).await.expect("app starts");
        let app = within(app.ready()).await.expect("app starts");
        Serving { app, orders, proj }
    }};
}
macro_rules! try_app {
    ($s:expr, $p:expr) => {{
        let mut app = within(App::begin().store($s).open())
            .await
            .expect("app opens");
        within(app.projection($p)).await
    }};
    ($s:expr, $a:expr, $p:expr) => {{
        let mut app = within(App::begin().store($s).open())
            .await
            .expect("app opens");
        within(app.actor($a))
            .await
            .expect("the earlier actor starts");
        within(app.projection($p)).await
    }};
}

const fn assert_clone_and_debug<Val: Clone + fmt::Debug + Send + Sync + 'static>() {}

fn pname(raw: &str) -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from(raw)).expect("protocol name")
}
fn count_of(counter: &AtomicUsize) -> usize {
    counter.load(Ordering::Acquire)
}
fn make_ns(dep: &str, tenant: &str, family: &str, ctrl: &str) -> Namespace {
    let d = DeploymentId::try_from(Box::<str>::from(dep)).expect("deployment");
    let t = TenantId::try_from(Box::<str>::from(tenant)).expect("tenant");
    let c = ctrl.parse::<PrincipalAid>().expect("ctrl");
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

#[derive(Clone, Copy, Debug, Deserialize, Serialize, DomainEvent, PartialEq, Eq)]
enum CommerceEvent {
    OrderPlaced(u64),
    PaymentCaptured(u64),
    NoisePulse(u64),
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct BalanceState(u64);
impl AggregateState for BalanceState {
    type Event = CommerceEvent;
    fn initial() -> Self {
        Self(0)
    }
    fn apply(self, event: &CommerceEvent) -> Self {
        match event {
            CommerceEvent::OrderPlaced(c) | CommerceEvent::PaymentCaptured(c) => {
                Self(self.0.saturating_add(*c))
            }
            CommerceEvent::NoisePulse(_) => self,
        }
    }
}

#[mnesis::aggregate(state = BalanceState, error = Infallible, id = String)]
struct OrderLedger;
#[mnesis::aggregate(state = BalanceState, error = Infallible, id = String)]
struct PaymentLedger;

type LedgerOut = Result<Option<Events<CommerceEvent>>, Infallible>;
impl Handle<CommerceEvent> for OrderLedger {
    fn handle(_: &BalanceState, ev: CommerceEvent) -> LedgerOut {
        Ok(Some(Events::new(ev)))
    }
}
impl Handle<CommerceEvent> for PaymentLedger {
    fn handle(_: &BalanceState, ev: CommerceEvent) -> LedgerOut {
        Ok(Some(Events::new(ev)))
    }
}

struct NonCloneCounter(Arc<AtomicUsize>);

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct RevenueSummary {
    order_cents: u64,
    payment_cents: u64,
    events_applied: u64,
    origin_streams: BTreeSet<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("revenue ceiling exceeded")]
struct CeilingExceeded;

struct OrderProjector {
    accepts_calls: NonCloneCounter,
    apply_calls: NonCloneCounter,
    ceiling: Option<u64>,
}
impl OrderProjector {
    fn new(applies: &Arc<AtomicUsize>) -> Self {
        Self::tracked(&Arc::default(), applies, None)
    }
    fn tracked(acc: &Arc<AtomicUsize>, app: &Arc<AtomicUsize>, ceiling: Option<u64>) -> Self {
        Self {
            accepts_calls: NonCloneCounter(Arc::clone(acc)),
            apply_calls: NonCloneCounter(Arc::clone(app)),
            ceiling,
        }
    }
}

impl Projector for OrderProjector {
    type Event = CommerceEvent;
    type State = RevenueSummary;
    type Error = CeilingExceeded;
    fn initial(&self) -> Self::State {
        RevenueSummary::default()
    }
    fn accepts(&self, _stream: &StreamKey, event_type: &str) -> bool {
        self.accepts_calls.0.fetch_add(1, Ordering::AcqRel);
        event_type != "NoisePulse"
    }
    fn apply(&self, state: Self::State, event: &Self::Event) -> Result<Self::State, Self::Error> {
        self.apply_attributed(state, None, event)
    }
    fn apply_attributed(
        &self,
        mut state: Self::State,
        key: Option<&StreamKey>,
        event: &Self::Event,
    ) -> Result<Self::State, Self::Error> {
        self.apply_calls.0.fetch_add(1, Ordering::AcqRel);
        if let Some(sk) = key {
            state
                .origin_streams
                .insert(String::from_utf8_lossy(sk.as_bytes()).into());
        }
        match *event {
            CommerceEvent::OrderPlaced(c)
                if self.ceiling.is_some_and(|m| state.order_cents + c > m) =>
            {
                return Err(CeilingExceeded);
            }
            CommerceEvent::OrderPlaced(c) => state.order_cents += c,
            CommerceEvent::PaymentCaptured(c) => state.payment_cents += c,
            CommerceEvent::NoisePulse(_) => return Err(CeilingExceeded),
        }
        state.events_applied += 1;
        Ok(state)
    }
}

struct PeerProjector;
impl Projector for PeerProjector {
    type Event = CommerceEvent;
    type State = RevenueSummary;
    type Error = Infallible;
    fn initial(&self) -> Self::State {
        RevenueSummary::default()
    }
    fn apply(&self, mut s: Self::State, ev: &CommerceEvent) -> Result<Self::State, Infallible> {
        match ev {
            CommerceEvent::OrderPlaced(c) => {
                assert_ne!(*c, PANIC_SENTINEL, "simulated projector panic");
                s.order_cents += *c;
            }
            CommerceEvent::PaymentCaptured(c) => s.payment_cents += *c,
            CommerceEvent::NoisePulse(_) => {}
        }
        Ok(s)
    }
}

#[derive(Clone, Debug, Default)]
struct ProbeActor(Option<ProjectionRef<OrderProjector>>);
#[bombay::actor]
impl ProbeActor {
    fn order_total(&self) -> u64 {
        self.0.as_ref().map_or(0, |p| p.with(|s| s.order_cents))
    }
}

fn host_order(name: &str, applies: &Arc<AtomicUsize>) -> ProjectionHosting<OrderProjector> {
    ProjectionHosting::new(pname(name), SINGLE, OrderProjector::new(applies))
}
fn host_peer(name: &str) -> ProjectionHosting<PeerProjector> {
    ProjectionHosting::new(pname(name), SINGLE, PeerProjector)
}
fn fail_closed_cfg<Backend>(store: Store<Backend>) -> StoreConfig<Backend> {
    StoreConfig::new(store).fault_escalation(StoreFaultEscalation::FailClosedShutdown)
}
fn order_total(proj: &ProjectionRef<OrderProjector>) -> u64 {
    proj.state().order_cents
}
fn peer_cents(proj: &ProjectionRef<PeerProjector>) -> u64 {
    proj.state().order_cents
}
async fn record_order(entity: EntityRef<OrderLedger>, cents: u64) {
    let res = within(entity.handle(CommerceEvent::OrderPlaced(cents))).await;
    assert!(matches!(res, Ok(Decision::Changed(_))));
}
async fn append_raw<B: RawEventStore>(s: &Store<B>, key: &[u8], kind: &'static str, raw: &[u8]) {
    let env = pending_envelope(Version::INITIAL).event_type(kind);
    let env = env.payload(Bytes::copy_from_slice(raw));
    let env = env.schema_version(SchemaVersion::INITIAL);
    let env = env.build().expect("env");
    let sk = StreamKey::from_slice(key);
    let batch = PendingBatch::from_parts(&env, &[]);
    let _p = s.raw().append(&sk, None, batch).await.expect("ok");
}
async fn append_order_raw<B: RawEventStore>(s: &Store<B>, key: &[u8], cents: u64) {
    let raw = serde_json::to_vec(&CommerceEvent::OrderPlaced(cents)).expect("json");
    append_raw(s, key, "OrderPlaced", &raw).await;
}
fn assert_probe_retired(report: &ShutdownReport) {
    let mut it = report.actors().iter();
    let ret = it
        .find(|r| r.actor().contains("ProbeActor"))
        .expect("p")
        .retirement();
    assert_eq!(ret.retirement(), RetirementAssessment::Established);
    assert_eq!(ret.failures(), ActorFailureAssessment::NoFailuresFound);
}
fn unwrap_proj_err(err: StartupError, exp_sub: &str, exp_name: &str) -> SharedError {
    let StartupError::Projection {
        projection,
        name,
        error,
        started,
    } = err
    else {
        panic!("expected StartupError::Projection, got {err:?}");
    };
    assert!(projection.contains(exp_sub) && name == pname(exp_name));
    assert_probe_retired(&started);
    error
}
#[derive(Clone, Copy)]
enum PriorProbe {
    Absent,
    Retired,
}
fn assert_dup_proj(err: StartupError, probe: PriorProbe) {
    let StartupError::DuplicateProjection {
        projection,
        name,
        started,
    } = err
    else {
        panic!("expected DuplicateProjection, got {err:?}");
    };
    assert!(projection.contains("PeerProjector") && name == pname("k"));
    if matches!(probe, PriorProbe::Retired) {
        assert_probe_retired(&started);
    }
}

#[test]
fn public_projection_exports_variants_and_namespace_store_scope_matching() {
    assert_clone_and_debug::<bombay::durable::ProjectionRef<OrderProjector>>();
    assert_clone_and_debug::<bombay::durable::ProjectionView<RevenueSummary>>();
    let _: Option<bombay::durable::ProjectionHosting<OrderProjector>> = None;
    let cad = ProjectionHosting::<OrderProjector>::DEFAULT_CHECKPOINT_CADENCE;
    assert_eq!(cad.get(), 64);
    assert_ne!(ProjectionStatus::CatchingUp, ProjectionStatus::Live);
    assert_ne!(ProjectionStatus::Reloading, ProjectionStatus::Failed);
    let fc = ProjectionSchemaPolicy::FailClosed;
    assert_eq!(ProjectionSchemaPolicy::default(), fc);
    assert_ne!(fc, ProjectionSchemaPolicy::RebuildOnMismatch);
    let ss = ProjectionStreamFilter::StoreScope;
    assert_eq!(ProjectionStreamFilter::default(), ss);
    let owner = ProjectionOwner::Replica(pname("node-west"));
    let p = OrderProjector::new(&Arc::default());
    let h = ProjectionHosting::new(pname("orders-read"), owner.clone(), p);
    assert_eq!((h.name(), h.owner()), (&pname("orders-read"), &owner));

    let ns_a_ord = make_ns("prod", "tenant-a", "orders", CTRL_A);
    let ns_a_pay = make_ns("prod", "tenant-a", "payments", CTRL_A);
    let id = EntityId::new("item-42".to_owned());
    let key_a = ns_a_ord.stream(&id);
    assert!(ns_a_ord.matches_store_scope(key_a.as_bytes()));
    assert!(ns_a_ord.matches_store_scope(ns_a_pay.stream(&id).as_bytes()));
    let key_b = make_ns("prod", "tenant-b", "orders", CTRL_A).stream(&id);
    let key_dep = make_ns("staging", "tenant-a", "orders", CTRL_A).stream(&id);
    let key_ctrl = make_ns("prod", "tenant-a", "orders", CTRL_B).stream(&id);
    let cut = &key_a.as_bytes()[..key_a.as_bytes().len() - "item-42".len()];
    for bad in [key_b.as_bytes(), key_dep.as_bytes(), key_ctrl.as_bytes()] {
        assert!(!ns_a_ord.matches_store_scope(bad));
    }
    for bad in [&b""[..], b"raw", cut, b"bombay/durable/stream/v1\0bad"] {
        assert!(!ns_a_ord.matches_store_scope(bad));
    }
}

async fn seed_three_orders<Backend: DurableStoreBackend>(store: Store<Backend>) {
    let mut app = within(App::begin().store(store).open())
        .await
        .expect("app starts");
    let handles = within(app.entity(OrderLedger)).await.expect("app starts");
    let app = within(app.ready()).await.expect("app starts");
    record_order(handles.get("order-1"), 100).await;
    record_order(handles.get("order-1"), 50).await;
    record_order(handles.get("order-2"), 25).await;
    retire_ok(app).await;
}

fn assert_caught_up_handles(proj: &ProjectionRef<OrderProjector>) {
    assert_ne!(format!("{:?}", proj.clone()), "");
    assert!(proj.failure().is_none());
    assert_eq!(proj.status(), ProjectionStatus::Live);
    assert_eq!(proj.folded_count(), 3);
    assert_eq!(proj.state().order_cents, 175);
    assert_eq!(proj.with(|s| s.events_applied), 3);
    let snap = proj.load();
    let reader: &SnapshotReader<ProjectionView<RevenueSummary>> = proj.reader();
    assert!(reader.is_current(&snap));
    assert_eq!(snap.status, ProjectionStatus::Live);
    assert_eq!(snap.folded_count, 3);
    let origins = &snap.state.origin_streams;
    assert!(origins.contains("order-1") && origins.contains("order-2"));
}

async fn verify_live_tail_and_shutdown(serving: Serving<OrderProjector>) {
    let Serving { app, orders, proj } = serving;
    assert_caught_up_handles(&proj);
    record_order(orders.get("order-2"), 30).await;
    record_order(orders.get("order-3"), 45).await;
    await_ready!(proj.folded_count() == 5);
    assert_eq!(proj.state().order_cents, 250);
    within(app.shutdown()).await.expect("clean shutdown");
}

async fn verify_reopen_resumes_from_shutdown_flush<Backend: DurableStoreBackend>(
    store: Store<Backend>,
    name: &str,
) {
    let calls = Arc::default();
    let Serving { app, orders, proj } = run_app!(store, OrderLedger, host_order(name, &calls));
    assert_eq!(proj.status(), ProjectionStatus::Live);
    assert_eq!((proj.state().order_cents, count_of(&calls)), (250, 0));
    let baseline = proj.folded_count();
    record_order(orders.get("order-4"), 10).await;
    await_ready!(proj.state().order_cents == 260);
    assert_eq!((count_of(&calls), proj.folded_count()), (1, baseline + 1));
    retire_ok(app).await;
}

async fn verify_projections_catch_up_before_ready(store: Store<InMemoryStore>) {
    let built_calls = Arc::default();
    let mut app = within(App::begin().store(store).open())
        .await
        .expect("open");
    let _orders: Entities<OrderLedger> = within(app.entity(OrderLedger)).await.expect("open");
    let revenue: ProjectionRef<OrderProjector> =
        within(app.projection(host_order("built-revenue", &built_calls)))
            .await
            .expect("open");
    let peer: ProjectionRef<PeerProjector> = within(app.projection(host_peer("with-rev")))
        .await
        .expect("open");
    assert_eq!(revenue.state().order_cents, 260);
    assert_eq!(count_of(&built_calls), 6);
    let app = within(app.ready()).await.expect("ready");
    assert_eq!(peer_cents(&peer), 260);
    retire_ok(app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catch_up_barrier_live_tail_shutdown_flush_reopen_and_deferred_wiring() {
    let mem = Store::new(InMemoryStore::new());
    seed_three_orders(mem.clone()).await;
    let calls = Arc::default();
    let cad = NonZeroU64::new(64).expect("64");
    let mut app = within(App::begin().store(mem.clone()).open())
        .await
        .expect("app starts");
    let orders = within(app.entity(OrderLedger)).await.expect("app starts");
    let hosting = host_order("rev-main", &calls).checkpoint_every(cad);
    let proj = within(app.projection(hosting)).await.expect("app starts");
    let reader: ActorRef<ProbeActor> = within(app.actor(ProbeActor(Some(proj.clone()))))
        .await
        .expect("app starts");
    let app = within(app.ready()).await.expect("app starts");
    assert_eq!(count_of(&calls), 3);
    assert_eq!(within(reader.order_total()).await.expect("reader"), 175);
    verify_live_tail_and_shutdown(Serving { app, orders, proj }).await;
    verify_reopen_resumes_from_shutdown_flush(mem.clone(), "rev-main").await;
    verify_projections_catch_up_before_ready(mem).await;

    let dir = tempdir().expect("tempdir");
    let fj_one = FjallStore::builder(dir.path()).open().expect("open");
    seed_three_orders(Store::new(fj_one.clone())).await;
    let fj_h = host_order("rev-fjall", &Arc::default()).checkpoint_every(cad);
    verify_live_tail_and_shutdown(run_app!(Store::new(fj_one.clone()), OrderLedger, fj_h)).await;
    fj_one.flush().await.expect("flush");
    fj_one.close().await.expect("close");

    let fj_two = FjallStore::builder(dir.path()).open().expect("reopen");
    verify_reopen_resumes_from_shutdown_flush(Store::new(fj_two.clone()), "rev-fjall").await;
    fj_two.close().await.expect("close reopened");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replica_owners_isolate_checkpoints_and_duplicate_keys_or_types_fail_fast() {
    let store = Store::new(InMemoryStore::new());
    seed_three_orders(store.clone()).await;
    let zero = Arc::default();
    let rep = |id: &str, cnt: &Arc<AtomicUsize>| {
        let owner = ProjectionOwner::Replica(pname(id));
        let h = ProjectionHosting::new(pname("shared-read"), owner, OrderProjector::new(cnt));
        h.checkpoint_every(NonZeroU64::MIN)
    };
    let app_a = run_app!(store.clone(), OrderLedger, rep("rep-a", &zero));
    retire_ok(run_app!(store.clone(), rep("rep-b", &zero)).app).await;
    record_order(app_a.orders.get("order-9"), 60).await;
    record_order(app_a.orders.get("order-9"), 70).await;
    await_ready!(order_total(&app_a.proj) == 305);
    retire_ok(app_a.app).await;

    let (calls_a, calls_b) = (Arc::default(), Arc::default());
    let reopen_a = run_app!(store.clone(), rep("rep-a", &calls_a));
    assert_eq!((order_total(&reopen_a.proj), count_of(&calls_a)), (305, 0));
    retire_ok(reopen_a.app).await;
    let reopen_b = run_app!(store.clone(), rep("rep-b", &calls_b));
    assert_eq!((order_total(&reopen_b.proj), count_of(&calls_b)), (305, 2));
    retire_ok(reopen_b.app).await;

    let mut dup = within(App::begin().store(store.clone()).open())
        .await
        .expect("app opens");
    within(dup.projection(host_peer("a")))
        .await
        .expect("the earlier projection starts");
    let dup_err = startup_err(within(dup.projection(host_peer("b"))).await);
    let StartupError::DuplicateActor { actor, started } = dup_err else {
        panic!("expected DuplicateActor");
    };
    assert!(actor.contains("PeerProjector") && started.actors().is_empty());

    let mut second = within(App::begin().store(store.clone()).open())
        .await
        .expect("app opens");
    within(second.projection(host_order("k", &zero)))
        .await
        .expect("the earlier projection starts");
    let second_err = startup_err(within(second.projection(host_peer("k"))).await);
    assert_dup_proj(second_err, PriorProbe::Absent);

    let mut third = within(App::begin().store(store).open())
        .await
        .expect("app opens");
    within(third.actor(ProbeActor::default()))
        .await
        .expect("the earlier actor starts");
    within(third.projection(host_order("k", &zero)))
        .await
        .expect("the earlier projection starts");
    let third_err = startup_err(within(third.projection(host_peer("k"))).await);
    assert_dup_proj(third_err, PriorProbe::Retired);
}

async fn seed_commerce<Cfg, Kind>(cfg: Cfg, ord: u64, pay: u64)
where
    Cfg: IntoEventStore<
            Kind,
            Backend = InMemoryStore,
            Codec = JsonCodec,
            Authority = Infallible,
            Migration = NoMigration,
        >,
{
    let o = OrderLedger.family(pname("orders"));
    let p = PaymentLedger.family(pname("payments"));
    let mut app = within(App::begin().store(cfg).open())
        .await
        .expect("app starts");
    let orders = within(app.entity(o)).await.expect("app starts");
    let payment_ledgers = within(app.entity(p)).await.expect("app starts");
    let app = within(app.ready()).await.expect("app starts");
    record_order(orders.get("ord-1"), ord).await;
    let pay_ref: EntityRef<PaymentLedger> = payment_ledgers.get("pay-1");
    let res = within(pay_ref.handle(CommerceEvent::PaymentCaptured(pay))).await;
    assert!(matches!(res, Ok(Decision::Changed(_))));
    retire_ok(app).await;
}

async fn read_scoped(
    store: &Store<InMemoryStore>,
    ns: &Namespace,
    h: ProjectionHosting<PeerProjector>,
) -> (u64, u64) {
    let Reading { app, proj } = run_app!(StoreConfig::new(store.clone()).namespace(ns.clone()), h);
    let state = proj.state();
    let pair = (state.order_cents, state.payment_cents);
    retire_ok(app).await;
    pair
}

fn assert_filter_unsupported<Started>(res: Result<Started, StartupError>) {
    let StartupError::ProjectionFilterUnsupported {
        projection,
        name,
        reason,
        started,
    } = startup_err(res)
    else {
        panic!("expected ProjectionFilterUnsupported");
    };
    assert!(projection.contains("PeerProjector") && !name.as_str().is_empty());
    assert!(!reason.is_empty() && started.actors().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_filters_isolate_tenants_and_reject_empty_or_assigned_existing_filters() {
    let store = Store::new(InMemoryStore::new());
    let ns_a = make_ns("prod", "tenant-a", "default", CTRL_A);
    let ns_b = make_ns("prod", "tenant-b", "default", CTRL_A);
    let cfg_a = StoreConfig::new(store.clone()).namespace(ns_a.clone());
    let cfg_b = StoreConfig::new(store.clone()).namespace(ns_b.clone());
    seed_commerce(cfg_a, 100, 40).await;
    seed_commerce(cfg_b, 999, 888).await;

    let h_scope = host_peer("rollup").stream_filter(ProjectionStreamFilter::StoreScope);
    assert_eq!(read_scoped(&store, &ns_a, h_scope).await, (100, 40));
    let b_all = read_scoped(&store, &ns_b, host_peer("rollup")).await;
    assert_eq!(b_all, (999, 888));

    let h_narrow = host_peer("keyed").from_families([pname("orders")]);
    assert_eq!(read_scoped(&store, &ns_a, h_narrow).await, (100, 0));
    let a_full = read_scoped(&store, &ns_a, host_peer("keyed")).await;
    assert_eq!(a_full, (100, 40));

    let h_exp = host_peer("explicit").from_namespaces([ns_b.with_family(pname("orders"))]);
    assert_eq!(read_scoped(&store, &ns_a, h_exp).await, (999, 0));

    let ded = Store::new(InMemoryStore::new());
    seed_commerce(ded.clone(), 120, 55).await;
    let h_ded = host_peer("ded-orders").from_families([pname("orders")]);
    let reader = run_app!(ded.clone(), h_ded);
    let ded_state = reader.proj.state();
    assert_eq!((ded_state.order_cents, ded_state.payment_cents), (120, 0));
    retire_ok(reader.app).await;

    let ef = host_peer("ef").from_families([]);
    assert_filter_unsupported(try_app!(ded.clone(), ef));
    let en = host_peer("en").from_namespaces([]);
    assert_filter_unsupported(try_app!(ded, en));

    let s = Store::new(InMemoryStore::new());
    let ns = make_ns("prod", "legacy", "orders", CTRL_A);
    let auth = InMemoryPlacementAuthority::standard(StaticMembership::standard());
    let ex =
        || StoreConfig::new(s.clone()).assigned(ns.clone(), auth.clone(), AssignedKeys::Existing);
    let xf = host_peer("xf").from_families([pname("orders")]);
    assert_filter_unsupported(try_app!(ex(), xf));
    let xn = host_peer("xn").from_namespaces([ns.clone()]);
    assert_filter_unsupported(try_app!(ex(), xn));

    append_order_raw(&s, b"legacy-raw-1", 77).await;
    let ok_app = run_app!(ex(), host_peer("ex-ok"));
    assert_eq!(peer_cents(&ok_app.proj), 77);
    retire_ok(ok_app.app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn skipped_only_live_traffic_advances_durable_checkpoint_at_cadence_without_clean_shutdown() {
    let store = Store::new(InMemoryStore::new());
    append_order_raw(&store, b"ord-0", 10).await;
    let cad = NonZeroU64::new(4).expect("4");
    let mk_host = |acc: &Arc<AtomicUsize>, app_cnt: &Arc<AtomicUsize>| {
        let proj = OrderProjector::tracked(acc, app_cnt, None);
        ProjectionHosting::new(pname("sig"), SINGLE, proj).checkpoint_every(cad)
    };
    let (acc_one, app_cnt_one) = (Arc::default(), Arc::default());
    let app_one = run_app!(store.clone(), OrderLedger, mk_host(&acc_one, &app_cnt_one));
    assert_eq!((count_of(&acc_one), count_of(&app_cnt_one)), (1, 1));

    append_raw(&store, b"raw-noise", "NoisePulse", b"{not-json").await;
    let ord_ref: EntityRef<OrderLedger> = app_one.orders.get("ord-1");
    for seq in 1..=8_u64 {
        let res = within(ord_ref.handle(CommerceEvent::NoisePulse(seq))).await;
        assert!(res.is_ok());
    }
    await_ready!(count_of(&acc_one) == 10);
    assert_eq!(count_of(&app_cnt_one), 1);
    drop(app_one);

    let (acc_two, app_cnt_two) = (Arc::default(), Arc::default());
    let app_two = run_app!(store, mk_host(&acc_two, &app_cnt_two));
    assert_eq!(
        (order_total(&app_two.proj), count_of(&app_cnt_two)),
        (10, 0)
    );
    assert!(count_of(&acc_two) <= 2);
    retire_ok(app_two.app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_conflict_reloads_automatically_via_arc_without_cloning_projector() {
    let store = Store::new(InMemoryStore::new());
    append_order_raw(&store, b"ord-0", 100).await;

    let pri_calls = Arc::default();
    let h_pri = host_order("ck", &pri_calls).checkpoint_every(NonZeroU64::new(2).expect("2"));
    let primary = run_app!(store.clone(), OrderLedger, h_pri);
    let pri_proj = primary.proj;
    assert_eq!(pri_proj.state().order_cents, 100);
    record_order(primary.orders.get("ord-c"), 200).await;
    await_ready!(pri_proj.state().order_cents == 300);

    let contender = run_app!(store.clone(), host_peer("ck"));
    assert_eq!(peer_cents(&contender.proj), 300);
    retire_ok(contender.app).await;

    record_order(primary.orders.get("ord-c"), 300).await;
    record_order(primary.orders.get("ord-c"), 400).await;
    await_ready!(pri_proj.state().order_cents == 1_000);
    await_ready!(pri_proj.status() == ProjectionStatus::Live);
    assert!(count_of(&pri_calls) >= 5);
    retire_ok(primary.app).await;

    let ver_calls = Arc::default();
    let verifier = run_app!(store, host_order("ck", &ver_calls));
    assert_eq!(
        (order_total(&verifier.proj), count_of(&ver_calls)),
        (1_000, 0)
    );
    retire_ok(verifier.app).await;
}

type JsonErr = serde_json::Error;
type JsonCkptErr = CodecSnapshotStoreError<InMemoryStoreError, JsonErr, JsonErr>;
type MemCkptErr = CheckpointError<InMemoryStoreError>;

fn is_mismatch(rej: &CheckpointRejection, exp_s: NonZeroU32, exp_r: NonZeroU32) -> bool {
    matches!(rej, CheckpointRejection::SchemaMismatch { stored, requested } if *stored == exp_s && *requested == exp_r)
}

fn has_schema_mismatch(err: &SharedError, s: NonZeroU32, r: NonZeroU32) -> bool {
    if let Some(x) = err.downcast_ref::<CheckpointRejection>() {
        return is_mismatch(x, s, r);
    }
    if let Some(CheckpointError::Rejected(x)) = err.downcast_ref::<CheckpointError<JsonCkptErr>>() {
        return is_mismatch(x, s, r);
    }
    if let Some(CheckpointError::Rejected(x)) = err.downcast_ref::<MemCkptErr>() {
        return is_mismatch(x, s, r);
    }
    let mut cur = CoreError::source(err);
    while let Some(src) = cur {
        if let Some(x) = src.downcast_ref::<CheckpointRejection>() {
            return is_mismatch(x, s, r);
        }
        cur = src.source();
    }
    false
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_version_mismatch_fails_closed_or_rebuilds_from_genesis() {
    let store = Store::new(InMemoryStore::new());
    let (v1, v2) = (NonZeroU32::MIN, NonZeroU32::new(2).expect("v2"));
    let zero = Arc::default();
    let host_v = |v: NonZeroU32, pol: ProjectionSchemaPolicy, cnt: &Arc<AtomicUsize>| {
        host_order("schema-ev", cnt)
            .schema_version(v)
            .schema_policy(pol)
    };

    let h1 = host_v(v1, ProjectionSchemaPolicy::FailClosed, &zero);
    let app_v1 = run_app!(store.clone(), OrderLedger, h1);
    record_order(app_v1.orders.get("ord-s"), 100).await;
    record_order(app_v1.orders.get("ord-s"), 250).await;
    await_ready!(order_total(&app_v1.proj) == 350);
    retire_ok(app_v1.app).await;

    let h_fail = host_v(v2, ProjectionSchemaPolicy::FailClosed, &zero);
    let err = startup_err(try_app!(store.clone(), ProbeActor::default(), h_fail));
    let cause = unwrap_proj_err(err, "OrderProjector", "schema-ev");
    assert!(has_schema_mismatch(&cause, v1, v2));

    let reb_calls = Arc::default();
    let h_reb = host_v(v2, ProjectionSchemaPolicy::RebuildOnMismatch, &reb_calls);
    let rebuilt = run_app!(store.clone(), h_reb);
    assert_eq!((order_total(&rebuilt.proj), count_of(&reb_calls)), (350, 2));
    retire_ok(rebuilt.app).await;

    let fc = ProjectionSchemaPolicy::FailClosed;
    for policy in [fc, ProjectionSchemaPolicy::RebuildOnMismatch] {
        let resumed_calls = Arc::default();
        let resumed = run_app!(store.clone(), host_v(v2, policy, &resumed_calls));
        assert_eq!(
            (order_total(&resumed.proj), count_of(&resumed_calls)),
            (350, 0)
        );
        retire_ok(resumed.app).await;
    }
}

struct FaultyStore {
    inner: InMemoryStore,
    mode: Arc<AtomicU8>,
    paused: Arc<Notify>,
}
impl FaultyStore {
    fn new(mode: Arc<AtomicU8>) -> Self {
        Self::with_pause(mode, Arc::new(Notify::new()))
    }
    fn with_pause(mode: Arc<AtomicU8>, paused: Arc<Notify>) -> Self {
        let inner = InMemoryStore::new();
        Self {
            inner,
            mode,
            paused,
        }
    }
}

type MemPos = InMemoryAllPos;
type Batch<'a> = PendingBatch<'a>;
type MemRes<Val> = Result<Val, InMemoryStoreError>;
type MemInbox<Val> = Result<Val, InboxError<InMemoryStoreError>>;
type MemApp<Val> = Result<Val, AppendError<InMemoryStoreError>>;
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
        self.inner.transfer_authority(s, e).await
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
        if self.mode.load(Ordering::Acquire) == FAULT_PAUSE_HYDRATE {
            self.paused.notify_one();
            pending::<()>().await;
        }
        CheckpointStore::<Vec<u8>, MemPos>::hydrate_checkpoint(&self.inner, id, v).await
    }
    async fn commit_checkpoint(&self, id: &impl Id, w: CkptW<'_>) -> CkptRes {
        if self.mode.load(Ordering::Acquire) == FAULT_COMMIT {
            return Err(CheckpointError::Store(InMemoryStoreError::CorruptVersion));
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

async fn verify_catch_up_failures_retire_earlier_actors() {
    let zero = Arc::default();
    let store = Store::new(InMemoryStore::new());
    append_order_raw(&store, b"over-limit", 600).await;
    let ceil_p = OrderProjector::tracked(&zero, &zero, Some(500));
    let ceil_h = ProjectionHosting::new(pname("catchup-apply"), SINGLE, ceil_p);
    let err = startup_err(try_app!(store, ProbeActor::default(), ceil_h));
    let cause = unwrap_proj_err(err, "OrderProjector", "catchup-apply");
    assert!(cause.is::<CeilingExceeded>());

    let io_store = Store::new(FaultyStore::new(Arc::new(AtomicU8::new(FAULT_READ_ALL))));
    let h_io = host_peer("catchup-io");
    let io_err = startup_err(try_app!(io_store, ProbeActor::default(), h_io));
    let io_cause = unwrap_proj_err(io_err, "PeerProjector", "catchup-io");
    assert!(io_cause.is::<InMemoryStoreError>());

    let panic_store = Store::new(InMemoryStore::new());
    append_order_raw(&panic_store, b"catchup-boom", PANIC_SENTINEL).await;
    let h_panic = host_peer("catchup-panic");
    let panic_err = startup_err(try_app!(panic_store, ProbeActor::default(), h_panic));
    let panic_cause = unwrap_proj_err(panic_err, "PeerProjector", "catchup-panic");
    assert!(
        panic_cause
            .to_string()
            .contains("simulated projector panic")
    );
}

async fn assert_io_fault_escalates(reading: Reading<PeerProjector>) {
    let Reading { app, proj } = reading;
    within(app.stopped()).await;
    await_ready!(proj.status() == ProjectionStatus::Failed);
    assert!(
        proj.failure()
            .expect("store cause")
            .is::<InMemoryStoreError>()
    );
    let res = within(app.shutdown()).await;
    assert!(matches!(res, Err(ShutdownError::Unclean { .. })));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn apply_and_decode_failures_isolate_from_writes_while_store_io_escalates_projection_only_apps()
 {
    verify_catch_up_failures_retire_earlier_actors().await;
    let zero = Arc::default();
    let store = Store::new(InMemoryStore::new());
    let ceil_p = OrderProjector::tracked(&zero, &zero, Some(500));
    let ceil_h = ProjectionHosting::new(pname("ceil-proj"), SINGLE, ceil_p);
    let Serving { app, orders, proj } = run_app!(fail_closed_cfg(store), OrderLedger, ceil_h);
    record_order(orders.get("ord-1"), 200).await;
    await_ready!(proj.state().order_cents == 200);
    record_order(orders.get("ord-1"), 400).await;
    await_ready!(proj.status() == ProjectionStatus::Failed);
    assert!(proj.failure().expect("apply cause").is::<CeilingExceeded>());
    assert_eq!(proj.state().order_cents, 200);
    assert!(!app.shutdown_signal().is_triggered());
    record_order(orders.get("ord-2"), 90).await;
    within(app.shutdown())
        .await
        .expect("read-side apply error keeps shutdown clean");

    let dec_store = Store::new(InMemoryStore::new());
    let dec_cfg = fail_closed_cfg(dec_store.clone());
    let Serving {
        app: dec_app,
        orders: dec_orders,
        proj: dec_proj,
    } = run_app!(dec_cfg, OrderLedger, host_peer("dec-iso"));
    append_raw(&dec_store, b"corrupt-ok", "OrderPlaced", b"{bad").await;
    await_ready!(dec_proj.status() == ProjectionStatus::Failed);
    assert!(
        dec_proj
            .failure()
            .expect("decode cause")
            .is::<serde_json::Error>()
    );
    assert!(!dec_app.shutdown_signal().is_triggered());
    record_order(dec_orders.get("ord-healthy"), 125).await;
    within(dec_app.shutdown())
        .await
        .expect("read-side decode error keeps shutdown clean");

    for fault in [FAULT_READ_ALL, FAULT_COMMIT] {
        let mode = Arc::new(AtomicU8::new(FAULT_NONE));
        let f_store = Store::new(FaultyStore::new(Arc::clone(&mode)));
        let h = host_peer("io-fault").checkpoint_every(NonZeroU64::MIN);
        let f_app = run_app!(fail_closed_cfg(f_store.clone()), h);
        mode.store(fault, Ordering::Release);
        append_order_raw(&f_store, b"live-order-1", 42).await;
        assert_io_fault_escalates(f_app).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn projector_panics_isolate_from_writes_and_shutdown_flush_faults_escalate_unclean() {
    let live_cfg = fail_closed_cfg(Store::new(InMemoryStore::new()));
    let Serving {
        app: live_app,
        orders: live_orders,
        proj: live_proj,
    } = run_app!(live_cfg, OrderLedger, host_peer("live-panic"));
    record_order(live_orders.get("ord-p"), 50).await;
    await_ready!(peer_cents(&live_proj) == 50);
    record_order(live_orders.get("ord-p"), PANIC_SENTINEL).await;
    await_ready!(live_proj.status() == ProjectionStatus::Failed);
    let panic_msg = live_proj.failure().expect("panic cause").to_string();
    assert!(panic_msg.contains("simulated projector panic"));
    assert_eq!(peer_cents(&live_proj), 50);
    assert!(!live_app.shutdown_signal().is_triggered());
    record_order(live_orders.get("ord-healthy"), 80).await;
    let rep = retired(live_app).await;
    assert_eq!(
        rep.internal_failures(),
        ActorFailureAssessment::FailuresFound
    );
    assert_eq!(
        rep.assessment().failures(),
        ActorFailureAssessment::FailuresFound
    );

    let fc = StoreFaultEscalation::FailClosedShutdown;
    for esc in [fc, StoreFaultEscalation::ReturnErrorOnly] {
        let flush_mode = Arc::new(AtomicU8::new(FAULT_NONE));
        let flush_store = Store::new(FaultyStore::new(Arc::clone(&flush_mode)));
        let cfg = StoreConfig::new(flush_store.clone()).fault_escalation(esc);
        let Reading {
            app: flush_app,
            proj: flush_proj,
        } = run_app!(cfg, host_peer("shutdown-flush"));
        append_order_raw(&flush_store, b"unflushed-tail", 42).await;
        await_ready!(peer_cents(&flush_proj) == 42);
        assert!(!flush_app.shutdown_signal().is_triggered());
        flush_mode.store(FAULT_COMMIT, Ordering::Release);
        let outcome = within(flush_app.shutdown()).await;
        assert!(matches!(outcome, Err(ShutdownError::Unclean { .. })));
        assert_eq!(flush_proj.status(), ProjectionStatus::Failed);
        assert!(
            flush_proj
                .failure()
                .expect("flush cause")
                .is::<InMemoryStoreError>()
        );
    }

    let rep_mode = Arc::new(AtomicU8::new(FAULT_NONE));
    let rep_store = Store::new(FaultyStore::new(Arc::clone(&rep_mode)));
    let Reading {
        app: rep_app,
        proj: rep_proj,
    } = run_app!(
        fail_closed_cfg(rep_store.clone()),
        host_peer("shutdown-report")
    );
    append_order_raw(&rep_store, b"unflushed-report", 42).await;
    await_ready!(peer_cents(&rep_proj) == 42);
    rep_mode.store(FAULT_COMMIT, Ordering::Release);
    let report = retired(rep_app).await;
    assert_eq!(
        report.internal_failures(),
        ActorFailureAssessment::FailuresFound
    );
    assert_eq!(
        report.assessment().failures(),
        ActorFailureAssessment::FailuresFound
    );
    assert_eq!(rep_proj.status(), ProjectionStatus::Failed);
    assert!(
        rep_proj
            .failure()
            .expect("flush cause")
            .is::<InMemoryStoreError>()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_catch_up_barrier_cancels_on_stop_handle_and_retires_started_actors() {
    let pre_store = Store::new(InMemoryStore::new());
    append_order_raw(&pre_store, b"pre-stop", 10).await;
    let mut pre_app = within(App::begin().store(pre_store).open())
        .await
        .expect("app opens");
    within(pre_app.actor(ProbeActor::default()))
        .await
        .expect("the earlier actor starts");
    pre_app.stop_handle().stop();
    let cancelled = within(pre_app.projection(host_peer("cancelled-pre"))).await;
    let StartupError::Stopped { actor, started } = startup_err(cancelled) else {
        panic!("expected StartupError::Stopped");
    };
    assert!(actor.contains("PeerProjector"));
    assert_probe_retired(&started);

    for pause_mode in [FAULT_PAUSE_HYDRATE, FAULT_PAUSE_READ_ALL] {
        let paused = Arc::new(Notify::new());
        let waiter = Arc::clone(&paused);
        let mode = Arc::new(AtomicU8::new(pause_mode));
        let store = Store::new(FaultyStore::with_pause(mode, paused));
        let mut app = within(App::begin().store(store).open())
            .await
            .expect("app opens");
        within(app.actor(ProbeActor::default()))
            .await
            .expect("the earlier actor starts");
        let stop = app.stop_handle();
        let catching_up = app.projection(host_peer("cancelled-catchup"));
        let (start_res, ()) = tokio::join!(within(catching_up), async {
            within(waiter.notified()).await;
            stop.stop();
        });
        let StartupError::Stopped {
            actor: stopped_actor,
            started: report,
        } = startup_err(start_res)
        else {
            panic!("expected StartupError::Stopped");
        };
        assert!(stopped_actor.contains("PeerProjector"));
        assert_probe_retired(&report);
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct VolatileSummary {
    cents: u64,
}

impl Serialize for VolatileSummary {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        assert_ne!(self.cents, 777, "simulated state encode panic");
        self.cents.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for VolatileSummary {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let cents = u64::deserialize(deserializer)?;
        assert!(
            !(cents == 888 && DECODE_PANIC_ARMED.load(Ordering::Acquire)),
            "simulated state decode panic"
        );
        Ok(Self { cents })
    }
}

struct PanickingStateProjector;

impl Projector for PanickingStateProjector {
    type Event = CommerceEvent;
    type State = VolatileSummary;
    type Error = Infallible;
    fn initial(&self) -> Self::State {
        VolatileSummary::default()
    }
    fn apply(&self, mut s: Self::State, ev: &CommerceEvent) -> Result<Self::State, Infallible> {
        if let CommerceEvent::OrderPlaced(c) = ev {
            s.cents += *c;
        }
        Ok(s)
    }
}

fn host_panicking_state(name: &str) -> ProjectionHosting<PanickingStateProjector> {
    ProjectionHosting::new(pname(name), SINGLE, PanickingStateProjector)
        .checkpoint_every(NonZeroU64::MIN)
}

#[tokio::test]
async fn state_codec_panics_and_same_batch_decode_prefix_preserve_causes_and_isolation() {
    let enc_store = Store::new(InMemoryStore::new());
    let mut enc_app = within(App::begin().store(fail_closed_cfg(enc_store)).open())
        .await
        .expect("app starts");
    within(enc_app.actor(ProbeActor::default()))
        .await
        .expect("app starts");
    let enc_orders = within(enc_app.entity(OrderLedger))
        .await
        .expect("app starts");
    let enc_proj = within(enc_app.projection(host_panicking_state("state-encode")))
        .await
        .expect("app starts");
    let enc_app = within(enc_app.ready()).await.expect("app starts");
    record_order(enc_orders.get("ord-enc"), 777).await;
    await_ready!(enc_proj.status() == ProjectionStatus::Failed);
    let enc_msg = enc_proj.failure().expect("encode panic").to_string();
    assert!(enc_msg.contains("simulated state encode panic"));
    assert!(!enc_app.shutdown_signal().is_triggered());
    record_order(enc_orders.get("ord-still-healthy"), 25).await;
    let enc_report = retired(enc_app).await;
    assert_probe_retired(&enc_report);
    assert_eq!(
        enc_report.internal_failures(),
        ActorFailureAssessment::FailuresFound
    );

    DECODE_PANIC_ARMED.store(false, Ordering::Release);
    let dec_ckpt_store = Store::new(InMemoryStore::new());
    let Serving {
        app: seed_app,
        orders: seed_orders,
        proj: seed_proj,
    } = run_app!(
        dec_ckpt_store.clone(),
        OrderLedger,
        host_panicking_state("state-decode")
    );
    record_order(seed_orders.get("ord-dec"), 888).await;
    await_ready!(seed_proj.state().cents == 888);
    retire_ok(seed_app).await;

    DECODE_PANIC_ARMED.store(true, Ordering::Release);
    let load_res = try_app!(
        dec_ckpt_store,
        ProbeActor::default(),
        host_panicking_state("state-decode")
    );
    DECODE_PANIC_ARMED.store(false, Ordering::Release);
    let load_cause = unwrap_proj_err(
        startup_err(load_res),
        "PanickingStateProjector",
        "state-decode",
    );
    assert!(
        load_cause
            .to_string()
            .contains("simulated state decode panic")
    );

    let batch_store = Store::new(InMemoryStore::new());
    let batch_h = ProjectionHosting::new(pname("batch-prefix"), SINGLE, PanickingStateProjector);
    let Reading {
        app: batch_app,
        proj: batch_proj,
    } = run_app!(batch_store.clone(), batch_h);
    append_order_raw(&batch_store, b"batch-good", 60).await;
    append_raw(&batch_store, b"batch-corrupt", "OrderPlaced", b"{bad").await;
    await_ready!(batch_proj.status() == ProjectionStatus::Failed);
    assert_eq!(batch_proj.state().cents, 60);
    assert_eq!(batch_proj.folded_count(), 1);
    assert!(
        batch_proj
            .failure()
            .expect("decode cause")
            .is::<serde_json::Error>()
    );
    within(batch_app.shutdown())
        .await
        .expect("decode failure keeps shutdown clean");
}
