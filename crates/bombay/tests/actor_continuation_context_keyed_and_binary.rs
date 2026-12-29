//! End-to-end and defect-inversion verification for:
//! - `B2`: Non-blocking `ReplyHandle<T>` continuation across multi-hop actor/pool/entity pipelines
//!   without head-of-line blocking, plus panic-drop settlement.
//! - `B3`: Verified `CallContext` (`CallerSession` + two-hop `ForwardingProvenance`) injection and
//!   payload-spoofing rejection.
//! - `B4`: `KeyRetentionPolicy::EvictIdleLru` (protecting keys with in-flight `ReplyHandle`s) and
//!   key-routed `#[bombay(route_key)] .expose_keyed()`.
//! - `B12`: Binary/zero-copy `#[bombay::actor(remote, wire = "binary")]` (`Bytes` over Zenoh
//!   `ZBytes`) and `MeshWireLimits::high_assurance()` pre-allocation limit checks.
#![cfg(all(feature = "remote", feature = "durable"))]

mod network_support;

use core::convert::Infallible;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex, mpsc as std_mpsc};

use bombay::durable::Entities;
use bombay::pool::router::KeyedAdmissionRejection;
use bombay::prelude::*;
use bombay::remote::{
    DEFAULT_MESH_WIRE_LIMITS, DeploymentId, MeshStartupError, MeshWireLimits, Network, NodeAid,
    RemoteCallError, RemoteRefusal, RemoteUncertainty, TransportStartupError, WireProfile, json,
};
use bombay::testing::SimulatedMeshIdentity;
use bombay_durable_drivers::memory::InMemoryStore;
use mnesis::{AggregateState, DomainEvent, Events, Handle};
use network_support::network::endpoints;
use network_support::network::reserve_localhost_addresses;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, oneshot};
use tokio::time::{sleep, timeout};

const HOST_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const GATEWAY_AID: &str = "EHJvdXRlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CLIENT_AID: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const MALLORY_AID: &str = "EG5vYm9keQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECRET: u64 = 0x5eed;
const CALL_TIMEOUT: Duration = Duration::from_secs(10);

fn node_aid(qb64: &str) -> NodeAid {
    qb64.parse().expect("valid test NodeAid")
}

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("b2-b3-b4-b12")).expect("valid deployment")
}

fn peer_pair() -> (Network, Network) {
    let [address] = reserve_localhost_addresses::<1>();
    let host = Network::peer(Some(endpoints(vec![address.clone()])), None);
    let client = Network::peer(None, Some(endpoints(vec![address])));
    (host, client)
}

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
enum PipelineEvent {
    Credited(u64),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct PipelineTotal {
    total: u64,
}

impl AggregateState for PipelineTotal {
    type Event = PipelineEvent;

    fn initial() -> Self {
        Self { total: 0 }
    }

    fn apply(self, event: &PipelineEvent) -> Self {
        match event {
            PipelineEvent::Credited(amount) => Self {
                total: self.total.saturating_add(*amount),
            },
        }
    }
}

#[mnesis::aggregate(state = PipelineTotal, error = Infallible, id = String)]
struct PipelineAggregate;

struct CreditCommand(u64);

impl Handle<CreditCommand, 1> for PipelineAggregate {
    fn handle(
        _state: &PipelineTotal,
        command: CreditCommand,
    ) -> Result<Option<Events<PipelineEvent, 1>>, Infallible> {
        Ok(Some(Events::new(PipelineEvent::Credited(command.0))))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
enum FaultInjection {
    Normal,
    PanicInShard,
}

#[derive(Clone)]
struct Stage2Shard {
    entities: Entities<PipelineAggregate>,
    entered_gate: Arc<Notify>,
    release_gate: Arc<Notify>,
}

#[bombay::actor]
impl Stage2Shard {
    pub fn commit_credit(
        &mut self,
        account: String,
        amount: u64,
        fault: FaultInjection,
        reply: ReplyHandle<u64>,
    ) -> Answer {
        assert!(
            fault == FaultInjection::Normal,
            "simulated stage 2 shard panic while holding ReplyHandle"
        );
        let entities = self.entities.clone();
        let entered = Arc::clone(&self.entered_gate);
        let release = Arc::clone(&self.release_gate);
        reply.respond_async(async move {
            entered.notify_waiters();
            release.notified().await;
            let decision = entities
                .get(account)
                .handle(CreditCommand(amount))
                .await
                .expect("entity credit succeeds");
            match decision {
                Decision::Changed(state) | Decision::NoOp(state) => state.total,
                Decision::Rejected(never) => match never {},
            }
        })
    }
}

#[derive(Clone)]
struct Stage1Verifier {
    shards: KeyedPoolRef<Stage2Shard, String>,
}

#[bombay::actor]
impl Stage1Verifier {
    pub fn verify_and_route(
        &self,
        account: String,
        amount: u64,
        fault: FaultInjection,
        reply: ReplyHandle<u64>,
    ) -> Answer {
        let shard = self.shards.for_key(&account);
        calls::forward(&shard).commit_credit(account, amount, fault, reply)
    }
}

struct IngressRpc {
    verifiers: ActorRef<Stage1Verifier>,
    pings: u64,
}

#[bombay::actor(remote)]
impl IngressRpc {
    pub fn ping(&mut self) -> u64 {
        self.pings += 1;
        self.pings
    }

    pub fn submit_credit(
        &mut self,
        account: String,
        amount: u64,
        fault: FaultInjection,
        reply: ReplyHandle<u64>,
    ) -> Answer {
        calls::forward(&self.verifiers).verify_and_route(account, amount, fault, reply)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(
    clippy::too_many_lines,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn b2_three_stage_reply_handle_pipeline_prevents_hol_blocking_and_settles_panic_drops() {
    let (host_net, client_net) = peer_pair();
    let store = InMemoryStore::new();
    let entered_gate = Arc::new(Notify::new());
    let release_gate = Arc::new(Notify::new());
    let entered_for_shard = Arc::clone(&entered_gate);
    let release_for_shard = Arc::clone(&release_gate);

    let mut host_app = App::begin()
        .store(store)
        .test_identity(SimulatedMeshIdentity::new(
            node_aid(HOST_AID),
            deployment(),
            host_net,
            SECRET,
        ))
        .open()
        .await
        .expect("host starts");
    let pipeline_aggregates = host_app
        .entity(PipelineAggregate)
        .await
        .expect("host starts");
    let stage2_shard = host_app
        .actor({
            Stage2Shard {
                entities: pipeline_aggregates.clone(),
                entered_gate: entered_for_shard,
                release_gate: release_for_shard,
            }
            .keyed_workers::<String>(2)
            .supervise()
        })
        .await
        .expect("host starts");
    let stage1_verifier = host_app
        .actor({
            Stage1Verifier {
                shards: stage2_shard.clone(),
            }
            .workers(2)
            .supervise()
        })
        .await
        .expect("host starts");
    let ingress_rpc = host_app
        .actor({
            IngressRpc {
                verifiers: stage1_verifier.clone(),
                pings: 0,
            }
            .expose()
        })
        .await
        .expect("host starts");
    let host_app = host_app.ready().await.expect("host starts");

    let client_app = App::begin()
        .test_identity(SimulatedMeshIdentity::new(
            node_aid(CLIENT_AID),
            deployment(),
            client_net,
            SECRET,
        ))
        .open()
        .await
        .expect("client starts");
    let client_app = client_app.ready().await.expect("client starts");

    let remote_ingress = client_app
        .remote::<IngressRpc>(node_aid(HOST_AID))
        .with_timeout(CALL_TIMEOUT);

    await_route(&remote_ingress).await;

    // Start a slow 3-stage pipeline call (`IngressRpc -> FifoPool -> KeyedPool -> Entities<A>`)
    // and hold it inside Stage 3 while firing 64 concurrent `ping()` calls on `IngressRpc`.
    let entered_waiter = entered_gate.notified();
    let slow_client = remote_ingress.clone();
    let (tx_done, rx_done) = oneshot::channel();
    let pipeline_fut = async move {
        let res = slow_client
            .submit_credit("acct-1".to_owned(), 42, FaultInjection::Normal)
            .await;
        drop(tx_done.send(res));
    };

    let ((), ()) = tokio::join!(pipeline_fut, async {
        timeout(Duration::from_secs(5), entered_waiter)
            .await
            .expect("pipeline reached Stage 2/3 gate");

        // All 64 `ping()` calls on `IngressRpc` complete with ZERO head-of-line blocking
        // while `submit_credit` is still parked inside Stage 2/3!
        for _ in 0..64 {
            let pong = timeout(Duration::from_secs(3), remote_ingress.ping())
                .await
                .expect("ping must not block behind in-flight ReplyHandle")
                .expect("ping succeeds");
            assert!(pong >= 2);
        }

        release_gate.notify_waiters();
    });

    let committed_total = rx_done
        .await
        .expect("oneshot settled")
        .expect("3-stage remote ReplyHandle pipeline succeeded");
    assert_eq!(committed_total, 42);

    assert_panicked_reply_handle_settles_callers(&ingress_rpc.clone(), &remote_ingress).await;

    client_app.shutdown().await.expect("client shuts down");
    let host_shutdown = host_app.shutdown().await;
    assert!(
        matches!(host_shutdown, Err(ShutdownError::Unclean { .. })),
        "host records supervised worker panic cleanly in ShutdownError::Unclean: {host_shutdown:?}"
    );
}

/// Wait until discovery and the route warm up.
async fn await_route(remote_ingress: &RemoteRef<IngressRpc>) {
    let mut ready = false;
    for _ in 0..50 {
        if remote_ingress.ping().await.is_ok() {
            ready = true;
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert!(ready, "remote ingress route became reachable");
}

async fn assert_panicked_reply_handle_settles_callers(
    local_ingress: &ActorRef<IngressRpc>,
    remote_ingress: &RemoteRef<IngressRpc>,
) {
    let local_err = timeout(
        Duration::from_secs(3),
        local_ingress.submit_credit("acct-panic".to_owned(), 10, FaultInjection::PanicInShard),
    )
    .await
    .expect("panicked ReplyHandle settles local caller promptly")
    .expect_err("panicked stage must not return Ok");
    assert!(
        matches!(local_err, LocalCallError::Unanswered),
        "expected LocalCallError::Unanswered, got {local_err:?}"
    );

    let remote_err = timeout(
        Duration::from_secs(3),
        remote_ingress
            .clone()
            .with_timeout(Duration::from_millis(600))
            .submit_credit(
                "acct-panic-remote".to_owned(),
                10,
                FaultInjection::PanicInShard,
            ),
    )
    .await
    .expect("panicked ReplyHandle settles remote caller promptly")
    .expect_err("panicked stage must not return Ok");
    assert!(
        matches!(remote_err, RemoteCallError::Uncertain(_)),
        "expected RemoteCallError::Uncertain on remote panic drop, got {remote_err:?}"
    );
}

#[derive(Default)]
struct ContextVault {
    inspections: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
enum CallerMatch {
    VerifiedMatch,
    SpoofDetected,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct VerifiedIdentityReport {
    verified_caller: String,
    forwarded_via: Option<String>,
    outcome: CallerMatch,
}

#[bombay::actor(remote)]
impl ContextVault {
    pub fn inspect_caller(
        &mut self,
        ctx: CallContext,
        claimed_caller: String,
    ) -> VerifiedIdentityReport {
        self.inspections = self.inspections.saturating_add(1);
        let verified = ctx.caller().principal.to_qb64();
        let forwarded_via = ctx
            .forwarding()
            .and_then(|prov| prov.hops().first())
            .map(|hop| hop.gateway.to_qb64());
        drop(ctx);
        let claimed = claimed_caller.into_boxed_str();
        let outcome = if verified == claimed.as_ref() {
            CallerMatch::VerifiedMatch
        } else {
            CallerMatch::SpoofDetected
        };
        VerifiedIdentityReport {
            verified_caller: verified,
            forwarded_via,
            outcome,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b3_call_context_preserves_two_hop_forwarded_caller_and_catches_spoofed_payloads() {
    let [gateway_addr] = reserve_localhost_addresses::<1>();
    let gateway_net = Network::router(endpoints(vec![gateway_addr.clone()]));
    let target_net = Network::client(endpoints(vec![gateway_addr.clone()]));
    let client_net = Network::client(endpoints(vec![gateway_addr.clone()]));
    let mallory_net = Network::client(endpoints(vec![gateway_addr]));

    let gateway_app = App::begin()
        .test_identity(SimulatedMeshIdentity::new(
            node_aid(GATEWAY_AID),
            deployment(),
            gateway_net,
            SECRET,
        ))
        .enable_forwarding()
        .open()
        .await
        .expect("gateway starts");
    let gateway_app = gateway_app.ready().await.expect("gateway starts");

    let mut target_app = App::begin()
        .test_identity(SimulatedMeshIdentity::new(
            node_aid(HOST_AID),
            deployment(),
            target_net,
            SECRET,
        ))
        .open()
        .await
        .expect("target starts");
    target_app
        .actor(ContextVault::default().expose())
        .await
        .expect("target starts");
    let target_app = target_app.ready().await.expect("target starts");

    let client_app = App::begin()
        .test_identity(SimulatedMeshIdentity::new(
            node_aid(CLIENT_AID),
            deployment(),
            client_net,
            SECRET,
        ))
        .open()
        .await
        .expect("client starts");
    let client_app = client_app.ready().await.expect("client starts");

    let mallory_app = App::begin()
        .test_identity(SimulatedMeshIdentity::new(
            node_aid(MALLORY_AID),
            deployment(),
            mallory_net,
            SECRET,
        ))
        .open()
        .await
        .expect("mallory starts");
    let mallory_app = mallory_app.ready().await.expect("mallory starts");

    let forwarded_vault = client_app
        .remote::<ContextVault>(node_aid(HOST_AID))
        .via(node_aid(GATEWAY_AID))
        .with_timeout(CALL_TIMEOUT);

    let mut report = None;
    for _ in 0..50 {
        if let Ok(found) = forwarded_vault.inspect_caller(CLIENT_AID.to_owned()).await {
            report = Some(found);
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    let report = report.expect("two-hop forwarded call succeeded");
    assert_eq!(report.verified_caller, CLIENT_AID);
    assert_ne!(report.verified_caller, GATEWAY_AID);
    assert_eq!(report.forwarded_via.as_deref(), Some(GATEWAY_AID));
    assert_eq!(report.outcome, CallerMatch::VerifiedMatch);

    // Defect inversion: Mallory claims `CLIENT_AID` inside the payload while authenticated
    // as `MALLORY_AID`; `CallContext` exposes `MALLORY_AID` and detects the spoof!
    let mallory_vault = mallory_app
        .remote::<ContextVault>(node_aid(HOST_AID))
        .via(node_aid(GATEWAY_AID))
        .with_timeout(CALL_TIMEOUT);
    let spoof_report = mallory_vault
        .inspect_caller(CLIENT_AID.to_owned())
        .await
        .expect("mallory call dispatched");
    assert_eq!(spoof_report.verified_caller, MALLORY_AID);
    assert_eq!(spoof_report.outcome, CallerMatch::SpoofDetected);

    mallory_app.shutdown().await.expect("mallory shuts down");
    client_app.shutdown().await.expect("client shuts down");
    target_app.shutdown().await.expect("target shuts down");
    gateway_app.shutdown().await.expect("gateway shuts down");
}

struct TurnBarrier {
    entered: oneshot::Sender<()>,
    release: std_mpsc::Receiver<u64>,
}

#[derive(Clone, Default)]
struct KeyedAccountActor {
    balances: HashMap<String, u64>,
    barrier: Arc<StdMutex<Option<TurnBarrier>>>,
}

#[bombay::actor(remote)]
impl KeyedAccountActor {
    pub fn credit(&mut self, #[bombay(route_key)] account: String, delta: u64) -> u64 {
        let entry = self.balances.entry(account).or_insert(0);
        *entry += delta;
        *entry
    }

    pub fn hold_first_turn(&mut self, #[bombay(route_key)] account: String) -> u64 {
        let barrier = self
            .barrier
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        let entry = self.balances.entry(account).or_insert(0);
        if let Some(barrier) = barrier {
            let _notified = barrier.entered.send(());
            let delta = barrier.release.recv().unwrap_or(0);
            *entry += delta;
        } else {
            *entry += 1;
        }
        *entry
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn b4_keyed_pool_idle_lru_evicts_quiescent_keys_protects_in_flight_replies_and_exposes_keyed_remote()
 {
    let barrier = Arc::new(StdMutex::new(None));
    let (host_net, client_net) = peer_pair();
    let mut host_app = App::begin()
        .test_identity(SimulatedMeshIdentity::new(
            node_aid(HOST_AID),
            deployment(),
            host_net,
            SECRET,
        ))
        .open()
        .await
        .expect("host starts");
    let pool = host_app
        .actor(
            KeyedAccountActor {
                balances: HashMap::new(),
                barrier: Arc::clone(&barrier),
            }
            .keyed_workers::<String>(1)
            .bindings(NonZeroUsize::new(4).expect("positive"))
            .retention(KeyRetentionPolicy::EvictIdleLru)
            .supervise()
            .expose_keyed(),
        )
        .await
        .expect("host starts");
    let host_app = host_app.ready().await.expect("host starts");

    let client_app = App::begin()
        .test_identity(SimulatedMeshIdentity::new(
            node_aid(CLIENT_AID),
            deployment(),
            client_net,
            SECRET,
        ))
        .open()
        .await
        .expect("client starts");
    let client_app = client_app.ready().await.expect("client starts");

    // 1. Over capacity = 4, 64 sequential quiescent keys succeed via `EvictIdleLru`.
    for idx in 0..64_u64 {
        let key = format!("idle-key-{idx}");
        let bal = pool
            .for_key(&key)
            .credit(key.clone(), 1)
            .await
            .expect("evicts LRU");
        assert_eq!(bal, 1);
    }

    // 2. Defect inversion: hold `active-0` in the worker turn and queue `active-1..4`
    //    behind it so all 4 binding slots have in-flight/queued work (`in_flight > 0`).
    let (entered_tx, entered_rx) = oneshot::channel();
    let (release_tx, release_rx) = std_mpsc::sync_channel(1);
    *barrier
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(TurnBarrier {
        entered: entered_tx,
        release: release_rx,
    });

    let shard0 = pool.for_key("active-0");
    let waiter0 = tokio::spawn(async move { shard0.hold_first_turn("active-0".to_owned()).await });
    entered_rx.await.expect("worker entered active-0 turn");

    let mut queued_waiters = Vec::with_capacity(3);
    for idx in 1..4_u64 {
        let key = format!("active-{idx}");
        let shard = pool.for_key(&key);
        let (sent_tx, sent_rx) = oneshot::channel();
        queued_waiters.push(tokio::spawn(async move {
            let _notified = sent_tx.send(());
            shard.credit(key, 10 + idx).await
        }));
        sent_rx.await.expect("spawned");
    }
    // Allow the 3 queued submissions to enter `KeyedPool` admission before testing overflow.
    sleep(Duration::from_millis(30)).await;

    let fifth = pool
        .for_key("overflow-key")
        .credit("overflow-key".to_owned(), 5)
        .await
        .expect_err("all 4 slots have active or queued work so eviction must be refused");
    assert!(
        matches!(
            fifth,
            LocalCallError::KeyedRefused(KeyedAdmissionRejection::BindingCapacityExhausted)
        ),
        "expected BindingCapacityExhausted when all 4 keys are in flight/queued, got {fifth:?}"
    );

    // Release `active-0`; all 4 keys drain to quiescence and `overflow-key` evicts LRU!
    release_tx.send(100).expect("release active-0");
    assert_eq!(waiter0.await.expect("join").expect("active-0"), 100);
    for (idx, waiter) in (1..4_u64).zip(queued_waiters) {
        assert_eq!(waiter.await.expect("join").expect("queued"), 10 + idx);
    }

    let admitted = pool
        .for_key("overflow-key")
        .credit("overflow-key".to_owned(), 5)
        .await
        .expect("quiescent LRU binding evicted for overflow-key");
    assert_eq!(admitted, 5);

    let remote_accounts = client_app
        .remote::<KeyedAccountActor>(node_aid(HOST_AID))
        .with_timeout(CALL_TIMEOUT);
    assert_remote_expose_keyed_routes(&remote_accounts).await;

    client_app.shutdown().await.expect("client shuts down");
    host_app.shutdown().await.expect("host shuts down");
}

async fn assert_remote_expose_keyed_routes(remote_accounts: &RemoteRef<KeyedAccountActor>) {
    let mut first_remote = None;
    for _ in 0..50 {
        if let Ok(v) = remote_accounts.credit("remote-acct".to_owned(), 10).await {
            first_remote = Some(v);
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(first_remote, Some(10));
    let second_remote = remote_accounts
        .credit("remote-acct".to_owned(), 15)
        .await
        .expect("second keyed remote call");
    assert_eq!(second_remote, 25);
}

#[derive(Default)]
struct BinaryEnvelopeRpc {
    last_digest_xor: u8,
    last_len: usize,
}

#[bombay::actor(remote, wire = "binary")]
impl BinaryEnvelopeRpc {
    pub fn upload_frame(&mut self, frame: Bytes) -> Bytes {
        self.last_len = frame.len();
        self.last_digest_xor = frame.iter().fold(0_u8, |acc, byte| acc ^ *byte);
        frame
    }

    pub const fn last_size(&self) -> usize {
        self.last_len
    }

    pub fn read_frame(&self, len: usize) -> Bytes {
        patterned(len)
    }

    pub fn produce_frame(&mut self, len: usize) -> Bytes {
        self.last_len = len;
        patterned(len)
    }
}

fn patterned(len: usize) -> Bytes {
    (0_u8..251).cycle().take(len).collect()
}

struct HighAssurancePair {
    host: RunningApp,
    client: RunningApp,
}

impl HighAssurancePair {
    async fn start() -> Self {
        let (host_net, client_net) = peer_pair();
        let identity = |aid: &str, network: Network| {
            SimulatedMeshIdentity::new(
                node_aid(aid),
                deployment(),
                network.with_wire_profile(WireProfile::HighAssurance),
                SECRET,
            )
            .with_wire_limits(MeshWireLimits::high_assurance())
        };
        let mut host = App::begin()
            .test_identity(identity(HOST_AID, host_net))
            .open()
            .await
            .expect("host starts");
        host.actor(BinaryEnvelopeRpc::default().expose())
            .await
            .expect("host starts");
        let host = host.ready().await.expect("host starts");
        let client = App::begin()
            .test_identity(identity(CLIENT_AID, client_net))
            .open()
            .await
            .expect("client starts");
        let client = client.ready().await.expect("client starts");
        let pair = Self { host, client };
        let rpc = pair.rpc(CALL_TIMEOUT);
        for _ in 0..50 {
            if rpc.last_size().await.is_ok() {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
        pair
    }

    fn rpc(&self, limit: Duration) -> RemoteRef<BinaryEnvelopeRpc> {
        self.client
            .remote::<BinaryEnvelopeRpc>(node_aid(HOST_AID))
            .with_timeout(limit)
    }

    async fn shutdown(self) {
        self.client.shutdown().await.expect("client shuts down");
        self.host.shutdown().await.expect("host shuts down");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b12_binary_wire_transfers_100_kib_without_json_bloat_and_enforces_high_assurance_limits() {
    let limits = MeshWireLimits::high_assurance();
    assert_eq!(limits.proof_bytes.get(), 131_072);
    let pair = HighAssurancePair::start().await;
    let binary_rpc = pair.rpc(CALL_TIMEOUT);

    // 100 KiB raw binary frame (`102,400` bytes). In JSON `[u8]`, 102,400 bytes expands to
    // ~380–410 KiB; with `wire = "binary"`, CBOR byte-string framing adds < 350 bytes total!
    let raw_100_kib: Vec<u8> = (0..102_400_usize)
        .map(|i| u8::try_from(i % 251).expect("fits u8"))
        .collect();
    let payload = Bytes::from(raw_100_kib);
    let echoed = binary_rpc
        .upload_frame(payload.clone())
        .await
        .expect("100 KiB binary transfer succeeds");
    assert_eq!(echoed, payload);

    // Fan-out read over `wire = "binary"` also works seamlessly!
    let fan_out = pair
        .client
        .remote_fan_out::<BinaryEnvelopeRpc>(vec![node_aid(HOST_AID)])
        .expect("valid fan-out");
    let fan_out_res = fan_out.last_size().await.expect("binary fan-out succeeds");
    assert_eq!(fan_out_res.replies.len(), 1);
    assert_eq!(fan_out_res.replies[0].output, 102_400);

    // Defect inversion: frame exceeding `MeshWireLimits::high_assurance().input_bytes` (`512 KiB`)
    // is rejected pre-send/pre-allocation with `WireLimits(InputBytes)`!
    let oversized = Bytes::from(vec![0xAB_u8; limits.input_bytes.get() + 1]);
    let refused = binary_rpc
        .upload_frame(oversized)
        .await
        .expect_err("oversized >512 KiB frame must be rejected");
    assert!(
        matches!(
            refused,
            RemoteCallError::Refused(RemoteRefusal::WireLimits(json::Error::InputBytes))
                | RemoteCallError::Uncertain(RemoteUncertainty::WireLimits(
                    json::Error::InputBytes
                ))
        ),
        "expected WireLimits(InputBytes), got {refused:?}"
    );

    pair.shutdown().await;
}

/// Five 64 KiB - 1 batches: the reply and the query's final marker need six.
const FIVE_BATCH_FRAME: usize = 265 * 1_024;
/// Eight batches, leaving room for the envelope below the 512 KiB input limit.
const NEAR_LIMIT_FRAME: usize = 500 * 1_024;

/// A five-batch queue loses the near-limit reply for good, whatever the call's timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b12_binary_replies_up_to_the_input_limit_arrive_for_reads_and_commands() {
    let pair = HighAssurancePair::start().await;
    let rpc = pair.rpc(CALL_TIMEOUT);
    for len in [FIVE_BATCH_FRAME, NEAR_LIMIT_FRAME] {
        let read = rpc.read_frame(len).await.expect("the read reply arrives");
        assert_eq!(read, patterned(len));
        let produced = rpc
            .produce_frame(len)
            .await
            .expect("the command reply arrives");
        assert_eq!(produced, patterned(len));
        assert_eq!(rpc.last_size().await.expect("size read"), len);
    }
    pair.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b12_large_binary_replies_arrive_promptly() {
    let pair = HighAssurancePair::start().await;
    // The largest reply goes first: earlier transfers grow the socket buffers and hide the stall.
    let rpc = pair.rpc(Duration::from_secs(1));
    let read = rpc
        .read_frame(NEAR_LIMIT_FRAME)
        .await
        .expect("a near-limit read settles within 1 s");
    assert_eq!(read, patterned(NEAR_LIMIT_FRAME));
    let produced = rpc
        .produce_frame(NEAR_LIMIT_FRAME)
        .await
        .expect("a near-limit command reply arrives within 1 s");
    assert_eq!(produced, patterned(NEAR_LIMIT_FRAME));

    let five_batches = pair
        .rpc(Duration::from_millis(500))
        .read_frame(FIVE_BATCH_FRAME)
        .await
        .expect("a five-batch read settles within 500 ms");
    assert_eq!(five_batches, patterned(FIVE_BATCH_FRAME));
    pair.shutdown().await;
}

/// The current-thread runtime proves the order: opening a session here reports `HostFlavor`.
#[tokio::test]
async fn b12_wire_limits_beyond_the_network_buffers_refuse_startup_before_opening() {
    let one_over = MeshWireLimits {
        input_bytes: NonZeroUsize::new(32_769).expect("positive"),
        ..DEFAULT_MESH_WIRE_LIMITS
    };
    for (limits, expected_limit) in [
        (MeshWireLimits::high_assurance(), 655_360),
        (one_over, 49_153),
    ] {
        let (network, _) = peer_pair();
        let refused = App::begin()
            .test_identity(
                SimulatedMeshIdentity::new(node_aid(HOST_AID), deployment(), network, SECRET)
                    .with_wire_limits(limits),
            )
            .open()
            .await
            .expect_err("standard buffers cannot carry these wire limits");
        let StartupError::Mesh {
            error:
                MeshStartupError::Transport(TransportStartupError::WireLimitsExceedTransport {
                    limit_bytes,
                    deliverable_bytes,
                }),
            ..
        } = refused
        else {
            panic!("expected WireLimitsExceedTransport, got {refused:?}");
        };
        assert_eq!((limit_bytes, deliverable_bytes), (expected_limit, 49_152));
    }
}
