//! Layer 3 two-node mTLS Zenoh placement witnesses (`PLACE-02`, `PLACE-05`, `PLACE-06`,
//! `PLACE-07`, `PLACE-11`).
//!
//! Every node binds its real runtime session to one shared `InMemoryPlacementAuthority`
//! through `PlacedMeshIdentity`; startup, inbound admission and committed-reply sealing
//! require a live grant, and cached discovery never overrides the grant.
#![cfg(feature = "remote")]

mod network_support;

use core::fmt::Debug;
use core::future::ready;
use core::num::NonZeroU64;
use core::time::Duration;
use std::sync::{Arc, mpsc as std_mpsc};

use bombay::placement::{InMemoryPlacementAuthority, ReconcileOutcome, StaticMembership};
use bombay::ports::identity::{
    ActorName, DeploymentId, DiscoveryEpoch, NodeAid, PrincipalAid, ProtocolName, ScopedActorId,
    TenantId,
};
use bombay::ports::job::JobQueueName;
use bombay::ports::placement::{
    Affinity, Durability, FamilyPolicy, GrantAcquisitionMode, MemberEligibility,
    OwnedPlacementPolicy, Ownership, OwnershipEpoch, PlacementAuthorityPort, PlacementEpochFence,
    PlacementGrant, PlacementMode, PlacementScope, ReplicationMode, Resources,
};
use bombay::ports::topic::{
    TopicName, TopicPublisherConfig, TopicSequenceProvenance, TopicSubscriberConfig,
};
use bombay::prelude::*;
use bombay::remote::{
    AuthorizationRefusal, ControllerAuthorityFallback, ExpectedEpoch, InboundJobDelivery,
    JobDeliveryOutcome, JobResponder, MeshControl, MeshStartupError, MeshTopics, Network,
    PlacedMeshConfig, PlacedMeshControl, PlacedMeshControlError, PlacedMeshIdentity,
    PlacedProtocolBinding, PlacedSessionEnd, RemoteRefusal, RemoteUncertainty,
    ResponderGrantRefusal, StartupPlacementMode, TopicRecv, TopicSubscriberMatch,
};
use bombay::testing::SimulatedMeshIdentity;
use bombay::{RunningApp, StartupError};
use network_support::network::endpoints;
use network_support::network::reserve_listener;
use tokio::task::spawn_blocking;
use tokio::time::{sleep, timeout};

const NODE_A: &str = "EGhvc3QtYQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NODE_B: &str = "EGhvc3QtYgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const UNPLACED: &str = "EG5vYm9keQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const ROUTER: &str = "EHJvdXRlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const FRESH_CALLER: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const STALE_CALLER: &str = "DGNsaWVudGEAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const PLAIN_CALLER: &str = "DGNsaWVudGIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CONTROLLER: &str = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECRET: u64 = 0x5eed;
const LEASE_TERM: u64 = 1_000;
const BOUND: Duration = Duration::from_secs(60);
const UNANSWERED: Duration = Duration::from_millis(750);
const READY_POLL: Duration = Duration::from_millis(15);

type Placed = PlacedMeshIdentity<SimulatedMeshIdentity, InMemoryPlacementAuthority>;
type Control = PlacedMeshControl<InMemoryPlacementAuthority>;

/// Holds one `hold` call after it ran and before its reply is sealed.
struct HoldGate {
    entered: std_mpsc::SyncSender<()>,
    release: std_mpsc::Receiver<()>,
}

/// Counts every method execution so a refused call is provably never run.
#[derive(Default)]
struct Counter {
    executed: u64,
    gate: Option<HoldGate>,
}

#[bombay::actor(remote)]
impl Counter {
    fn increment(&mut self) -> Option<u64> {
        self.executed = self.executed.checked_add(1)?;
        Some(self.executed)
    }

    fn hold(&mut self) -> Option<u64> {
        self.executed = self.executed.checked_add(1)?;
        if let Some(gate) = self.gate.take() {
            let _entered = gate.entered.send(());
            let _released = gate.release.recv_timeout(BOUND);
        }
        Some(self.executed)
    }

    const fn value(&self) -> u64 {
        self.executed
    }
}

fn aid(qb64: &str) -> NodeAid {
    qb64.parse().expect("a valid test node AID")
}

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("remote-placement")).expect("a valid deployment")
}

fn protocol() -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from("Counter")).expect("a valid protocol")
}

fn epoch(value: u64) -> OwnershipEpoch {
    OwnershipEpoch::new(NonZeroU64::new(value).expect("a positive epoch"))
}

fn counter_scope() -> PlacementScope {
    PlacementScope {
        deployment: deployment(),
        tenant: TenantId::default(),
        actor: ScopedActorId {
            controller: CONTROLLER
                .parse::<PrincipalAid>()
                .expect("a valid controller AID"),
            name: ActorName::try_from(Box::<str>::from("Counter")).expect("a valid actor"),
        },
    }
}

fn counter_binding() -> PlacedProtocolBinding {
    let resources = Resources {
        cpu_millis: 100,
        memory_bytes: 1_024,
    };
    PlacedProtocolBinding {
        protocol: protocol(),
        scope: counter_scope(),
        policy: OwnedPlacementPolicy {
            mode: PlacementMode::Automatic,
            family: FamilyPolicy {
                protocol: protocol(),
                durability: Durability::Durable,
                resources,
                lease_term: NonZeroU64::new(LEASE_TERM).expect("a positive lease term"),
                replication: ReplicationMode::SingleWriter,
            },
            affinity: Affinity::default(),
        },
        acquisition_mode: GrantAcquisitionMode::Acquire,
        candidate_durability: Durability::Durable,
        candidate_resources: resources,
    }
}

/// One authority whose node-level membership admits hosts A and B under any runtime session.
fn open_authority() -> Arc<InMemoryPlacementAuthority> {
    let membership = StaticMembership::standard();
    for node in [NODE_A, NODE_B] {
        membership
            .set_node_member(deployment(), aid(node), MemberEligibility::Eligible)
            .expect("membership capacity");
    }
    Arc::new(InMemoryPlacementAuthority::standard(membership))
}

fn client_network(router: &str) -> Network {
    Network::client(endpoints(vec![router.to_owned()]))
}

fn simulated(node: &str, network: Network) -> SimulatedMeshIdentity {
    SimulatedMeshIdentity::new(aid(node), deployment(), network, SECRET)
}

fn placed(
    inner: SimulatedMeshIdentity,
    authority: &Arc<InMemoryPlacementAuthority>,
    mode: StartupPlacementMode,
) -> Placed {
    PlacedMeshIdentity::new(
        inner,
        Arc::clone(authority),
        PlacedMeshConfig::standard()
            .with_binding(counter_binding())
            .with_startup_mode(mode)
            .with_controller_fallback(ControllerAuthorityFallback::ExplicitTestRevision(0)),
    )
}

async fn start_router() -> (RunningApp, String) {
    let reserved = reserve_listener();
    let address = format!(
        "localhost:{}",
        reserved.local_addr().expect("the port is bound").port()
    );
    drop(reserved);
    let router = App::begin()
        .test_identity(simulated(
            ROUTER,
            Network::router(endpoints(vec![address.clone()])),
        ))
        .open()
        .await
        .expect("the router starts");
    let router = router.ready().await.expect("the router starts");
    (router, address)
}

/// A running node, the counter it exposes and its mesh handles.
struct CounterHost<Id: MeshIdentity> {
    app: RunningApp,
    counter: ActorRef<Counter>,
    mesh: MeshControl<Id>,
    topics: MeshTopics<Id>,
}

async fn start_placed_host(
    node: &str,
    router: &str,
    authority: &Arc<InMemoryPlacementAuthority>,
    mode: StartupPlacementMode,
    counter: Counter,
) -> (CounterHost<Placed>, Control) {
    let identity = placed(simulated(node, client_network(router)), authority, mode);
    let control = identity.control();
    let mut host = App::begin()
        .test_identity(identity)
        .open()
        .await
        .expect("the placed host starts");
    let counter = host
        .actor(counter.expose())
        .await
        .expect("the placed host starts");
    let (mesh, topics) = (host.mesh_control(), host.topics());
    let app = host.ready().await.expect("the placed host starts");
    let host = CounterHost {
        app,
        counter,
        mesh,
        topics,
    };
    (host, control)
}

async fn start_placed_caller(
    node: &str,
    router: &str,
    authority: &Arc<InMemoryPlacementAuthority>,
) -> (RunningApp, Control) {
    let identity = placed(
        simulated(node, client_network(router)),
        authority,
        StartupPlacementMode::AcquireOnStart,
    );
    let control = identity.control();
    let caller = App::begin()
        .test_identity(identity)
        .open()
        .await
        .expect("the placed caller starts");
    let caller = caller.ready().await.expect("the placed caller starts");
    (caller, control)
}

async fn start_plain_caller(router: &str) -> RunningApp {
    let app = App::begin()
        .test_identity(simulated(PLAIN_CALLER, client_network(router)))
        .open()
        .await
        .expect("the plain caller starts");
    app.ready().await.expect("the plain caller starts")
}

async fn start_plain_host(node: &str, router: &str) -> CounterHost<SimulatedMeshIdentity> {
    let mut app = App::begin()
        .test_identity(simulated(node, client_network(router)))
        .open()
        .await
        .expect("the unplaced host starts");
    let counter = app
        .actor(Counter::default().expose())
        .await
        .expect("the unplaced host starts");
    let (mesh, topics) = (app.mesh_control(), app.topics());
    let app = app.ready().await.expect("the unplaced host starts");
    CounterHost {
        app,
        counter,
        mesh,
        topics,
    }
}

/// Poll until Zenoh has propagated the host's routes and the counter answers `expected`.
async fn await_ready(counter: &RemoteRef<Counter>, expected: u64) {
    let probe = counter.clone().with_timeout(UNANSWERED);
    loop {
        match probe.value().await {
            Ok(value) => {
                assert_eq!(value, expected);
                return;
            }
            Err(
                RemoteCallError::Refused(RemoteRefusal::Unreachable)
                | RemoteCallError::Uncertain(
                    RemoteUncertainty::NoReply | RemoteUncertainty::Transport,
                ),
            ) => sleep(READY_POLL).await,
            Err(other) => panic!("unexpected readiness outcome: {other:?}"),
        }
    }
}

/// The number of methods the host's counter has executed, read locally.
async fn executed<Id: MeshIdentity>(host: &CounterHost<Id>) -> u64 {
    host.counter.value().await.expect("a local counter read")
}

async fn sync_peer(control: &Control) {
    let read = control
        .sync_peer_grant(&counter_scope())
        .await
        .expect("the authority observes the scope");
    assert_eq!(read.row().map(|row| &row.scope), Some(&counter_scope()));
}

fn local_grant(control: &Control) -> PlacementGrant {
    control
        .active_grants()
        .and_then(|table| table.live_grant(&counter_scope()))
        .expect("a live local grant")
}

/// The exact responder refusal the host's own active grant table yields for `fence` now.
fn host_refusal(
    control: &Control,
    authority: &InMemoryPlacementAuthority,
    fence: PlacementEpochFence,
) -> ResponderGrantRefusal {
    let refused = control
        .active_grants()
        .expect("a bound active grant table")
        .check_live(&counter_scope(), authority.clock_now(), fence)
        .expect_err("the host table refuses admission");
    ResponderGrantRefusal::from(refused)
}

async fn observed_ownership(authority: &InMemoryPlacementAuthority) -> Ownership {
    authority
        .observe(&counter_scope())
        .await
        .expect("the authority observes the scope")
        .row()
        .map(|row| row.ownership.clone())
        .expect("an authority row")
}

/// An ended session refuses `acquire_local_grant` with `end` and leaves `authority` at `ownership`.
async fn assert_acquire_fenced(
    control: &Control,
    authority: &InMemoryPlacementAuthority,
    end: PlacedSessionEnd,
    ownership: Ownership,
    label: &str,
) {
    let outcome = control
        .acquire_local_grant(&protocol(), GrantAcquisitionMode::Acquire)
        .await;
    assert!(
        matches!(&outcome, Err(PlacedMeshControlError::SessionEnded(ended)) if *ended == end),
        "{label}: expected SessionEnded({end:?}), got {outcome:?}"
    );
    assert_eq!(observed_ownership(authority).await, ownership, "{label}");
}

fn assert_never_answered<T: Debug>(outcome: &Result<T, RemoteCallError>, label: &str) {
    assert!(
        matches!(
            outcome,
            Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply))
        ),
        "{label}: a host that refuses admission drops the request unanswered: {outcome:?}"
    );
}

fn assert_refused_pre_send<T: Debug>(
    outcome: &Result<T, RemoteCallError>,
    expected: ResponderGrantRefusal,
    label: &str,
) {
    assert!(
        matches!(
            outcome,
            Err(RemoteCallError::Refused(RemoteRefusal::ResponderGrant(refusal)))
                if *refusal == expected
        ),
        "{label}: expected Refused(ResponderGrant({expected:?})), got {outcome:?}"
    );
}

/// An app dropped without `shutdown` is fenced at once, while a remote reference still
/// holds its mesh and identity.
async fn assert_dropped_app_is_fenced(address: &str, authority: &Arc<InMemoryPlacementAuthority>) {
    let (dropped, dropped_control) = start_placed_host(
        NODE_B,
        address,
        authority,
        StartupPlacementMode::Standby,
        Counter::default(),
    )
    .await;
    let outliving = dropped.app.remote::<Counter>(aid(NODE_A));
    drop(dropped);
    assert_acquire_fenced(
        &dropped_control,
        authority,
        PlacedSessionEnd::Closed,
        Ownership::Vacant(epoch(1)),
        "dropped app",
    )
    .await;
    drop(outliving);
}

// ---------------------------------------------------------------------------
// Witness 1 (`PLACE-05`): grant-gated startup.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn require_live_grant_refuses_startup_and_acquire_on_start_binds_the_real_runtime() {
    timeout(
        BOUND,
        Box::pin(async {
            let (router, address) = start_router().await;
            let authority = open_authority();

            let refused_identity = placed(
                simulated(NODE_A, client_network(&address)),
                &authority,
                StartupPlacementMode::RequireLiveGrant,
            );
            let refused_control = refused_identity.control();
            let mut app = App::begin()
                .test_identity(refused_identity)
                .open()
                .await
                .expect("the session opens");
            app.actor(Counter::default().expose())
                .await
                .expect("the counter starts");
            let refused = app.ready().await;
            let Err(StartupError::Mesh { error, started }) = refused else {
                panic!("a node without a live grant must not start");
            };
            assert!(
                matches!(
                    error,
                    MeshStartupError::AdvertisementDenied(AuthorizationRefusal::Hosting)
                ),
                "expected AdvertisementDenied(Hosting), got {error:?}"
            );
            assert_eq!(started.actors().len(), 1);
            assert_eq!(observed_ownership(&authority).await, Ownership::Unassigned);
            // The refused publish abandons the session before startup closes it; the first end wins.
            assert_acquire_fenced(
                &refused_control,
                &authority,
                PlacedSessionEnd::Abandoned,
                Ownership::Unassigned,
                "refused start",
            )
            .await;

            let (host, control) = start_placed_host(
                NODE_A,
                &address,
                &authority,
                StartupPlacementMode::AcquireOnStart,
                Counter::default(),
            )
            .await;
            let holder = control
                .local_holder()
                .expect("the session bound its holder");
            assert_eq!(holder.node, aid(NODE_A));
            let grant = local_grant(&control);
            assert_eq!(grant.claim().holder, holder);
            assert_eq!(grant.claim().epoch, epoch(1));
            let Ownership::Held(lease) = observed_ownership(&authority).await else {
                panic!("the authority must record the startup lease");
            };
            assert_eq!(lease.holder(), &holder);
            assert_eq!(lease.epoch(), epoch(1));

            // The caller's responder authority names the grant's runtime; the call only passes
            // `HostingGrant::authorize` because it equals the runtime host A advertised from its
            // real Zenoh session.
            let (caller, caller_control) =
                start_placed_caller(FRESH_CALLER, &address, &authority).await;
            sync_peer(&caller_control).await;
            let counter = caller.remote::<Counter>(aid(NODE_A));
            await_ready(&counter, 0).await;
            assert_eq!(counter.increment().await.expect("a granted call"), Some(1));
            assert_eq!(executed(&host).await, 1);

            caller.shutdown().await.expect("the caller retires");
            // A remote reference keeps host A's identity alive past shutdown, so the identity's own
            // `Drop` cannot mask a missing `MeshNode` fence (the close calls or its `Drop`).
            let outliving_a = host.app.remote::<Counter>(aid(NODE_B));
            host.app.shutdown().await.expect("host A retires");
            assert_eq!(
                control
                    .release_local_grant(&counter_scope())
                    .await
                    .expect("a closed session hands off its grant"),
                epoch(1)
            );
            assert_eq!(
                observed_ownership(&authority).await,
                Ownership::Vacant(epoch(1))
            );
            assert_acquire_fenced(
                &control,
                &authority,
                PlacedSessionEnd::Closed,
                Ownership::Vacant(epoch(1)),
                "shutdown",
            )
            .await;
            drop(outliving_a);

            assert_dropped_app_is_fenced(&address, &authority).await;

            router.shutdown().await.expect("the router retires");
        }),
    )
    .await
    .expect("the startup witness finishes in bound");
}

// ---------------------------------------------------------------------------
// Witness 2 (`PLACE-02`, `PLACE-06`): live two-node supersession.
// ---------------------------------------------------------------------------

/// Host A acquired at startup, host B on standby, and a caller that synced A's grant.
struct Supersession {
    router: RunningApp,
    address: String,
    authority: Arc<InMemoryPlacementAuthority>,
    host_a: CounterHost<Placed>,
    control_a: Control,
    host_b: CounterHost<Placed>,
    control_b: Control,
    fresh: RunningApp,
    fresh_control: Control,
}

impl Supersession {
    async fn start(gate: Option<HoldGate>) -> Self {
        let (router, address) = start_router().await;
        let authority = open_authority();
        let (host_a, control_a) = start_placed_host(
            NODE_A,
            &address,
            &authority,
            StartupPlacementMode::AcquireOnStart,
            Counter { executed: 0, gate },
        )
        .await;
        let (host_b, control_b) = start_placed_host(
            NODE_B,
            &address,
            &authority,
            StartupPlacementMode::Standby,
            Counter::default(),
        )
        .await;
        assert_eq!(
            control_b
                .active_grants()
                .and_then(|table| table.live_grant(&counter_scope())),
            None,
            "a standby node holds no grant"
        );
        let (fresh, fresh_control) = start_placed_caller(FRESH_CALLER, &address, &authority).await;
        sync_peer(&fresh_control).await;
        await_ready(&fresh.remote::<Counter>(aid(NODE_A)), 0).await;
        Self {
            router,
            address,
            authority,
            host_a,
            control_a,
            host_b,
            control_b,
            fresh,
            fresh_control,
        }
    }

    /// Host B supersedes A's exact claim at the next epoch and republishes its discovery.
    async fn supersede_a_with_b(&self) -> PlacementGrant {
        let claim_a = local_grant(&self.control_a).into_claim();
        let grant_b = self
            .control_b
            .acquire_local_grant(
                &protocol(),
                GrantAcquisitionMode::Supersede {
                    expected: claim_a.clone(),
                },
            )
            .await
            .expect("host B supersedes host A");
        assert_eq!(grant_b.claim().epoch, epoch(2));
        assert_eq!(
            Some(&grant_b.claim().holder),
            self.control_b.local_holder().as_ref()
        );
        self.host_b
            .mesh
            .republish_discovery()
            .await
            .expect("host B republishes its granted protocol");
        grant_b
    }

    /// Host A reconciles the authority's view and evicts its superseded grant.
    async fn evict_a(&self) {
        let grant_a = local_grant(&self.control_a);
        assert_eq!(
            self.control_a
                .sync_local_grant(&counter_scope())
                .await
                .expect("host A reconciles"),
            ReconcileOutcome::Evicted(grant_a)
        );
    }

    async fn shutdown(self, callers: Vec<RunningApp>) {
        for caller in callers {
            caller.shutdown().await.expect("a caller retires");
        }
        self.fresh
            .shutdown()
            .await
            .expect("the fresh caller retires");
        self.host_b.app.shutdown().await.expect("host B retires");
        self.host_a.app.shutdown().await.expect("host A retires");
        self.router.shutdown().await.expect("the router retires");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_superseded_host_refuses_evicted_and_stale_epoch_admission_without_running() {
    timeout(
        BOUND,
        Box::pin(async {
            let cluster = Supersession::start(None).await;
            // The stale caller observes A's epoch 1 once and never again.
            let (stale, stale_control) =
                start_placed_caller(STALE_CALLER, &cluster.address, &cluster.authority).await;
            sync_peer(&stale_control).await;
            let stale_a = stale.remote::<Counter>(aid(NODE_A));
            await_ready(&stale_a, 0).await;
            assert_eq!(stale_a.increment().await.expect("an epoch 1 call"), Some(1));

            let grant_b = cluster.supersede_a_with_b().await;
            cluster.evict_a().await;
            assert_evicted_host_refuses(&cluster, &stale_a).await;
            assert_fresh_caller_follows_the_grant(&cluster, &grant_b).await;

            // A takes the scope back at epoch 3; the stale caller still presents epoch 1.
            let grant_a = cluster
                .control_a
                .acquire_local_grant(
                    &protocol(),
                    GrantAcquisitionMode::Supersede {
                        expected: grant_b.claim().clone(),
                    },
                )
                .await
                .expect("host A supersedes host B");
            assert_eq!(grant_a.claim().epoch, epoch(3));
            cluster
                .host_a
                .mesh
                .republish_discovery()
                .await
                .expect("host A republishes");
            let refused = stale_a.clone().with_timeout(UNANSWERED).increment().await;
            assert_never_answered(&refused, "a stale epoch 1 request at epoch 3");
            assert_eq!(executed(&cluster.host_a).await, 1);
            assert_eq!(
                host_refusal(
                    &cluster.control_a,
                    &cluster.authority,
                    PlacementEpochFence::Exact(epoch(1))
                ),
                ResponderGrantRefusal::EpochMismatch {
                    expected: ExpectedEpoch::Exact(epoch(1)),
                    offered: epoch(3),
                }
            );

            sync_peer(&cluster.fresh_control).await;
            let fresh_a = cluster.fresh.remote::<Counter>(aid(NODE_A));
            await_ready(&fresh_a, 1).await;
            assert_eq!(fresh_a.increment().await.expect("an epoch 3 call"), Some(2));
            cluster.shutdown(vec![stale]).await;
        }),
    )
    .await
    .expect("the supersession witness finishes in bound");
}

/// The evicted host A drops a request fenced at its former epoch without running it.
async fn assert_evicted_host_refuses(cluster: &Supersession, stale_a: &RemoteRef<Counter>) {
    let refused = stale_a.clone().with_timeout(UNANSWERED).increment().await;
    assert_never_answered(&refused, "an evicted host");
    assert_eq!(executed(&cluster.host_a).await, 1);
    assert_eq!(
        host_refusal(
            &cluster.control_a,
            &cluster.authority,
            PlacementEpochFence::Exact(epoch(1))
        ),
        ResponderGrantRefusal::UnauthorizedHost
    );
}

/// A caller that synced B's epoch 2 grant reaches B and refuses A's stale cached discovery.
async fn assert_fresh_caller_follows_the_grant(cluster: &Supersession, grant_b: &PlacementGrant) {
    sync_peer(&cluster.fresh_control).await;
    let fresh_b = cluster.fresh.remote::<Counter>(aid(NODE_B));
    await_ready(&fresh_b, 0).await;
    assert_eq!(fresh_b.increment().await.expect("an epoch 2 call"), Some(1));
    assert_eq!(executed(&cluster.host_b).await, 1);

    // A still advertises epoch 1: re-resolving after the stale-host invalidation finds the
    // same stale epoch, so the call is refused before anything is sent.
    let refused = cluster
        .fresh
        .remote::<Counter>(aid(NODE_A))
        .increment()
        .await;
    assert_refused_pre_send(
        &refused,
        ResponderGrantRefusal::EpochMismatch {
            expected: ExpectedEpoch::AtLeast(grant_b.claim().epoch),
            offered: epoch(1),
        },
        "A's stale cached discovery",
    );
    assert_eq!(executed(&cluster.host_a).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn advancing_the_authority_clock_expires_grants_at_caller_and_host() {
    timeout(
        BOUND,
        Box::pin(async {
            let cluster = Supersession::start(None).await;
            let fresh_a = cluster.fresh.remote::<Counter>(aid(NODE_A));
            assert_eq!(fresh_a.increment().await.expect("a live call"), Some(1));
            let plain = start_plain_caller(&cluster.address).await;
            let plain_a = plain.remote::<Counter>(aid(NODE_A));
            await_ready(&plain_a, 1).await;
            assert_eq!(
                plain_a.increment().await.expect("an unfenced call"),
                Some(2)
            );

            let grant_a = local_grant(&cluster.control_a);
            cluster
                .authority
                .advance_clock(grant_a.expires_at())
                .expect("the authority clock advances");

            // Nothing re-syncs: both sides read the advanced clock on their next check.
            let refused = fresh_a.increment().await;
            assert_refused_pre_send(
                &refused,
                ResponderGrantRefusal::GrantExpired,
                "an expired cached grant",
            );
            let dropped = plain_a.clone().with_timeout(UNANSWERED).increment().await;
            assert_never_answered(&dropped, "a host whose grant expired");
            assert_eq!(executed(&cluster.host_a).await, 2);
            assert_eq!(
                host_refusal(
                    &cluster.control_a,
                    &cluster.authority,
                    PlacementEpochFence::Any
                ),
                ResponderGrantRefusal::GrantExpired
            );

            plain.shutdown().await.expect("the plain caller retires");
            cluster.shutdown(Vec::new()).await;
        }),
    )
    .await
    .expect("the clock witness finishes in bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconciled_supersession_during_a_call_prevents_sealing_its_committed_reply() {
    timeout(
        BOUND,
        Box::pin(async {
            let (entered_tx, entered_rx) = std_mpsc::sync_channel(1);
            let (release_tx, release_rx) = std_mpsc::sync_channel(1);
            let cluster = Supersession::start(Some(HoldGate {
                entered: entered_tx,
                release: release_rx,
            }))
            .await;
            let fresh_a = cluster.fresh.remote::<Counter>(aid(NODE_A));
            let held = tokio::spawn(async move { fresh_a.hold().await });
            spawn_blocking(move || entered_rx.recv_timeout(BOUND))
                .await
                .expect("the entry wait joins")
                .expect("the held call runs on host A");

            let _grant_b = cluster.supersede_a_with_b().await;
            cluster.evict_a().await;
            release_tx.send(()).expect("the held call is released");

            let outcome = held.await.expect("the held call joins");
            assert_never_answered(&outcome, "a reply sealed after supersession");
            assert_eq!(
                executed(&cluster.host_a).await,
                1,
                "the call ran exactly once but its committed reply was never sealed"
            );
            cluster.shutdown(Vec::new()).await;
        }),
    )
    .await
    .expect("the mid-call witness finishes in bound");
}

// ---------------------------------------------------------------------------
// Witness 3 (`PLACE-11`): cached discovery never overrides the placement grant.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cached_discovery_never_overrides_the_grant_and_fails_closed_without_one() {
    timeout(BOUND, async {
        let (router, address) = start_router().await;
        let authority = open_authority();
        let (host_a, _control_a) = start_placed_host(
            NODE_A,
            &address,
            &authority,
            StartupPlacementMode::AcquireOnStart,
            Counter::default(),
        )
        .await;
        let unplaced = start_plain_host(UNPLACED, &address).await;
        let plain = start_plain_caller(&address).await;
        let (fresh, fresh_control) = start_placed_caller(FRESH_CALLER, &address, &authority).await;
        sync_peer(&fresh_control).await;
        let (unsynced, _unsynced_control) =
            start_placed_caller(STALE_CALLER, &address, &authority).await;

        // Both routes are live: a caller without placement reaches and runs either host.
        let plain_unplaced = plain.remote::<Counter>(aid(UNPLACED));
        await_ready(&plain_unplaced, 0).await;
        assert_eq!(
            plain_unplaced.increment().await.expect("a live route"),
            Some(1)
        );
        let plain_a = plain.remote::<Counter>(aid(NODE_A));
        await_ready(&plain_a, 0).await;
        assert_eq!(plain_a.increment().await.expect("a live route"), Some(1));

        // A node advertising the granted protocol without the grant is refused pre-send, even
        // after its cached entry is invalidated and re-resolved.
        let poisoned = fresh.remote::<Counter>(aid(UNPLACED)).increment().await;
        assert_refused_pre_send(
            &poisoned,
            ResponderGrantRefusal::UnauthorizedHost,
            "a host the grant does not name",
        );
        assert_eq!(executed(&unplaced).await, 1);

        // Without a cached authoritative observation the explicit-test caller fails closed
        // instead of falling back to volatile test authority.
        let ungranted = unsynced.remote::<Counter>(aid(NODE_A)).increment().await;
        assert_refused_pre_send(
            &ungranted,
            ResponderGrantRefusal::UnauthorizedHost,
            "no cached grant",
        );
        assert_eq!(executed(&host_a).await, 1);

        let granted = fresh.remote::<Counter>(aid(NODE_A));
        await_ready(&granted, 1).await;
        assert_eq!(
            granted.increment().await.expect("the grant's host"),
            Some(2)
        );

        unsynced
            .shutdown()
            .await
            .expect("the unsynced caller retires");
        fresh.shutdown().await.expect("the fresh caller retires");
        plain.shutdown().await.expect("the plain caller retires");
        unplaced
            .app
            .shutdown()
            .await
            .expect("the unplaced host retires");
        host_a.app.shutdown().await.expect("host A retires");
        router.shutdown().await.expect("the router retires");
    })
    .await
    .expect("the route cache witness finishes in bound");
}

// ---------------------------------------------------------------------------
// Witness 2b (card #904): a rising placement epoch never fences topic publications.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rising_placement_epoch_keeps_topic_publications_in_one_epoch() {
    timeout(
        BOUND,
        Box::pin(async {
            let cluster = Supersession::start(None).await;
            let topic = TopicName::try_from("placement/epochs").expect("a valid topic");
            let mut subscriber = cluster
                .host_b
                .topics
                .subscriber::<Counter, u64>(
                    &cluster.host_b.counter,
                    topic.clone(),
                    TopicSubscriberConfig::standard(),
                )
                .await
                .expect("host B subscribes");
            let publisher = cluster
                .host_a
                .topics
                .publisher::<Counter, u64>(
                    &cluster.host_a.counter,
                    topic,
                    TopicPublisherConfig::ephemeral(),
                )
                .await
                .expect("host A publishes");
            assert_eq!(
                publisher
                    .wait_for_subscribers(BOUND)
                    .await
                    .expect("a matching wait"),
                TopicSubscriberMatch::Matched
            );
            let before = publisher
                .publish(&1)
                .await
                .expect("a publication while placement is at epoch 1");

            let _grant_b = cluster.supersede_a_with_b().await;
            cluster.evict_a().await;
            assert_eq!(
                cluster
                    .control_a
                    .active_grants()
                    .and_then(|table| table.high_water_epoch()),
                Some(epoch(2)),
                "host A observed the higher placement epoch"
            );
            let after = publisher
                .publish(&2)
                .await
                .expect("a publication after placement rose to epoch 2");
            assert_eq!(
                (before.epoch, after.epoch),
                (DiscoveryEpoch::Volatile, DiscoveryEpoch::Volatile)
            );

            for (sequence, payload, provenance) in [
                (0, 1, TopicSequenceProvenance::Initial { sequence: 0 }),
                (1, 2, TopicSequenceProvenance::InOrder),
            ] {
                match subscriber.recv().await {
                    TopicRecv::Delivered(delivery) => {
                        assert_eq!(delivery.binding().sequence, sequence);
                        assert_eq!(delivery.binding().epoch, DiscoveryEpoch::Volatile);
                        assert_eq!(*delivery.payload(), payload);
                        assert_eq!(*delivery.provenance(), provenance);
                    }
                    other => panic!("expected delivery {sequence}, got {other:?}"),
                }
            }
            publisher.close().await.expect("the publisher closes");
            subscriber.close().await.expect("the subscriber closes");
            cluster.shutdown(Vec::new()).await;
        }),
    )
    .await
    .expect("the topic epoch witness finishes in bound");
}

// ---------------------------------------------------------------------------
// Witness 3b (`PLACE-05`, card #902): a job route is node-pinned, so a placed node
// exposes and withdraws it without a grant, and a lapsed actor grant never blocks it.
// ---------------------------------------------------------------------------

/// Answers every delivery `Uncertain`; the witness only exposes and advertises routes.
struct UnusedJobs;

impl JobResponder for UnusedJobs {
    fn deliver(
        &self,
        _delivery: InboundJobDelivery,
    ) -> impl Future<Output = JobDeliveryOutcome> + Send + '_ {
        ready(JobDeliveryOutcome::Uncertain)
    }
}

fn job_queue(name: &str) -> JobQueueName {
    JobQueueName::new(name).expect("a valid queue name")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_placed_node_exposes_job_routes_without_a_grant_and_past_a_lapsed_actor_grant() {
    timeout(BOUND, async {
        let (router, address) = start_router().await;
        let authority = open_authority();
        let (host, control) = start_placed_host(
            NODE_A,
            &address,
            &authority,
            StartupPlacementMode::Standby,
            Counter::default(),
        )
        .await;

        let ledger = host
            .mesh
            .expose_jobs(&job_queue("ledger"), UnusedJobs)
            .await
            .expect("a job route needs no grant");

        // The first grant raises the fenced discovery epoch before any republish.
        let grant = control
            .acquire_local_grant(&protocol(), GrantAcquisitionMode::Acquire)
            .await
            .expect("host A acquires the counter scope");
        assert_eq!(grant.claim().epoch, epoch(1));
        let audit = host
            .mesh
            .expose_jobs(&job_queue("audit"), UnusedJobs)
            .await
            .expect("a job route advertises at the newly fenced epoch");
        host.mesh
            .republish_discovery()
            .await
            .expect("host A republishes its granted protocol beside both job routes");
        audit
            .withdraw()
            .await
            .expect("a placed node withdraws a job route beside its granted protocol");

        // The lapsed counter grant drops the counter protocol instead of failing the job route.
        authority
            .advance_clock(grant.expires_at())
            .expect("the authority clock advances");
        let late = host
            .mesh
            .expose_jobs(&job_queue("late"), UnusedJobs)
            .await
            .expect("a lapsed actor grant never blocks a job route");
        late.withdraw()
            .await
            .expect("a lapsed actor grant never blocks a job withdrawal");
        ledger
            .withdraw()
            .await
            .expect("the first job route withdraws");

        host.app.shutdown().await.expect("host A retires");
        router.shutdown().await.expect("the router retires");
    })
    .await
    .expect("the job route witness finishes in bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_acquire_on_start_node_withdraws_and_exposes_job_routes_past_a_lapsed_grant() {
    timeout(BOUND, async {
        let (router, address) = start_router().await;
        let authority = open_authority();
        let (host, control) = start_placed_host(
            NODE_A,
            &address,
            &authority,
            StartupPlacementMode::AcquireOnStart,
            Counter::default(),
        )
        .await;
        let ledger = host
            .mesh
            .expose_jobs(&job_queue("ledger"), UnusedJobs)
            .await
            .expect("a job route advertises beside the granted counter protocol");

        authority
            .advance_clock(local_grant(&control).expires_at())
            .expect("the authority clock advances");
        ledger
            .withdraw()
            .await
            .expect("a lapsed counter grant never blocks a job withdrawal");
        let late = host
            .mesh
            .expose_jobs(&job_queue("late"), UnusedJobs)
            .await
            .expect("a lapsed counter grant never blocks a job route");
        late.withdraw().await.expect("the late job route withdraws");

        host.app.shutdown().await.expect("host A retires");
        router.shutdown().await.expect("the router retires");
    })
    .await
    .expect("the acquire-on-start job route witness finishes in bound");
}

/// An `AcquireOnStart` node refused by a later startup stage releases its grant, so another
/// host acquires the scope at once instead of waiting out the lease (card #903).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_startup_refused_after_acquire_on_start_releases_its_grant() {
    timeout(BOUND, async {
        let (router, address) = start_router().await;
        let authority = open_authority();

        let identity = placed(
            simulated(NODE_A, client_network(&address)).deny_advertisement(),
            &authority,
            StartupPlacementMode::AcquireOnStart,
        );
        let control = identity.control();
        let mut app = App::begin()
            .test_identity(identity)
            .open()
            .await
            .expect("the session opens");
        app.actor(Counter::default().expose())
            .await
            .expect("the counter starts");
        let refused = app.ready().await;
        let Err(StartupError::Mesh { error, .. }) = refused else {
            panic!("a node whose advertisement is denied must not start");
        };
        assert!(
            matches!(
                error,
                MeshStartupError::AdvertisementDenied(AuthorizationRefusal::Hosting)
            ),
            "expected AdvertisementDenied(Hosting), got {error:?}"
        );
        assert_eq!(
            observed_ownership(&authority).await,
            Ownership::Vacant(epoch(1))
        );
        let startup_failure = control.take_startup_failure();
        assert!(startup_failure.is_none());

        let (host, control_b) = start_placed_host(
            NODE_B,
            &address,
            &authority,
            StartupPlacementMode::AcquireOnStart,
            Counter::default(),
        )
        .await;
        let grant = local_grant(&control_b);
        assert_eq!(grant.claim().holder.node, aid(NODE_B));
        assert_eq!(grant.claim().epoch, epoch(2));

        host.app.shutdown().await.expect("host B retires");
        router.shutdown().await.expect("the router retires");
    })
    .await
    .expect("the abandoned-startup witness finishes in bound");
}

// ---------------------------------------------------------------------------
// Witness 4 (`PLACE-05`, `PLACE-06`, `PLACE-07`): placed mesh nodes and assigned durable
// writers sharing one authority.
// ---------------------------------------------------------------------------

#[cfg(feature = "durable")]
mod durable_handoff {
    use core::convert::Infallible;
    use core::num::NonZeroU64;
    use std::sync::Arc;

    use bombay::durable::{
        AssignedKeys, AuthorityError, Decision, EntityError, EntityRef, Handled, Namespace,
        Resolution, StoreConfig,
    };
    use bombay::entity::EntityId;
    use bombay::placement::InMemoryPlacementAuthority;
    use bombay::ports::identity::{PrincipalAid, ProtocolName, TenantId};
    use bombay::ports::job::{
        EventOrigin, JobDelivery, JobId, JobOrigin, JobQueueName, Occurrence,
    };
    use bombay::ports::placement::{
        Holder, Ownership, OwnershipEpoch, PlacementAuthorityPort, PlacementScope,
    };
    use bombay::prelude::*;
    use bombay::remote::StartupPlacementMode;
    use bombay_durable_drivers::memory::InMemoryStore;
    use mnesis::{AggregateState, DomainEvent, Events, Handle};
    use mnesis_store::{JsonCodec, Store};
    use serde::{Deserialize, Serialize};
    use tokio::time::timeout;

    use super::{
        BOUND, CONTROLLER, Control, Counter, NODE_A, NODE_B, client_network, counter_scope,
        deployment, epoch, local_grant, open_authority, placed, simulated, start_router,
    };

    type LedgerRef = EntityRef<Ledger>;

    #[derive(Debug, Deserialize, Serialize, DomainEvent)]
    enum LedgerEvent {
        Credited(u64),
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    struct LedgerState {
        balance: u64,
        applied: u64,
    }

    impl AggregateState for LedgerState {
        type Event = LedgerEvent;

        fn initial() -> Self {
            Self {
                balance: 0,
                applied: 0,
            }
        }

        fn apply(self, event: &LedgerEvent) -> Self {
            let LedgerEvent::Credited(amount) = event;
            Self {
                balance: self
                    .balance
                    .checked_add(*amount)
                    .expect("a bounded test balance"),
                applied: self.applied.checked_add(1).expect("a bounded event count"),
            }
        }
    }

    #[mnesis::aggregate(state = LedgerState, error = Infallible, id = String)]
    struct Ledger;

    struct Credit(u64);

    impl Handle<Credit> for Ledger {
        fn handle(
            _state: &LedgerState,
            Credit(amount): Credit,
        ) -> Result<Option<Events<LedgerEvent>>, Infallible> {
            Ok(Some(Events::new(LedgerEvent::Credited(amount))))
        }
    }

    const ACCOUNT: &str = "account-7";

    fn namespace() -> Namespace {
        Namespace::new(
            deployment(),
            TenantId::default(),
            ProtocolName::try_from(Box::<str>::from("Ledger")).expect("a valid family"),
            CONTROLLER
                .parse::<PrincipalAid>()
                .expect("a valid controller AID"),
        )
    }

    fn account_scope() -> PlacementScope {
        namespace()
            .placement(&EntityId::new(ACCOUNT.to_owned()))
            .expect("the account maps to a placement row")
    }

    fn assigned(
        store: &Store<InMemoryStore>,
        authority: &Arc<InMemoryPlacementAuthority>,
    ) -> StoreConfig<InMemoryStore, JsonCodec, InMemoryPlacementAuthority> {
        StoreConfig::new(store.clone()).assigned(
            namespace(),
            InMemoryPlacementAuthority::clone(authority),
            AssignedKeys::Shared,
        )
    }

    /// The account's durable writer is `holder` at `expected`, as the shared authority records.
    async fn assert_writer(
        authority: &InMemoryPlacementAuthority,
        holder: &Holder,
        expected: OwnershipEpoch,
    ) {
        let read = authority
            .observe(&account_scope())
            .await
            .expect("the authority observes the account");
        let Some(Ownership::Held(lease)) = read.row().map(|row| &row.ownership) else {
            panic!("the account must have a durable writer: {read:?}");
        };
        assert_eq!(lease.holder(), holder);
        assert_eq!(lease.epoch(), expected);
    }

    async fn credit(account: &LedgerRef, amount: u64) -> LedgerState {
        let Ok(Decision::Changed(state)) = account.handle(Credit(amount)).await else {
            panic!("a current writer commits Credit({amount})");
        };
        state
    }

    async fn writer_epoch(account: &LedgerRef) -> OwnershipEpoch {
        account
            .hosting_epoch()
            .await
            .expect("a hosting epoch read")
            .expect("a written account has a hosting epoch")
    }

    /// The first job that an order's first event sets.
    fn order_origin() -> JobOrigin {
        JobOrigin::Event(EventOrigin::new(*b"order-1", NonZeroU64::MIN, 0))
    }

    fn holder(control: &Control) -> Holder {
        control
            .local_holder()
            .expect("the session bound its holder")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn placed_nodes_hand_off_an_assigned_writer_and_fence_the_stale_one() {
        timeout(BOUND, async {
            let (router, address) = start_router().await;
            let authority = open_authority();
            let store = Store::new(InMemoryStore::new());
            let identity_a = placed(
                simulated(NODE_A, client_network(&address)),
                &authority,
                StartupPlacementMode::AcquireOnStart,
            );
            let control_a = identity_a.control();
            let mut host_a = App::begin()
                .store(assigned(&store, &authority))
                .test_identity(identity_a)
                .open()
                .await
                .expect("host A starts");
            let ledgers_a = host_a.entity(Ledger).await.expect("host A starts");
            host_a
                .actor(Counter::default().expose())
                .await
                .expect("host A starts");
            let host_a = host_a.ready().await.expect("host A starts");
            let identity_b = placed(
                simulated(NODE_B, client_network(&address)),
                &authority,
                StartupPlacementMode::Standby,
            );
            let control_b = identity_b.control();
            let mut host_b = App::begin()
                .store(assigned(&store, &authority))
                .test_identity(identity_b)
                .open()
                .await
                .expect("host B starts");
            let ledgers_b = host_b.entity(Ledger).await.expect("host B starts");
            host_b
                .actor(Counter::default().expose())
                .await
                .expect("host B starts");
            let host_b = host_b.ready().await.expect("host B starts");

            let account_a = ledgers_a.get(ACCOUNT.to_owned());
            let account_b = ledgers_b.get(ACCOUNT.to_owned());
            assert_eq!(
                credit(&account_a, 10).await,
                LedgerState {
                    balance: 10,
                    applied: 1
                }
            );
            let epoch_a = writer_epoch(&account_a).await;
            // The durable writer is the same `(node, runtime)` the mesh session bound.
            assert_writer(&authority, &holder(&control_a), epoch_a).await;

            assert_eq!(
                credit(&account_b, 20).await,
                LedgerState {
                    balance: 30,
                    applied: 2
                }
            );
            let epoch_b = writer_epoch(&account_b).await;
            assert!(epoch_b > epoch_a, "{epoch_b:?} must supersede {epoch_a:?}");
            assert_writer(&authority, &holder(&control_b), epoch_b).await;

            let stale = account_a.handle(Credit(30)).await;
            assert!(
                matches!(
                    &stale,
                    Err(EntityError::Store(resolution))
                        if matches!(
                            resolution.as_ref(),
                            Resolution::Authority(AuthorityError::Stale { offered, current })
                                if *offered == epoch_a && *current == Some(epoch_b)
                        )
                ),
                "the superseded writer is fenced: {stale:?}"
            );
            assert_eq!(
                account_b.state().await.expect("the current writer reads"),
                LedgerState {
                    balance: 30,
                    applied: 2
                }
            );

            // The mesh grant shares the authority but not the account's row: A still hosts
            // `Counter` at epoch 1 and standby B still holds no grant for it.
            assert_eq!(local_grant(&control_a).claim().epoch, epoch(1));
            assert_eq!(
                control_b
                    .active_grants()
                    .and_then(|table| table.live_grant(&counter_scope())),
                None
            );

            drop(account_b);
            drop(account_a);
            host_b.shutdown().await.expect("host B retires");
            host_a.shutdown().await.expect("host A retires");
            router.shutdown().await.expect("the router retires");
        })
        .await
        .expect("the durable handoff witness finishes in bound");
    }

    /// `PLACE-11` / `PLACE-06`: the recipient-side fence the `JobPeerResolver` contract rests
    /// on. A delivery that reaches evicted host A, as one routed by a resolver backed by discovery
    /// alone would, is refused by A's fenced writer with no receipt recorded, so the same job
    /// commits once at the authority's holder B. `remote_job` covers the Zenoh send leg, which
    /// adds no fence.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_evicted_host_refuses_a_job_delivery_its_successor_commits() {
        timeout(BOUND, async {
            let (router, address) = start_router().await;
            let authority = open_authority();
            let store = Store::new(InMemoryStore::new());
            let mut host_a = App::begin()
                .store(assigned(&store, &authority))
                .test_identity(placed(
                    simulated(NODE_A, client_network(&address)),
                    &authority,
                    StartupPlacementMode::AcquireOnStart,
                ))
                .open()
                .await
                .expect("host A starts");
            let ledgers_a = host_a.entity(Ledger).await.expect("host A starts");
            host_a
                .actor(Counter::default().expose())
                .await
                .expect("host A starts");
            let host_a = host_a.ready().await.expect("host A starts");
            let mut host_b = App::begin()
                .store(assigned(&store, &authority))
                .test_identity(placed(
                    simulated(NODE_B, client_network(&address)),
                    &authority,
                    StartupPlacementMode::Standby,
                ))
                .open()
                .await
                .expect("host B starts");
            let ledgers_b = host_b.entity(Ledger).await.expect("host B starts");
            host_b
                .actor(Counter::default().expose())
                .await
                .expect("host B starts");
            let host_b = host_b.ready().await.expect("host B starts");
            let account_a = ledgers_a.get(ACCOUNT.to_owned());
            let account_b = ledgers_b.get(ACCOUNT.to_owned());
            credit(&account_a, 10).await;
            let epoch_a = writer_epoch(&account_a).await;
            credit(&account_b, 20).await;
            let epoch_b = writer_epoch(&account_b).await;

            let queue = JobQueueName::new("orders").expect("a valid queue name");
            let origin = order_origin();
            let id = JobId::from_bytes([7; 32]);
            let delivery =
                JobDelivery::received(queue, origin, id, Occurrence::Single, *b"credit:5");
            let evicted = account_a.handle_job(&delivery, Credit(5)).await;
            assert!(
                matches!(
                    &evicted,
                    Err(EntityError::Store(resolution))
                        if matches!(
                            resolution.as_ref(),
                            Resolution::Authority(AuthorityError::Stale { offered, current })
                                if *offered == epoch_a && *current == Some(epoch_b)
                        )
                ),
                "the evicted host refuses the job delivery: {evicted:?}"
            );
            let committed = account_b
                .handle_job(&delivery, Credit(5))
                .await
                .expect("the authority's holder takes the delivery");
            assert_eq!(
                committed,
                Handled::Decided(Decision::Changed(LedgerState {
                    balance: 35,
                    applied: 3
                }))
            );

            drop(account_b);
            drop(account_a);
            host_b.shutdown().await.expect("host B retires");
            host_a.shutdown().await.expect("host A retires");
            router.shutdown().await.expect("the router retires");
        })
        .await
        .expect("the evicted job witness finishes in bound");
    }
}
