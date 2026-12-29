//! Exhaustive Zenoh `Client`/`Peer`/`Router` topology, direction, and role
//! self-call verification over real mTLS meshes.
#![cfg(feature = "remote")]

mod network_support;

use core::time::Duration;
use std::collections::BTreeMap;

use bombay::ports::identity::{AuthorizationDenial, DeploymentId, NodeAid};
use bombay::prelude::*;
use bombay::remote::{
    CompatibilityRefusal, ConnectionEndpoints, Network, RemoteRefusal, RemoteUncertainty,
};
use bombay::testing::SimulatedMeshIdentity;
use bombay::{ActorFailureAssessment, RetirementAssessment};
use network_support::network::endpoints;
use network_support::network::reserve_localhost_addresses;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, watch};
use tokio::time::{sleep, timeout};

const PEER_A: &str = "EHBlZXJhAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const PEER_B: &str = "EHBlZXJiAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const ROUTER_A: &str = "EHJvdXRlcmEAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const ROUTER_B: &str = "EHJvdXRlcmIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CLIENT_A: &str = "DGNsaWVudGEAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CLIENT_B: &str = "DGNsaWVudGIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NOBODY: &str = "EG5vYm9keQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

const SECRET: u64 = 0x5eed;
const BOUND: Duration = Duration::from_secs(30);
const PROBE_TIMEOUT: Duration = Duration::from_millis(750);
const PANIC_SETTLE_BOUND: Duration = Duration::from_secs(5);
const PHASE_BOUND: Duration = Duration::from_secs(10);
const READY_POLL: Duration = Duration::from_millis(10);

#[derive(Clone, Debug, Default)]
struct MatrixCounter {
    total: u64,
}

#[bombay::actor(remote)]
impl MatrixCounter {
    fn increment(&mut self, delta: u64) -> u64 {
        self.total = self.total.saturating_add(delta);
        self.total
    }

    const fn value(&self) -> u64 {
        self.total
    }

    const fn restricted(&self) -> u64 {
        self.total
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TopologyPattern {
    PeerAsymmetric,
    PeerSymmetric,
    ClientsViaRouter,
    ClientAndRouter,
    ClientRouterPeer,
    MultiRouterFederation,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum NodeRole {
    Client,
    Peer,
    Router,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct DirectedHop {
    caller: &'static str,
    target: &'static str,
    delta: u64,
}

/// Pure network and identity plan for one node in a topology.
#[derive(Debug)]
struct PlannedNode {
    aid: NodeAid,
    role: NodeRole,
    network: Network,
}

/// Pure multi-node wiring plan ordered in startup order (routers before edge
/// clients/peers; teardown always walks in reverse order).
struct TopologyPlan {
    pattern: TopologyPattern,
    nodes: Vec<PlannedNode>,
}

impl TopologyPlan {
    fn take_node(&mut self, qb64: &str) -> PlannedNode {
        let expected = aid(qb64);
        let index = self
            .nodes
            .iter()
            .position(|node| node.aid == expected)
            .expect("planned node exists in topology");
        self.nodes.remove(index)
    }
}

struct MeshMember {
    aid: NodeAid,
    role: NodeRole,
    app: RunningApp,
    counter: ActorRef<MatrixCounter>,
}

struct TopologyCluster {
    members: Vec<MeshMember>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct DeniedMethod {
    node: &'static str,
    method: &'static str,
}

fn aid(qb64: &str) -> NodeAid {
    qb64.parse().expect("valid test node AID")
}

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("remote-topology-matrix"))
        .expect("valid test deployment")
}

fn single_endpoint(address: String) -> ConnectionEndpoints {
    endpoints(vec![address])
}

fn planned_peer(
    node: &'static str,
    listen: Option<ConnectionEndpoints>,
    connect: Option<ConnectionEndpoints>,
) -> PlannedNode {
    PlannedNode {
        aid: aid(node),
        role: NodeRole::Peer,
        network: Network::peer(listen, connect),
    }
}

fn planned_router(
    node: &'static str,
    listen: ConnectionEndpoints,
    connect: Option<ConnectionEndpoints>,
) -> PlannedNode {
    let network = Network::router(listen);
    PlannedNode {
        aid: aid(node),
        role: NodeRole::Router,
        network: match connect {
            Some(upstream) => network.with_upstream(upstream),
            None => network,
        },
    }
}

fn planned_client(node: &'static str, connect: ConnectionEndpoints) -> PlannedNode {
    PlannedNode {
        aid: aid(node),
        role: NodeRole::Client,
        network: Network::client(connect),
    }
}

fn plan_topology(pattern: TopologyPattern) -> TopologyPlan {
    let nodes = match pattern {
        TopologyPattern::PeerAsymmetric => {
            let [addr_a] = reserve_localhost_addresses::<1>();
            vec![
                planned_peer(PEER_A, Some(single_endpoint(addr_a.clone())), None),
                planned_peer(PEER_B, None, Some(single_endpoint(addr_a))),
            ]
        }
        TopologyPattern::PeerSymmetric => {
            let [addr_a, addr_b] = reserve_localhost_addresses::<2>();
            vec![
                planned_peer(
                    PEER_A,
                    Some(single_endpoint(addr_a.clone())),
                    Some(single_endpoint(addr_b.clone())),
                ),
                planned_peer(
                    PEER_B,
                    Some(single_endpoint(addr_b)),
                    Some(single_endpoint(addr_a)),
                ),
            ]
        }
        TopologyPattern::ClientsViaRouter => {
            let [addr_r] = reserve_localhost_addresses::<1>();
            vec![
                planned_router(ROUTER_A, single_endpoint(addr_r.clone()), None),
                planned_client(CLIENT_A, single_endpoint(addr_r.clone())),
                planned_client(CLIENT_B, single_endpoint(addr_r)),
            ]
        }
        TopologyPattern::ClientAndRouter => {
            let [addr_r] = reserve_localhost_addresses::<1>();
            vec![
                planned_router(ROUTER_A, single_endpoint(addr_r.clone()), None),
                planned_client(CLIENT_A, single_endpoint(addr_r)),
            ]
        }
        TopologyPattern::ClientRouterPeer => {
            let [addr_r, addr_p] = reserve_localhost_addresses::<2>();
            vec![
                planned_router(ROUTER_A, single_endpoint(addr_r.clone()), None),
                planned_client(CLIENT_A, single_endpoint(addr_r.clone())),
                planned_peer(
                    PEER_A,
                    Some(single_endpoint(addr_p)),
                    Some(single_endpoint(addr_r)),
                ),
            ]
        }
        TopologyPattern::MultiRouterFederation => {
            let [addr_r1, addr_r2] = reserve_localhost_addresses::<2>();
            vec![
                planned_router(ROUTER_A, single_endpoint(addr_r1.clone()), None),
                planned_router(
                    ROUTER_B,
                    single_endpoint(addr_r2.clone()),
                    Some(single_endpoint(addr_r1.clone())),
                ),
                planned_client(CLIENT_A, single_endpoint(addr_r1)),
                planned_client(CLIENT_B, single_endpoint(addr_r2)),
            ]
        }
    };
    TopologyPlan { pattern, nodes }
}

async fn start_counter_member(
    planned: PlannedNode,
    denied: Option<DeniedMethod>,
) -> Result<MeshMember, StartupError> {
    let mut identity =
        SimulatedMeshIdentity::new(planned.aid.clone(), deployment(), planned.network, SECRET);
    if let Some(rule) = denied
        && aid(rule.node) == planned.aid
    {
        identity = identity.deny(rule.method);
    }
    let mut app = App::begin().test_identity(identity).open().await?;
    let counter = app.actor(MatrixCounter::default().expose()).await?;
    let app = app.ready().await?;
    Ok(MeshMember {
        aid: planned.aid,
        role: planned.role,
        app,
        counter,
    })
}

impl TopologyCluster {
    async fn start_counters(plan: TopologyPlan, denied: Option<DeniedMethod>) -> Self {
        let members = match plan.pattern {
            TopologyPattern::PeerSymmetric => {
                let [first, second]: [PlannedNode; 2] = plan
                    .nodes
                    .try_into()
                    .expect("PeerSymmetric plans exactly two nodes");
                let (member_a, member_b) = tokio::try_join!(
                    start_counter_member(first, denied),
                    start_counter_member(second, denied),
                )
                .expect("symmetric peers start concurrently");
                vec![member_a, member_b]
            }
            TopologyPattern::PeerAsymmetric
            | TopologyPattern::ClientsViaRouter
            | TopologyPattern::ClientAndRouter
            | TopologyPattern::ClientRouterPeer
            | TopologyPattern::MultiRouterFederation => {
                let mut started = Vec::with_capacity(plan.nodes.len());
                for planned in plan.nodes {
                    let member = start_counter_member(planned, denied)
                        .await
                        .expect("planned node starts");
                    started.push(member);
                }
                started
            }
        };
        Self { members }
    }
}

impl TopologyCluster {
    fn member(&self, qb64: &str) -> &MeshMember {
        let expected = aid(qb64);
        self.members
            .iter()
            .find(|member| member.aid == expected)
            .expect("member exists in topology")
    }

    async fn shutdown(self) {
        for member in self.members.into_iter().rev() {
            member
                .app
                .shutdown()
                .await
                .expect("topology member retires cleanly");
        }
    }
}

/// Wait for asynchronous `DeclareQueryable` propagation on a directed route
/// using a read-only `value()` query before mutating or denial assertions.
async fn await_counter_ready(counter: &RemoteRef<MatrixCounter>) {
    let probe = counter.clone().with_timeout(PROBE_TIMEOUT);
    loop {
        match probe.value().await {
            Ok(0) => return,
            Err(
                RemoteCallError::Refused(RemoteRefusal::Unreachable)
                | RemoteCallError::Uncertain(RemoteUncertainty::NoReply),
            ) => sleep(READY_POLL).await,
            other => panic!("unexpected readiness probe outcome: {other:?}"),
        }
    }
}

async fn run_directed_hops(cluster: &TopologyCluster, hops: &[DirectedHop]) {
    for hop in hops {
        let remote = cluster
            .member(hop.caller)
            .app
            .remote::<MatrixCounter>(aid(hop.target));
        await_counter_ready(&remote).await;
    }

    let mut expected_totals: BTreeMap<&'static str, u64> = BTreeMap::new();
    for hop in hops {
        let remote = cluster
            .member(hop.caller)
            .app
            .remote::<MatrixCounter>(aid(hop.target));
        let expected = expected_totals
            .get(hop.target)
            .copied()
            .unwrap_or(0)
            .saturating_add(hop.delta);
        let observed = remote
            .increment(hop.delta)
            .await
            .expect("directed hop increment succeeds");
        assert_eq!(
            observed, expected,
            "hop {} -> {} returned unexpected total",
            hop.caller, hop.target
        );
        expected_totals.insert(hop.target, expected);
    }

    for (node, expected) in expected_totals {
        assert_local_total(cluster, node, expected, "local counter mismatch").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peer_asymmetric_routes_bidirectionally_by_node_aid() {
    timeout(BOUND, async {
        let cluster =
            TopologyCluster::start_counters(plan_topology(TopologyPattern::PeerAsymmetric), None)
                .await;
        run_directed_hops(
            &cluster,
            &[
                DirectedHop {
                    caller: PEER_B,
                    target: PEER_A,
                    delta: 5,
                },
                DirectedHop {
                    caller: PEER_A,
                    target: PEER_B,
                    delta: 7,
                },
            ],
        )
        .await;
        cluster.shutdown().await;
    })
    .await
    .expect("PeerAsymmetric completes within bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peer_symmetric_starts_concurrently_and_routes_bidirectionally() {
    timeout(BOUND, async {
        let cluster =
            TopologyCluster::start_counters(plan_topology(TopologyPattern::PeerSymmetric), None)
                .await;
        run_directed_hops(
            &cluster,
            &[
                DirectedHop {
                    caller: PEER_A,
                    target: PEER_B,
                    delta: 4,
                },
                DirectedHop {
                    caller: PEER_B,
                    target: PEER_A,
                    delta: 9,
                },
            ],
        )
        .await;
        cluster.shutdown().await;
    })
    .await
    .expect("PeerSymmetric completes within bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clients_via_router_handle_concurrent_bidirectional_calls_and_denial() {
    timeout(
        BOUND,
        Box::pin(async {
            let cluster = TopologyCluster::start_counters(
                plan_topology(TopologyPattern::ClientsViaRouter),
                Some(DeniedMethod {
                    node: CLIENT_B,
                    method: "restricted",
                }),
            )
            .await;

            let a_to_b = cluster
                .member(CLIENT_A)
                .app
                .remote::<MatrixCounter>(aid(CLIENT_B));
            let b_to_a = cluster
                .member(CLIENT_B)
                .app
                .remote::<MatrixCounter>(aid(CLIENT_A));
            await_counter_ready(&a_to_b).await;
            await_counter_ready(&b_to_a).await;

            let a_to_b_second = a_to_b.clone();
            let b_to_a_second = b_to_a.clone();
            let (ab1, ba1, ab2, ba2) = tokio::join!(
                a_to_b.increment(3),
                b_to_a.increment(5),
                a_to_b_second.increment(8),
                b_to_a_second.increment(11),
            );
            let ab_first = ab1.expect("concurrent A->B call 1");
            let ba_first = ba1.expect("concurrent B->A call 1");
            let ab_second = ab2.expect("concurrent A->B call 2");
            let ba_second = ba2.expect("concurrent B->A call 2");
            assert!(
                matches!((ab_first, ab_second), (3, 11) | (11, 8)),
                "unexpected concurrent A->B sequence: ({ab_first}, {ab_second})"
            );
            assert!(
                matches!((ba_first, ba_second), (5, 16) | (16, 11)),
                "unexpected concurrent B->A sequence: ({ba_first}, {ba_second})"
            );

            assert_local_total(&cluster, CLIENT_B, 11, "concurrent A->B total").await;
            assert_local_total(&cluster, CLIENT_A, 16, "concurrent B->A total").await;
            assert_local_total(&cluster, ROUTER_A, 0, "router counter untouched").await;

            let denied = a_to_b.restricted().await;
            assert!(
                matches!(
                    denied,
                    Err(RemoteCallError::Denied(AuthorizationDenial::Forbidden))
                ),
                "expected authenticated denial across router, got {denied:?}"
            );

            cluster.shutdown().await;
        }),
    )
    .await
    .expect("ClientsViaRouter completes within bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn client_and_router_route_bidirectionally_and_refuse_unknown_nodes() {
    timeout(BOUND, async {
        let cluster =
            TopologyCluster::start_counters(plan_topology(TopologyPattern::ClientAndRouter), None)
                .await;
        run_directed_hops(
            &cluster,
            &[
                DirectedHop {
                    caller: CLIENT_A,
                    target: ROUTER_A,
                    delta: 6,
                },
                DirectedHop {
                    caller: ROUTER_A,
                    target: CLIENT_A,
                    delta: 10,
                },
            ],
        )
        .await;

        let missing = cluster
            .member(CLIENT_A)
            .app
            .remote::<MatrixCounter>(aid(NOBODY))
            .with_timeout(PROBE_TIMEOUT)
            .value()
            .await;
        assert!(
            matches!(
                missing,
                Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
            ),
            "expected unreachable refusal for unknown node, got {missing:?}"
        );

        cluster.shutdown().await;
    })
    .await
    .expect("ClientAndRouter completes within bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn client_router_peer_bridges_asymmetric_edge_client_and_peer() {
    timeout(BOUND, async {
        let cluster =
            TopologyCluster::start_counters(plan_topology(TopologyPattern::ClientRouterPeer), None)
                .await;
        run_directed_hops(
            &cluster,
            &[
                DirectedHop {
                    caller: CLIENT_A,
                    target: PEER_A,
                    delta: 2,
                },
                DirectedHop {
                    caller: PEER_A,
                    target: CLIENT_A,
                    delta: 4,
                },
                DirectedHop {
                    caller: PEER_A,
                    target: ROUTER_A,
                    delta: 8,
                },
                DirectedHop {
                    caller: ROUTER_A,
                    target: PEER_A,
                    delta: 16,
                },
            ],
        )
        .await;
        cluster.shutdown().await;
    })
    .await
    .expect("ClientRouterPeer completes within bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_router_federation_routes_three_hops_and_intermediate_routers() {
    timeout(BOUND, async {
        let cluster = TopologyCluster::start_counters(
            plan_topology(TopologyPattern::MultiRouterFederation),
            None,
        )
        .await;
        run_directed_hops(
            &cluster,
            &[
                DirectedHop {
                    caller: CLIENT_A,
                    target: CLIENT_B,
                    delta: 3,
                },
                DirectedHop {
                    caller: CLIENT_B,
                    target: CLIENT_A,
                    delta: 5,
                },
                DirectedHop {
                    caller: CLIENT_A,
                    target: ROUTER_A,
                    delta: 7,
                },
                DirectedHop {
                    caller: CLIENT_A,
                    target: ROUTER_B,
                    delta: 11,
                },
                DirectedHop {
                    caller: CLIENT_B,
                    target: ROUTER_A,
                    delta: 13,
                },
                DirectedHop {
                    caller: CLIENT_B,
                    target: ROUTER_B,
                    delta: 17,
                },
                DirectedHop {
                    caller: ROUTER_A,
                    target: ROUTER_B,
                    delta: 19,
                },
                DirectedHop {
                    caller: ROUTER_B,
                    target: ROUTER_A,
                    delta: 23,
                },
            ],
        )
        .await;
        cluster.shutdown().await;
    })
    .await
    .expect("MultiRouterFederation completes within bound");
}

async fn assert_local_total(
    cluster: &TopologyCluster,
    node: &'static str,
    expected: u64,
    context: &str,
) {
    let local_value = cluster
        .member(node)
        .counter
        .value()
        .await
        .expect("local actor value succeeds");
    assert_eq!(local_value, expected, "{context} on {node}");
}

async fn verify_role_self_call(
    pattern: TopologyPattern,
    role: NodeRole,
    node: &'static str,
    bystander: &'static str,
) {
    let cluster = TopologyCluster::start_counters(
        plan_topology(pattern),
        Some(DeniedMethod {
            node,
            method: "restricted",
        }),
    )
    .await;

    let member = cluster.member(node);
    assert_eq!(member.role, role);
    let self_ref = member.app.remote::<MatrixCounter>(member.aid.clone());
    await_counter_ready(&self_ref).await;

    let incremented = self_ref.increment(9).await.expect("self increment");
    let observed = self_ref.value().await.expect("self read");
    assert_eq!((incremented, observed), (9, 9), "{role:?} self call values");
    assert_local_total(&cluster, node, 9, "local total after self call").await;
    assert_local_total(&cluster, bystander, 0, "bystander untouched by self call").await;

    let denied = self_ref.restricted().await;
    assert!(
        matches!(
            denied,
            Err(RemoteCallError::Denied(AuthorizationDenial::Forbidden))
        ),
        "{role:?} self call must traverse full auth/wire pipeline: {denied:?}"
    );

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_zenoh_role_supports_authenticated_self_calls() {
    timeout(BOUND, async {
        Box::pin(verify_role_self_call(
            TopologyPattern::PeerAsymmetric,
            NodeRole::Peer,
            PEER_A,
            PEER_B,
        ))
        .await;
        Box::pin(verify_role_self_call(
            TopologyPattern::PeerAsymmetric,
            NodeRole::Peer,
            PEER_B,
            PEER_A,
        ))
        .await;
        Box::pin(verify_role_self_call(
            TopologyPattern::ClientAndRouter,
            NodeRole::Router,
            ROUTER_A,
            CLIENT_A,
        ))
        .await;
        Box::pin(verify_role_self_call(
            TopologyPattern::ClientAndRouter,
            NodeRole::Client,
            CLIENT_A,
            ROUTER_A,
        ))
        .await;
    })
    .await
    .expect("all three role self-calls complete within bound");
}

// ---------------------------------------------------------------------------
// Step 2: Actor shape, concurrency, supervision, isolation & durable matrix
// ---------------------------------------------------------------------------

fn simulated_identity(planned: PlannedNode) -> SimulatedMeshIdentity {
    SimulatedMeshIdentity::new(planned.aid, deployment(), planned.network, SECRET)
}

async fn start_client_only_node(planned: PlannedNode) -> RunningApp {
    let identity = simulated_identity(planned);
    let app = App::begin()
        .test_identity(identity)
        .open()
        .await
        .expect("client-only node starts");
    app.ready().await.expect("client-only node starts")
}

// --- 2.1 Singleton method surface (`ShapeCatalog`) -------------------------

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
enum CatalogRejection {
    BlankKey,
    DuplicateKey(String),
}

#[derive(Clone, Debug, Default)]
struct ShapeCatalog {
    entries: BTreeMap<String, u64>,
    resets: u64,
}

#[bombay::actor(remote = "shape-catalog.v1")]
impl ShapeCatalog {
    fn clear(&mut self) {
        self.entries.clear();
        self.resets = self.resets.saturating_add(1);
    }

    fn count(&self) -> usize {
        self.entries.len()
    }

    fn insert(&mut self, key: String, amount: u64) -> Result<u64, CatalogRejection> {
        if key.trim().is_empty() {
            return Err(CatalogRejection::BlankKey);
        }
        if self.entries.contains_key(&key) {
            return Err(CatalogRejection::DuplicateKey(key));
        }
        self.entries.insert(key, amount);
        Ok(amount)
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "remote actor arguments must be owned for wire deserialization"
    )]
    fn lookup(&self, key: String) -> Option<u64> {
        self.entries.get(&key).copied()
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "remote actor arguments must be owned for wire deserialization"
    )]
    fn r#type(&self, r#in: String) -> Option<u64> {
        self.entries.get(&r#in).copied()
    }

    const fn resets(&self) -> u64 {
        self.resets
    }
}

async fn await_catalog_ready(catalog: &RemoteRef<ShapeCatalog>) {
    let probe = catalog.clone().with_timeout(PROBE_TIMEOUT);
    loop {
        match probe.count().await {
            Ok(0) => return,
            Err(
                RemoteCallError::Refused(RemoteRefusal::Unreachable)
                | RemoteCallError::Uncertain(RemoteUncertainty::NoReply),
            ) => sleep(READY_POLL).await,
            other => panic!("unexpected ShapeCatalog readiness probe outcome: {other:?}"),
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct CatalogScenario {
    pattern: TopologyPattern,
    host: &'static str,
    caller: &'static str,
}

async fn verify_shape_catalog_insertions(catalog: &RemoteRef<ShapeCatalog>) {
    assert_eq!(catalog.count().await.expect("initial count"), 0);
    assert_eq!(
        catalog
            .lookup("missing".to_owned())
            .await
            .expect("lookup missing"),
        None
    );
    assert_eq!(
        catalog
            .insert("   ".to_owned(), 1)
            .await
            .expect("blank key rejection"),
        Err(CatalogRejection::BlankKey)
    );
    assert_eq!(
        catalog
            .insert("alpha".to_owned(), 42)
            .await
            .expect("insert alpha"),
        Ok(42)
    );
    assert_eq!(
        catalog
            .insert("alpha".to_owned(), 99)
            .await
            .expect("duplicate alpha rejection"),
        Err(CatalogRejection::DuplicateKey("alpha".to_owned()))
    );
}

async fn verify_shape_catalog_reads(catalog: &RemoteRef<ShapeCatalog>) {
    assert_eq!(
        catalog
            .lookup("alpha".to_owned())
            .await
            .expect("lookup alpha"),
        Some(42)
    );
    assert_eq!(
        catalog
            .r#type("alpha".to_owned())
            .await
            .expect("raw-ident lookup alpha"),
        Some(42)
    );
    assert_eq!(
        catalog
            .r#type("missing".to_owned())
            .await
            .expect("raw-ident lookup missing"),
        None
    );
    assert_eq!(catalog.count().await.expect("count after insert"), 1);
}

async fn verify_shape_catalog_clear(
    catalog: &RemoteRef<ShapeCatalog>,
    local_catalog: &ActorRef<ShapeCatalog>,
) {
    catalog.clear().await.expect("clear returns unit");
    assert_eq!(catalog.count().await.expect("count after clear"), 0);
    assert_eq!(
        catalog
            .lookup("alpha".to_owned())
            .await
            .expect("lookup after clear"),
        None
    );
    assert_eq!(local_catalog.resets().await.expect("local resets count"), 1);
    assert_eq!(local_catalog.count().await.expect("local entry count"), 0);
}

async fn verify_shape_catalog_surface(
    catalog: &RemoteRef<ShapeCatalog>,
    local_catalog: &ActorRef<ShapeCatalog>,
) {
    verify_shape_catalog_insertions(catalog).await;
    verify_shape_catalog_reads(catalog).await;
    verify_shape_catalog_clear(catalog, local_catalog).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shape_catalog_method_surface_holds_across_mesh_topologies() {
    assert_eq!(
        <ShapeCatalog as RemoteProtocol>::PROTOCOL,
        "shape-catalog.v1"
    );
    let scenarios = [
        CatalogScenario {
            pattern: TopologyPattern::PeerAsymmetric,
            host: PEER_A,
            caller: PEER_B,
        },
        CatalogScenario {
            pattern: TopologyPattern::ClientsViaRouter,
            host: CLIENT_B,
            caller: CLIENT_A,
        },
        CatalogScenario {
            pattern: TopologyPattern::ClientRouterPeer,
            host: PEER_A,
            caller: CLIENT_A,
        },
        CatalogScenario {
            pattern: TopologyPattern::MultiRouterFederation,
            host: CLIENT_B,
            caller: CLIENT_A,
        },
    ];

    timeout(BOUND, async {
        for scenario in scenarios {
            let plan = plan_topology(scenario.pattern);
            let host_aid = aid(scenario.host);
            let caller_aid = aid(scenario.caller);
            let mut host_app = None;
            let mut caller_app = None;
            let mut auxiliaries = Vec::new();

            for planned in plan.nodes {
                if planned.aid == host_aid {
                    let identity = simulated_identity(planned);
                    let mut app = App::begin()
                        .test_identity(identity)
                        .open()
                        .await
                        .expect("ShapeCatalog host starts");
                    let catalog = app
                        .actor(ShapeCatalog::default().expose())
                        .await
                        .expect("ShapeCatalog host starts");
                    let app = app.ready().await.expect("ShapeCatalog host starts");
                    host_app = Some((app, catalog));
                } else {
                    let node_aid = planned.aid.clone();
                    let app = start_client_only_node(planned).await;
                    if node_aid == caller_aid {
                        caller_app = Some(app);
                    } else {
                        auxiliaries.push(app);
                    }
                }
            }

            let (host, local_catalog) = host_app.expect("host node started");
            let caller = caller_app.expect("caller node started");
            let catalog = caller.remote::<ShapeCatalog>(host_aid);
            await_catalog_ready(&catalog).await;

            verify_shape_catalog_surface(&catalog, &local_catalog).await;

            caller.shutdown().await.expect("caller retires");
            host.shutdown().await.expect("host retires");
            for auxiliary in auxiliaries.into_iter().rev() {
                auxiliary.shutdown().await.expect("auxiliary node retires");
            }
        }
    })
    .await
    .expect("ShapeCatalog matrix completes within bound");
}

// --- 2.2 Exposed worker pool non-HOL-blocking concurrency (`GatedWorker`) --

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GateState {
    Held,
    Released,
}

#[derive(Clone)]
struct GatedWorker {
    entered: mpsc::Sender<u32>,
    release: watch::Receiver<GateState>,
}

impl GatedWorker {
    fn new(entered: mpsc::Sender<u32>, release: watch::Receiver<GateState>) -> Self {
        Self { entered, release }
    }
}

#[bombay::actor(remote)]
impl GatedWorker {
    fn hold(&mut self, ticket: u32) -> u32 {
        self.entered
            .try_send(ticket)
            .expect("worker hold records entry");
        tokio::task::block_in_place(|| {
            let mut rx = self.release.clone();
            tokio::runtime::Handle::current()
                .block_on(timeout(
                    BOUND,
                    rx.wait_for(|state| *state == GateState::Released),
                ))
                .expect("worker gate released within bound")
                .expect("worker gate sender stays alive");
        });
        ticket
    }

    fn fast(&self, tag: u32) -> u32 {
        assert!(!self.entered.is_closed());
        tag
    }
}

/// Drop guard latching `GateState::Released` on explicit release or unwind so
/// a failed assertion never hangs a worker thread.
struct GateReleaseGuard {
    release: watch::Sender<GateState>,
}

impl GateReleaseGuard {
    fn new() -> (Self, watch::Receiver<GateState>) {
        let (release, rx) = watch::channel(GateState::Held);
        (Self { release }, rx)
    }

    fn release(self) {
        drop(self);
    }
}

impl Drop for GateReleaseGuard {
    fn drop(&mut self) {
        let _previous = self.release.send_replace(GateState::Released);
    }
}

async fn await_gated_worker_ready(worker: &RemoteRef<GatedWorker>) {
    let probe = worker.clone().with_timeout(PROBE_TIMEOUT);
    loop {
        match probe.fast(0).await {
            Ok(0) => return,
            Err(
                RemoteCallError::Refused(RemoteRefusal::Unreachable)
                | RemoteCallError::Uncertain(RemoteUncertainty::NoReply),
            ) => sleep(READY_POLL).await,
            other => panic!("unexpected GatedWorker readiness probe outcome: {other:?}"),
        }
    }
}

async fn verify_non_hol_pool(
    caller: RemoteRef<GatedWorker>,
    fast_one: &RemoteRef<GatedWorker>,
    fast_two: &RemoteRef<GatedWorker>,
    entered_rx: &mut mpsc::Receiver<u32>,
    release_guard: GateReleaseGuard,
    ticket: u32,
) {
    let bounded_caller = caller.with_timeout(BOUND);
    let held = tokio::spawn(async move { bounded_caller.hold(ticket).await });

    assert_eq!(
        entered_rx.recv().await,
        Some(ticket),
        "worker 1 entered held call {ticket}"
    );

    let (first_fast, second_fast) = tokio::join!(fast_one.fast(101), fast_two.fast(202));
    assert_eq!(first_fast.expect("first concurrent fast call"), 101);
    assert_eq!(second_fast.expect("second concurrent fast call"), 202);
    assert!(
        !held.is_finished(),
        "held call {ticket} on worker 1 must remain blocked while worker 2 answers fast calls"
    );

    release_guard.release();
    assert_eq!(
        held.await
            .expect("held task joins")
            .expect("held remote call completes"),
        ticket
    );
}

async fn verify_pool_on_router_host() {
    let mut plan = plan_topology(TopologyPattern::ClientsViaRouter);
    let router_plan = plan.take_node(ROUTER_A);
    let holder_client_plan = plan.take_node(CLIENT_A);
    let observer_client_plan = plan.take_node(CLIENT_B);
    let router_aid = router_plan.aid.clone();

    let (entered_tx, mut entered_rx) = mpsc::channel(4);
    let (release_guard, release_rx) = GateReleaseGuard::new();

    let mut router = App::begin()
        .test_identity(simulated_identity(router_plan))
        .open()
        .await
        .expect("router pool host starts");
    router
        .actor(GatedWorker::new(entered_tx, release_rx).workers(2).expose())
        .await
        .expect("router pool host starts");
    let router = router.ready().await.expect("router pool host starts");
    let client_a = start_client_only_node(holder_client_plan).await;
    let client_b = start_client_only_node(observer_client_plan).await;

    let a_worker = client_a.remote::<GatedWorker>(router_aid.clone());
    let b_worker = client_b.remote::<GatedWorker>(router_aid.clone());
    let router_worker = router.remote::<GatedWorker>(router_aid);
    await_gated_worker_ready(&a_worker).await;
    await_gated_worker_ready(&b_worker).await;
    await_gated_worker_ready(&router_worker).await;

    verify_non_hol_pool(
        a_worker,
        &b_worker,
        &router_worker,
        &mut entered_rx,
        release_guard,
        1,
    )
    .await;

    client_b.shutdown().await.expect("client B retires");
    client_a.shutdown().await.expect("client A retires");
    router.shutdown().await.expect("router retires");
}

async fn verify_pool_on_routed_client_host() {
    let mut plan = plan_topology(TopologyPattern::ClientsViaRouter);
    let router_plan = plan.take_node(ROUTER_A);
    let caller_plan = plan.take_node(CLIENT_A);
    let host_plan = plan.take_node(CLIENT_B);
    let host_aid = host_plan.aid.clone();

    let (entered_tx, mut entered_rx) = mpsc::channel(4);
    let (release_guard, release_rx) = GateReleaseGuard::new();

    let router = start_client_only_node(router_plan).await;
    let client_a = start_client_only_node(caller_plan).await;
    let mut host = App::begin()
        .test_identity(simulated_identity(host_plan))
        .open()
        .await
        .expect("client B pool host starts");
    host.actor(GatedWorker::new(entered_tx, release_rx).workers(2).expose())
        .await
        .expect("client B pool host starts");
    let host = host.ready().await.expect("client B pool host starts");

    let a_worker = client_a.remote::<GatedWorker>(host_aid.clone());
    let router_worker = router.remote::<GatedWorker>(host_aid.clone());
    let self_worker = host.remote::<GatedWorker>(host_aid);
    await_gated_worker_ready(&a_worker).await;
    await_gated_worker_ready(&router_worker).await;
    await_gated_worker_ready(&self_worker).await;

    verify_non_hol_pool(
        a_worker,
        &router_worker,
        &self_worker,
        &mut entered_rx,
        release_guard,
        2,
    )
    .await;

    client_a.shutdown().await.expect("client A retires");
    host.shutdown().await.expect("client B pool host retires");
    router.shutdown().await.expect("router retires");
}

async fn verify_pool_on_peer_host() {
    let mut plan = plan_topology(TopologyPattern::PeerAsymmetric);
    let listener_plan = plan.take_node(PEER_A);
    let dialer_plan = plan.take_node(PEER_B);
    let peer_a_aid = listener_plan.aid.clone();

    let (entered_tx, mut entered_rx) = mpsc::channel(4);
    let (release_guard, release_rx) = GateReleaseGuard::new();

    let mut peer_a = App::begin()
        .test_identity(simulated_identity(listener_plan))
        .open()
        .await
        .expect("peer A pool host starts");
    peer_a
        .actor(GatedWorker::new(entered_tx, release_rx).workers(2).expose())
        .await
        .expect("peer A pool host starts");
    let peer_a = peer_a.ready().await.expect("peer A pool host starts");
    let peer_b = start_client_only_node(dialer_plan).await;

    let b_worker = peer_b.remote::<GatedWorker>(peer_a_aid.clone());
    let a_self_worker = peer_a.remote::<GatedWorker>(peer_a_aid);
    await_gated_worker_ready(&b_worker).await;
    await_gated_worker_ready(&a_self_worker).await;

    verify_non_hol_pool(
        b_worker.clone(),
        &b_worker,
        &a_self_worker,
        &mut entered_rx,
        release_guard,
        3,
    )
    .await;

    peer_b.shutdown().await.expect("peer B retires");
    peer_a.shutdown().await.expect("peer A retires");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exposed_worker_pool_serves_concurrent_calls_without_hol_blocking() {
    timeout(BOUND, async {
        verify_pool_on_router_host().await;
        verify_pool_on_routed_client_host().await;
        verify_pool_on_peer_host().await;
    })
    .await
    .expect("exposed worker pool matrix completes within bound");
}

// --- 2.3 Exposed supervised actor mid-call panic & restart recovery --------

#[derive(Clone, Debug)]
struct SupervisedLedger {
    baseline: u64,
    current: u64,
}

impl SupervisedLedger {
    const fn new(baseline: u64) -> Self {
        Self {
            baseline,
            current: baseline,
        }
    }
}

#[bombay::actor(remote)]
impl SupervisedLedger {
    fn add(&mut self, delta: u64) -> u64 {
        self.current = self.current.saturating_add(delta);
        self.current
    }

    const fn read(&self) -> u64 {
        self.current
    }

    fn fail_now(&mut self) -> u64 {
        panic!(
            "supervised ledger panic (baseline={}) at {}",
            self.baseline, self.current
        );
    }
}

async fn await_ledger_ready(ledger: &RemoteRef<SupervisedLedger>, expected_baseline: u64) {
    let probe = ledger.clone().with_timeout(PROBE_TIMEOUT);
    loop {
        match probe.read().await {
            Ok(value) if value == expected_baseline => return,
            Err(
                RemoteCallError::Refused(RemoteRefusal::Unreachable)
                | RemoteCallError::Uncertain(RemoteUncertainty::NoReply),
            ) => sleep(READY_POLL).await,
            other => panic!("unexpected SupervisedLedger readiness probe outcome: {other:?}"),
        }
    }
}

async fn await_ledger_restarted(ledger: &RemoteRef<SupervisedLedger>, expected_baseline: u64) {
    let probe = ledger.clone().with_timeout(PROBE_TIMEOUT);
    loop {
        match probe.read().await {
            Ok(value) if value == expected_baseline => return,
            Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply)) => sleep(READY_POLL).await,
            other => panic!(
                "expected Uncertain(NoReply) during restart or Ok({expected_baseline}) after restart, got {other:?}"
            ),
        }
    }
}

async fn within_phase<Output>(
    topology: TopologyPattern,
    phase: &str,
    step: impl Future<Output = Output>,
) -> Output {
    timeout(PHASE_BOUND, step).await.unwrap_or_else(|_elapsed| {
        panic!("{topology:?} {phase} did not finish within {PHASE_BOUND:?}")
    })
}

async fn verify_supervised_recovery(
    topology: TopologyPattern,
    peer_one: &RemoteRef<SupervisedLedger>,
    peer_two: &RemoteRef<SupervisedLedger>,
    baseline: u64,
) {
    within_phase(topology, "readiness", async {
        await_ledger_ready(peer_one, baseline).await;
        await_ledger_ready(peer_two, baseline).await;
    })
    .await;

    let pre_panic = within_phase(topology, "pre-panic add", peer_one.add(5))
        .await
        .expect("pre-panic add");
    assert_eq!(pre_panic, baseline + 5);
    let panicked = timeout(
        PANIC_SETTLE_BOUND,
        peer_one.clone().with_timeout(BOUND).fail_now(),
    )
    .await
    .unwrap_or_else(|_elapsed| {
        panic!(
            "{topology:?} mid-call panic must settle from host query drop rather than hanging until caller timeout"
        )
    });
    assert!(
        matches!(
            panicked,
            Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply))
        ),
        "mid-call panic must settle to Uncertain(NoReply), got {panicked:?}"
    );

    // A supervisor that stops inside its restart budget (#899, fix #900) leaves
    // every probe at Uncertain(NoReply), so only this bound ends the wait.
    within_phase(
        topology,
        "supervised restart",
        await_ledger_restarted(peer_one, baseline),
    )
    .await;
    let peer_one_total = within_phase(topology, "post-restart peer 1 add", peer_one.add(9))
        .await
        .expect("post-restart peer 1 add");
    assert_eq!(peer_one_total, baseline + 9);
    let peer_two_total = within_phase(topology, "post-restart peer 2 add", peer_two.add(4))
        .await
        .expect("post-restart peer 2 add");
    assert_eq!(peer_two_total, baseline + 13);
}

const SUPERVISED_BASELINE: u64 = 100;

// Topology 1: ClientsViaRouter (Client B hosts supervised actor; Client A
// triggers panic and verifies restart; Client A and Router accumulate post-restart).
async fn verify_supervised_recovery_via_router() {
    let topology = TopologyPattern::ClientsViaRouter;
    let mut plan = plan_topology(topology);
    let router_plan = plan.take_node(ROUTER_A);
    let caller_plan = plan.take_node(CLIENT_A);
    let host_plan = plan.take_node(CLIENT_B);
    let host_aid = host_plan.aid.clone();

    let router = within_phase(
        topology,
        "router startup",
        start_client_only_node(router_plan),
    )
    .await;
    let client_a = within_phase(
        topology,
        "client A startup",
        start_client_only_node(caller_plan),
    )
    .await;
    let mut host = within_phase(
        topology,
        "host startup",
        App::begin()
            .test_identity(simulated_identity(host_plan))
            .open(),
    )
    .await
    .expect("supervised host starts on ClientsViaRouter");
    within_phase(
        topology,
        "host startup",
        host.actor(
            SupervisedLedger::new(SUPERVISED_BASELINE)
                .supervise()
                .restart_limit(3, Duration::from_secs(30))
                .expose(),
        ),
    )
    .await
    .expect("supervised host starts on ClientsViaRouter");
    let host = within_phase(topology, "host startup", host.ready())
        .await
        .expect("supervised host starts on ClientsViaRouter");

    let peer_one = client_a.remote::<SupervisedLedger>(host_aid.clone());
    let peer_two = router.remote::<SupervisedLedger>(host_aid);
    verify_supervised_recovery(topology, &peer_one, &peer_two, SUPERVISED_BASELINE).await;

    within_phase(topology, "client A shutdown", client_a.shutdown())
        .await
        .expect("client A retires");
    let report = within_phase(topology, "host shutdown", host.shutdown_with_report())
        .await
        .expect("supervised host retires cleanly");
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        report.assessment().failures(),
        ActorFailureAssessment::FailuresFound
    );
    within_phase(topology, "router shutdown", router.shutdown())
        .await
        .expect("router retires");
}

// Topology 2: PeerAsymmetric (Peer A hosts supervised actor; Peer B triggers
// panic and recovers; Peer B and Peer A self-call accumulate post-restart).
async fn verify_supervised_recovery_on_peer_host() {
    let topology = TopologyPattern::PeerAsymmetric;
    let mut plan = plan_topology(topology);
    let listener_plan = plan.take_node(PEER_A);
    let dialer_plan = plan.take_node(PEER_B);
    let host_aid = listener_plan.aid.clone();

    let mut host = within_phase(
        topology,
        "host startup",
        App::begin()
            .test_identity(simulated_identity(listener_plan))
            .open(),
    )
    .await
    .expect("supervised host starts on PeerAsymmetric");
    within_phase(
        topology,
        "host startup",
        host.actor(
            SupervisedLedger::new(SUPERVISED_BASELINE)
                .supervise()
                .restart_limit(3, Duration::from_secs(30))
                .expose(),
        ),
    )
    .await
    .expect("supervised host starts on PeerAsymmetric");
    let host = within_phase(topology, "host startup", host.ready())
        .await
        .expect("supervised host starts on PeerAsymmetric");
    let peer_b = within_phase(
        topology,
        "peer B startup",
        start_client_only_node(dialer_plan),
    )
    .await;

    let peer_one = peer_b.remote::<SupervisedLedger>(host_aid.clone());
    let peer_two = host.remote::<SupervisedLedger>(host_aid);
    verify_supervised_recovery(topology, &peer_one, &peer_two, SUPERVISED_BASELINE).await;

    within_phase(topology, "peer B shutdown", peer_b.shutdown())
        .await
        .expect("peer B retires");
    let report = within_phase(topology, "host shutdown", host.shutdown_with_report())
        .await
        .expect("peer supervised host retires cleanly");
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        report.assessment().failures(),
        ActorFailureAssessment::FailuresFound
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exposed_supervised_actor_recovers_from_mid_call_panic_and_preserves_failure_report() {
    timeout(BOUND, async {
        Box::pin(verify_supervised_recovery_via_router()).await;
        Box::pin(verify_supervised_recovery_on_peer_host()).await;
    })
    .await
    .expect("supervised actor recovery matrix completes within bound");
}

// --- 2.4 Multi-protocol single App + unexposed local isolation -------------

#[derive(Clone, Debug, Default)]
struct HiddenVault {
    touches: u64,
}

#[bombay::actor(remote = "HiddenVault")]
impl HiddenVault {
    fn touch(&mut self) -> u64 {
        self.touches = self.touches.saturating_add(1);
        self.touches
    }

    const fn touches(&self) -> u64 {
        self.touches
    }
}

#[derive(Clone, Debug, Default)]
struct LocalAuditLedger {
    entries: Vec<String>,
}

#[bombay::actor]
impl LocalAuditLedger {
    fn record(&mut self, entry: String) -> usize {
        self.entries.push(entry);
        self.entries.len()
    }

    fn entries(&self) -> Vec<String> {
        self.entries.clone()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_protocol_app_isolates_exposed_protocols_and_unexposed_local_actors() {
    timeout(BOUND, async {
        let mut plan = plan_topology(TopologyPattern::ClientsViaRouter);
        let router_plan = plan.take_node(ROUTER_A);
        let peer_plan = plan.take_node(CLIENT_A);
        let host_plan = plan.take_node(CLIENT_B);
        let host_aid = host_plan.aid.clone();

        let (entered_tx, _entered_rx) = mpsc::channel(4);
        let (_release_guard, release_rx) = GateReleaseGuard::new();

        let router = start_client_only_node(router_plan).await;
        let peer = start_client_only_node(peer_plan).await;
        let mut host = App::begin().test_identity(simulated_identity(host_plan)).open().await.expect("multi-protocol host starts");
        host.actor(ShapeCatalog::default().expose()).await.expect("multi-protocol host starts");
        host.actor(GatedWorker::new(entered_tx, release_rx).workers(2).expose()).await.expect("multi-protocol host starts");
        host.actor(SupervisedLedger::new(10).supervise().expose()).await.expect("multi-protocol host starts");
        let local_hidden = host.actor(HiddenVault::default()).await.expect("multi-protocol host starts");
        let local_audit = host.actor(LocalAuditLedger::default()).await.expect("multi-protocol host starts");
        let host = host.ready().await.expect("multi-protocol host starts");

        let remote_catalog = peer.remote::<ShapeCatalog>(host_aid.clone());
        let remote_worker = peer.remote::<GatedWorker>(host_aid.clone());
        let remote_ledger = peer.remote::<SupervisedLedger>(host_aid.clone());
        await_catalog_ready(&remote_catalog).await;
        await_gated_worker_ready(&remote_worker).await;
        await_ledger_ready(&remote_ledger, 10).await;

        assert_eq!(
            remote_catalog
                .insert("k1".to_owned(), 7)
                .await
                .expect("catalog insert"),
            Ok(7)
        );
        assert_eq!(remote_worker.fast(55).await.expect("worker fast"), 55);
        assert_eq!(remote_ledger.add(5).await.expect("ledger add"), 15);
        assert_eq!(
            remote_catalog
                .lookup("k1".to_owned())
                .await
                .expect("catalog stays isolated"),
            Some(7)
        );

        let peer_hidden = peer
            .remote::<HiddenVault>(host_aid.clone())
            .with_timeout(PROBE_TIMEOUT)
            .touch()
            .await;
        assert!(
            matches!(
                peer_hidden,
                Err(RemoteCallError::Refused(RemoteRefusal::Incompatible(
                    CompatibilityRefusal::ProtocolNotAdvertised
                )))
            ),
            "unexposed protocol called by peer must be refused pre-send (DISC-03): {peer_hidden:?}"
        );

        let self_hidden = host
            .remote::<HiddenVault>(host_aid)
            .with_timeout(PROBE_TIMEOUT)
            .touch()
            .await;
        assert!(
            matches!(
                self_hidden,
                Err(RemoteCallError::Refused(RemoteRefusal::Incompatible(
                    CompatibilityRefusal::ProtocolNotAdvertised
                )))
            ),
            "unexposed protocol called via self-call must be refused pre-send (DISC-03): {self_hidden:?}"
        );

        assert_eq!(
            local_hidden.touches().await.expect("local hidden touches"),
            0,
            "unexposed actor must never execute remote calls"
        );
        assert_eq!(local_hidden.touch().await.expect("local hidden touch"), 1);

        assert_eq!(
            local_audit
                .record("local-only".to_owned())
                .await
                .expect("local audit record"),
            1
        );
        assert_eq!(
            local_audit.entries().await.expect("local audit entries"),
            vec!["local-only".to_owned()]
        );

        peer.shutdown().await.expect("peer retires");
        host.shutdown().await.expect("multi-protocol host retires");
        router.shutdown().await.expect("router retires");
    })
    .await
    .expect("multi-protocol isolation completes within bound");
}

// --- 2.5 Co-hosted durable store (`--features remote,durable`) -------------

#[cfg(feature = "durable")]
mod durable_cohosting {
    use core::future::{Future, ready};
    use core::num::NonZeroU64;
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::{Arc, Mutex};

    use bombay::durable::placement::{
        Affinity, Assignment, AssignmentRequest, Assignments, AuthorityTime, AuthorityView,
        Candidacy, Candidate, Durability, FamilyPolicy, Holder as PlacementHolder, Ownership,
        PlacementClaim, PlacementMode, PlacementPolicy, PlacementRead, PlacementRequest,
        PlacementRow, PlacementScope, ReplicationMode, Resources,
    };
    use bombay::durable::{
        AssignedKeys, Decision, EntityRef, HostingEpoch, Namespace, StoreConfig,
    };
    use bombay::entity::EntityId;
    use bombay::ports::identity::{
        AuthorizationDenial, DeploymentId, EvidenceClaims, IdentityAssurance, NodeAid,
        PrincipalAid, ProtectionInput, ProtocolName, RequestBinding, RuntimeSessionId,
        ScopedActorId, TenantId, VerificationFailure, VerificationInput,
    };
    use bombay::prelude::*;
    use bombay::remote::{MeshIdentity, Network, RemoteRefusal, RemoteUncertainty};
    use bombay::testing::{SimulatedMeshIdentity, SimulatedProofError};
    use bombay::{ActorFailureAssessment, RetirementAssessment};
    use bombay_durable_drivers::memory::InMemoryStore;
    use mnesis::{AggregateState, DomainEvent, Events, Handle};
    use mnesis_store::Store;
    use serde::{Deserialize, Serialize};
    use tokio::sync::{mpsc, oneshot};
    use tokio::time::{sleep, timeout};

    use super::{
        BOUND, CLIENT_A, CLIENT_B, LocalAuditLedger, PROBE_TIMEOUT, READY_POLL, ROUTER_A, SECRET,
        TopologyPattern, deployment, plan_topology, start_client_only_node,
    };

    #[derive(Debug, Deserialize, Serialize, DomainEvent)]
    enum VaultEvent {
        Deposited(u64),
        Withdrawn(u64),
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    struct VaultBalance(u64);

    impl AggregateState for VaultBalance {
        type Event = VaultEvent;

        fn initial() -> Self {
            Self(0)
        }

        fn apply(self, event: &VaultEvent) -> Self {
            match event {
                VaultEvent::Deposited(amount) => Self(self.0.saturating_add(*amount)),
                VaultEvent::Withdrawn(amount) => Self(
                    self.0
                        .checked_sub(*amount)
                        .expect("withdrawn amount never exceeds balance"),
                ),
            }
        }
    }

    #[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, thiserror::Error)]
    #[error("overdrawn: balance={balance}, requested={requested}")]
    struct VaultOverdrawn {
        balance: u64,
        requested: u64,
    }

    #[mnesis::aggregate(state = VaultBalance, error = VaultOverdrawn, id = String)]
    struct DurableVault;

    struct Deposit(u64);

    struct Withdraw(u64);

    impl Handle<Deposit> for DurableVault {
        fn handle(
            _state: &VaultBalance,
            Deposit(amount): Deposit,
        ) -> Result<Option<Events<VaultEvent>>, VaultOverdrawn> {
            Ok(Some(Events::new(VaultEvent::Deposited(amount))))
        }
    }

    impl Handle<Withdraw> for DurableVault {
        fn handle(
            state: &VaultBalance,
            Withdraw(requested): Withdraw,
        ) -> Result<Option<Events<VaultEvent>>, VaultOverdrawn> {
            if requested > state.0 {
                return Err(VaultOverdrawn {
                    balance: state.0,
                    requested,
                });
            }
            Ok(Some(Events::new(VaultEvent::Withdrawn(requested))))
        }
    }

    #[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
    enum VaultGatewayError {
        UnknownAccount,
        Overdrawn { balance: u64, requested: u64 },
        EntityUnavailable(String),
    }

    enum VaultAction {
        Deposit(u64),
        Withdraw(u64),
        Balance,
    }

    struct VaultCommand {
        account: String,
        action: VaultAction,
        reply: oneshot::Sender<Result<u64, VaultGatewayError>>,
    }

    struct EntityPlacementState {
        row: PlacementRow,
        pending: Option<Assignment>,
    }

    struct AuthorityLedger {
        namespace: Namespace,
        family: ProtocolName,
        entities: BTreeMap<ScopedActorId, EntityPlacementState>,
        observed_holders: Vec<PlacementHolder>,
    }

    #[derive(Debug, thiserror::Error)]
    enum RecordingAuthorityError {
        #[error("placement scope error: {0}")]
        Scope(String),
        #[error("assignment rejected: {0}")]
        Assignment(String),
        #[error("confirmation mismatch")]
        Confirmation,
        #[error("observation mismatch")]
        Observation,
    }

    #[derive(Clone)]
    struct RecordingAuthority {
        ledger: Arc<Mutex<AuthorityLedger>>,
    }

    impl RecordingAuthority {
        fn new(namespace: Namespace, family: ProtocolName) -> Self {
            Self {
                ledger: Arc::new(Mutex::new(AuthorityLedger {
                    namespace,
                    family,
                    entities: BTreeMap::new(),
                    observed_holders: Vec::new(),
                })),
            }
        }

        fn observed_holders(&self) -> Vec<PlacementHolder> {
            let ledger = self.ledger.lock().expect("authority ledger lock");
            ledger.observed_holders.clone()
        }

        fn held_entity_holders(&self) -> BTreeMap<ScopedActorId, PlacementHolder> {
            let ledger = self.ledger.lock().expect("authority ledger lock");
            ledger
                .entities
                .iter()
                .filter_map(|(actor, state)| match &state.row.ownership {
                    Ownership::Held(lease) => Some((actor.clone(), lease.holder().clone())),
                    Ownership::Unassigned | Ownership::Vacant(_) => None,
                })
                .collect()
        }

        fn resolve_scope(&self, id: &str) -> Result<PlacementScope, RecordingAuthorityError> {
            let ledger = self.ledger.lock().expect("authority ledger lock");
            ledger
                .namespace
                .placement(&EntityId::new(id.to_owned()))
                .map_err(|cause| RecordingAuthorityError::Scope(cause.to_string()))
        }

        fn reserve_entity(
            &self,
            request: &AssignmentRequest<'_, String>,
        ) -> Result<Assignment, RecordingAuthorityError> {
            let mut ledger = self.ledger.lock().expect("authority ledger lock");
            let expected_scope = ledger
                .namespace
                .placement(&EntityId::new(request.id.clone()))
                .map_err(|cause| RecordingAuthorityError::Scope(cause.to_string()))?;
            if &expected_scope != request.scope || &ledger.family != request.family {
                return Err(RecordingAuthorityError::Scope(
                    "scope or family mismatch".to_owned(),
                ));
            }
            ledger.observed_holders.push(request.holder.clone());
            let family_protocol = ledger.family.clone();
            let entry = ledger
                .entities
                .entry(request.scope.actor.clone())
                .or_insert_with(|| EntityPlacementState {
                    row: PlacementRow {
                        scope: request.scope.clone(),
                        ownership: Ownership::Unassigned,
                        now: AuthorityTime(1),
                    },
                    pending: None,
                });

            let protocols = BTreeSet::from([family_protocol.clone()]);
            let resources = Resources {
                cpu_millis: 1,
                memory_bytes: 1,
            };
            let family = FamilyPolicy {
                protocol: family_protocol,
                durability: Durability::Durable,
                resources,
                lease_term: NonZeroU64::new(1000).expect("non-zero lease term"),
                replication: ReplicationMode::SingleWriter,
            };
            let policy = PlacementPolicy {
                mode: PlacementMode::Automatic,
                family: &family,
                affinity: Affinity::default(),
            };
            let candidacy = Candidacy {
                policy: &policy,
                candidate: Candidate {
                    holder: request.holder,
                    protocols: &protocols,
                    durability: Durability::Durable,
                    available: resources,
                    occupants: &BTreeMap::new(),
                },
            };
            let view = AuthorityView::Current {
                scope: &entry.row.scope,
                ownership: &entry.row.ownership,
                now: entry.row.now,
            };
            let prior = match &entry.row.ownership {
                Ownership::Unassigned => None,
                Ownership::Vacant(epoch) => Some(*epoch),
                Ownership::Held(lease) => Some(lease.epoch()),
            };
            let predecessor;
            let placement_request = match view.grant() {
                Ok(grant) => {
                    predecessor = grant.into_claim();
                    PlacementRequest::Supersede {
                        expected: &predecessor,
                        replacement: candidacy,
                    }
                }
                Err(_) => PlacementRequest::Acquire(candidacy),
            };
            let assignment = Assignment::new(&view, placement_request, prior)
                .map_err(|cause| RecordingAuthorityError::Assignment(format!("{cause:?}")))?;
            entry.pending = Some(assignment.clone());
            Ok(assignment)
        }

        fn observe_entity(
            &self,
            claim: &PlacementClaim,
        ) -> Result<PlacementRead, RecordingAuthorityError> {
            let mut ledger = self.ledger.lock().expect("authority ledger lock");
            let entry = ledger
                .entities
                .get_mut(&claim.scope.actor)
                .ok_or(RecordingAuthorityError::Observation)?;
            entry.row.now = AuthorityTime(entry.row.now.0.saturating_add(1));
            let row = PlacementRow {
                scope: entry.row.scope.clone(),
                ownership: entry.row.ownership.clone(),
                now: entry.row.now,
            };
            PlacementRead::open(row, claim.clone())
                .map_err(|_scope| RecordingAuthorityError::Observation)
        }

        fn confirm_entity(
            &self,
            offered: &Assignment,
            epoch: HostingEpoch,
        ) -> Result<PlacementClaim, RecordingAuthorityError> {
            let mut ledger = self.ledger.lock().expect("authority ledger lock");
            let entry = ledger
                .entities
                .get_mut(&offered.target().scope.actor)
                .ok_or(RecordingAuthorityError::Confirmation)?;
            let saved = entry
                .pending
                .as_ref()
                .ok_or(RecordingAuthorityError::Confirmation)?;
            if saved.target() != offered.target() || saved.prior() != offered.prior() {
                return Err(RecordingAuthorityError::Confirmation);
            }
            let installed = saved
                .clone()
                .confirm(epoch)
                .map_err(|_reserved| RecordingAuthorityError::Confirmation)?;
            entry.row.ownership = installed.ownership;
            entry.pending = None;
            let claim = installed.claim;
            ledger.observed_holders.push(claim.holder.clone());
            Ok(claim)
        }
    }

    impl Assignments<String> for RecordingAuthority {
        type Error = RecordingAuthorityError;

        fn placement(&self, id: &String) -> Result<Option<ScopedActorId>, Self::Error> {
            Ok(Some(self.resolve_scope(id)?.actor))
        }

        fn reserve(
            &self,
            request: AssignmentRequest<'_, String>,
        ) -> impl Future<Output = Result<Assignment, Self::Error>> + Send {
            ready(self.reserve_entity(&request))
        }

        fn observe(
            &self,
            claim: &PlacementClaim,
        ) -> impl Future<Output = Result<PlacementRead, Self::Error>> + Send {
            ready(self.observe_entity(claim))
        }

        fn confirm(
            &self,
            assignment: Assignment,
            epoch: HostingEpoch,
        ) -> impl Future<Output = Result<PlacementClaim, Self::Error>> + Send {
            ready(self.confirm_entity(&assignment, epoch))
        }
    }

    /// Thin `MeshIdentity` wrapper around `SimulatedMeshIdentity` capturing the
    /// host's live `RuntimeSessionId` from verified inbound/reply bindings.
    struct ObservingIdentity {
        inner: SimulatedMeshIdentity,
        observed_runtime: Arc<Mutex<Option<RuntimeSessionId>>>,
    }

    impl ObservingIdentity {
        fn new(
            inner: SimulatedMeshIdentity,
            observed_runtime: Arc<Mutex<Option<RuntimeSessionId>>>,
        ) -> Self {
            Self {
                inner,
                observed_runtime,
            }
        }

        fn record_runtime(&self, binding: &RequestBinding) {
            if binding.target.node == *self.inner.node_aid() {
                let mut slot = self.observed_runtime.lock().expect("observed runtime lock");
                if let Some(existing) = slot.as_ref() {
                    assert_eq!(
                        existing, &binding.target.runtime,
                        "host runtime session must remain stable"
                    );
                } else {
                    *slot = Some(binding.target.runtime.clone());
                }
            }
        }
    }

    impl MeshIdentity for ObservingIdentity {
        type Error = SimulatedProofError;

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
            if let Some(request) = input.subject.request() {
                self.record_runtime(request);
            }
            self.inner.protect(input)
        }

        async fn verify<'a>(
            &'a self,
            input: VerificationInput<'a>,
        ) -> Result<Arc<EvidenceClaims>, VerificationFailure<Self::Error>> {
            let claims = self.inner.verify(input).await?;
            if let Some(request) = claims.request_binding() {
                self.record_runtime(request);
            }
            Ok(claims)
        }

        fn authorize_inbound(
            &self,
            claims: &EvidenceClaims,
            request: &RequestBinding,
        ) -> Result<(), AuthorizationDenial> {
            self.record_runtime(request);
            self.inner.authorize_inbound(claims, request)
        }
    }

    #[derive(Clone)]
    struct VaultGateway {
        commands: mpsc::Sender<VaultCommand>,
    }

    impl VaultGateway {
        const fn new(commands: mpsc::Sender<VaultCommand>) -> Self {
            Self { commands }
        }

        fn submit(&self, account: String, action: VaultAction) -> Result<u64, VaultGatewayError> {
            let (reply_tx, reply_rx) = oneshot::channel();
            let command = VaultCommand {
                account,
                action,
                reply: reply_tx,
            };
            self.commands
                .try_send(command)
                .map_err(|cause| VaultGatewayError::EntityUnavailable(cause.to_string()))?;
            tokio::task::block_in_place(|| reply_rx.blocking_recv())
                .map_err(|cause| VaultGatewayError::EntityUnavailable(cause.to_string()))?
        }
    }

    #[bombay::actor(remote = "VaultGateway")]
    impl VaultGateway {
        fn deposit(&self, account: String, amount: u64) -> Result<u64, VaultGatewayError> {
            self.submit(account, VaultAction::Deposit(amount))
        }

        fn withdraw(&self, account: String, amount: u64) -> Result<u64, VaultGatewayError> {
            self.submit(account, VaultAction::Withdraw(amount))
        }

        fn balance(&self, account: String) -> Result<u64, VaultGatewayError> {
            self.submit(account, VaultAction::Balance)
        }
    }

    async fn await_gateway_ready(gateway: &RemoteRef<VaultGateway>) {
        let probe = gateway.clone().with_timeout(PROBE_TIMEOUT);
        loop {
            match probe.balance("probe".to_owned()).await {
                Ok(Err(VaultGatewayError::UnknownAccount)) => return,
                Err(
                    RemoteCallError::Refused(RemoteRefusal::Unreachable)
                    | RemoteCallError::Uncertain(RemoteUncertainty::NoReply),
                ) => sleep(READY_POLL).await,
                other => panic!("unexpected VaultGateway readiness probe outcome: {other:?}"),
            }
        }
    }

    async fn run_vault_bridge(
        entities: BTreeMap<String, EntityRef<DurableVault>>,
        audit: ActorRef<LocalAuditLedger>,
        mut commands: mpsc::Receiver<VaultCommand>,
        mut stop: oneshot::Receiver<()>,
    ) {
        loop {
            tokio::select! {
                biased;
                _ = &mut stop => break,
                received = commands.recv() => {
                    let Some(command) = received else {
                        break;
                    };
                    let Some(entity) = entities.get(&command.account) else {
                        let _ignored = command.reply.send(Err(VaultGatewayError::UnknownAccount));
                        continue;
                    };
                    let (outcome, audit_entry) = match command.action {
                        VaultAction::Deposit(amount) => match entity.handle(Deposit(amount)).await {
                            Ok(Decision::Changed(VaultBalance(balance)) | Decision::NoOp(VaultBalance(balance))) => (
                                Ok(balance),
                                format!("deposit:{}:{amount}={balance}", command.account),
                            ),
                            Ok(Decision::Rejected(VaultOverdrawn { balance, requested })) => (
                                Err(VaultGatewayError::Overdrawn { balance, requested }),
                                format!("rejected-deposit:{}:{requested}", command.account),
                            ),
                            Err(cause) => (
                                Err(VaultGatewayError::EntityUnavailable(format!("{cause:?}"))),
                                format!("error-deposit:{}", command.account),
                            ),
                        },
                        VaultAction::Withdraw(amount) => match entity.handle(Withdraw(amount)).await {
                            Ok(Decision::Changed(VaultBalance(balance)) | Decision::NoOp(VaultBalance(balance))) => (
                                Ok(balance),
                                format!("withdraw:{}:{amount}={balance}", command.account),
                            ),
                            Ok(Decision::Rejected(VaultOverdrawn { balance, requested })) => (
                                Err(VaultGatewayError::Overdrawn { balance, requested }),
                                format!("overdrawn:{}:{requested}", command.account),
                            ),
                            Err(cause) => (
                                Err(VaultGatewayError::EntityUnavailable(format!("{cause:?}"))),
                                format!("error-withdraw:{}", command.account),
                            ),
                        },
                        VaultAction::Balance => match entity.state().await {
                            Ok(VaultBalance(balance)) => (
                                Ok(balance),
                                format!("balance:{}={balance}", command.account),
                            ),
                            Err(cause) => (
                                Err(VaultGatewayError::EntityUnavailable(format!("{cause:?}"))),
                                format!("error-balance:{}", command.account),
                            ),
                        },
                    };
                    audit
                        .record(audit_entry)
                        .await
                        .expect("local audit records bridged operation");
                    let _ignored = command.reply.send(outcome);
                }
            }
        }
    }

    async fn verify_gateway_operations(gateway: &RemoteRef<VaultGateway>) {
        assert_eq!(
            gateway
                .deposit("alpha".to_owned(), 100)
                .await
                .expect("remote deposit alpha"),
            Ok(100)
        );
        assert_eq!(
            gateway
                .deposit("beta".to_owned(), 50)
                .await
                .expect("remote deposit beta"),
            Ok(50)
        );
        assert_eq!(
            gateway
                .withdraw("alpha".to_owned(), 35)
                .await
                .expect("remote withdraw alpha"),
            Ok(65)
        );
        assert_eq!(
            gateway
                .withdraw("alpha".to_owned(), 200)
                .await
                .expect("remote overdrawn alpha"),
            Err(VaultGatewayError::Overdrawn {
                balance: 65,
                requested: 200,
            })
        );
        assert_eq!(
            gateway
                .balance("alpha".to_owned())
                .await
                .expect("remote balance alpha"),
            Ok(65)
        );
        assert_eq!(
            gateway
                .balance("beta".to_owned())
                .await
                .expect("remote balance beta"),
            Ok(50)
        );
    }

    async fn verify_authority_and_audit(
        authority: &RecordingAuthority,
        observed_runtime: &Arc<Mutex<Option<RuntimeSessionId>>>,
        host_aid: NodeAid,
        namespace: &Namespace,
        local_audit: &ActorRef<LocalAuditLedger>,
    ) {
        let alpha_scope = namespace
            .placement(&EntityId::new("alpha".to_owned()))
            .expect("alpha placement scope");
        let beta_scope = namespace
            .placement(&EntityId::new("beta".to_owned()))
            .expect("beta placement scope");
        let live_runtime = {
            let guard = observed_runtime.lock().expect("observed runtime lock");
            guard
                .clone()
                .expect("ObservingIdentity captured live RuntimeSessionId")
        };
        let expected_holder = PlacementHolder {
            node: host_aid,
            runtime: live_runtime,
        };
        let holders = authority.observed_holders();
        assert!(
            holders.len() >= 4,
            "expected reserve+confirm holders across alpha and beta, got {holders:?}"
        );
        assert!(
            holders.iter().all(|holder| holder == &expected_holder),
            "every placement holder must match live HostIdentity {expected_holder:?}, got {holders:?}"
        );
        let held = authority.held_entity_holders();
        assert_eq!(
            held.get(&alpha_scope.actor),
            Some(&expected_holder),
            "alpha durable entity must be held by live HostIdentity"
        );
        assert_eq!(
            held.get(&beta_scope.actor),
            Some(&expected_holder),
            "beta durable entity must be held by live HostIdentity"
        );
        let audit_entries = local_audit
            .entries()
            .await
            .expect("read local audit ledger");
        assert_eq!(
            audit_entries,
            vec![
                "deposit:alpha:100=100".to_owned(),
                "deposit:beta:50=50".to_owned(),
                "withdraw:alpha:35=65".to_owned(),
                "overdrawn:alpha:200".to_owned(),
                "balance:alpha=65".to_owned(),
                "balance:beta=50".to_owned(),
            ]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[allow(
        clippy::too_many_lines,
        reason = "keep the complete test scenario and its assertions together"
    )]
    async fn cohosted_durable_store_bridges_remote_client_calls_with_live_host_identity() {
        timeout(BOUND, async {
            let mut plan = plan_topology(TopologyPattern::ClientsViaRouter);
            let router_plan = plan.take_node(ROUTER_A);
            let remote_client_plan = plan.take_node(CLIENT_A);
            let host_plan = plan.take_node(CLIENT_B);
            let host_aid = host_plan.aid.clone();

            let family = ProtocolName::try_from(Box::<str>::from("durable-vault"))
                .expect("valid durable family");
            let namespace = Namespace::new(
                deployment(),
                TenantId::default(),
                family.clone(),
                PrincipalAid::from(host_aid.clone()),
            );
            let authority = RecordingAuthority::new(namespace.clone(), family);
            let observed_runtime = Arc::new(Mutex::new(None));
            let host_identity = ObservingIdentity::new(
                SimulatedMeshIdentity::new(
                    host_aid.clone(),
                    deployment(),
                    host_plan.network,
                    SECRET,
                ),
                Arc::clone(&observed_runtime),
            );
            let (command_tx, command_rx) = mpsc::channel(16);
            let (stop_tx, stop_rx) = oneshot::channel();

            let router = start_client_only_node(router_plan).await;
            let remote_client = start_client_only_node(remote_client_plan).await;
            let mut host = App::begin()
                .store(StoreConfig::new(Store::new(InMemoryStore::new())).assigned(
                    namespace.clone(),
                    authority.clone(),
                    AssignedKeys::Shared,
                ))
                .test_identity(host_identity)
                .open()
                .await
                .expect("co-hosted durable remote app starts");
            let durable_vaults = host
                .entity(DurableVault)
                .await
                .expect("co-hosted durable remote app starts");
            let local_audit = host
                .actor(LocalAuditLedger::default())
                .await
                .expect("co-hosted durable remote app starts");
            host.actor(VaultGateway::new(command_tx).expose())
                .await
                .expect("co-hosted durable remote app starts");
            let host = host
                .ready()
                .await
                .expect("co-hosted durable remote app starts");

            let mut entities = BTreeMap::new();
            entities.insert("alpha".to_owned(), durable_vaults.get("alpha".to_owned()));
            entities.insert("beta".to_owned(), durable_vaults.get("beta".to_owned()));
            let bridge = tokio::spawn(run_vault_bridge(
                entities,
                local_audit.clone(),
                command_rx,
                stop_rx,
            ));

            let gateway = remote_client.remote::<VaultGateway>(host_aid.clone());
            await_gateway_ready(&gateway).await;
            verify_gateway_operations(&gateway).await;
            verify_authority_and_audit(
                &authority,
                &observed_runtime,
                host_aid,
                &namespace,
                &local_audit,
            )
            .await;
            drop(local_audit);

            // Deterministic 4-step teardown: remote client -> bridge -> host -> router.
            remote_client
                .shutdown()
                .await
                .expect("remote client retires");
            let _ignored = stop_tx.send(());
            bridge.await.expect("vault bridge task joins cleanly");

            let report = host
                .shutdown_with_report()
                .await
                .expect("durable host retires cleanly");
            assert_eq!(
                report.assessment().retirement(),
                RetirementAssessment::Established
            );
            assert_eq!(
                report.assessment().failures(),
                ActorFailureAssessment::NoFailuresFound
            );
            assert_eq!(report.families().len(), 1);
            assert!(
                report.families()[0].evidence::<DurableVault>().is_some(),
                "durable family retirement report must carry DurableVault evidence"
            );

            router.shutdown().await.expect("router retires");
        })
        .await
        .expect("co-hosted durable store scenario completes within bound");
    }
}
