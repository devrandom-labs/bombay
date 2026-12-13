//! Exhaustive Zenoh `Client`/`Peer`/`Router` topology, direction, and role
//! self-call verification over real mTLS meshes.
#![cfg(feature = "remote")]

mod network_support;

use core::time::Duration;
use std::collections::BTreeMap;
use std::net::TcpListener;

use bombay::ports::identity::{AuthorizationDenial, DeploymentId, NodeAid};
use bombay::prelude::*;
use bombay::remote::{
    ConfiguredIdentity, ConnectionEndpoints, Exposed, Network, RemoteRefusal, RemoteUncertainty,
};
use bombay::testing::SimulatedMeshIdentity;
use network_support::certificates::{Holder, deployment_roots, endpoints};
use network_support::network::reserve_listener;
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
const READY_POLL: Duration = Duration::from_millis(10);

type SimulatedMesh = ConfiguredIdentity<SimulatedMeshIdentity>;
type CounterActors = (Exposed<MatrixCounter>, ());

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

struct MeshMember<Actors: Registrations, Store = ()> {
    aid: NodeAid,
    role: NodeRole,
    app: RunningApp<Actors, Store, SimulatedMesh>,
}

struct TopologyCluster<Actors: Registrations, Store = ()> {
    members: Vec<MeshMember<Actors, Store>>,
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

/// Reserve all local ephemeral ports simultaneously so two listeners in one
/// topology can never collide on a reused port before their sessions bind.
fn reserve_localhost_addresses<const N: usize>() -> [String; N] {
    let listeners: Vec<TcpListener> = (0..N).map(|_| reserve_listener()).collect();
    let addresses: Vec<String> = listeners
        .iter()
        .map(|listener| {
            format!(
                "localhost:{}",
                listener.local_addr().expect("listener is bound").port()
            )
        })
        .collect();
    drop(listeners);
    addresses
        .try_into()
        .expect("exact reserved address count matches N")
}

fn single_endpoint(holder: &Holder, address: String) -> ConnectionEndpoints {
    endpoints(holder, vec![address])
}

fn planned_peer(
    node: &'static str,
    listen: Option<ConnectionEndpoints>,
    connect: Option<ConnectionEndpoints>,
) -> PlannedNode {
    PlannedNode {
        aid: aid(node),
        role: NodeRole::Peer,
        network: Network::peer(listen, connect, deployment_roots()),
    }
}

fn planned_router(
    node: &'static str,
    listen: ConnectionEndpoints,
    connect: Option<ConnectionEndpoints>,
) -> PlannedNode {
    PlannedNode {
        aid: aid(node),
        role: NodeRole::Router,
        network: Network::router(listen, connect, deployment_roots()),
    }
}

fn planned_client(node: &'static str, connect: ConnectionEndpoints) -> PlannedNode {
    PlannedNode {
        aid: aid(node),
        role: NodeRole::Client,
        network: Network::client(connect, deployment_roots()),
    }
}

fn plan_topology(pattern: TopologyPattern) -> TopologyPlan {
    let nodes = match pattern {
        TopologyPattern::PeerAsymmetric => {
            let [addr_a] = reserve_localhost_addresses::<1>();
            vec![
                planned_peer(
                    PEER_A,
                    Some(single_endpoint(&Holder::Recipient, addr_a.clone())),
                    None,
                ),
                planned_peer(PEER_B, None, Some(single_endpoint(&Holder::Caller, addr_a))),
            ]
        }
        TopologyPattern::PeerSymmetric => {
            let [addr_a, addr_b] = reserve_localhost_addresses::<2>();
            vec![
                planned_peer(
                    PEER_A,
                    Some(single_endpoint(&Holder::Recipient, addr_a.clone())),
                    Some(single_endpoint(&Holder::Caller, addr_b.clone())),
                ),
                planned_peer(
                    PEER_B,
                    Some(single_endpoint(&Holder::Router, addr_b)),
                    Some(single_endpoint(&Holder::Recipient, addr_a)),
                ),
            ]
        }
        TopologyPattern::ClientsViaRouter => {
            let [addr_r] = reserve_localhost_addresses::<1>();
            vec![
                planned_router(
                    ROUTER_A,
                    single_endpoint(&Holder::Router, addr_r.clone()),
                    None,
                ),
                planned_client(CLIENT_A, single_endpoint(&Holder::Caller, addr_r.clone())),
                planned_client(CLIENT_B, single_endpoint(&Holder::Recipient, addr_r)),
            ]
        }
        TopologyPattern::ClientAndRouter => {
            let [addr_r] = reserve_localhost_addresses::<1>();
            vec![
                planned_router(
                    ROUTER_A,
                    single_endpoint(&Holder::Router, addr_r.clone()),
                    None,
                ),
                planned_client(CLIENT_A, single_endpoint(&Holder::Caller, addr_r)),
            ]
        }
        TopologyPattern::ClientRouterPeer => {
            let [addr_r, addr_p] = reserve_localhost_addresses::<2>();
            vec![
                planned_router(
                    ROUTER_A,
                    single_endpoint(&Holder::Router, addr_r.clone()),
                    None,
                ),
                planned_client(CLIENT_A, single_endpoint(&Holder::Caller, addr_r.clone())),
                planned_peer(
                    PEER_A,
                    Some(single_endpoint(&Holder::Recipient, addr_p)),
                    Some(single_endpoint(&Holder::Recipient, addr_r)),
                ),
            ]
        }
        TopologyPattern::MultiRouterFederation => {
            let [addr_r1, addr_r2] = reserve_localhost_addresses::<2>();
            vec![
                planned_router(
                    ROUTER_A,
                    single_endpoint(&Holder::Router, addr_r1.clone()),
                    None,
                ),
                planned_router(
                    ROUTER_B,
                    single_endpoint(&Holder::Recipient, addr_r2.clone()),
                    Some(single_endpoint(&Holder::Caller, addr_r1.clone())),
                ),
                planned_client(CLIENT_A, single_endpoint(&Holder::Caller, addr_r1)),
                planned_client(CLIENT_B, single_endpoint(&Holder::Recipient, addr_r2)),
            ]
        }
    };
    TopologyPlan { pattern, nodes }
}

async fn start_counter_member(
    planned: PlannedNode,
    denied: Option<DeniedMethod>,
) -> Result<MeshMember<CounterActors>, StartupError> {
    let mut identity =
        SimulatedMeshIdentity::new(planned.aid.clone(), deployment(), planned.network, SECRET);
    if let Some(rule) = denied
        && aid(rule.node) == planned.aid
    {
        identity = identity.deny(rule.method);
    }
    let app = App::new()
        .test_identity(identity)
        .actor(MatrixCounter::default().expose())
        .start()
        .await?;
    Ok(MeshMember {
        aid: planned.aid,
        role: planned.role,
        app,
    })
}

impl TopologyCluster<CounterActors> {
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

impl<Actors: Registrations, Store> TopologyCluster<Actors, Store> {
    fn member(&self, qb64: &str) -> &MeshMember<Actors, Store> {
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
async fn await_counter_ready(counter: &RemoteRef<MatrixCounter, SimulatedMeshIdentity>) {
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

async fn run_directed_hops(cluster: &TopologyCluster<CounterActors>, hops: &[DirectedHop]) {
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
    timeout(BOUND, async {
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
    })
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
    cluster: &TopologyCluster<CounterActors>,
    node: &'static str,
    expected: u64,
    context: &str,
) {
    let local_value = cluster
        .member(node)
        .app
        .actor::<MatrixCounter, _>()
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
        verify_role_self_call(
            TopologyPattern::PeerAsymmetric,
            NodeRole::Peer,
            PEER_A,
            PEER_B,
        )
        .await;
        verify_role_self_call(
            TopologyPattern::PeerAsymmetric,
            NodeRole::Peer,
            PEER_B,
            PEER_A,
        )
        .await;
        verify_role_self_call(
            TopologyPattern::ClientAndRouter,
            NodeRole::Router,
            ROUTER_A,
            CLIENT_A,
        )
        .await;
        verify_role_self_call(
            TopologyPattern::ClientAndRouter,
            NodeRole::Client,
            CLIENT_A,
            ROUTER_A,
        )
        .await;
    })
    .await
    .expect("all three role self-calls complete within bound");
}
