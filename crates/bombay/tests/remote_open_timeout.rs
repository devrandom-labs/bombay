//! `Network::open_timeout` bounds, and how startup treats a router's upstream.
#![cfg(feature = "remote")]

mod network_support;

use bombay::actor;
use bombay::remote::{
    ConnectStrategy, MeshStartupError, Network, NodeAid, RemoteActor, TransportStartupError,
};
use bombay::testing::SimulatedMeshIdentity;
use bombay::{App, StartupError};
use core::time::Duration;
use network_support::network::{endpoints, listening, reserve_localhost_addresses};
use tokio::net::TcpStream;
use tokio::time::{Instant, sleep};

const UPSTREAM: &str = "EGhvc3QwAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const DOWNSTREAM: &str = "EGhvc3QyAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const HUB: &str = "EGhvc3QxAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

struct Ping;

#[actor(remote)]
impl Ping {
    pub fn ping(&self, value: u64) -> u64 {
        value + 1
    }
}

fn aid(node: &str) -> NodeAid {
    node.parse().expect("a fixture AID")
}

/// Every node of one deployment proves with the same secret.
fn identity(node: &str, network: Network) -> SimulatedMeshIdentity {
    SimulatedMeshIdentity::new(
        aid(node),
        "open-timeout"
            .to_owned()
            .into_boxed_str()
            .try_into()
            .expect("a deployment"),
        network,
        1,
    )
}

fn with_open_timeout(open_timeout: Duration) -> SimulatedMeshIdentity {
    let mut network = listening();
    network.open_timeout = open_timeout;
    identity(UPSTREAM, network)
}

fn router(address: String, upstream: Option<String>) -> Network {
    let router = Network::router(endpoints(vec![address]));
    match upstream {
        Some(upstream) => router.with_upstream(endpoints(vec![upstream])),
        None => router,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_timeout_accepts_its_bounds_and_refuses_everything_outside_them() {
    for accepted in [Duration::from_millis(100), Duration::from_secs(600)] {
        let app = App::begin()
            .test_identity(with_open_timeout(accepted))
            .open()
            .await
            .expect("a bound is valid");
        app.ready()
            .await
            .expect("a bound is valid")
            .shutdown()
            .await
            .expect("clean shutdown");
    }
    for refused in [
        Duration::ZERO,
        Duration::from_millis(99),
        Duration::from_micros(100_001),
        Duration::from_millis(600_001),
        Duration::MAX,
    ] {
        let error = App::begin()
            .test_identity(with_open_timeout(refused))
            .open()
            .await
            .expect_err("an unsupported timeout");
        assert!(
            matches!(
                error,
                StartupError::Mesh {
                    error: MeshStartupError::Transport(TransportStartupError::Unsupported {
                        field: "transport/unicast/open_timeout"
                    }),
                    ..
                }
            ),
            "{refused:?}: {error:?}"
        );
    }
}

/// The call is not retried: startup itself must have waited for the route.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_started_router_reaches_its_upstream_on_the_first_call() {
    let [upstream_address, hub_address] = reserve_localhost_addresses();
    let mut upstream = App::begin()
        .test_identity(identity(UPSTREAM, router(upstream_address.clone(), None)))
        .open()
        .await
        .expect("the upstream router starts");
    upstream
        .actor(Ping.expose())
        .await
        .expect("the upstream router starts");
    let upstream = upstream.ready().await.expect("the upstream router starts");
    let hub = App::begin()
        .test_identity(identity(HUB, router(hub_address, Some(upstream_address))))
        .open()
        .await
        .expect("the hub router starts");
    let hub = hub.ready().await.expect("the hub router starts");
    assert_eq!(
        hub.remote::<Ping>(aid(UPSTREAM))
            .ping(10)
            .await
            .expect("the first call finds the upstream"),
        11
    );
    hub.shutdown().await.expect("the hub retires");
    upstream.shutdown().await.expect("the upstream retires");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_absent_upstream_delays_a_router_but_does_not_fail_it() {
    let [absent, hub_address] = reserve_localhost_addresses();
    let began = Instant::now();
    let hub = App::begin()
        .test_identity(identity(HUB, router(hub_address, Some(absent))))
        .open()
        .await
        .expect("a router starts without its upstream");
    let hub = hub
        .ready()
        .await
        .expect("a router starts without its upstream");
    let waited = began.elapsed();
    assert!(
        (Duration::from_millis(500)..Duration::from_secs(5)).contains(&waited),
        "startup waited {waited:?}"
    );
    hub.shutdown().await.expect("the hub retires");
}

/// The downstream router dials the hub while the hub still waits for its own upstream.
/// It is linked and answers readiness queries, but it is not the upstream. On a very slow
/// host it can link too late to matter; `remote_session_whitebox` fixes that order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_inbound_router_does_not_stand_in_for_an_absent_upstream() {
    let [absent, hub_address, downstream_address] = reserve_localhost_addresses();
    let began = Instant::now();
    let hub = async {
        let hub = App::begin()
            .test_identity(identity(HUB, router(hub_address.clone(), Some(absent))))
            .open()
            .await
            .expect("a router starts without its upstream");
        let hub = hub
            .ready()
            .await
            .expect("a router starts without its upstream");
        (hub, began.elapsed())
    };
    let downstream = async {
        // An SDK that is refused once dials again only after a second.
        while TcpStream::connect(&hub_address).await.is_err() {
            sleep(Duration::from_millis(1)).await;
        }
        let app = App::begin()
            .test_identity(identity(
                DOWNSTREAM,
                router(downstream_address, Some(hub_address.clone())),
            ))
            .open()
            .await
            .expect("the downstream router starts");
        app.ready().await.expect("the downstream router starts")
    };
    let ((hub, hub_waited), downstream) = tokio::join!(hub, downstream);
    assert!(
        (Duration::from_millis(500)..Duration::from_secs(5)).contains(&hub_waited),
        "the hub waited {hub_waited:?}"
    );
    downstream.shutdown().await.expect("the downstream retires");
    hub.shutdown().await.expect("the hub retires");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failover_client_does_not_wait_for_its_backup_address() {
    let [reachable, backup] = reserve_localhost_addresses();
    let mut upstream = App::begin()
        .test_identity(identity(UPSTREAM, router(reachable.clone(), None)))
        .open()
        .await
        .expect("the reachable router starts");
    upstream
        .actor(Ping.expose())
        .await
        .expect("the reachable router starts");
    let upstream = upstream.ready().await.expect("the reachable router starts");
    let began = Instant::now();
    let client = App::begin()
        .test_identity(identity(
            HUB,
            Network::client_with_strategy(
                endpoints(vec![reachable, backup]),
                ConnectStrategy::PriorityFailover,
            ),
        ))
        .open()
        .await
        .expect("the client connects to its first address");
    let client = client
        .ready()
        .await
        .expect("the client connects to its first address");
    let waited = began.elapsed();
    assert_eq!(
        client
            .remote::<Ping>(aid(UPSTREAM))
            .ping(1)
            .await
            .expect("the first call finds the upstream"),
        2
    );
    assert!(
        waited < Duration::from_millis(200),
        "startup took {waited:?}"
    );
    client.shutdown().await.expect("the client retires");
    upstream.shutdown().await.expect("the upstream retires");
}
