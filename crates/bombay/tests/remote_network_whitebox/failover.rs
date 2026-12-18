//! Live mTLS transport witnesses for `ConnectStrategy::PriorityFailover`.

use super::super::super::TransportSession;
use super::super::{ConnectStrategy, Network};
use super::network_support::certificates::{Holder, deployment_roots, endpoints};
use super::network_support::network::reserve_localhost_addresses;
use super::network_support::silent_peer::SilentPeer;
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout};
use zenoh::config::ZenohId;

const STARTUP_DEADLINE: Duration = Duration::from_secs(5);
const TRANSPORT_POLL_DEADLINE: Duration = Duration::from_secs(2);
const TRANSPORT_POLL_INTERVAL: Duration = Duration::from_millis(10);
const NO_DIAL_WINDOW: Duration = Duration::from_millis(100);

async fn open_router() -> (TransportSession, String) {
    let router_network = Network::router(
        endpoints(&Holder::Router, vec!["localhost:0".into()]),
        None,
        deployment_roots(),
    );
    let router = timeout(STARTUP_DEADLINE, TransportSession::open(&router_network))
        .await
        .expect("router startup finishes within deadline")
        .expect("router opens cleanly");
    let [locator]: [_; 1] = router
        .native()
        .info()
        .locators()
        .await
        .try_into()
        .expect("router binds exactly one TLS locator");
    let address = locator.address().as_str().to_owned();
    (router, address)
}

async fn wait_for_transport(router: &TransportSession, expected_client: ZenohId) {
    let started = Instant::now();
    loop {
        let seen = router
            .native()
            .info()
            .transports()
            .await
            .any(|transport| *transport.zid() == expected_client);
        if seen {
            return;
        }
        assert!(
            started.elapsed() < TRANSPORT_POLL_DEADLINE,
            "router never observed transport for client {expected_client}"
        );
        sleep(TRANSPORT_POLL_INTERVAL).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn priority_failover_immediately_falls_over_on_connection_refused() {
    let (secondary_router, secondary_addr) = open_router().await;
    let [unused_primary] = reserve_localhost_addresses::<1>();
    assert_ne!(
        unused_primary, secondary_addr,
        "unused primary port must not collide with secondary router"
    );

    let client_network = Network::client_with_strategy(
        endpoints(&Holder::Caller, vec![unused_primary, secondary_addr]),
        ConnectStrategy::PriorityFailover,
        deployment_roots(),
    );
    let client = timeout(STARTUP_DEADLINE, TransportSession::open(&client_network))
        .await
        .expect("ECONNREFUSED failover finishes well before open_timeout")
        .expect("client falls over to secondary router");

    wait_for_transport(&secondary_router, client.native().zid()).await;

    client.close().await.expect("client closes cleanly");
    secondary_router
        .close()
        .await
        .expect("secondary router closes cleanly");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn priority_failover_stops_at_primary_without_dialing_secondary() {
    let (primary_router, primary_addr) = open_router().await;
    let silent_secondary = SilentPeer::bind();

    let client_network = Network::mobile_client(
        endpoints(
            &Holder::Caller,
            vec![primary_addr, silent_secondary.locator()],
        ),
        deployment_roots(),
    );
    let client = timeout(STARTUP_DEADLINE, TransportSession::open(&client_network))
        .await
        .expect("priority failover connects to primary immediately without stalling on secondary")
        .expect("client connects to primary router");

    wait_for_transport(&primary_router, client.native().zid()).await;
    silent_secondary.assert_no_dial_within(NO_DIAL_WINDOW).await;

    client.close().await.expect("client closes cleanly");
    primary_router
        .close()
        .await
        .expect("primary router closes cleanly");
}
