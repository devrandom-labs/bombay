//! Which nodes startup waits for, and who may ask whether this one is ready.

use super::super::Network;
use super::{TransportSession, UPSTREAM_PROBE_TIMEOUT, ready_key};
use core::slice::from_ref;
use core::time::Duration;
use tokio::time::{sleep, timeout};
use zenoh::key_expr::KeyExpr;

#[path = "../network_support/mod.rs"]
#[allow(
    clippy::duplicate_mod,
    reason = "every compile root mounts the same shared TLS fixture"
)]
mod network_support;
use network_support::certificates::{Holder, deployment_roots, endpoints};
use network_support::network::reserve_localhost_addresses;

const LIMIT: Duration = Duration::from_secs(10);

async fn router(address: &str) -> TransportSession {
    let network = Network::router(
        endpoints(&Holder::Router, vec![address.to_owned()]),
        None,
        deployment_roots(),
    );
    TransportSession::open(&network)
        .await
        .expect("the router opens")
}

async fn client(router: &str) -> TransportSession {
    let network = Network::client(
        endpoints(&Holder::Caller, vec![router.to_owned()]),
        deployment_roots(),
    );
    TransportSession::open(&network)
        .await
        .expect("the client opens")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_answers_its_exact_readiness_key_and_no_wildcard() {
    let [address] = reserve_localhost_addresses();
    let router = router(&address).await;
    let client = client(&address).await;
    let exact = ready_key(router.native().zid());
    for (asked, expected) in [
        (exact.as_str(), vec![exact.clone()]),
        ("bombay/v1-ready/*", Vec::new()),
        ("bombay/**", Vec::new()),
    ] {
        let replies = client
            .native()
            .get(KeyExpr::try_from(asked).expect("a key expression"))
            .timeout(LIMIT)
            .await
            .expect("the query is sent");
        let mut answered = Vec::new();
        while let Ok(reply) = replies.recv_async().await {
            let sample = reply.into_result().expect("a sample, not a timeout");
            answered.push(sample.key_expr().to_string());
        }
        assert_eq!(answered, expected, "asked {asked}");
    }
    client.close().await.expect("the client closes");
    router.close().await.expect("the router closes");
}

/// The addresses are host names, while the SDK reports links by socket address.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_link_this_node_dialed_satisfies_an_upstream() {
    let [upstream_address, hub_address, absent] = reserve_localhost_addresses();
    let upstream = router(&upstream_address).await;
    let hub = Network::router(
        endpoints(&Holder::Router, vec![hub_address.clone()]),
        Some(endpoints(&Holder::Caller, vec![upstream_address.clone()])),
        deployment_roots(),
    );
    let hub = TransportSession::open(&hub).await.expect("the hub opens");
    let downstream = Network::router(
        endpoints(&Holder::Router, vec!["localhost:0".to_owned()]),
        Some(endpoints(&Holder::Caller, vec![hub_address])),
        deployment_roots(),
    );
    let downstream = TransportSession::open(&downstream)
        .await
        .expect("the downstream router opens");
    let inbound = downstream.native().zid();
    timeout(LIMIT, async {
        while !hub
            .answers_ready(inbound, UPSTREAM_PROBE_TIMEOUT)
            .await
            .expect("the hub can ask its downstream router")
        {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the inbound router is linked and ready");

    let reached = timeout(LIMIT, hub.await_upstreams(from_ref(&upstream_address))).await;
    reached
        .expect("the dialed upstream is recognized by its host name")
        .expect("the hub can ask its upstream");
    for upstreams in [vec![absent.clone()], vec![upstream_address, absent]] {
        assert!(
            timeout(Duration::from_millis(300), hub.await_upstreams(&upstreams))
                .await
                .is_err(),
            "{upstreams:?} must not be satisfied by the inbound router"
        );
    }
    for session in [downstream, hub, upstream] {
        session.close().await.expect("the session closes");
    }
}
