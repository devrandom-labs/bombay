//! Live mTLS and revocation-eviction verification for Gap `B11` (`MeshControl`):
//! - `reprobe_preferred_endpoints`: roaming `ConnectStrategy::PriorityFailover`
//!   client fails over to fallback router while preferred LAN router is offline,
//!   reports `NoPreferredReachable`, then migrates cleanly back to the preferred
//!   LAN router (`Migrated` -> `AlreadyPreferred`) while preserving runtime identity
//!   and active declarations.
//! - `update_connect_endpoints`: validates non-empty mTLS connect addresses
//!   (rejecting empty lists, plaintext `tcp/` downgrades, and zero timeouts) and
//!   migrates live connectivity to a newly discovered router endpoint.
//! - `evict_principal`: immediately purges replay-window sessions, cached routes,
//!   and active topic handles for a revoked `PrincipalAid`, fencing all stale
//!   inbound RPCs and topic publications below `min_authority_revision` while
//!   admitting calls once authority rotates to `>= min_authority_revision`.
#![cfg(feature = "remote")]

mod network_support;

use core::future::Future;
use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;
use std::sync::{Arc, Mutex};

use bombay::ports::identity::{
    DeploymentId as IdentityDeploymentId, EvidenceClaims, IdentityAssurance, PrincipalAid,
    ProofSubject, ProtectionInput, ProtocolName, RevocationFloorState, TenantId,
    VerificationFailure, VerificationInput,
};
use bombay::prelude::*;
use bombay::remote::{
    AuthorizationDenial, AuthorizationRefusal, ConfiguredIdentity, ConnectEndpoints, DeploymentId,
    EndpointSelectionReport, Exposed, MeshControl, MeshControlError, Network, NodeAid,
    RemoteCallError, RemoteRefusal, TopicName, TopicOperation, TopicPublishError, TopicPublisher,
    TopicPublisherConfig, TopicRecv, TopicReplayCapacity, TopicReplayError, TopicSubscriberConfig,
    TopicSubscriberGate, TopicSubscriptionEnd,
};
use bombay::testing::{SimulatedMeshIdentity, SimulatedProofError, SimulatedTopicAuthority};
use network_support::certificates::{Holder, deployment_roots, endpoints};
use network_support::network::reserve_localhost_addresses;
use serde::{Deserialize, Serialize};
use tokio::time::{sleep, timeout};

const LAN_ROUTER_AID: &str = "EHJvdXRlcmEAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CLOUD_ROUTER_AID: &str = "EHJvdXRlcmIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const THIRD_ROUTER_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CLIENT_AID: &str = "DGNsaWVudGEAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const PEER_PUB_AID: &str = "EHBlZXJhAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECRET: u64 = 0x5eed;
const BOUND: Duration = Duration::from_secs(30);
const CALL_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct BumpReceipt {
    tag: String,
    count: u64,
}

#[derive(Clone, Default)]
struct RouterCounter {
    tag: String,
    count: u64,
}

#[bombay::actor(remote)]
impl RouterCounter {
    fn bump(&mut self, delta: u64) -> BumpReceipt {
        self.count = self.count.saturating_add(delta);
        BumpReceipt {
            tag: self.tag.clone(),
            count: self.count,
        }
    }
}

type RouterApp =
    RunningApp<(Exposed<RouterCounter>, ()), (), ConfiguredIdentity<SimulatedMeshIdentity>>;

fn node_aid(qb64: &str) -> NodeAid {
    qb64.parse().expect("valid test NodeAid")
}

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("b11-mesh-control")).expect("valid deployment")
}

async fn start_router(aid_qb64: &str, listen_addr: &str, tag: &str) -> RouterApp {
    App::new()
        .test_identity(SimulatedMeshIdentity::new(
            node_aid(aid_qb64),
            deployment(),
            Network::router(
                endpoints(&Holder::Router, vec![listen_addr.to_owned()]),
                None,
                deployment_roots(),
            ),
            SECRET,
        ))
        .actor(
            RouterCounter {
                tag: tag.to_owned(),
                count: 0,
            }
            .expose(),
        )
        .start()
        .await
        .expect("router starts")
}

async fn wait_for_bump(
    remote: &RemoteRef<RouterCounter, SimulatedMeshIdentity>,
    delta: u64,
) -> BumpReceipt {
    let mut last_err = None;
    for _ in 0..60 {
        match remote.bump(delta).await {
            Ok(reply) => return reply,
            Err(err) => last_err = Some(err),
        }
        sleep(Duration::from_millis(25)).await;
    }
    panic!("remote RouterCounter did not become reachable within bound; last={last_err:?}");
}

async fn assert_endpoint_validation_guards(control: &MeshControl<SimulatedMeshIdentity>) {
    assert!(matches!(
        control
            .reprobe_preferred_endpoints_with_timeout(Duration::ZERO)
            .await,
        Err(MeshControlError::ZeroProbeTimeout)
    ));
    assert!(
        ConnectEndpoints::try_new(Vec::<String>::new()).is_err(),
        "empty connect endpoint list must be rejected at construction"
    );
    assert!(
        ConnectEndpoints::try_new(["tcp/127.0.0.1:7447"]).is_err(),
        "plaintext scheme injection must be rejected at construction"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn b11_mesh_control_reprobes_priority_failover_and_updates_connect_endpoints() {
    timeout(BOUND, async {
        let [lan_addr, cloud_addr, third_addr] = reserve_localhost_addresses::<3>();
        let cloud_router = start_router(CLOUD_ROUTER_AID, &cloud_addr, "cloud").await;

        let client_app = App::new()
            .test_identity(SimulatedMeshIdentity::new(
                node_aid(CLIENT_AID),
                deployment(),
                Network::mobile_client(
                    endpoints(&Holder::Caller, vec![lan_addr.clone(), cloud_addr.clone()]),
                    deployment_roots(),
                ),
                SECRET,
            ))
            .actor_with(|ctx| {
                let _startup_control = ctx.mesh_control();
                RouterCounter {
                    tag: "client".to_owned(),
                    count: 0,
                }
            })
            .start()
            .await
            .expect("roaming client starts via fallback cloud router");

        let control = client_app.mesh_control();
        let to_cloud = client_app
            .remote::<RouterCounter>(node_aid(CLOUD_ROUTER_AID))
            .with_timeout(CALL_TIMEOUT);
        assert_eq!(wait_for_bump(&to_cloud, 3).await.count, 3);
        assert_endpoint_validation_guards(&control).await;

        let offline_report = control
            .reprobe_preferred_endpoints_with_timeout(Duration::from_millis(200))
            .await
            .expect("reprobe succeeds while preferred is offline");
        assert_eq!(
            offline_report,
            EndpointSelectionReport::NoPreferredReachable {
                current: Some(cloud_addr.clone().into_boxed_str()),
            }
        );

        let lan_router = start_router(LAN_ROUTER_AID, &lan_addr, "lan").await;
        let migrated = control
            .reprobe_preferred_endpoints_with_timeout(Duration::from_millis(750))
            .await
            .expect("reprobe migrates to preferred LAN router");
        assert_eq!(
            migrated,
            EndpointSelectionReport::Migrated {
                previous: Some(cloud_addr.into_boxed_str()),
                selected: lan_addr.clone().into_boxed_str(),
            }
        );

        let already = control
            .reprobe_preferred_endpoints_with_timeout(Duration::from_millis(250))
            .await
            .expect("second reprobe reports already preferred");
        assert_eq!(
            already,
            EndpointSelectionReport::AlreadyPreferred {
                endpoint: lan_addr.into_boxed_str(),
            }
        );

        let to_lan = client_app
            .remote::<RouterCounter>(node_aid(LAN_ROUTER_AID))
            .with_timeout(CALL_TIMEOUT);
        assert_eq!(wait_for_bump(&to_lan, 7).await.tag, "lan");

        let third_router = start_router(THIRD_ROUTER_AID, &third_addr, "third").await;
        let validated_third =
            ConnectEndpoints::try_new([third_addr.as_str()]).expect("valid TLS connect endpoint");
        let selected = control
            .update_connect_endpoints_with_timeout(validated_third, Duration::from_millis(750))
            .await
            .expect("dynamic connect endpoint update succeeds");
        assert_eq!(selected, Some(third_addr.into_boxed_str()));

        let to_third = client_app
            .remote::<RouterCounter>(node_aid(THIRD_ROUTER_AID))
            .with_timeout(CALL_TIMEOUT);
        assert_eq!(wait_for_bump(&to_third, 11).await.tag, "third");

        client_app.shutdown().await.expect("client retires");
        third_router.shutdown().await.expect("third router retires");
        lan_router.shutdown().await.expect("lan router retires");
        cloud_router.shutdown().await.expect("cloud router retires");
    })
    .await
    .expect("b11 endpoint reprobe and update test finishes within bound");
}

async fn start_peer(
    aid_qb64: &str,
    listen_addr: String,
    connect_addr: String,
    tag: &str,
    revision: Option<Arc<AtomicU64>>,
    topic_auth: SimulatedTopicAuthority,
) -> RouterApp {
    let mut identity = SimulatedMeshIdentity::new(
        node_aid(aid_qb64),
        deployment(),
        Network::peer(
            Some(endpoints(&Holder::Recipient, vec![listen_addr])),
            Some(endpoints(&Holder::Caller, vec![connect_addr])),
            deployment_roots(),
        ),
        SECRET,
    )
    .with_topic_authority(topic_auth);
    if let Some(rev) = revision {
        identity = identity.with_authority_revision(rev);
    }
    App::new()
        .test_identity(identity)
        .actor(
            RouterCounter {
                tag: tag.to_owned(),
                count: 0,
            }
            .expose(),
        )
        .start()
        .await
        .expect("peer starts")
}

async fn assert_stale_revisions_denied(
    peer_to_host: &RemoteRef<RouterCounter, SimulatedMeshIdentity>,
    caller_rev: &AtomicU64,
) {
    for stale_rev in [0_u64, 1_u64] {
        caller_rev.store(stale_rev, Ordering::Release);
        let denied = peer_to_host
            .bump(1)
            .await
            .expect_err("stale revision must be denied after eviction");
        assert!(matches!(
            denied,
            RemoteCallError::Denied(AuthorizationDenial::Forbidden)
        ));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn b11_mesh_control_evict_principal_fences_stale_rpcs_routes_and_topic_handles() {
    timeout(BOUND, async {
        let [host_addr, peer_addr, sibling_addr] = reserve_localhost_addresses::<3>();
        let topic = TopicName::try_from("alerts/security").expect("valid topic");
        let caller_rev = Arc::new(AtomicU64::new(0));
        let peer_topic_auth = SimulatedTopicAuthority::new();

        let host_app = start_peer(
            LAN_ROUTER_AID,
            host_addr.clone(),
            peer_addr.clone(),
            "host",
            None,
            SimulatedTopicAuthority::new(),
        )
        .await;
        let peer_app = start_peer(
            PEER_PUB_AID,
            peer_addr,
            host_addr.clone(),
            "peer",
            Some(Arc::clone(&caller_rev)),
            peer_topic_auth.clone(),
        )
        .await;
        let sibling_app = start_peer(
            THIRD_ROUTER_AID,
            sibling_addr,
            host_addr,
            "sibling",
            None,
            SimulatedTopicAuthority::new(),
        )
        .await;

        let peer_to_host = peer_app
            .remote::<RouterCounter>(node_aid(LAN_ROUTER_AID))
            .with_timeout(CALL_TIMEOUT);
        assert_eq!(wait_for_bump(&peer_to_host, 1).await.count, 1);
        let host_to_peer = host_app
            .remote::<RouterCounter>(node_aid(PEER_PUB_AID))
            .with_timeout(CALL_TIMEOUT);
        assert_eq!(wait_for_bump(&host_to_peer, 1).await.count, 1);

        let mut host_sub = host_app
            .topic_subscriber::<RouterCounter, String, _>(
                topic.clone(),
                TopicSubscriberConfig::standard(),
            )
            .await
            .expect("host opens subscriber");
        let peer_pub = peer_app
            .topic_publisher::<RouterCounter, String, _>(
                topic.clone(),
                TopicPublisherConfig::standard(),
            )
            .await
            .expect("peer opens publisher");
        let _matched = peer_pub
            .wait_for_subscribers(Duration::from_secs(3))
            .await
            .expect("subscriber matched");

        let _receipt = peer_pub
            .publish(&"before-revoke".to_owned())
            .await
            .expect("pub 1");
        let TopicRecv::Delivered(first) = host_sub.recv().await else {
            panic!("expected pre-revocation delivery");
        };
        assert_eq!(first.payload(), "before-revoke");

        let revoked_principal = PrincipalAid::from(node_aid(PEER_PUB_AID));
        let report = host_app
            .mesh_control()
            .evict_principal(revoked_principal.clone(), AuthorityRevision::new(2))
            .await;
        assert_eq!(report.evicted_replay_sessions, 1);
        assert_eq!(report.evicted_routes, 1);
        assert_eq!(report.evicted_topic_handles, 0);
        assert_eq!(report.floor_state, RevocationFloorState::Exact);

        assert_stale_revisions_denied(&peer_to_host, &caller_rev).await;
        assert_rotated_topic_publication(
            &peer_pub,
            &mut host_sub,
            &peer_topic_auth,
            &topic,
            revoked_principal,
        )
        .await;
        verify_post_rotation_and_local_eviction(
            &host_app,
            &sibling_app,
            &peer_to_host,
            &caller_rev,
            &mut host_sub,
        )
        .await;

        peer_pub.close().await.expect("peer publisher closes");
        sibling_app.shutdown().await.expect("sibling shuts down");
        peer_app.shutdown().await.expect("peer shuts down");
        host_app.shutdown().await.expect("host shuts down");
    })
    .await
    .expect("b11 evict_principal test finishes within bound");
}

async fn assert_rotated_topic_publication(
    peer_pub: &bombay::remote::TopicPublisher<String, SimulatedMeshIdentity>,
    host_sub: &mut bombay::remote::TopicSubscriber<String, SimulatedMeshIdentity>,
    peer_topic_auth: &SimulatedTopicAuthority,
    topic: &TopicName,
    revoked_principal: PrincipalAid,
) {
    let _stale = peer_pub
        .publish(&"stale-rev-0".to_owned())
        .await
        .expect("stale pub sent");
    peer_topic_auth.set_grant_issuer(topic.clone(), revoked_principal, 2);
    let _fresh = peer_pub
        .publish(&"rotated-rev-2".to_owned())
        .await
        .expect("fresh pub sent");
    let TopicRecv::Delivered(after_rotate) = host_sub.recv().await else {
        panic!("expected rotated rev-2 publication after dropping stale rev-0");
    };
    assert_eq!(after_rotate.payload(), "rotated-rev-2");
}

async fn verify_post_rotation_and_local_eviction(
    host_app: &RouterApp,
    sibling_app: &RouterApp,
    peer_to_host: &RemoteRef<RouterCounter, SimulatedMeshIdentity>,
    caller_rev: &AtomicU64,
    host_sub: &mut bombay::remote::TopicSubscriber<String, SimulatedMeshIdentity>,
) {
    caller_rev.store(2, Ordering::Release);
    assert_eq!(
        peer_to_host.bump(10).await.expect("rev 2 admitted").count,
        11
    );
    let dup_report = host_app
        .mesh_control()
        .evict_principal(
            PrincipalAid::from(node_aid(PEER_PUB_AID)),
            AuthorityRevision::new(2),
        )
        .await;
    assert_eq!(dup_report.evicted_replay_sessions, 0);

    let local_evict = host_app
        .mesh_control()
        .evict_principal(
            PrincipalAid::from(node_aid(LAN_ROUTER_AID)),
            AuthorityRevision::new(1),
        )
        .await;
    assert_eq!(local_evict.evicted_topic_handles, 1);
    assert!(matches!(
        host_sub.recv().await,
        TopicRecv::Ended(TopicSubscriptionEnd::Revoked(AuthorizationRefusal::Stale))
    ));

    // H1 defect inversion: evicting the local host principal at rev 1 must NEVER lock out
    // an innocent remote peer (`THIRD_ROUTER_AID`) operating at its own authority_revision = 0!
    let sibling_to_host = sibling_app
        .remote::<RouterCounter>(node_aid(LAN_ROUTER_AID))
        .with_timeout(CALL_TIMEOUT);
    assert_eq!(
        wait_for_bump(&sibling_to_host, 5).await.count,
        16,
        "innocent rev-0 peer must remain admitted after local host principal eviction"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn b11_evict_principal_fences_delegated_leaf_replay_sessions_and_grant_issuer_topics() {
    // Defect inversion (M-1A & M-1B): when `grant_issuer != caller.principal`, `binding.authority_revision`
    // belongs to `grant_issuer`, NOT the leaf caller.
    // 1. Evicting the delegated leaf caller (`min_authority_revision = 1`) after it called under
    //    `grant_issuer` at revision 5 MUST purge its replay session (`evicted_replay_sessions == 1`,
    //    not 0!) and deny subsequent delegated calls from that leaf.
    // 2. Evicting `grant_issuer` (`min_authority_revision = 6`) on a node holding a delegated
    //    `TopicPublisher` (`grant_issuer` at revision 5) MUST revoke that topic handle (`evicted_topic_handles == 1`),
    //    and evicting the leaf principal (`min_authority_revision = 1`) on a rotated rev-7 delegated
    //    handle MUST also revoke it (`evicted_topic_handles == 1`).
    timeout(BOUND, async {
        let [host_addr, leaf_addr] = reserve_localhost_addresses::<2>();
        let topic = TopicName::try_from("alerts/delegated").expect("valid topic");
        let issuer_principal = PrincipalAid::from(node_aid(THIRD_ROUTER_AID));
        let leaf_principal = PrincipalAid::from(node_aid(PEER_PUB_AID));
        let leaf_topic_auth = SimulatedTopicAuthority::new();
        leaf_topic_auth.set_grant_issuer(topic.clone(), issuer_principal.clone(), 5);

        let host_app = start_peer(
            LAN_ROUTER_AID,
            host_addr.clone(),
            leaf_addr.clone(),
            "host",
            None,
            SimulatedTopicAuthority::new(),
        )
        .await;

        let leaf_identity = SimulatedMeshIdentity::new(
            node_aid(PEER_PUB_AID),
            deployment(),
            Network::peer(
                Some(endpoints(&Holder::Recipient, vec![leaf_addr])),
                Some(endpoints(&Holder::Caller, vec![host_addr])),
                deployment_roots(),
            ),
            SECRET,
        )
        .with_grant_issuer(issuer_principal.clone())
        .with_authority_revision(Arc::new(AtomicU64::new(5)))
        .with_topic_authority(leaf_topic_auth.clone());

        let leaf_app = App::new()
            .test_identity(leaf_identity)
            .actor(
                RouterCounter {
                    tag: "leaf".to_owned(),
                    count: 0,
                }
                .expose(),
            )
            .start()
            .await
            .expect("delegated leaf starts");

        let leaf_to_host = leaf_app
            .remote::<RouterCounter>(node_aid(LAN_ROUTER_AID))
            .with_timeout(CALL_TIMEOUT);
        assert_eq!(wait_for_bump(&leaf_to_host, 4).await.count, 4);

        // M-1B: evict the leaf principal at floor 1 even though its request carried issuer rev 5!
        let leaf_rpc_evict = host_app
            .mesh_control()
            .evict_principal(leaf_principal.clone(), AuthorityRevision::new(1))
            .await;
        assert_eq!(
            leaf_rpc_evict.evicted_replay_sessions, 1,
            "delegated leaf session must not inherit grant_issuer revision 5 into max_seen_revision"
        );
        let denied = leaf_to_host
            .bump(1)
            .await
            .expect_err("evicted delegated leaf must be denied despite issuer rev 5");
        assert!(matches!(
            denied,
            RemoteCallError::Denied(AuthorizationDenial::Forbidden)
        ));

        assert_delegated_topic_evictions(
            &leaf_app,
            &leaf_topic_auth,
            topic.clone(),
            issuer_principal.clone(),
            leaf_principal,
        )
        .await;
        assert_a_lower_eviction_applies_the_recorded_floor(
            &leaf_app,
            &leaf_topic_auth,
            topic,
            issuer_principal,
        )
        .await;

        leaf_app.shutdown().await.expect("leaf shuts down");
        host_app.shutdown().await.expect("host shuts down");
    })
    .await
    .expect("delegated eviction test finishes within bound");
}

async fn assert_delegated_topic_evictions(
    leaf_app: &RouterApp,
    leaf_topic_auth: &SimulatedTopicAuthority,
    topic: TopicName,
    issuer_principal: PrincipalAid,
    leaf_principal: PrincipalAid,
) {
    let delegated_pub_v5 = leaf_app
        .topic_publisher::<RouterCounter, String, _>(
            topic.clone(),
            TopicPublisherConfig::standard(),
        )
        .await
        .expect("opens rev-5 delegated publisher");
    let issuer_topic_evict = leaf_app
        .mesh_control()
        .evict_principal(issuer_principal.clone(), AuthorityRevision::new(6))
        .await;
    assert_eq!(
        issuer_topic_evict.evicted_topic_handles, 1,
        "evicting grant_issuer above its revision must revoke delegated topic handles"
    );
    assert!(matches!(
        delegated_pub_v5
            .publish(&"fenced-by-issuer".to_owned())
            .await,
        Err(TopicPublishError::Revoked(AuthorizationRefusal::Stale))
    ));

    leaf_topic_auth.set_grant_issuer(topic.clone(), issuer_principal, 7);
    let delegated_pub_v7 = leaf_app
        .topic_publisher::<RouterCounter, String, _>(topic, TopicPublisherConfig::standard())
        .await
        .expect("opens rev-7 delegated publisher");
    let leaf_topic_evict = leaf_app
        .mesh_control()
        .evict_principal(leaf_principal, AuthorityRevision::new(1))
        .await;
    assert_eq!(
        leaf_topic_evict.evicted_topic_handles, 1,
        "evicting leaf principal must revoke delegated topic handles regardless of grant_issuer revision"
    );
    assert!(matches!(
        delegated_pub_v7.publish(&"fenced-by-leaf".to_owned()).await,
        Err(TopicPublishError::Revoked(AuthorizationRefusal::Stale))
    ));

    delegated_pub_v5.close().await.expect("close v5");
    delegated_pub_v7.close().await.expect("close v7");
}

async fn assert_a_lower_eviction_applies_the_recorded_floor(
    leaf_app: &RouterApp,
    leaf_topic_auth: &SimulatedTopicAuthority,
    topic: TopicName,
    issuer_principal: PrincipalAid,
) {
    // The recorded floor of 6 outlives a later, lower eviction, which must therefore still
    // end a handle that rests on revision 5.
    leaf_topic_auth.set_grant_issuer(topic.clone(), issuer_principal.clone(), 5);
    let delegated_pub_stale = leaf_app
        .topic_publisher::<RouterCounter, String, _>(topic, TopicPublisherConfig::standard())
        .await
        .expect("opens another rev-5 delegated publisher");
    let out_of_order_evict = leaf_app
        .mesh_control()
        .evict_principal(issuer_principal, AuthorityRevision::new(2))
        .await;
    assert_eq!(out_of_order_evict.evicted_topic_handles, 1);
    assert!(matches!(
        delegated_pub_stale
            .publish(&"fenced-by-recorded-floor".to_owned())
            .await,
        Err(TopicPublishError::Revoked(AuthorizationRefusal::Stale))
    ));
    delegated_pub_stale.close().await.expect("close stale");
}

#[derive(Default)]
struct AltCounter;

#[bombay::actor(remote)]
impl AltCounter {
    fn tag(&self) -> u64 {
        1
    }
}

struct PublisherConsumer {
    publisher: Arc<TopicPublisher<BumpReceipt, SimulatedMeshIdentity>>,
}

#[bombay::actor]
impl PublisherConsumer {
    fn publisher(&self) -> Arc<TopicPublisher<BumpReceipt, SimulatedMeshIdentity>> {
        Arc::clone(&self.publisher)
    }
}

struct ProtocolScopedIdentity {
    inner: SimulatedMeshIdentity,
    alt_issuer: PrincipalAid,
    alt_revision: u64,
    recorded_requests: Arc<Mutex<Vec<(String, PrincipalAid, u64)>>>,
}

impl MeshIdentity for ProtocolScopedIdentity {
    type Error = SimulatedProofError;

    fn node_aid(&self) -> &NodeAid {
        self.inner.node_aid()
    }

    fn principal(&self) -> PrincipalAid {
        self.inner.principal()
    }

    fn deployment(&self) -> &IdentityDeploymentId {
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

    fn grant_issuer(&self, target: &NodeAid, protocol: &ProtocolName) -> PrincipalAid {
        if protocol.as_str() == AltCounter::PROTOCOL {
            self.alt_issuer.clone()
        } else {
            self.inner.grant_issuer(target, protocol)
        }
    }

    fn authority_revision(&self, target: &NodeAid, protocol: &ProtocolName) -> u64 {
        if protocol.as_str() == AltCounter::PROTOCOL {
            self.alt_revision
        } else {
            self.inner.authority_revision(target, protocol)
        }
    }

    fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, SimulatedProofError>> + Send + 'a {
        if let ProofSubject::Request(binding) = input.subject {
            self.recorded_requests
                .lock()
                .expect("lock recorded requests")
                .push((
                    binding.scope.protocol.as_str().to_owned(),
                    binding.grant_issuer.clone(),
                    binding.authority_revision,
                ));
        }
        self.inner.protect(input)
    }

    fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>>>
    + Send
    + 'a {
        self.inner.verify(input)
    }
}

async fn assert_replay_without_running_app(
    peer_control: &MeshControl<SimulatedMeshIdentity>,
    subscriber: &bombay::remote::TopicSubscriber<BumpReceipt, SimulatedMeshIdentity>,
    topic: &TopicName,
) {
    let replay = subscriber
        .request_replay(&node_aid(LAN_ROUTER_AID), None, CALL_TIMEOUT)
        .await
        .expect("subscriber request_replay succeeds without RunningApp");
    assert_eq!(replay.replayed.len(), 1);
    let control_replay = peer_control
        .request_topic_subscription_admission(&node_aid(LAN_ROUTER_AID), topic, None, CALL_TIMEOUT)
        .await
        .expect("mesh_control admission replay succeeds without RunningApp");
    assert_eq!(control_replay.replayed.len(), 1);
}

async fn assert_permanent_eviction_refuses_max_revision(
    host_control: &MeshControl<SimulatedMeshIdentity>,
    peer_control: &MeshControl<SimulatedMeshIdentity>,
    peer_topic_auth: &SimulatedTopicAuthority,
    subscriber: &bombay::remote::TopicSubscriber<BumpReceipt, SimulatedMeshIdentity>,
    remote_after: &RemoteRef<RouterCounter, SimulatedMeshIdentity>,
    topic: &TopicName,
) {
    let peer_principal = PrincipalAid::from(node_aid(PEER_PUB_AID));
    let topic_eviction = host_control
        .evict_topic_subscriber_permanently(topic.clone(), peer_principal.clone())
        .await;
    assert_eq!(topic_eviction.floor_state, RevocationFloorState::Exact);
    assert!(matches!(
        subscriber
            .request_replay(&node_aid(LAN_ROUTER_AID), None, CALL_TIMEOUT)
            .await,
        Err(TopicReplayError::Remote(RemoteCallError::Denied(
            AuthorizationDenial::Forbidden
        )))
    ));

    let principal_eviction = host_control
        .evict_principal_permanently(peer_principal)
        .await;
    assert_eq!(principal_eviction.floor_state, RevocationFloorState::Exact);
    assert!(matches!(
        remote_after.bump(1).await,
        Err(RemoteCallError::Denied(AuthorizationDenial::Forbidden))
    ));

    assert_local_replay_revocations(peer_control, peer_topic_auth, subscriber, topic).await;
}

async fn assert_local_replay_revocations(
    peer_control: &MeshControl<SimulatedMeshIdentity>,
    peer_topic_auth: &SimulatedTopicAuthority,
    subscriber: &bombay::remote::TopicSubscriber<BumpReceipt, SimulatedMeshIdentity>,
    topic: &TopicName,
) {
    // Defect inversion (M-D): locally evicting the publisher node refuses replay
    // before sending or returning replayed frames.
    let _evicted_pub = peer_control
        .evict_principal_permanently(PrincipalAid::from(node_aid(LAN_ROUTER_AID)))
        .await;
    assert!(matches!(
        subscriber
            .request_replay(&node_aid(LAN_ROUTER_AID), None, CALL_TIMEOUT)
            .await,
        Err(TopicReplayError::PublisherRevoked)
    ));

    // Defect inversion (M5): locally revoked subscriber refuses request_replay()
    // before sending even if remote publisher never saw the local revocation.
    peer_topic_auth.revoke_local(
        topic.clone(),
        TopicOperation::Subscribe,
        AuthorizationRefusal::Stale,
    );
    assert!(matches!(
        subscriber
            .request_replay(&node_aid(LAN_ROUTER_AID), None, CALL_TIMEOUT)
            .await,
        Err(TopicReplayError::Ended(TopicSubscriptionEnd::Revoked(
            AuthorizationRefusal::Stale
        )))
    ));
}

fn peer_identity(
    aid_qb64: &str,
    listen: String,
    connect: String,
    revision: Option<Arc<AtomicU64>>,
    topic_auth: Option<SimulatedTopicAuthority>,
) -> SimulatedMeshIdentity {
    let mut id = SimulatedMeshIdentity::new(
        node_aid(aid_qb64),
        deployment(),
        Network::peer(
            Some(endpoints(&Holder::Recipient, vec![listen])),
            Some(endpoints(&Holder::Caller, vec![connect])),
            deployment_roots(),
        ),
        SECRET,
    );
    if let Some(rev) = revision {
        id = id.with_authority_revision(rev);
    }
    if let Some(auth) = topic_auth {
        id = id.with_topic_authority(auth);
    }
    id
}

async fn assert_pre_expose_publish_and_unreachable(
    consumer: ActorRef<PublisherConsumer>,
    remote_before: RemoteRef<RouterCounter, SimulatedMeshIdentity>,
) -> Arc<TopicPublisher<BumpReceipt, SimulatedMeshIdentity>> {
    let pre_expose_pub = consumer
        .publisher()
        .await
        .expect("actor returns declarative publisher");
    let receipt = pre_expose_pub
        .publish(&BumpReceipt {
            tag: "pre-expose".to_owned(),
            count: 1,
        })
        .await
        .expect("pre-expose publish succeeds");
    assert_eq!(receipt.sequence, 0);
    // Defect inversion (M3): unexposed PreparedApp publishes ZERO discovery and
    // accepts ZERO inbound RPCs until expose_mesh().
    assert!(matches!(
        remote_before.bump(1).await,
        Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
    ));
    pre_expose_pub
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prepared_app_declarative_topic_publisher_lifecycle_replay_and_permanent_eviction() {
    timeout(BOUND, async {
        let [host_addr, peer_addr] = reserve_localhost_addresses::<2>();
        let topic = TopicName::try_from("wave4/receipts").expect("valid topic");
        let peer_topic_auth = SimulatedTopicAuthority::new();
        let pub_config =
            TopicPublisherConfig::standard().with_subscriber_gate(TopicSubscriberGate::Verified {
                replay_capacity: Some(TopicReplayCapacity::new(8).expect("valid replay capacity")),
            });

        let host_id = peer_identity(
            LAN_ROUTER_AID,
            host_addr.clone(),
            peer_addr.clone(),
            None,
            None,
        );
        let prepared = App::new()
            .test_identity(host_id)
            .topic_publisher::<BumpReceipt>(topic.clone(), pub_config)
            .actor_with(|ctx| PublisherConsumer {
                publisher: ctx.topic_publisher::<BumpReceipt, _>(),
            })
            .actor(
                RouterCounter {
                    tag: "prepared".to_owned(),
                    count: 0,
                }
                .expose(),
            )
            .start_unexposed()
            .await
            .expect("prepared app starts unexposed");

        let peer_id = peer_identity(
            PEER_PUB_AID,
            peer_addr,
            host_addr,
            Some(Arc::new(AtomicU64::new(u64::MAX))),
            Some(peer_topic_auth.clone()),
        );
        let peer_app = App::new()
            .test_identity(peer_id)
            .actor(RouterCounter::default())
            .start()
            .await
            .expect("peer starts");

        let pre_expose_pub = assert_pre_expose_publish_and_unreachable(
            prepared.actor::<PublisherConsumer, _>(),
            peer_app
                .remote::<RouterCounter>(node_aid(LAN_ROUTER_AID))
                .with_timeout(Duration::from_millis(300)),
        )
        .await;

        let host_app = prepared.expose_mesh().await.expect("expose_mesh succeeds");
        let host_control = host_app.mesh_control();
        let host_stop = host_app.stop_handle();
        let host_lifecycle: AppLifecycle<ConfiguredIdentity<SimulatedMeshIdentity>> =
            host_app.into_lifecycle();

        let remote_after = peer_app
            .remote::<RouterCounter>(node_aid(LAN_ROUTER_AID))
            .with_timeout(CALL_TIMEOUT);
        assert_eq!(wait_for_bump(&remote_after, 2).await.tag, "prepared");

        let subscriber = peer_app
            .topic_subscriber::<RouterCounter, BumpReceipt, _>(
                topic.clone(),
                TopicSubscriberConfig::standard(),
            )
            .await
            .expect("subscriber opens");
        let peer_control = peer_app.mesh_control();
        let peer_lifecycle: AppLifecycle<ConfiguredIdentity<SimulatedMeshIdentity>> =
            peer_app.into_lifecycle();

        assert_replay_without_running_app(&peer_control, &subscriber, &topic).await;
        assert_permanent_eviction_refuses_max_revision(
            &host_control,
            &peer_control,
            &peer_topic_auth,
            &subscriber,
            &remote_after,
            &topic,
        )
        .await;

        subscriber.close().await.expect("subscriber closes");
        drop(pre_expose_pub);
        host_stop.stop();
        host_lifecycle.stopped().await;
        host_lifecycle.shutdown().await.expect("host retires");
        peer_lifecycle.shutdown().await.expect("peer retires");
    })
    .await
    .expect("wave4 lifecycle/prepared/replay/permanent-eviction test finishes within bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn protocol_scoped_grant_issuer_and_revision_vary_per_protocol_on_one_node() {
    timeout(BOUND, async {
        let [host_addr, caller_addr] = reserve_localhost_addresses::<2>();
        let alt_issuer = PrincipalAid::from(node_aid(THIRD_ROUTER_AID));
        let default_caller_principal = PrincipalAid::from(node_aid(CLIENT_AID));
        let caller_recorded = Arc::new(Mutex::new(Vec::new()));
        let host = App::new()
            .test_identity(SimulatedMeshIdentity::new(
                node_aid(LAN_ROUTER_AID),
                deployment(),
                Network::peer(
                    Some(endpoints(&Holder::Recipient, vec![host_addr.clone()])),
                    Some(endpoints(&Holder::Caller, vec![caller_addr.clone()])),
                    deployment_roots(),
                ),
                SECRET,
            ))
            .actor(RouterCounter::default().expose())
            .actor(AltCounter.expose())
            .start()
            .await
            .expect("host starts with two protocols");

        let caller = App::new()
            .test_identity(ProtocolScopedIdentity {
                inner: SimulatedMeshIdentity::new(
                    node_aid(CLIENT_AID),
                    deployment(),
                    Network::peer(
                        Some(endpoints(&Holder::Recipient, vec![caller_addr])),
                        Some(endpoints(&Holder::Caller, vec![host_addr])),
                        deployment_roots(),
                    ),
                    SECRET,
                ),
                alt_issuer: alt_issuer.clone(),
                alt_revision: 42,
                recorded_requests: Arc::clone(&caller_recorded),
            })
            .start()
            .await
            .expect("caller starts");

        let alt = caller
            .remote::<AltCounter>(node_aid(LAN_ROUTER_AID))
            .with_timeout(CALL_TIMEOUT);
        let mut alt_ok = false;
        for _ in 0..60 {
            if alt.tag().await.is_ok() {
                alt_ok = true;
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
        assert!(alt_ok, "AltCounter call must succeed");

        let router = caller
            .remote::<RouterCounter>(node_aid(LAN_ROUTER_AID))
            .with_timeout(CALL_TIMEOUT);
        assert_eq!(
            router.bump(5).await.expect("RouterCounter succeeds").count,
            5
        );

        let recorded = caller_recorded.lock().expect("lock recorded").clone();
        assert!(
            recorded.contains(&(AltCounter::PROTOCOL.to_owned(), alt_issuer, 42)),
            "AltCounter request must carry protocol-scoped issuer and revision 42, observed: {recorded:?}"
        );
        assert!(
            recorded.contains(&(
                RouterCounter::PROTOCOL.to_owned(),
                default_caller_principal,
                0
            )),
            "RouterCounter request on the same NodeAid must keep its own issuer and revision 0, observed: {recorded:?}"
        );

        caller.shutdown().await.expect("caller retires");
        host.shutdown().await.expect("host retires");
    })
    .await
    .expect("protocol-scoped grant issuer test finishes within bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_verified_gate_fails_closed_if_publisher_revoked_before_expose_and_open_skips_discovery()
 {
    timeout(BOUND, async {
        let [host_addr, peer_addr] = reserve_localhost_addresses::<2>();
        let topic = TopicName::try_from("wave4/fail-closed-gate").expect("valid topic");
        let host_topic_auth = SimulatedTopicAuthority::new();
        let pub_config = TopicPublisherConfig::standard()
            .with_authority_recheck_interval(Some(Duration::from_millis(20)))
            .expect("recheck interval")
            .with_subscriber_gate(TopicSubscriberGate::Verified {
                replay_capacity: None,
            });
        let prepared = App::new()
            .test_identity(peer_identity(
                LAN_ROUTER_AID,
                host_addr.clone(),
                peer_addr.clone(),
                None,
                Some(host_topic_auth.clone()),
            ))
            .topic_publisher::<BumpReceipt>(topic.clone(), pub_config)
            .start_unexposed()
            .await
            .expect("prepared starts unexposed");

        // Defect inversion (Gemini H1): revoking publisher authority during PreparedApp
        // stops the publisher monitor before expose_mesh(); expose_mesh() MUST fail closed
        // instead of returning Ok(()) with no admission gate running.
        host_topic_auth.revoke_local(
            topic.clone(),
            TopicOperation::Publish,
            AuthorizationRefusal::Stale,
        );
        sleep(Duration::from_millis(80)).await;
        let refused = prepared.expose_mesh().await;
        assert!(
            matches!(refused, Err(StartupError::Mesh { .. })),
            "expose_mesh must fail closed when deferred topic gate monitor already stopped"
        );

        // Defect inversion (M-B / Gemini M2): Open topic_publisher on a Client-layout node
        // publishes ZERO discovery and succeeds cleanly, whereas Verified gate is refused.
        let router = App::new()
            .test_identity(SimulatedMeshIdentity::new(
                node_aid(THIRD_ROUTER_AID),
                deployment(),
                Network::router(
                    endpoints(&Holder::Recipient, vec![peer_addr.clone()]),
                    None,
                    deployment_roots(),
                ),
                SECRET,
            ))
            .start()
            .await
            .expect("router starts");

        let open_client = App::new()
            .test_identity(SimulatedMeshIdentity::new(
                node_aid(CLIENT_AID),
                deployment(),
                Network::client(
                    endpoints(&Holder::Caller, vec![peer_addr.clone()]),
                    deployment_roots(),
                ),
                SECRET,
            ))
            .topic_publisher::<BumpReceipt>(topic.clone(), TopicPublisherConfig::standard())
            .start()
            .await
            .expect("open declarative topic_publisher on Client layout skips discovery");
        open_client
            .shutdown()
            .await
            .expect("open client shuts down");

        let verified_client = App::new()
            .test_identity(SimulatedMeshIdentity::new(
                node_aid(CLIENT_AID),
                deployment(),
                Network::client(
                    endpoints(&Holder::Caller, vec![peer_addr]),
                    deployment_roots(),
                ),
                SECRET,
            ))
            .topic_publisher::<BumpReceipt>(
                topic,
                TopicPublisherConfig::standard().with_subscriber_gate(
                    TopicSubscriberGate::Verified {
                        replay_capacity: None,
                    },
                ),
            )
            .start()
            .await;
        assert!(
            matches!(verified_client, Err(StartupError::Mesh { .. })),
            "verified topic admission gate must be refused on Client layout"
        );
        router.shutdown().await.expect("router shuts down");
    })
    .await
    .expect("deferred gate fail-closed & open-skips-discovery test finishes within bound");
}
