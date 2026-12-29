//! Dialed sessions, rotation and revocation between live meshes.

use core::convert::Infallible;
use core::future::{Future, ready};
use core::num::{NonZeroU64, NonZeroUsize};
use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;
use std::sync::Arc;

use tokio::time::{sleep, timeout};

use super::deployment;
use crate::domain::auth::{
    AdvertisedProtocol, AuthorityFloor, ForwardingSupport, NodeAid, OperationPermission,
    PrincipalAid, ProtocolName, TransportBindingRefusal,
};
use crate::ports::identity::DeploymentMode;
use crate::remote::{CarrierRefusal, ConnectionEndpoints, Network, RemoteCallError, RemoteRefusal};
use crate::remote_adapter::dial::{DialError, DialedSession};
use crate::remote_adapter::keys::{actor_key, federated_actor_key};
use crate::remote_adapter::test_pool::pooled;
use crate::remote_adapter::{
    CallOutput, Exposure, ExposureReach, InboundCall, Mesh, RemoteCaller, Responder,
};
use crate::testing::SimulatedMeshIdentity;

const HOST: &str = "EBfdlu8R27Fbx-ehrqwImnK-8Cm79sqbAQ4MmvEAYqao";
const DIALER: &str = "EKYLUMmNPZeEs77Zvclf0bSN5IN-mLfLpx2ySb-HDlk4";
const PEER: &str = "EA4SFtMfn4ZoWCKJQVJMeIWWmvGHJoz1Lwe0gHyHOJ8G";
const PUBLIC: &str = "Catalogue";
const INTERNAL: &str = "Ledger";
const BOUND: Duration = Duration::from_secs(20);
const SHORT: Duration = Duration::from_millis(300);

type Node = Arc<Mesh<SimulatedMeshIdentity>>;

/// Counts its calls and answers with the count.
struct Counting(Arc<AtomicU64>);

impl Responder for Counting {
    type Error = Infallible;

    fn required_permission(&self, _method: &str) -> Option<OperationPermission> {
        Some(OperationPermission::Send)
    }

    fn respond(
        &self,
        _call: InboundCall,
    ) -> impl Future<Output = Result<CallOutput, Infallible>> + Send + '_ {
        let calls = self.0.fetch_add(1, Ordering::AcqRel).checked_add(1);
        ready(Ok(CallOutput::encode(&calls.unwrap()).unwrap()))
    }
}

fn aid(text: &str) -> NodeAid {
    text.parse().unwrap()
}

async fn open(node: &str, domain: &str, network: Network) -> Node {
    let identity = SimulatedMeshIdentity::new(aid(node), deployment(domain), network, 7);
    Arc::new(
        Mesh::open(identity, DeploymentMode::ExplicitTest)
            .await
            .unwrap(),
    )
}

fn listening(addresses: usize) -> Network {
    let addresses = (0..addresses).map(|_| "localhost:0");
    let mut network = Network::peer(Some(ConnectionEndpoints::from_iter(addresses)), None);
    network.max_sessions = NonZeroUsize::new(64).unwrap();
    network.max_tls_connections = NonZeroUsize::new(64).unwrap();
    network
}

fn connecting(address: &str) -> Network {
    Network::peer(
        None,
        Some(ConnectionEndpoints::new(vec![address.to_owned()])),
    )
}

/// A host in `orders` with one federated and one cluster-only actor.
struct Host {
    mesh: Node,
    public_calls: Arc<AtomicU64>,
    internal_calls: Arc<AtomicU64>,
    exposures: [Exposure; 2],
}

impl Host {
    async fn open(addresses: usize) -> Self {
        let mesh = open(HOST, "orders", listening(addresses)).await;
        let public_calls = Arc::new(AtomicU64::new(0));
        let internal_calls = Arc::new(AtomicU64::new(0));
        let public = Counting(Arc::clone(&public_calls));
        let internal = Counting(Arc::clone(&internal_calls));
        let exposures = [
            mesh.expose(PUBLIC, ExposureReach::Federated, public)
                .await
                .unwrap(),
            mesh.expose(INTERNAL, ExposureReach::Cluster, internal)
                .await
                .unwrap(),
        ];
        Self {
            mesh,
            public_calls,
            internal_calls,
            exposures,
        }
    }

    /// Name both actors to the cluster.
    async fn publish(&self) {
        let advertised = [PUBLIC, INTERNAL]
            .map(|name| AdvertisedProtocol {
                protocol: ProtocolName::try_from(Box::<str>::from(name)).unwrap(),
                schema_version: NonZeroU64::MIN,
            })
            .to_vec();
        let prepared = self
            .mesh
            .prepare_advertisement(advertised, ForwardingSupport::Disabled)
            .await
            .unwrap();
        self.mesh.publish_discovery(prepared).await.unwrap();
    }

    async fn close(self) {
        for exposure in self.exposures {
            exposure.withdraw().await.unwrap();
        }
        self.mesh.close().await.unwrap();
    }
}

fn dialed(mesh: &Node, session: &Arc<DialedSession>, protocol: &'static str) -> RemoteCaller {
    RemoteCaller::dialed(pooled(mesh), Arc::clone(session), protocol).with_timeout(SHORT)
}

/// How many replies `key` gets over the dialed session, past every check of the caller.
async fn raw_replies(session: &DialedSession, key: &str) -> usize {
    let replies = session.native().get(key).timeout(SHORT).await.unwrap();
    let mut answered = 0_usize;
    while let Ok(reply) = replies.recv_async().await {
        if reply.result().is_ok() {
            answered = answered.checked_add(1).unwrap();
        }
    }
    answered
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dialed_node_of_another_domain_serves_its_federated_actors_only() {
    timeout(BOUND, async {
        let host = Host::open(1).await;
        let [address] = host.mesh.bound_locators().try_into().unwrap();
        let dialer = open(DIALER, "billing", listening(1)).await;
        let session = dialer.dial(&address, aid(HOST)).await.unwrap();
        assert_eq!(session.node(), &aid(HOST));

        let public = dialed(&dialer, &session, PUBLIC);
        for expected in [1, 2] {
            assert_eq!(public.call::<_, u64>("read", ()).await.unwrap(), expected);
        }

        let internal = dialed(&dialer, &session, INTERNAL)
            .call::<_, u64>("read", ())
            .await;
        assert!(
            matches!(
                internal,
                Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
            ),
            "{internal:?}"
        );
        // A dialer that ignores the advertisement and asks the routes themselves.
        for key in [
            actor_key(&aid(HOST), INTERNAL).unwrap(),
            actor_key(&aid(HOST), PUBLIC).unwrap(),
            federated_actor_key(&aid(HOST), INTERNAL).unwrap(),
        ] {
            assert_eq!(raw_replies(&session, key.as_str()).await, 0, "{key:?}");
        }
        assert_eq!(host.internal_calls.load(Ordering::Acquire), 0);
        assert_eq!(host.public_calls.load(Ordering::Acquire), 2);

        dialer.close().await.unwrap();
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dial_reaches_the_expected_node_or_fails() {
    timeout(BOUND, async {
        let host = Host::open(1).await;
        let [address] = host.mesh.bound_locators().try_into().unwrap();
        let dialer = open(DIALER, "billing", listening(1)).await;

        let wrong = dialer.dial(&address, aid(PEER)).await.unwrap_err();
        assert!(
            matches!(
                &wrong,
                DialError::Refused(cause) if matches!(
                    &**cause,
                    CarrierRefusal::Binding(TransportBindingRefusal::UnexpectedNode { found })
                        if *found == aid(HOST)
                )
            ),
            "{wrong:?}"
        );

        let revoked = PrincipalAid::from(aid(HOST));
        let session = dialer.dial(&address, aid(HOST)).await.unwrap();
        let again = dialer.dial(&format!("tls/{address}"), aid(HOST)).await;
        assert!(Arc::ptr_eq(&session, &again.unwrap()));
        let _report = dialer
            .evict_principal(&revoked, AuthorityFloor::Revoked)
            .await;
        assert!(session.native().is_closed());
        let refused = dialer.dial(&address, aid(HOST)).await.unwrap_err();
        assert!(
            matches!(&refused, DialError::Revoked { node } if *node == aid(HOST)),
            "{refused:?}"
        );

        dialer.close().await.unwrap();
        let closed = dialer.dial(&address, aid(PEER)).await.unwrap_err();
        assert!(matches!(closed, DialError::Closed), "{closed:?}");
        host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_least_recently_dialed_session_closes_to_make_room() {
    timeout(BOUND, async {
        let host = Host::open(17).await;
        let addresses = host.mesh.bound_locators();
        assert_eq!(addresses.len(), 17);
        let dialer = open(DIALER, "billing", listening(1)).await;
        let mut sessions = Vec::new();
        for address in &addresses[..16] {
            sessions.push(dialer.dial(address, aid(HOST)).await.unwrap());
        }
        // The first session is used again, so the second is now the oldest.
        let first = dialer.dial(&addresses[0], aid(HOST)).await.unwrap();
        assert!(Arc::ptr_eq(&first, &sessions[0]));
        sessions.push(dialer.dial(&addresses[16], aid(HOST)).await.unwrap());
        let closed: Vec<bool> = sessions
            .iter()
            .map(|session| session.native().is_closed())
            .collect();
        let expected: Vec<bool> = (0..17).map(|index| index == 1).collect();
        assert_eq!(closed, expected);

        dialer.close().await.unwrap();
        assert!(sessions.iter().all(|session| session.native().is_closed()));
        host.close().await;
    })
    .await
    .unwrap();
}

/// Wait until a call from `caller` to the host's `protocol` succeeds.
async fn reach(caller: &Node, protocol: &'static str) -> u64 {
    timeout(BOUND, async {
        loop {
            let call = RemoteCaller::new(pooled(caller), aid(HOST), protocol);
            if let Ok(count) = call.with_timeout(SHORT).call::<_, u64>("read", ()).await {
                break count;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the host becomes reachable")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cluster_peers_reach_both_reaches_and_lose_them_when_revoked() {
    timeout(BOUND, async {
        let host = Host::open(1).await;
        host.publish().await;
        let [address] = host.mesh.bound_locators().try_into().unwrap();
        let peer = open(PEER, "orders", connecting(&address)).await;
        assert!(reach(&peer, PUBLIC).await >= 1);
        assert!(reach(&peer, INTERNAL).await >= 1);

        // New links use the rotated carrier, and the open one keeps running.
        host.mesh.rotate_tls_carrier().unwrap();
        assert!(reach(&peer, INTERNAL).await >= 2);
        let late = open(DIALER, "orders", connecting(&address)).await;
        assert!(reach(&late, INTERNAL).await >= 3);

        let _report = host
            .mesh
            .evict_principal(&PrincipalAid::from(aid(PEER)), AuthorityFloor::Revoked)
            .await;
        let before = host.internal_calls.load(Ordering::Acquire);
        let cut = RemoteCaller::new(pooled(&peer), aid(HOST), INTERNAL)
            .with_timeout(SHORT)
            .call::<_, u64>("read", ())
            .await;
        assert!(
            matches!(
                cut,
                Err(RemoteCallError::Uncertain(_)
                    | RemoteCallError::Refused(RemoteRefusal::Unreachable))
            ),
            "{cut:?}"
        );
        assert_eq!(host.internal_calls.load(Ordering::Acquire), before);
        assert!(reach(&late, INTERNAL).await > before);

        late.close().await.unwrap();
        peer.close().await.unwrap();
        host.close().await;
    })
    .await
    .unwrap();
}
