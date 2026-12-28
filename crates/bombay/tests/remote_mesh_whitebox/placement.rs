//! Layer 3 live mTLS Zenoh `PLACE-11` witness: a placed caller invalidates its stale cached
//! target and every cached redirect hop before re-resolving, and no cached route ever
//! overrides the authority's placement grant.
//!
//! Production meshes only publish direct advertisements, so the redirect `NODE -> OTHER`
//! is served from raw queryables on a live mesh session, which also count every pull.
#![allow(
    clippy::unwrap_used,
    reason = "whitebox placement tests assert setup and acquired live outcomes"
)]

use core::error::Error;
use core::num::NonZeroU64;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::collections::BTreeMap;
use std::sync::Arc;

use tokio::task::JoinHandle;
use tokio::time::timeout;
use zenoh::handlers::FifoChannelHandler;
use zenoh::query::{Query, Queryable};

use super::super::super::query_execution::FanOutCaller;
use super::super::{
    DeploymentMode, Mesh, RemoteCallError, RemoteCaller, RemoteRefusal, actor_key, node_key,
};
use super::discovery_tests::sign_redirect_advertisement;
use super::{
    BOUND, CALLER, GATEWAY, NODE, Node, OTHER, PROTOCOL, await_route_ready, bound_locator,
    connecting_to, counter_operation_policy, deployment, listening, open, protocol, runtime,
    sign_advertisement_for,
};
use crate::domain::wire::query::ResponderGrantRefusal;
use crate::local::placement_memory::InMemoryPlacementAuthority;
use crate::local::static_membership::StaticMembership;
use crate::ports::identity::{
    ActorName, AdvertisementVersion, DiscoveryEpoch, ForwardingSupport, NodeAid, PrincipalAid,
    ScopedActorId, TenantId,
};
use crate::ports::placement::{
    Affinity, Durability, FamilyPolicy, GrantAcquisition, GrantAcquisitionMode, Holder,
    MemberEligibility, OwnedCandidate, OwnedPlacementPolicy, PlacementAuthorityPort, PlacementMode,
    PlacementScope, ReplicationMode, Resources,
};
use crate::remote::{
    ControllerAuthorityFallback, PlacedMeshConfig, PlacedMeshIdentity, PlacedProtocolBinding,
};
use crate::remote_adapter::envelope::SignedDiscovery;
use crate::testing::SimulatedMeshIdentity;

const CONTROLLER: &str = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const VOLATILE_V0: AdvertisementVersion = AdvertisementVersion {
    epoch: DiscoveryEpoch::Volatile,
    sequence: 0,
};

type PlacedCaller =
    Arc<Mesh<PlacedMeshIdentity<SimulatedMeshIdentity, InMemoryPlacementAuthority>>>;

fn counter_scope() -> PlacementScope {
    PlacementScope {
        deployment: deployment(),
        tenant: TenantId::default(),
        actor: ScopedActorId {
            controller: CONTROLLER.parse::<PrincipalAid>().unwrap(),
            name: ActorName::try_from(Box::<str>::from(PROTOCOL)).unwrap(),
        },
    }
}

fn counter_policy() -> OwnedPlacementPolicy {
    OwnedPlacementPolicy {
        mode: PlacementMode::Automatic,
        family: FamilyPolicy {
            protocol: protocol(),
            durability: Durability::Durable,
            resources: resources(),
            lease_term: NonZeroU64::new(1_000).unwrap(),
            replication: ReplicationMode::SingleWriter,
        },
        affinity: Affinity::default(),
    }
}

const fn resources() -> Resources {
    Resources {
        cpu_millis: 100,
        memory_bytes: 1_024,
    }
}

/// An authority whose only grant names `GATEWAY`, a node neither cached route reaches.
async fn grant_elsewhere() -> Arc<InMemoryPlacementAuthority> {
    let membership = StaticMembership::standard();
    membership
        .set_node_member(
            deployment(),
            GATEWAY.parse().unwrap(),
            MemberEligibility::Eligible,
        )
        .unwrap();
    let authority = Arc::new(InMemoryPlacementAuthority::standard(membership));
    let _grant = authority
        .acquire(GrantAcquisition {
            scope: counter_scope(),
            mode: GrantAcquisitionMode::Acquire,
            policy: counter_policy(),
            candidate: OwnedCandidate {
                holder: Holder {
                    node: GATEWAY.parse().unwrap(),
                    runtime: runtime("granted-rt"),
                },
                protocols: [protocol()].into(),
                durability: Durability::Durable,
                available: resources(),
                occupants: BTreeMap::new(),
            },
        })
        .await
        .unwrap();
    authority
}

async fn open_placed_caller(
    address: String,
    authority: &Arc<InMemoryPlacementAuthority>,
    synced: bool,
) -> PlacedCaller {
    let identity = PlacedMeshIdentity::new(
        SimulatedMeshIdentity::new(
            CALLER.parse().unwrap(),
            deployment(),
            connecting_to(address),
            7,
        )
        .allow_redirect(NODE.parse().unwrap(), OTHER.parse().unwrap()),
        Arc::clone(authority),
        PlacedMeshConfig::standard()
            .with_binding(PlacedProtocolBinding {
                protocol: protocol(),
                scope: counter_scope(),
                policy: counter_policy(),
                acquisition_mode: GrantAcquisitionMode::Acquire,
                candidate_durability: Durability::Durable,
                candidate_resources: resources(),
            })
            .with_controller_fallback(ControllerAuthorityFallback::ExplicitTestRevision(0)),
    );
    if synced {
        let _read = identity
            .control()
            .sync_peer_grant(&counter_scope())
            .await
            .unwrap();
    }
    Arc::new(
        Mesh::open(identity, DeploymentMode::ExplicitTest)
            .await
            .unwrap(),
    )
}

/// Answer every query on `queryable` with `signed`, counting each one.
fn serve_counting(
    queryable: Queryable<FifoChannelHandler<Query>>,
    signed: Option<SignedDiscovery>,
    hits: Arc<AtomicUsize>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        while let Ok(query) = queryable.recv_async().await {
            hits.fetch_add(1, Ordering::AcqRel);
            if let Some(signed) = &signed {
                query
                    .reply(query.key_expr().clone(), signed.protected.as_ref())
                    .attachment(signed.proof.as_ref())
                    .await
                    .unwrap();
            }
        }
    })
}

fn assert_unauthorized_host(error: &RemoteCallError<impl Error>) {
    assert!(
        matches!(
            error,
            RemoteCallError::Refused(RemoteRefusal::ResponderGrant(
                ResponderGrantRefusal::UnauthorizedHost
            ))
        ),
        "a cached route the grant does not name is refused pre-send: {error:?}"
    );
}

/// A live `OTHER` host the grant does not name, its counted queryables, and a synced placed caller.
struct WrongHostTarget {
    target: NodeAid,
    host: Node,
    caller: PlacedCaller,
    target_pulls: Arc<AtomicUsize>,
    executions: Arc<AtomicUsize>,
    serving: [JoinHandle<()>; 2],
}

impl WrongHostTarget {
    async fn open() -> Self {
        let target: NodeAid = OTHER.parse().unwrap();
        let host = open(OTHER, listening(), |d| d).await;
        let address = bound_locator(&host).await;
        let native = host.session.native();

        let target_key = String::from(node_key(&deployment(), &target).unwrap());
        let actor = String::from(actor_key(&deployment(), &target, PROTOCOL).unwrap());
        let target_pulls = Arc::new(AtomicUsize::new(0));
        let executions = Arc::new(AtomicUsize::new(0));
        let serving = [
            serve_counting(
                native.declare_queryable(target_key.clone()).await.unwrap(),
                Some(
                    sign_advertisement_for(
                        &target,
                        &host.runtime,
                        ForwardingSupport::Disabled,
                        VOLATILE_V0,
                    )
                    .await,
                ),
                Arc::clone(&target_pulls),
            ),
            serve_counting(
                native.declare_queryable(actor.clone()).await.unwrap(),
                None,
                Arc::clone(&executions),
            ),
        ];

        let authority = grant_elsewhere().await;
        let caller = open_placed_caller(address, &authority, true).await;
        for key in [&target_key, &actor] {
            await_route_ready(caller.session.native(), key).await;
        }
        Self {
            target,
            host,
            caller,
            target_pulls,
            executions,
            serving,
        }
    }

    async fn close(self) {
        self.caller.close().await.unwrap();
        for task in self.serving {
            task.abort();
        }
        self.host.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn place11_stale_target_and_every_redirect_hop_are_invalidated_and_never_override_the_grant()
{
    timeout(BOUND, async {
        let source: NodeAid = NODE.parse().unwrap();
        let target: NodeAid = OTHER.parse().unwrap();
        let host = open(OTHER, listening(), |d| d).await;
        let address = bound_locator(&host).await;
        let native = host.session.native();

        let source_key = String::from(node_key(&deployment(), &source).unwrap());
        let target_key = String::from(node_key(&deployment(), &target).unwrap());
        let actor = String::from(actor_key(&deployment(), &target, PROTOCOL).unwrap());
        let source_pulls = Arc::new(AtomicUsize::new(0));
        let target_pulls = Arc::new(AtomicUsize::new(0));
        let executions = Arc::new(AtomicUsize::new(0));
        let serving = [
            serve_counting(
                native.declare_queryable(source_key.clone()).await.unwrap(),
                Some(
                    sign_redirect_advertisement(
                        &source,
                        &target,
                        &runtime("source-rt"),
                        VOLATILE_V0,
                    )
                    .await,
                ),
                Arc::clone(&source_pulls),
            ),
            serve_counting(
                native.declare_queryable(target_key.clone()).await.unwrap(),
                Some(
                    sign_advertisement_for(
                        &target,
                        &host.runtime,
                        ForwardingSupport::Disabled,
                        VOLATILE_V0,
                    )
                    .await,
                ),
                Arc::clone(&target_pulls),
            ),
            serve_counting(
                native.declare_queryable(actor.clone()).await.unwrap(),
                None,
                Arc::clone(&executions),
            ),
        ];

        let authority = grant_elsewhere().await;
        let synced = open_placed_caller(address.clone(), &authority, true).await;
        for key in [&source_key, &target_key, &actor] {
            await_route_ready(synced.session.native(), key).await;
        }

        // Addressing the redirecting node: the first resolve pulls both hops, the stale
        // target forces invalidation of the target AND the redirecting hop, and the bounded
        // re-resolve pulls both again before the grant refuses the target.
        let redirected = RemoteCaller::new(Arc::clone(&synced), source.clone(), PROTOCOL)
            .call::<_, u64>("increment", ())
            .await;
        assert_unauthorized_host(&redirected.unwrap_err());
        assert_eq!(source_pulls.load(Ordering::Acquire), 2);
        assert_eq!(target_pulls.load(Ordering::Acquire), 2);

        // Addressing the cached target directly invalidates and re-pulls only that entry.
        let direct = RemoteCaller::new(Arc::clone(&synced), target.clone(), PROTOCOL)
            .call::<_, u64>("increment", ())
            .await;
        assert_unauthorized_host(&direct.unwrap_err());
        assert_eq!(source_pulls.load(Ordering::Acquire), 2);
        assert_eq!(target_pulls.load(Ordering::Acquire), 3);

        // Without any cached grant the caller fails closed on its own target, with no
        // invalidation: a fresh cache pulls each hop exactly once.
        let unsynced = open_placed_caller(address, &authority, false).await;
        for key in [&source_key, &target_key] {
            await_route_ready(unsynced.session.native(), key).await;
        }
        let ungranted = RemoteCaller::new(Arc::clone(&unsynced), source, PROTOCOL)
            .call::<_, u64>("increment", ())
            .await;
        assert_unauthorized_host(&ungranted.unwrap_err());
        assert_eq!(source_pulls.load(Ordering::Acquire), 3);
        assert_eq!(target_pulls.load(Ordering::Acquire), 4);

        assert_eq!(executions.load(Ordering::Acquire), 0);
        unsynced.close().await.unwrap();
        synced.close().await.unwrap();
        for task in serving {
            task.abort();
        }
        host.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_direct_route_to_a_host_the_grant_does_not_name_is_rechecked_once_not_on_every_call() {
    const CALLS: usize = 4;
    timeout(BOUND, async {
        let wrong_host = WrongHostTarget::open().await;

        // The first call pulls the target once to resolve it and once more to recheck it
        // against the grant; every later call reuses that rechecked entry.
        for _ in 0..CALLS {
            let direct = RemoteCaller::new(
                Arc::clone(&wrong_host.caller),
                wrong_host.target.clone(),
                PROTOCOL,
            )
            .call::<_, u64>("increment", ())
            .await;
            assert_unauthorized_host(&direct.unwrap_err());
            assert_eq!(wrong_host.target_pulls.load(Ordering::Acquire), 2);
        }

        assert_eq!(wrong_host.executions.load(Ordering::Acquire), 0);
        wrong_host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fan_out_read_to_a_host_the_grant_does_not_name_is_rechecked_once_not_on_every_read() {
    const READS: usize = 4;
    timeout(BOUND, async {
        let wrong_host = WrongHostTarget::open().await;

        // The first read pulls the target once to resolve it and once more to recheck it
        // against the grant; every later read, on a fresh fan-out caller, reuses that entry.
        for _ in 0..READS {
            let outcome = FanOutCaller::new(
                Arc::clone(&wrong_host.caller),
                vec![wrong_host.target.clone()],
                PROTOCOL,
                NonZeroU64::MIN,
                counter_operation_policy,
            )
            .unwrap()
            .read_fan_out::<_, u64>("value", ())
            .await
            .unwrap();
            assert!(outcome.replies.is_empty(), "{outcome:?}");
            assert!(outcome.denials.is_empty(), "{outcome:?}");
            assert_eq!(outcome.failures.len(), 1, "{outcome:?}");
            assert_eq!(outcome.failures[0].peer, wrong_host.target, "{outcome:?}");
            assert_unauthorized_host(&outcome.failures[0].error);
            assert_eq!(wrong_host.target_pulls.load(Ordering::Acquire), 2);
        }

        // The recheck lives on the mesh, so a point call reuses the entry the reads recorded.
        let direct = RemoteCaller::new(
            Arc::clone(&wrong_host.caller),
            wrong_host.target.clone(),
            PROTOCOL,
        )
        .call::<_, u64>("increment", ())
        .await;
        assert_unauthorized_host(&direct.unwrap_err());
        assert_eq!(wrong_host.target_pulls.load(Ordering::Acquire), 2);

        assert_eq!(wrong_host.executions.load(Ordering::Acquire), 0);
        wrong_host.close().await;
    })
    .await
    .unwrap();
}
