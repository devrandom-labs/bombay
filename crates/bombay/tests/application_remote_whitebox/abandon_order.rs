//! Card #903 witness invoking production `ConfiguredIdentity::expose`: a startup refused after
//! `AcquireOnStart` drains every declared route while its grant is still held, releases the grant
//! only afterwards, and reports the drained route's failure from `close` (Law 2).
#![allow(
    clippy::unwrap_used,
    reason = "whitebox startup test asserts setup and preserved failure variants"
)]

use core::num::NonZeroU64;
use core::time::Duration;
use std::sync::Arc;

use tokio::sync::oneshot;
use tokio::time::timeout;

#[path = "../network_support/mod.rs"]
#[allow(
    clippy::duplicate_mod,
    reason = "every compile root mounts the same shared TLS fixture"
)]
mod network_support;

use network_support::certificates::{Holder, deployment_roots, endpoints};

use super::{ConfiguredIdentity, MeshNode};
use crate::application::identity::AppIdentity;
use crate::local::placement_memory::InMemoryPlacementAuthority;
use crate::local::static_membership::StaticMembership;
use crate::ports::identity::{
    ActorName, AdvertisedProtocol, DeploymentId, DeploymentMode, NodeAid, PrincipalAid,
    ProtocolName, ScopedActorId, TenantId,
};
use crate::ports::placement::{
    Affinity, Durability, FamilyPolicy, GrantAcquisitionMode, MemberEligibility,
    OwnedPlacementPolicy, Ownership, OwnershipEpoch, PlacementAuthorityPort, PlacementMode,
    PlacementScope, ReplicationMode, Resources,
};
use crate::remote::{
    AuthorizationRefusal, ForwardingConfig, MeshCloseError, MeshStartupError, Network,
    PlacedMeshConfig, PlacedMeshIdentity, PlacedProtocolBinding, StartupPlacementMode,
};
use crate::remote_adapter::{
    Exposure, ForwardingMode, Mesh, Retaining, RouteCompleteness, actor_key, retaining,
};
use crate::testing::SimulatedMeshIdentity;

type Placed = PlacedMeshIdentity<SimulatedMeshIdentity, InMemoryPlacementAuthority>;

const NODE: &str = "EGhvc3QtYQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CONTROLLER: &str = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const BOUND: Duration = Duration::from_secs(15);

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("abandon-order")).unwrap()
}

fn protocol() -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from("Counter")).unwrap()
}

fn scope() -> PlacementScope {
    PlacementScope {
        deployment: deployment(),
        tenant: TenantId::default(),
        actor: ScopedActorId {
            controller: CONTROLLER.parse::<PrincipalAid>().unwrap(),
            name: ActorName::try_from(Box::<str>::from("Counter")).unwrap(),
        },
    }
}

fn binding() -> PlacedProtocolBinding {
    let resources = Resources {
        cpu_millis: 100,
        memory_bytes: 1_024,
    };
    PlacedProtocolBinding {
        protocol: protocol(),
        scope: scope(),
        policy: OwnedPlacementPolicy {
            mode: PlacementMode::Automatic,
            family: FamilyPolicy {
                protocol: protocol(),
                durability: Durability::Durable,
                resources,
                lease_term: NonZeroU64::new(1_000).unwrap(),
                replication: ReplicationMode::SingleWriter,
            },
            affinity: Affinity::default(),
        },
        acquisition_mode: GrantAcquisitionMode::Acquire,
        candidate_durability: Durability::Durable,
        candidate_resources: resources,
    }
}

async fn ownership(authority: &InMemoryPlacementAuthority) -> Ownership {
    authority
        .observe(&scope())
        .await
        .unwrap()
        .row()
        .map(|row| row.ownership.clone())
        .unwrap()
}

/// A declared route whose serving task, once stopped, reports the scope's ownership at the
/// authority and then unwinds.
async fn observing_exposure(
    mesh: &Mesh<Placed>,
    node: &NodeAid,
    authority: &Arc<InMemoryPlacementAuthority>,
) -> (Exposure, oneshot::Receiver<Ownership>) {
    let key = actor_key(&deployment(), node, "Draining").unwrap();
    let Retaining { queryable, .. } = retaining(&mesh.session, key, RouteCompleteness::Incomplete)
        .await
        .unwrap();
    let (stop_tx, stop_rx) = oneshot::channel();
    let (observed_tx, observed_rx) = oneshot::channel();
    let watched = Arc::clone(authority);
    let serving = tokio::spawn(async move {
        let _stopped = stop_rx.await;
        let _reported = observed_tx.send(ownership(&watched).await);
        panic!("the draining route unwinds after reporting");
    });
    (Exposure::new(queryable, stop_tx, serving), observed_rx)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_startup_drains_its_routes_before_releasing_its_grant() {
    timeout(BOUND, async {
        let node: NodeAid = NODE.parse().unwrap();
        let membership = StaticMembership::standard();
        membership
            .set_node_member(deployment(), node.clone(), MemberEligibility::Eligible)
            .unwrap();
        let authority = Arc::new(InMemoryPlacementAuthority::standard(membership));
        let network = Network::peer(
            Some(endpoints(
                &Holder::Recipient,
                vec!["localhost:0".to_owned()],
            )),
            None,
            deployment_roots(),
        );
        let identity = PlacedMeshIdentity::new(
            SimulatedMeshIdentity::new(node.clone(), deployment(), network, 7).deny_advertisement(),
            Arc::clone(&authority),
            PlacedMeshConfig::standard()
                .with_binding(binding())
                .with_startup_mode(StartupPlacementMode::AcquireOnStart),
        );
        let mesh = Arc::new(
            Mesh::open(identity, DeploymentMode::ExplicitTest)
                .await
                .unwrap(),
        );
        mesh.prepare_placed_session(&[AdvertisedProtocol {
            protocol: protocol(),
            schema_version: NonZeroU64::MIN,
        }])
        .await
        .unwrap();
        let epoch = OwnershipEpoch::new(NonZeroU64::MIN);
        let (exposure, observed) = observing_exposure(&mesh, &node, &authority).await;
        let mut running = MeshNode {
            mesh,
            exposures: vec![exposure],
            forwarding: ForwardingMode::Enabled(ForwardingConfig::standard()),
            withdraw_failure: None,
        };

        let refused =
            <ConfiguredIdentity<Placed> as AppIdentity>::expose::<()>(&mut running, &()).await;

        assert!(
            matches!(
                refused,
                Err(MeshStartupError::AdvertisementDenied(
                    AuthorizationRefusal::Hosting
                ))
            ),
            "expected AdvertisementDenied(Hosting), got {refused:?}"
        );
        let Ownership::Held(lease) = observed.await.unwrap() else {
            panic!("the route must drain while its grant is still held");
        };
        assert_eq!(lease.epoch(), epoch);
        assert_eq!(ownership(&authority).await, Ownership::Vacant(epoch));
        let closed = <ConfiguredIdentity<Placed> as AppIdentity>::close(running).await;
        assert!(
            matches!(closed, Err(MeshCloseError::Serving(_))),
            "close must report the drained route's failure, got {closed:?}"
        );
    })
    .await
    .unwrap();
}
