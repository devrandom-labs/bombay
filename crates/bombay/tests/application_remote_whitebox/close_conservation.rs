//! Live Law 2 / Law 5 witness invoking production `ConfiguredIdentity::close`
//! with coexisting exposure and discovery serving-task failures (`#474` R18).
#![allow(
    clippy::unwrap_used,
    reason = "whitebox teardown test asserts setup and preserved failure variants"
)]

use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::oneshot;
use tokio::time::timeout;

#[path = "../network_support/mod.rs"]
mod network_support;

use network_support::certificates::{Holder, deployment_roots, endpoints};

use super::{ConfiguredIdentity, MeshNode};
use crate::application::identity::AppIdentity;
use crate::ports::identity::{DeploymentId, DeploymentMode, ForwardingSupport, NodeAid};
use crate::remote::{MeshCloseError, Network};
use crate::remote_adapter::{
    DiscoveryPublication, Exposure, ForwardingMode, Mesh, Retaining, RouteCompleteness, actor_key,
    retaining,
};
use crate::testing::SimulatedMeshIdentity;

const NODE: &str = "EBfdlu8R27Fbx-ehrqwImnK-8Cm79sqbAQ4MmvEAYqao";
const BOUND: Duration = Duration::from_secs(15);

fn close_error_tag(error: &MeshCloseError) -> &'static str {
    match error {
        MeshCloseError::Withdraw(_) => "withdraw",
        MeshCloseError::Serving(_) => "serving",
        MeshCloseError::Close(_) => "close",
        MeshCloseError::Multiple { .. } => "multiple",
    }
}

fn flatten_tags(error: &MeshCloseError) -> Vec<&'static str> {
    let MeshCloseError::Multiple { first, rest } = error else {
        return vec![close_error_tag(error)];
    };
    let mut tags = vec![close_error_tag(first)];
    tags.extend(rest.iter().map(close_error_tag));
    tags
}

async fn make_panicking_exposure(
    mesh: &Mesh<SimulatedMeshIdentity>,
    deployment: &DeploymentId,
    node: &NodeAid,
    suffix: &'static str,
    joined_tasks: &Arc<AtomicUsize>,
) -> Exposure {
    let key = actor_key(deployment, node, suffix).unwrap();
    let Retaining { queryable, .. } = retaining(&mesh.session, key, RouteCompleteness::Incomplete)
        .await
        .unwrap();
    let (stop_tx, stop_rx) = oneshot::channel();
    let joined = Arc::clone(joined_tasks);
    let serving = tokio::spawn(async move {
        let _stopped = stop_rx.await;
        joined.fetch_add(1, Ordering::Release);
        panic!("configured-identity close panic {suffix}");
    });
    Exposure::new(queryable, stop_tx, serving)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r18_configured_identity_close_conserves_all_coexisting_exposure_and_discovery_failures() {
    timeout(BOUND, async {
        let deployment = DeploymentId::try_from(Box::<str>::from("r18-close")).unwrap();
        let node_aid: NodeAid = NODE.parse().unwrap();
        let network = Network::peer(
            Some(endpoints(
                &Holder::Recipient,
                vec!["localhost:0".to_owned()],
            )),
            None,
            deployment_roots(),
        );
        let identity = SimulatedMeshIdentity::new(node_aid.clone(), deployment.clone(), network, 7);
        let mesh = Arc::new(
            Mesh::open(identity, DeploymentMode::ExplicitTest)
                .await
                .unwrap(),
        );

        let joined_tasks = Arc::new(AtomicUsize::new(0));
        let failing_exposures = vec![
            make_panicking_exposure(&mesh, &deployment, &node_aid, "FailingOne", &joined_tasks)
                .await,
            make_panicking_exposure(&mesh, &deployment, &node_aid, "FailingTwo", &joined_tasks)
                .await,
        ];

        // Install a panicking discovery exposure inside DiscoveryPublication::Published so
        // ConfiguredIdentity::close preserves the discovery failure alongside both actor exposures.
        let prepared = mesh
            .prepare_advertisement(Vec::new(), ForwardingSupport::Disabled)
            .await
            .unwrap();
        let failing_discovery = make_panicking_exposure(
            &mesh,
            &deployment,
            &node_aid,
            "FailingDiscovery",
            &joined_tasks,
        )
        .await;
        *mesh
            .discovery
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = DiscoveryPublication::Published {
            advertisement: Box::new(prepared.advertisement),
            signed: Arc::new(Mutex::new(prepared.signed)),
            exposure: failing_discovery,
        };

        let running = MeshNode {
            mesh,
            exposures: failing_exposures,
            forwarding: ForwardingMode::Disabled,
            withdraw_failure: None,
        };
        let combined = <ConfiguredIdentity<SimulatedMeshIdentity> as AppIdentity>::close(running)
            .await
            .expect_err("ConfiguredIdentity::close must preserve all three coexisting failures");

        assert_eq!(joined_tasks.load(Ordering::Acquire), 3);
        assert_eq!(flatten_tags(&combined), ["serving", "serving", "serving"]);
        assert!(combined.to_string().contains("3 failures"), "{combined}");
    })
    .await
    .unwrap();
}
