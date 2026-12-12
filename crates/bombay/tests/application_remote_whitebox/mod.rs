//! A durable application on the mesh hosts its entities as the mesh node.
#![allow(
    clippy::unwrap_used,
    reason = "test fixtures assert successful setup and acquired results"
)]

#[path = "../network_support/mod.rs"]
#[allow(
    clippy::duplicate_mod,
    reason = "every compile root mounts the same shared TLS fixture"
)]
mod network_support;

use network_support::certificates::{Holder, deployment_roots, endpoints};
use network_support::network::reserve_listener;

use crate::App;
use crate::ports::identity::{DeploymentId, NodeAid};
use crate::remote::Network;
use crate::testing::SimulatedMeshIdentity;

const NODE: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn listening() -> Network {
    let reserved = reserve_listener();
    let address = format!("localhost:{}", reserved.local_addr().unwrap().port());
    drop(reserved);
    Network::peer(
        Some(endpoints(&Holder::Recipient, vec![address])),
        None,
        deployment_roots(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn entities_are_hosted_as_the_mesh_node_and_its_runtime() {
    let node = NODE.parse::<NodeAid>().unwrap();
    let deployment = DeploymentId::try_from(Box::<str>::from("whitebox")).unwrap();
    let identity = SimulatedMeshIdentity::new(node.clone(), deployment.clone(), listening(), 5);
    let app = App::new().test_identity(identity).start().await.unwrap();

    let host = app.custody.entities().identity.clone().unwrap();
    assert_eq!(host.deployment, deployment);
    assert_eq!(host.holder.node, node);
    assert_eq!(&host.holder.runtime, app.mesh.mesh.runtime());
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn an_application_without_a_mesh_hosts_entities_without_an_identity() {
    let app = App::new().start().await.unwrap();
    assert!(app.custody.entities().identity.is_none());
    app.shutdown().await.unwrap();
}
