//! Custody of subscriber teardowns while an eviction waits for them (`B18`).

#[path = "../network_support/mod.rs"]
#[allow(
    clippy::duplicate_mod,
    reason = "every compile root mounts the same shared TLS fixture"
)]
mod network_support;

use core::num::NonZeroUsize;
use core::time::Duration;
use std::sync::{Arc, PoisonError};

use network_support::certificates::{Holder, deployment_roots, endpoints};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::time::timeout;

use super::super::{
    TopicIngressShared, TopicLifecycleRegistry, TopicRevocationTarget, TopicTaskOwner,
    build_topic_authority_request,
};
use super::Mesh;
use crate::observe::pair;
use crate::ports::identity::{
    ActorName, AuthorityRevision, DeploymentId, DeploymentMode, ScopedActorId,
};
use crate::ports::topic::{SubscriberOverflowPolicy, TopicContract, TopicName, TopicOperation};
use crate::remote::{MeshIdentity, Network};
use crate::testing::SimulatedMeshIdentity;

const NODE: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const BOUND: Duration = Duration::from_secs(15);
const SUBSCRIBERS: usize = 2;

async fn open_mesh() -> Mesh<SimulatedMeshIdentity> {
    let listening = Network::peer(
        Some(endpoints(
            &Holder::Recipient,
            vec!["localhost:0".to_owned()],
        )),
        None,
        deployment_roots(),
    );
    let deployment = DeploymentId::try_from(Box::from("whitebox")).expect("valid deployment");
    let identity = SimulatedMeshIdentity::new(
        NODE.parse().expect("valid node AID"),
        deployment,
        listening,
        7,
    );
    Mesh::open(identity, DeploymentMode::ExplicitTest)
        .await
        .expect("the mesh opens")
}

/// Neither teardown can finish before the eviction is dropped, so every report of a stop
/// proves that the eviction signalled it before it waited for another.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_eviction_has_stopped_every_subscriber_and_leaves_its_tasks_to_close() {
    let mesh = open_mesh().await;
    let topic = TopicName::try_from("events/orders").expect("valid topic");
    let subscriber = mesh.identity_ref().principal();
    let actor = ScopedActorId {
        controller: subscriber.clone(),
        name: ActorName::try_from(Box::from("owner")).expect("valid actor"),
    };
    let (_owner, owner_termination) = pair();
    let (reports, mut reported) = mpsc::channel(SUBSCRIBERS);
    let teardown = Arc::new(Semaphore::new(0));
    for _ in 0..SUBSCRIBERS {
        let (stop, stopped) = oneshot::channel();
        let (reports, teardown) = (reports.clone(), Arc::clone(&teardown));
        let task = tokio::spawn(async move {
            reports.send(stopped.await).await.expect("the test listens");
            let _finished = teardown.acquire().await.expect("nothing closes the gate");
            Ok(())
        });
        let owner = TopicTaskOwner {
            authority: build_topic_authority_request(
                &mesh,
                &topic,
                TopicContract::Ephemeral,
                TopicOperation::Subscribe,
                &actor,
            ),
            target: TopicRevocationTarget::Subscriber(Arc::new(TopicIngressShared::new(
                NonZeroUsize::MIN,
                SubscriberOverflowPolicy::default(),
            ))),
        };
        let registered = mesh.register_topic_task(&owner_termination, owner, stop, task);
        assert!(registered.is_ok(), "the subscriber registers");
    }

    timeout(BOUND, async {
        let every_stop = async {
            for _ in 0..SUBSCRIBERS {
                assert_eq!(reported.recv().await, Some(Ok(())));
            }
        };
        tokio::select! {
            report = mesh.evict_topic_subscriber(
                &topic,
                &subscriber,
                AuthorityRevision::new(1),
            ) => panic!("no teardown has finished, got {report:?}"),
            () = every_stop => {}
        }
    })
    .await
    .expect("every subscriber is stopped");

    let unjoined = {
        let registry = mesh
            .topics_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match &*registry {
            TopicLifecycleRegistry::Open {
                active, retiring, ..
            } => [active.len(), retiring.len()],
            TopicLifecycleRegistry::Closed => panic!("the mesh is open"),
        }
    };
    assert_eq!(unjoined, [0, SUBSCRIBERS]);
    teardown.add_permits(SUBSCRIBERS);
    timeout(BOUND, mesh.close())
        .await
        .expect("closing joins the teardowns")
        .expect("the mesh closes");
}
