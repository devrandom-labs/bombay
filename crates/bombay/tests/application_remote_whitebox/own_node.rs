//! A call of a node to its own exposed actor leaves the transport out, never the checks; and
//! applications in one process share nothing.
#![allow(
    clippy::unwrap_used,
    reason = "test fixtures assert successful setup and acquired results"
)]

use crate::application::RemoteActor as _;
use crate::domain::auth::AuthorityFloor;
use crate::ports::identity::{
    AuthorizationDenial, CallContext, DeploymentId, NodeAid, PrincipalAid,
};
use crate::remote::{
    ConnectionEndpoints, Network, RemoteCallError, RemoteRefusal, ResponderGrantRefusal,
};
use crate::testing::SimulatedMeshIdentity;
use crate::{App, RunningApp};

const NODE: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECRET: u64 = 0x0e2;

#[derive(Default)]
struct Tally {
    value: u64,
}

#[bombay::actor(remote)]
impl Tally {
    fn add(&mut self, amount: u64) -> u64 {
        self.value = self.value.checked_add(amount).unwrap();
        self.value
    }

    fn clear(&mut self) {
        self.value = 0;
    }

    fn asked_by(&self, call: CallContext) -> String {
        format!("{} {:?}", call.caller_id(), call.permission())
    }
}

fn node() -> NodeAid {
    NODE.parse().unwrap()
}

fn identity(deployment: &str) -> SimulatedMeshIdentity {
    let deployment = DeploymentId::try_from(Box::<str>::from(deployment)).unwrap();
    let listen = ConnectionEndpoints::new(vec!["localhost:0".to_owned()]);
    let network = Network::peer(Some(listen), None);
    SimulatedMeshIdentity::new(node(), deployment, network, SECRET)
}

async fn tallying(identity: SimulatedMeshIdentity) -> RunningApp {
    let mut app = App::begin().test_identity(identity).open().await.unwrap();
    let _tally = app.actor(Tally::default().expose()).await.unwrap();
    app.ready().await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_to_the_own_node_carries_its_verified_caller() {
    let app = tallying(identity("own-node")).await;

    let asked = app.remote::<Tally>(node()).asked_by().await.unwrap();

    assert_eq!(asked, format!("{NODE} Send"));
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_to_the_own_node_obeys_inbound_authorization() {
    let app = tallying(identity("own-node").deny("clear")).await;
    let tally = app.remote::<Tally>(node());
    assert_eq!(tally.add(3).await.unwrap(), 3);

    let denied = tally.clear().await;

    assert!(
        matches!(
            denied,
            Err(RemoteCallError::Denied(AuthorizationDenial::Forbidden))
        ),
        "expected Denied(Forbidden), got {denied:?}"
    );
    assert_eq!(
        tally.add(1).await.unwrap(),
        4,
        "the denied method never ran"
    );
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_revoked_node_cannot_call_itself() {
    let mut app = App::begin()
        .test_identity(identity("own-node"))
        .open()
        .await
        .unwrap();
    let local = app.actor(Tally::default().expose()).await.unwrap();
    let mesh = app.opened.mesh().clone();
    let app = app.ready().await.unwrap();
    let tally = app.remote::<Tally>(node());
    assert_eq!(tally.add(3).await.unwrap(), 3);

    let _evicted = mesh
        .evict_principal(&PrincipalAid::from(node()), AuthorityFloor::Revoked)
        .await;
    let refused = tally.add(1).await;

    assert!(
        matches!(
            refused,
            Err(RemoteCallError::Refused(RemoteRefusal::ResponderGrant(
                ResponderGrantRefusal::UnauthorizedHost
            )))
        ),
        "expected Refused(UnauthorizedHost), got {refused:?}"
    );
    assert_eq!(
        local.add(1).await.unwrap(),
        4,
        "the refused method never ran"
    );
    drop(mesh);
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn applications_in_one_process_share_neither_actors_nor_shutdown() {
    let east = tallying(identity("east")).await;
    let west = tallying(identity("west")).await;
    assert_ne!(east.bound_locators(), west.bound_locators());
    let (in_east, in_west) = (east.remote::<Tally>(node()), west.remote::<Tally>(node()));

    assert_eq!(in_east.add(5).await.unwrap(), 5);
    assert_eq!(in_west.add(7).await.unwrap(), 7);
    east.shutdown().await.unwrap();

    let stopped = in_east.add(1).await;
    assert!(
        matches!(
            stopped,
            Err(RemoteCallError::Refused(RemoteRefusal::PoolStopped))
        ),
        "expected Refused(PoolStopped), got {stopped:?}"
    );
    assert_eq!(in_west.add(1).await.unwrap(), 8);
    west.shutdown().await.unwrap();
}
