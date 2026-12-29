//! Readings published on one node and received on another over the mesh.
use bombay::remote::{
    ConnectionEndpoints, DeploymentId, MeshTopics, Network, TopicName, TopicPublishError,
    TopicPublisherConfig, TopicRecv, TopicSubscriberConfig, TopicSubscriberMatch,
};
use bombay::testing::SimulatedMeshIdentity;
use bombay::time::timeout;
use bombay::{StartupError, prelude::*};
use serde::{Deserialize, Serialize};
use std::{env, fmt::Display, process::ExitCode, time::Duration};

const SUBSCRIBER: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const PUBLISHER: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const USAGE: &str = "usage: remote-topic (subscribe | publish) COUNT WAIT_MS HOST:PORT SECRET";

/// Bounds the life of this node's topic handle, and counts verified readings.
#[derive(Debug, Default)]
struct TopicNode {
    received: u64,
}

#[bombay::actor]
impl TopicNode {
    fn record(&mut self) -> Option<u64> {
        self.received = self.received.checked_add(1)?;
        Some(self.received)
    }
}

#[derive(Debug, Deserialize, Serialize)]
struct Reading(u64);

enum Role {
    Subscribe,
    Publish,
}

/// The node identity of `role`, proving with `secret`. Its TLS certificate is made in memory.
fn identity(role: &Role, address: &str, secret: u64) -> SimulatedMeshIdentity {
    let address = Some(ConnectionEndpoints::new(vec![address.to_owned()]));
    let (node, network) = match role {
        Role::Subscribe => (SUBSCRIBER, Network::peer(address, None)),
        Role::Publish => (PUBLISHER, Network::peer(None, address)),
    };
    let deployment = DeploymentId::try_from(Box::from("remote-topic")).expect("a deployment");
    let node = node.parse().expect("a node AID");
    SimulatedMeshIdentity::new(node, deployment, network, secret)
}

fn readings() -> TopicName {
    TopicName::try_from("sensors/readings").expect("a topic name")
}

/// Print the first `count` verified readings delivered within `wait`.
async fn subscribe(
    node: &ActorRef<TopicNode>,
    topics: &MeshTopics<SimulatedMeshIdentity>,
    count: u64,
    wait: Duration,
) -> Result<(), ExitCode> {
    let config = TopicSubscriberConfig::standard();
    let opened = topics.subscriber::<TopicNode, Reading>(node, readings(), config);
    let mut subscriber = opened.await.map_err(|refused| refused_with(&refused))?;
    eprintln!("topic subscribed");
    let received = async {
        for _ in 0..count {
            let reading = match subscriber.recv().await {
                TopicRecv::Delivered(reading) => reading,
                stopped => return Err(refused_with(&format!("{stopped:?}"))),
            };
            let Ok(Some(total)) = node.record().await else {
                return Err(refused_with(&"the tally stopped"));
            };
            let from = &reading.binding().publisher.node;
            let (id, order) = (reading.payload().0, reading.provenance());
            println!("reading {id} from {from} as {order:?}, total {total}");
        }
        Ok(())
    };
    let ended = timeout(wait, received).await;
    ended.unwrap_or_else(|elapsed| Err(uncertain(&elapsed)))
}

/// Publish readings `1..=count` once a subscriber matches within `wait`.
async fn publish(
    node: &ActorRef<TopicNode>,
    topics: &MeshTopics<SimulatedMeshIdentity>,
    count: u64,
    wait: Duration,
) -> Result<(), ExitCode> {
    let config = TopicPublisherConfig::ephemeral();
    let opened = topics.publisher::<TopicNode, Reading>(node, readings(), config);
    let publisher = opened.await.map_err(|refused| refused_with(&refused))?;
    let matched = publisher.wait_for_subscribers(wait).await;
    let matched = matched.map_err(|refused| refused_with(&refused))?;
    let TopicSubscriberMatch::Matched = matched else {
        return Err(refused_with(&"no subscriber matched"));
    };
    for id in 1..=count {
        match publisher.publish(&Reading(id)).await {
            Ok(receipt) => println!("published reading {id} as sequence {}", receipt.sequence),
            Err(TopicPublishError::Uncertain(cause)) => return Err(uncertain(&cause)),
            Err(refused) => return Err(refused_with(&refused)),
        }
    }
    Ok(())
}

/// Run `role` until it is done, then shut the application down.
async fn run(
    role: Role,
    identity: SimulatedMeshIdentity,
    count: u64,
    wait: Duration,
) -> Result<(), ExitCode> {
    let refused = |cause: StartupError| refused_with(&cause);
    let opened = App::begin().test_identity(identity).open().await;
    let mut app = opened.map_err(refused)?;
    let node = app.actor(TopicNode::default()).await.map_err(refused)?;
    let topics = app.topics();
    let app = app.ready().await.map_err(refused)?;
    let ran = match role {
        Role::Subscribe => subscribe(&node, &topics, count, wait).await,
        Role::Publish => publish(&node, &topics, count, wait).await,
    };
    if let Err(failed) = app.shutdown().await {
        eprintln!("topic shutdown refused: {failed}");
        return ran.and(Err(ExitCode::from(3)));
    }
    ran
}

fn refused_with(cause: &dyn Display) -> ExitCode {
    eprintln!("topic refused: {cause}");
    ExitCode::FAILURE
}

fn uncertain(cause: &dyn Display) -> ExitCode {
    eprintln!("topic uncertain: {cause}");
    ExitCode::from(2)
}

#[bombay::main]
async fn main() -> ExitCode {
    let arguments = env::args().skip(1).collect::<Vec<_>>();
    let [role, count, wait, address, secret] = arguments.as_slice() else {
        return refused_with(&USAGE);
    };
    let role = match role.as_str() {
        "subscribe" => Role::Subscribe,
        "publish" => Role::Publish,
        _ => return refused_with(&USAGE),
    };
    let (Ok(count), Ok(wait), Ok(secret)) = (count.parse(), wait.parse(), secret.parse()) else {
        return refused_with(&USAGE);
    };
    let identity = identity(&role, address, secret);
    let ran = run(role, identity, count, Duration::from_millis(wait)).await;
    ran.err().unwrap_or(ExitCode::SUCCESS)
}
