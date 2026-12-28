//! Readings published on one node and received on another over the mTLS mesh.
use bombay::remote::{
    ConfiguredIdentity, ConnectionEndpoints, CredentialSource, DeploymentId, Network, TopicName,
    TopicPublishError, TopicPublisherConfig, TopicRecv, TopicSubscriberConfig,
    TopicSubscriberMatch,
};
use bombay::testing::SimulatedMeshIdentity;
use bombay::time::timeout;
use bombay::{RunningApp, prelude::*};
use serde::{Deserialize, Serialize};
use std::{env, fmt::Display, path::Path, process::ExitCode, time::Duration};

const SUBSCRIBER: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const PUBLISHER: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const USAGE: &str =
    "usage: remote-topic (subscribe | publish) COUNT WAIT_MS HOST:PORT CERTIFICATES SECRET";

type Node = RunningApp<(TopicNode, ()), (), ConfiguredIdentity<SimulatedMeshIdentity>>;

/// The actor whose lifetime bounds this node's topic handle; it counts verified readings.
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
struct Reading {
    id: u64,
}

enum Role {
    Subscribe,
    Publish,
}

/// The node identity of `role`, proving with `secret` over the certificates in `directory`.
fn identity(role: &Role, address: &str, directory: &Path, secret: u64) -> SimulatedMeshIdentity {
    let endpoints = |holder: &str| ConnectionEndpoints {
        addresses: vec![address.to_owned()],
        certificate: CredentialSource::File(directory.join(format!("{holder}-certificate.pem"))),
        private_key: CredentialSource::File(directory.join(format!("{holder}-private-key.pem"))),
    };
    let roots = CredentialSource::File(directory.join("root-ca.pem"));
    let (node, listen, connect) = match role {
        Role::Subscribe => (SUBSCRIBER, Some(endpoints("recipient")), None),
        Role::Publish => (PUBLISHER, None, Some(endpoints("caller"))),
    };
    let network = Network::peer(listen, connect, roots);
    let deployment = DeploymentId::try_from(Box::from("remote-topic")).expect("a deployment");
    let node = node.parse().expect("a node AID");
    SimulatedMeshIdentity::new(node, deployment, network, secret)
}

fn readings() -> TopicName {
    TopicName::try_from("sensors/readings").expect("a topic name")
}

/// Print the first `count` verified readings delivered within `wait`.
async fn subscribe(app: &Node, count: u64, wait: Duration) -> Result<(), ExitCode> {
    let node: ActorRef<TopicNode> = app.actor();
    let config = TopicSubscriberConfig::standard();
    let opened = app.topic_subscriber::<TopicNode, Reading, _>(readings(), config);
    let mut subscriber = opened.await.map_err(|refused| refused_with(&refused))?;
    eprintln!("topic subscribed");
    let received = timeout(wait, async {
        for _ in 0..count {
            match subscriber.recv().await {
                TopicRecv::Delivered(reading) => match node.record().await {
                    Ok(Some(total)) => println!(
                        "reading {} from {} as {:?}, total {total}",
                        reading.payload().id,
                        reading.binding().publisher.node,
                        reading.provenance()
                    ),
                    Ok(None) => return Err(refused_with(&"the tally overflowed")),
                    Err(refused) => return Err(refused_with(&refused)),
                },
                stopped => return Err(refused_with(&format!("{stopped:?}"))),
            }
        }
        Ok(())
    });
    received
        .await
        .unwrap_or_else(|elapsed| Err(uncertain(&elapsed)))
}

/// Publish readings `1..=count` once a subscriber matches within `wait`.
async fn publish(app: &Node, count: u64, wait: Duration) -> Result<(), ExitCode> {
    let config = TopicPublisherConfig::ephemeral();
    let opened = app.topic_publisher::<TopicNode, Reading, _>(readings(), config);
    let publisher = opened.await.map_err(|refused| refused_with(&refused))?;
    let matched = publisher.wait_for_subscribers(wait).await;
    match matched.map_err(|refused| refused_with(&refused))? {
        TopicSubscriberMatch::Matched => {}
        TopicSubscriberMatch::TimedOut => return Err(refused_with(&"no subscriber matched")),
    }
    for id in 1..=count {
        match publisher.publish(&Reading { id }).await {
            Ok(receipt) => println!("published reading {id} as sequence {}", receipt.sequence),
            Err(TopicPublishError::Uncertain(cause)) => return Err(uncertain(&cause)),
            Err(refused) => return Err(refused_with(&refused)),
        }
    }
    Ok(())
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
    let [role, count, wait, address, certificates, secret] = arguments.as_slice() else {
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
    let identity = identity(&role, address, Path::new(certificates), secret);
    let node = TopicNode::default();
    let app = App::new().test_identity(identity).actor(node);
    let app = match app.start().await {
        Ok(app) => app,
        Err(refused) => return refused_with(&refused),
    };
    let ran = match role {
        Role::Subscribe => subscribe(&app, count, Duration::from_millis(wait)).await,
        Role::Publish => publish(&app, count, Duration::from_millis(wait)).await,
    };
    if let Err(failed) = app.shutdown().await {
        eprintln!("topic shutdown refused: {failed}");
        return ran.err().unwrap_or_else(|| ExitCode::from(3));
    }
    ran.err().unwrap_or(ExitCode::SUCCESS)
}
