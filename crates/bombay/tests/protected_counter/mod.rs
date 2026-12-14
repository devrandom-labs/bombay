//! A protected Counter on a real mTLS mesh: round trip, foreign CA, replay,
//! authenticated denial and uncertainty once the host leaves.
#![cfg(feature = "protected-transport")]

use bombay::ports::identity::{
    AuthorizationDenial, DeploymentId, EvidenceClaims, IdentityAssurance, NodeAid, ProofPurpose,
    ProtectionInput, TenantId, VerificationFailure, VerificationInput,
};
use bombay::prelude::*;
use bombay::remote::{
    ConfiguredIdentity, ConnectionEndpoints, CredentialSource, Exposed, Network, RemoteRefusal,
    RemoteUncertainty,
};
use bombay::testing::{SimulatedMeshIdentity, SimulatedProofError};
use bombay::{RunningApp, StartupError};
use std::future::Future;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::{sleep, timeout};

const HOST: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CALLER: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const BOUND: Duration = Duration::from_secs(30);
const UNANSWERED: Duration = Duration::from_millis(750);

#[derive(Debug, Default)]
struct Counter {
    value: u64,
}

#[bombay::actor(remote)]
impl Counter {
    fn increment(&mut self) -> Option<u64> {
        self.value = self.value.checked_add(1)?;
        Some(self.value)
    }

    const fn value(&self) -> u64 {
        self.value
    }
}

/// One request exactly as the caller protected it.
#[derive(Debug)]
struct Recorded {
    protected: Vec<u8>,
    proof: Box<[u8]>,
}

/// The caller's identity, keeping every request it protects for replay.
#[derive(Debug)]
struct Recording {
    inner: SimulatedMeshIdentity,
    requests: Arc<Mutex<Vec<Recorded>>>,
}

impl MeshIdentity for Recording {
    type Error = SimulatedProofError;

    fn node_aid(&self) -> &NodeAid {
        self.inner.node_aid()
    }

    fn deployment(&self) -> &DeploymentId {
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

    async fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> Result<Box<[u8]>, SimulatedProofError> {
        let proof = self.inner.protect(input).await?;
        if input.subject.purpose() == ProofPurpose::Request {
            self.requests.lock().expect("unpoisoned").push(Recorded {
                protected: input.protected.to_vec(),
                proof: proof.clone(),
            });
        }
        Ok(proof)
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

type Host = RunningApp<(Exposed<Counter>, ()), (), ConfiguredIdentity<SimulatedMeshIdentity>>;
type Caller = RunningApp<(), (), ConfiguredIdentity<Recording>>;

fn certificates() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("certificates")
}

/// TLS endpoints using `{stem}-certificate.pem` and the root CA of `directory`.
fn tls_network(
    directory: &Path,
    stem: &str,
    address: &str,
    role: fn(ConnectionEndpoints, CredentialSource) -> Network,
) -> Network {
    let endpoints = ConnectionEndpoints {
        addresses: vec![address.to_owned()],
        certificate: CredentialSource::File(directory.join(format!("{stem}-certificate.pem"))),
        private_key: CredentialSource::File(directory.join(format!("{stem}-private-key.pem"))),
    };
    role(
        endpoints,
        CredentialSource::File(directory.join("root-ca.pem")),
    )
}

fn listening(endpoints: ConnectionEndpoints, roots: CredentialSource) -> Network {
    Network::peer(Some(endpoints), None, roots)
}

fn connecting(endpoints: ConnectionEndpoints, roots: CredentialSource) -> Network {
    Network::peer(None, Some(endpoints), roots)
}

fn identity(node: &str, network: Network) -> SimulatedMeshIdentity {
    let deployment = DeploymentId::try_from(Box::<str>::from("custody")).expect("a deployment");
    SimulatedMeshIdentity::new(node.parse().expect("a node AID"), deployment, network, 11)
}

fn address() -> String {
    let reserved = TcpListener::bind(("localhost", 0)).expect("a free port");
    format!("localhost:{}", reserved.local_addr().expect("bound").port())
}

async fn start_host(address: &str, denied: &[&str]) -> Host {
    let network = tls_network(&certificates(), "recipient", address, listening);
    let identity = denied
        .iter()
        .fold(identity(HOST, network), |identity, method| {
            identity.deny(method)
        });
    let app = App::new()
        .test_identity(identity)
        .actor(Counter::default().expose());
    app.start().await.expect("the host starts")
}

async fn start_caller(
    network: Network,
    requests: &Arc<Mutex<Vec<Recorded>>>,
) -> Result<Caller, StartupError> {
    let inner = identity(CALLER, network);
    let requests = Arc::clone(requests);
    App::new()
        .test_identity(Recording { inner, requests })
        .start()
        .await
}

/// Send recorded bytes again from a raw peer holding the caller's certificate.
#[allow(
    clippy::disallowed_methods,
    reason = "the replaying peer is an adversary outside Bombay's adapter"
)]
async fn replies_to_replay(address: &str, request: Recorded) -> usize {
    let file = |name: &str| certificates().join(name).display().to_string();
    let config = format!(
        r#"{{ mode: "peer", connect: {{ endpoints: ["tls/{address}"] }},
             scouting: {{ multicast: {{ enabled: false }}, gossip: {{ enabled: false }} }},
             transport: {{ link: {{ tls: {{ root_ca_certificate: "{}", connect_certificate: "{}",
                 connect_private_key: "{}", enable_mtls: true }} }} }} }}"#,
        file("root-ca.pem"),
        file("caller-certificate.pem"),
        file("caller-private-key.pem"),
    );
    let config = zenoh::Config::from_json5(&config).expect("a raw configuration");
    let session = zenoh::open(config).await.expect("a raw session");
    let replies = session
        .get(format!("bombay/v1/custody/{HOST}/Counter"))
        .payload(request.protected)
        .attachment(request.proof.into_vec())
        .timeout(UNANSWERED)
        .await
        .expect("a sent query");
    let mut answered = 0_usize;
    while replies.recv_async().await.is_ok() {
        answered = answered.checked_add(1).expect("a bounded reply count");
    }
    session.close().await.expect("the raw session closes");
    answered
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_verified_call_runs_once_and_replayed_or_foreign_calls_never_run() {
    timeout(BOUND, async {
        let address = address();
        let host = start_host(&address, &[]).await;
        let requests = Arc::default();
        let network = tls_network(&certificates(), "caller", &address, connecting);
        let caller = start_caller(network, &requests)
            .await
            .expect("the caller starts");
        let counter = caller.remote::<Counter>(HOST.parse().expect("a host AID"));
        assert_eq!(
            counter.increment().await.expect("a verified reply"),
            Some(1)
        );

        let recorded = requests
            .lock()
            .expect("unpoisoned")
            .pop()
            .expect("a recorded request");
        assert_eq!(replies_to_replay(&address, recorded).await, 0);

        let foreign = tls_network(
            &certificates().join("foreign"),
            "localhost",
            &address,
            connecting,
        );
        let stranger = start_caller(foreign, &Arc::default())
            .await
            .expect("the stranger starts");
        let refused = stranger
            .remote::<Counter>(HOST.parse().expect("a host AID"))
            .increment()
            .await;
        assert!(
            matches!(
                refused,
                Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
            ),
            "{refused:?}"
        );
        assert_eq!(
            host.actor::<Counter, _>()
                .value()
                .await
                .expect("local value"),
            1
        );

        stranger.shutdown().await.expect("the stranger retires");
        caller.shutdown().await.expect("the caller retires");
        host.shutdown().await.expect("the host retires");
    })
    .await
    .expect("the protected exchange finishes in bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_forbidden_call_is_denied_and_a_departed_host_leaves_calls_uncertain() {
    timeout(BOUND, async {
        let address = address();
        let host = start_host(&address, &["increment"]).await;
        let network = tls_network(&certificates(), "caller", &address, connecting);
        let caller = start_caller(network, &Arc::default())
            .await
            .expect("the caller starts");
        let counter = caller
            .remote::<Counter>(HOST.parse().expect("a host AID"))
            .with_timeout(UNANSWERED);

        let denied = counter.increment().await;
        assert!(
            matches!(
                denied,
                Err(RemoteCallError::Denied(AuthorizationDenial::Forbidden))
            ),
            "{denied:?}"
        );
        assert_eq!(counter.value().await.expect("an allowed method runs"), 0);

        // Graceful App::shutdown() publishes a signed AdvertisementWithdrawal (DISC-07),
        // converging deterministically to pre-send Refused(Unreachable) (Joel Decision #2).
        host.shutdown().await.expect("the host retires");
        timeout(Duration::from_secs(5), async {
            loop {
                match counter.value().await {
                    Err(RemoteCallError::Refused(RemoteRefusal::Unreachable)) => return,
                    Err(RemoteCallError::Uncertain(
                        RemoteUncertainty::NoReply | RemoteUncertainty::Transport,
                    )) => sleep(Duration::from_millis(15)).await,
                    other => panic!(
                        "expected Refused(Unreachable) after graceful host shutdown, got {other:?}"
                    ),
                }
            }
        })
        .await
        .expect("graceful host shutdown withdraws discovery to Refused(Unreachable)");
        caller.shutdown().await.expect("the caller retires");
    })
    .await
    .expect("the denial and departure finish in bound");
}
