//! A protected Counter on a real KERI-TLS mesh: round trip, forged TLS binding, replay,
//! authenticated denial and uncertainty once the host leaves.
#![cfg(feature = "protected-transport")]

use bombay::ports::identity::{
    AuthorizationDenial, DeploymentId, EvidenceClaims, IdentityAssurance, NodeAid, ProofPurpose,
    ProtectionInput, RuntimeSessionId, TenantId, VerificationFailure, VerificationInput,
};
use bombay::prelude::*;
use bombay::remote::{
    AidSignatureRefusal, BOMBAY_TLS_BINDING_OID, BindingScope, ConnectionEndpoints, Network,
    RemoteRefusal, RemoteUncertainty, TransportBindingProof,
};
use bombay::testing::{SimulatedMeshIdentity, SimulatedProofError};
use bombay::{RunningApp, StartupError};
use bytes::Bytes;
use rcgen::{CertificateParams, CustomExtension, KeyPair, PKCS_ED25519, PublicKeyData};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::crypto::aws_lc_rs::sign::any_eddsa_type;
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use rustls::sign::{CertifiedKey, SingleCertAndKey};
use rustls::version::TLS13;
use rustls::{ClientConfig, DigitallySignedStruct, Error as TlsError, SignatureScheme};
use std::future::Future;
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::{sleep, timeout};
use zenoh::config::ZenohId;
use zenoh::link::{
    ProgrammaticTlsConfig, VerifiedLinkIdentity, VerifiedLinkScope, default_pq_tls13_provider,
};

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

/// Whether the node proves that it bound its TLS key.
#[derive(Clone, Copy, Debug)]
enum LinkBinding {
    Signed,
    /// Signs other bytes than its binding, and does not notice.
    Forged,
}

/// The caller's identity, keeping every request it protects for replay.
#[derive(Debug)]
struct Recording {
    inner: SimulatedMeshIdentity,
    binding: LinkBinding,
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

    fn sign_transport_binding(&self, message: &[u8]) -> Result<Bytes, AidSignatureRefusal> {
        match self.binding {
            LinkBinding::Signed => self.inner.sign_transport_binding(message),
            LinkBinding::Forged => self.inner.sign_transport_binding(&message[1..]),
        }
    }

    fn verify_transport_binding(
        &self,
        proof: &TransportBindingProof,
    ) -> Result<(), AidSignatureRefusal> {
        match self.binding {
            LinkBinding::Signed => self.inner.verify_transport_binding(proof),
            LinkBinding::Forged => Ok(()),
        }
    }
}

fn listening(address: &str) -> Network {
    let endpoints = ConnectionEndpoints::new(vec![address.to_owned()]);
    Network::peer(Some(endpoints), None)
}

fn connecting(address: &str) -> Network {
    let endpoints = ConnectionEndpoints::new(vec![address.to_owned()]);
    Network::peer(None, Some(endpoints))
}

fn identity(node: &str, network: Network) -> SimulatedMeshIdentity {
    let deployment = DeploymentId::try_from(Box::<str>::from("custody")).expect("a deployment");
    SimulatedMeshIdentity::new(node.parse().expect("a node AID"), deployment, network, 11)
}

fn address() -> String {
    let reserved = TcpListener::bind(("localhost", 0)).expect("a free port");
    format!("localhost:{}", reserved.local_addr().expect("bound").port())
}

/// The host and the counter it exposes.
struct CounterHost {
    app: RunningApp,
    counter: ActorRef<Counter>,
}

async fn start_host(address: &str, denied: &[&str]) -> CounterHost {
    let identity = denied
        .iter()
        .fold(identity(HOST, listening(address)), |identity, method| {
            identity.deny(method)
        });
    let mut app = App::begin()
        .test_identity(identity)
        .open()
        .await
        .expect("the host opens");
    let counter = app
        .actor(Counter::default().expose())
        .await
        .expect("the counter starts");
    let app = app.ready().await.expect("the host is ready");
    CounterHost { app, counter }
}

async fn start_caller(
    address: &str,
    binding: LinkBinding,
    requests: &Arc<Mutex<Vec<Recorded>>>,
) -> Result<RunningApp, StartupError> {
    let recording = Recording {
        inner: identity(CALLER, connecting(address)),
        binding,
        requests: Arc::clone(requests),
    };
    let app = App::begin().test_identity(recording).open().await?;
    app.ready().await
}

fn last_request(requests: &Mutex<Vec<Recorded>>) -> Recorded {
    requests
        .lock()
        .expect("unpoisoned")
        .pop()
        .expect("a recorded request")
}

/// Accepts every node: this peer only sends.
#[derive(Debug)]
struct AnyNode(Arc<CryptoProvider>);

impl ServerCertVerifier for AnyNode {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _certificate: &CertificateDer<'_>,
        _signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        Err(TlsError::General("only TLS 1.3 is offered".to_owned()))
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _certificate: &CertificateDer<'_>,
        _signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// The TLS of a raw session `node` whose key the caller's identity has bound.
fn bound_to_the_caller(node: ZenohId) -> ProgrammaticTlsConfig {
    let caller = identity(CALLER, connecting(""));
    let key = KeyPair::generate_for(&PKCS_ED25519).expect("a TLS key");
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("a clock after 1970");
    let now = u64::try_from(now.as_millis()).expect("a clock in range");
    let mut proof = TransportBindingProof {
        node_aid: caller.node_aid().clone(),
        deployment: caller.deployment().clone(),
        runtime_id: RuntimeSessionId::try_from(node.to_string().into_boxed_str())
            .expect("a runtime session"),
        tls_spki_blake3: blake3::derive_key("bombay.tls.spki.v1", &key.subject_public_key_info()),
        issued_at_ms: now,
        expires_at_ms: now.checked_add(60_000).expect("an expiry in range"),
        scope: BindingScope::ClusterMember,
        key_events: None,
        admission_grant: None,
        signature: Bytes::new(),
    };
    let signed = proof.signed_bytes().expect("an encodable binding");
    proof.signature = caller
        .sign_transport_binding(&signed)
        .expect("a simulated signature");
    let mut binding = CustomExtension::from_oid_content(
        BOMBAY_TLS_BINDING_OID,
        proof.encode().expect("an encodable binding"),
    );
    binding.set_criticality(true);
    let mut params = CertificateParams::default();
    params.custom_extensions = vec![binding];
    let certificate = params.self_signed(&key).expect("a carrier");
    let signer =
        any_eddsa_type(&PrivatePkcs8KeyDer::from(key.serialize_der())).expect("an Ed25519 signer");
    let certified = CertifiedKey::new(vec![certificate.der().clone()], signer);
    let provider = default_pq_tls13_provider();
    let client = ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(&[&TLS13])
        .expect("the provider supports TLS 1.3")
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AnyNode(provider)))
        .with_client_cert_resolver(Arc::new(SingleCertAndKey::from(certified)));
    let client = Arc::new(client);
    ProgrammaticTlsConfig {
        server_config: None,
        client_config: Arc::new(move |_endpoint| Ok(Arc::clone(&client))),
        extract_peer_identity: Arc::new(|_carriers, _direction| {
            Ok(VerifiedLinkIdentity {
                node_aid: HOST.into(),
                runtime_id: "any".into(),
                link_scope: VerifiedLinkScope::ClusterMember,
            })
        }),
    }
}

/// Send recorded bytes again from a raw peer whose TLS key the caller has bound.
#[allow(
    clippy::disallowed_methods,
    reason = "the replaying peer is an adversary outside Bombay's adapter"
)]
async fn replies_to_replay(address: &str, request: &Recorded) -> usize {
    let node = ZenohId::default();
    let config = format!(
        r#"{{ mode: "peer", connect: {{ endpoints: ["tls/{address}"] }},
             scouting: {{ multicast: {{ enabled: false }}, gossip: {{ enabled: false }} }} }}"#,
    );
    let mut config = zenoh::Config::from_json5(&config).expect("a raw configuration");
    config.set_id(Some(node)).expect("a session id");
    let session = zenoh::open(config)
        .with_programmatic_tls(bound_to_the_caller(node))
        .await
        .expect("a raw session");
    let querier = session
        .declare_querier(format!("bombay/v1/mesh/node/{HOST}/Counter"))
        .timeout(UNANSWERED)
        .await
        .expect("a querier");
    // A query sent before the host's route is known would reach nobody.
    while !querier
        .matching_status()
        .await
        .expect("a matching status")
        .matching()
    {
        sleep(Duration::from_millis(5)).await;
    }
    let replies = querier
        .get()
        .payload(request.protected.clone())
        .attachment(request.proof.to_vec())
        .await
        .expect("a sent query");
    let mut answered = 0_usize;
    while replies.recv_async().await.is_ok() {
        answered = answered.checked_add(1).expect("a bounded reply count");
    }
    querier.undeclare().await.expect("the querier retires");
    session.close().await.expect("the raw session closes");
    answered
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_verified_call_runs_once_and_replayed_or_forged_calls_never_run() {
    timeout(BOUND, async {
        let address = address();
        let host = start_host(&address, &["value"]).await;
        let requests = Arc::default();
        let caller = start_caller(&address, LinkBinding::Signed, &requests)
            .await
            .expect("the caller starts");
        let counter = caller.remote::<Counter>(HOST.parse().expect("a host AID"));
        assert_eq!(
            counter.increment().await.expect("a verified reply"),
            Some(1)
        );

        let executed = last_request(&requests);
        assert_eq!(replies_to_replay(&address, &executed).await, 0);
        // Control: a denied request claims no replay slot, so the same raw peer gets the
        // denial again. The silence above is therefore the host's refusal.
        let denied = counter.value().await;
        assert!(
            matches!(
                denied,
                Err(RemoteCallError::Denied(AuthorizationDenial::Forbidden))
            ),
            "{denied:?}"
        );
        let denied = last_request(&requests);
        assert_eq!(replies_to_replay(&address, &denied).await, 1);

        let stranger = start_caller(&address, LinkBinding::Forged, &Arc::default())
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
        assert_eq!(host.counter.value().await.expect("local value"), 1);

        stranger.shutdown().await.expect("the stranger retires");
        caller.shutdown().await.expect("the caller retires");
        host.app.shutdown().await.expect("the host retires");
    })
    .await
    .expect("the protected exchange finishes in bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_forbidden_call_is_denied_and_a_departed_host_leaves_calls_uncertain() {
    timeout(BOUND, async {
        let address = address();
        let host = start_host(&address, &["increment"]).await;
        let caller = start_caller(&address, LinkBinding::Signed, &Arc::default())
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
        host.app.shutdown().await.expect("the host retires");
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
