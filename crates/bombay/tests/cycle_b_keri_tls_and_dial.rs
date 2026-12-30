//! KERI-bound TLS links, admission, dialing and revocation between running applications.
#![cfg(all(feature = "remote", feature = "axum"))]
#![allow(
    clippy::unwrap_used,
    reason = "test fixtures assert successful setup and acquired results"
)]

use core::error::Error;
use core::fmt;
use core::num::NonZeroUsize;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::io;
use std::sync::{Arc, OnceLock};
use std::time::SystemTime;

use bombay::http::bind_listener;
use bombay::ports::identity::{
    AuthorizationDenial, CallContext, EvidenceClaims, IdentityAssurance, PrincipalAid,
    ProtectionInput, RequestBinding, RuntimeSessionId, TenantId, VerificationFailure,
    VerificationInput,
};
use bombay::prelude::*;
use bombay::remote::{
    AidSignatureRefusal, BOMBAY_TLS_BINDING_OID, BindingScope, CarrierRefusal, ConnectionEndpoints,
    DEFAULT_MAX_DIALED_SESSIONS, DeploymentId, DialError, MeshAdmission, MeshAdmissionGrant,
    MeshDialer, MeshIdentity, Network, NodeAid, RemoteCallError, RemoteRef, RemoteRefusal,
    ResponderGrantRefusal, TransportBindingProof, TransportBindingRefusal,
};
use bombay::testing::{SimulatedMeshIdentity, SimulatedProofError};
use bytes::Bytes;
use cesr::Siger;
use cesr::core::matter::builder::MatterBuilder;
use cesr::core::matter::code::VerKeyCode;
use cesr::crypto::salt::{Salt, Tier};
use cesr_stream::group::ControllerIdxSigs;
use keri::{
    Custodian, InceptionKeySpec, PathConvention, RotationKeySpec, SaltyCustodian, SaltyStretcher,
    Transferability,
};
use keri_codec::{InceptionBuilder, RotationBuilder, SerializedEvent};
use keri_events::{BasicPrefix, Identifier};
use rcgen::{CertificateParams, CustomExtension, KeyPair, PKCS_ED25519, PublicKeyData, SigningKey};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::aws_lc_rs::default_provider;
use rustls::crypto::aws_lc_rs::sign::any_eddsa_type;
use rustls::sign::{CertifiedKey, SingleCertAndKey};
use rustls::version::{TLS12, TLS13};
use rustls::{
    AlertDescription, ClientConfig, DigitallySignedStruct, Error as TlsError, ServerConfig,
    SignatureScheme, SupportedProtocolVersion,
};
use rustls_pki_types::{CertificateDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use x509_parser::certificate::X509Certificate;
use x509_parser::prelude::FromDer;

const BOUND: Duration = Duration::from_secs(60);
/// How long a peer that accepted a carrier stays silent, waiting for the first frame.
const SILENCE: Duration = Duration::from_millis(400);
const PROOF_SECRET: u64 = 0x0b2;
const LOOPBACK: &str = "127.0.0.1:0";
const SPKI_CONTEXT: &str = "bombay.tls.spki.v1";
const FOREVER_MS: u64 = u64::MAX;

// =============================================================================
// Actors
// =============================================================================

/// Reachable from other deployments.
#[derive(Default)]
struct Catalogue {
    reads: u64,
}

#[bombay::actor(remote)]
impl Catalogue {
    fn read(&mut self) -> u64 {
        self.reads = self.reads.checked_add(1).unwrap();
        self.reads
    }
}

/// Reachable from its own deployment only.
#[derive(Default)]
struct Ledger {
    entries: u64,
}

#[bombay::actor(remote)]
impl Ledger {
    fn record(&mut self) -> u64 {
        self.entries = self.entries.checked_add(1).unwrap();
        self.entries
    }

    fn wipe(&mut self) {
        self.entries = 0;
    }

    const fn entries(&self) -> u64 {
        self.entries
    }

    fn asked_by(&self, call: CallContext) -> String {
        format!("{} {:?}", call.caller_id(), call.permission())
    }
}

// =============================================================================
// Identities with real signing keys
// =============================================================================

fn deployment(name: &str) -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from(name)).unwrap()
}

/// An Ed25519 key whose public half is a permanent KERI identifier (`B...`).
struct Signer(KeyPair);

impl Signer {
    fn generate() -> Self {
        Self(KeyPair::generate_for(&PKCS_ED25519).unwrap())
    }

    fn node(&self) -> NodeAid {
        let matter = MatterBuilder::new()
            .with_code(VerKeyCode::Ed25519N)
            .with_raw(self.0.public_key_raw().to_vec())
            .unwrap()
            .build()
            .unwrap();
        NodeAid::try_from(Identifier::Basic(BasicPrefix::from_matter(matter))).unwrap()
    }

    fn sign(&self, message: &[u8]) -> Bytes {
        self.0.sign(message).unwrap().into()
    }
}

/// The keys a transferable identifier has after some of its establishment events.
struct Established {
    custodian: SaltyCustodian,
    /// The complete key event log up to those keys.
    log: Bytes,
}

/// A transferable identifier (`E...`) that rotates its keys once.
struct RotatingKeys {
    node: NodeAid,
    stages: [Established; 2],
    current: AtomicUsize,
}

fn framed(event: &SerializedEvent, custodian: &SaltyCustodian) -> Vec<u8> {
    let signatures = custodian.sign(event.as_bytes(), None).unwrap();
    let group = ControllerIdxSigs::from_indexed_signatures(&signatures).unwrap();
    event.frame_v1(&group, None).unwrap()
}

impl RotatingKeys {
    fn generate() -> Self {
        // One random salt derives the same keys for both stages.
        let qb64 = Salt::generate().unwrap().primitive().unwrap().to_qb64();
        let [(before, incepted), (mut after, _)] = [(); 2].map(|()| {
            let mut custodian = SaltyCustodian::new(SaltyStretcher::new(
                Salt::from_qb64(&qb64).unwrap(),
                Tier::Low,
                PathConvention::Keripy,
            ));
            let spec = InceptionKeySpec::new(1, 1, Transferability::Transferable);
            let commitment = custodian.incept(spec).unwrap();
            (custodian, commitment)
        });
        let inception = InceptionBuilder::new()
            .keys(incepted.verkeys)
            .next_keys(incepted.next_digests)
            .build()
            .unwrap();
        let identifier = inception.identifier().unwrap();
        let rotated = after.rotate(RotationKeySpec::new(1, 1)).unwrap();
        let rotation = RotationBuilder::new()
            .prefix(identifier.clone())
            .prior_event_said(inception.said().clone())
            .keys(rotated.verkeys)
            .prior_witnesses(Vec::new())
            .next_keys(rotated.next_digests)
            .build()
            .unwrap();
        let first = framed(&inception, &before);
        let both = [first.clone(), framed(&rotation, &after)].concat();
        Self {
            node: NodeAid::try_from(identifier).unwrap(),
            stages: [
                Established {
                    custodian: before,
                    log: first.into(),
                },
                Established {
                    custodian: after,
                    log: both.into(),
                },
            ],
            current: AtomicUsize::new(0),
        }
    }

    fn rotate(&self) {
        self.current.store(1, Ordering::Release);
    }

    fn stage(&self) -> &Established {
        &self.stages[self.current.load(Ordering::Acquire)]
    }
}

impl Established {
    fn sign(&self, message: &[u8]) -> Bytes {
        let signatures = self.custodian.sign(message, None).unwrap();
        signatures
            .iter()
            .map(Siger::to_qb64)
            .collect::<String>()
            .into()
    }
}

enum Keys {
    Fixed(Box<Signer>),
    Rotating(Arc<RotatingKeys>),
}

/// Signs its transport bindings with real keys. Its call proofs stay simulated.
struct Keyed {
    keys: Keys,
    calls: SimulatedMeshIdentity,
    grant: Option<Bytes>,
}

impl Keyed {
    fn new(keys: Keys, domain: &str, network: Network) -> Self {
        let node = match &keys {
            Keys::Fixed(signer) => signer.node(),
            Keys::Rotating(keys) => keys.node.clone(),
        };
        Self {
            keys,
            calls: SimulatedMeshIdentity::new(node, deployment(domain), network, PROOF_SECRET),
            grant: None,
        }
    }

    fn generate(domain: &str, network: Network) -> Self {
        Self::new(Keys::Fixed(Box::new(Signer::generate())), domain, network)
    }

    fn deny(mut self, method: &str) -> Self {
        self.calls = self.calls.deny(method);
        self
    }

    fn granted(mut self, grant: &MeshAdmissionGrant) -> Self {
        self.grant = Some(grant.encode().unwrap().into());
        self
    }
}

impl MeshIdentity for Keyed {
    type Error = SimulatedProofError;

    fn node_aid(&self) -> &NodeAid {
        self.calls.node_aid()
    }

    fn deployment(&self) -> &DeploymentId {
        self.calls.deployment()
    }

    fn tenant(&self) -> &TenantId {
        self.calls.tenant()
    }

    fn network(&self) -> &Network {
        self.calls.network()
    }

    /// The transport bindings are real, so the mesh verifies them by their KERI keys.
    fn assurance(&self) -> IdentityAssurance {
        IdentityAssurance::Cryptographic
    }

    async fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> Result<Box<[u8]>, SimulatedProofError> {
        self.calls.protect(input).await
    }

    async fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>> {
        self.calls.verify(input).await
    }

    fn authorize_inbound(
        &self,
        claims: &EvidenceClaims,
        request: &RequestBinding,
    ) -> Result<(), AuthorizationDenial> {
        self.calls.authorize_inbound(claims, request)
    }

    fn sign_transport_binding(&self, message: &[u8]) -> Result<Bytes, AidSignatureRefusal> {
        Ok(match &self.keys {
            Keys::Fixed(signer) => signer.sign(message),
            Keys::Rotating(keys) => keys.stage().sign(message),
        })
    }

    fn key_events(&self) -> Option<Bytes> {
        match &self.keys {
            Keys::Fixed(_) => None,
            Keys::Rotating(keys) => Some(keys.stage().log.clone()),
        }
    }

    fn admission_grant(&self) -> Option<Bytes> {
        self.grant.clone()
    }
}

/// `holder`'s permission to join `domain`, signed by `issuer`.
fn grant(issuer: &Signer, holder: &NodeAid, domain: &str) -> MeshAdmissionGrant {
    signed_by(
        issuer,
        MeshAdmissionGrant {
            issuer: PrincipalAid::from(issuer.node()),
            holder: holder.clone(),
            deployment: deployment(domain),
            scope: BindingScope::ClusterMember,
            expires_at_ms: FOREVER_MS,
            key_events: None,
            signature: Bytes::new(),
        },
    )
}

fn signed_by(issuer: &Signer, mut grant: MeshAdmissionGrant) -> MeshAdmissionGrant {
    grant.signature = issuer.sign(&grant.signed_bytes().unwrap());
    grant
}

// =============================================================================
// Networks and applications
// =============================================================================

fn roomy(mut network: Network) -> Network {
    network.max_sessions = NonZeroUsize::new(64).unwrap();
    network.max_pending_links = NonZeroUsize::new(64).unwrap();
    network.max_tls_connections = NonZeroUsize::new(64).unwrap();
    network
}

fn at(address: &str) -> ConnectionEndpoints {
    ConnectionEndpoints::new(vec![address.to_owned()])
}

fn listening() -> Network {
    roomy(Network::peer(Some(at(LOOPBACK)), None))
}

fn linked_to(address: &str) -> Network {
    roomy(Network::peer(None, Some(at(address))))
}

fn only_address(app: &RunningApp) -> String {
    let [address] = app.bound_locators().try_into().unwrap();
    address
}

async fn hosting<Id: MeshIdentity>(identity: Id) -> RunningApp {
    let mut app = App::begin().test_identity(identity).open().await.unwrap();
    app.actor(Catalogue::default().expose_federated())
        .await
        .unwrap();
    app.actor(Ledger::default().expose()).await.unwrap();
    app.ready().await.unwrap()
}

async fn calling<Id: MeshIdentity>(identity: Id) -> RunningApp {
    let app = App::begin().test_identity(identity).open().await.unwrap();
    app.ready().await.unwrap()
}

/// Record through `ledger` until the host is discovered and answers.
async fn first_record(ledger: &RemoteRef<Ledger>) -> u64 {
    loop {
        match ledger.record().await {
            Ok(count) => break count,
            Err(RemoteCallError::Refused(RemoteRefusal::Unreachable)) => {
                sleep(Duration::from_millis(10)).await;
            }
            Err(refused) => panic!("the host refused a member: {refused:?}"),
        }
    }
}

/// The carrier refusal in the causes of `error`.
fn carrier_refusal<'a>(error: &'a (dyn Error + 'static)) -> &'a CarrierRefusal {
    let mut cause = error;
    loop {
        if let Some(refusal) = cause.downcast_ref::<Arc<CarrierRefusal>>() {
            break refusal;
        }
        if let Some(refusal) = cause.downcast_ref::<CarrierRefusal>() {
            break refusal;
        }
        cause = cause
            .source()
            .unwrap_or_else(|| panic!("no carrier was refused: {error:?}"));
    }
}

// =============================================================================
// Raw TLS peers
// =============================================================================

fn now_ms() -> u64 {
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap();
    u64::try_from(now.as_millis()).unwrap()
}

/// A TLS key and the binding its certificate claims, neither made by Bombay.
struct Forged {
    signer: Signer,
    key: KeyPair,
    proof: TransportBindingProof,
}

impl Forged {
    /// A member of `domain` that passes every check until a test changes it.
    fn member_of(domain: &str) -> Self {
        let signer = Signer::generate();
        let key = KeyPair::generate_for(&PKCS_ED25519).unwrap();
        let now = now_ms();
        let mut forged = Self {
            proof: TransportBindingProof {
                node_aid: signer.node(),
                deployment: deployment(domain),
                runtime_id: RuntimeSessionId::try_from(Box::<str>::from("a0")).unwrap(),
                tls_spki_blake3: blake3::derive_key(SPKI_CONTEXT, &key.subject_public_key_info()),
                issued_at_ms: now,
                expires_at_ms: now.checked_add(60_000).unwrap(),
                scope: BindingScope::ClusterMember,
                key_events: None,
                admission_grant: None,
                signature: Bytes::new(),
            },
            signer,
            key,
        };
        forged.sign();
        forged
    }

    fn sign(&mut self) {
        self.proof.signature = self.signer.sign(&self.proof.signed_bytes().unwrap());
    }

    fn granted(mut self, grant: &MeshAdmissionGrant) -> Self {
        self.proof.admission_grant = Some(grant.encode().unwrap().into());
        self.sign();
        self
    }

    fn binding(&self, criticality: Criticality) -> CustomExtension {
        let encoded = self.proof.encode().unwrap();
        let mut binding = CustomExtension::from_oid_content(BOMBAY_TLS_BINDING_OID, encoded);
        binding.set_criticality(matches!(criticality, Criticality::Critical));
        binding
    }

    fn certified(&self, extensions: Vec<CustomExtension>) -> Arc<SingleCertAndKey> {
        let mut params = CertificateParams::default();
        params.custom_extensions = extensions;
        let certificate = params.self_signed(&self.key).unwrap();
        let key = PrivatePkcs8KeyDer::from(self.key.serialize_der());
        // The checked constructor refuses a certificate with a critical extension.
        let certified = CertifiedKey::new(
            vec![certificate.der().clone()],
            any_eddsa_type(&key).unwrap(),
        );
        Arc::new(SingleCertAndKey::from(certified))
    }

    fn client(&self, extensions: Vec<CustomExtension>) -> ClientConfig {
        AnyServer::default()
            .config(&TLS13)
            .with_client_cert_resolver(self.certified(extensions))
    }

    /// The client that shows this binding the way Bombay itself does.
    fn bound_client(&self) -> ClientConfig {
        self.client(vec![self.binding(Criticality::Critical)])
    }

    fn server(&self, extensions: Vec<CustomExtension>) -> ServerConfig {
        ServerConfig::builder_with_provider(Arc::new(default_provider()))
            .with_protocol_versions(&[&TLS13])
            .unwrap()
            .with_no_client_auth()
            .with_cert_resolver(self.certified(extensions))
    }
}

#[derive(Clone, Copy)]
enum Criticality {
    Critical,
    Optional,
}

/// Accepts every server and keeps the certificate it presented.
#[derive(Clone, Default)]
struct AnyServer(Arc<OnceLock<CertificateDer<'static>>>);

impl fmt::Debug for AnyServer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("AnyServer")
    }
}

impl AnyServer {
    fn config(
        &self,
        version: &'static SupportedProtocolVersion,
    ) -> rustls::ConfigBuilder<ClientConfig, rustls::client::WantsClientCert> {
        ClientConfig::builder_with_provider(Arc::new(default_provider()))
            .with_protocol_versions(&[version])
            .unwrap()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(self.clone()))
    }
}

impl ServerCertVerifier for AnyServer {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        let _first = self.0.set(end_entity.clone().into_owned());
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// How a listener answered a raw TLS client.
#[derive(Debug, Eq, PartialEq)]
enum Verdict {
    /// The handshake passed, and the listener waits for the first frame.
    Linked,
    Alert(AlertDescription),
}

fn alert(failed: &io::Error) -> Verdict {
    let refused = failed
        .get_ref()
        .and_then(|cause| cause.downcast_ref::<TlsError>());
    let Some(TlsError::AlertReceived(description)) = refused else {
        panic!("the listener closed the connection without an alert: {failed:?}");
    };
    Verdict::Alert(*description)
}

async fn answer_to(address: &str, client: ClientConfig) -> Verdict {
    let stream = TcpStream::connect(address).await.unwrap();
    let connector = TlsConnector::from(Arc::new(client));
    let server = ServerName::try_from("localhost").unwrap();
    let mut link = match connector.connect(server, stream).await {
        Ok(link) => link,
        Err(failed) => return alert(&failed),
    };
    // A TLS 1.3 client is done before the server has judged its certificate.
    match timeout(SILENCE, link.read(&mut [0_u8; 1])).await {
        Err(_silent) => Verdict::Linked,
        Ok(Err(failed)) => alert(&failed),
        Ok(Ok(read)) => panic!("the listener sent {read} bytes before the first frame"),
    }
}

/// The certificate that a listener presents now, with the key binding it holds.
#[derive(Debug, Eq, PartialEq)]
struct Presented {
    spki_digest: [u8; 32],
    proof: TransportBindingProof,
}

async fn presented(address: &str) -> Presented {
    let server = AnyServer::default();
    let client = Forged::member_of("probe");
    let client = server
        .config(&TLS13)
        .with_client_cert_resolver(client.certified(Vec::new()));
    // The listener refuses the probe itself, after it has shown its own certificate.
    let _refused = answer_to(address, client).await;
    let carrier = server.0.get().unwrap();
    let (_, certificate) = X509Certificate::from_der(carrier).unwrap();
    let [binding] = certificate.extensions() else {
        panic!("the carrier has exactly one extension");
    };
    assert_eq!(binding.oid.to_id_string(), "1.3.6.1.4.1.99999.28.1");
    assert!(
        binding.critical,
        "a foreign verifier must refuse the carrier"
    );
    Presented {
        spki_digest: blake3::derive_key(SPKI_CONTEXT, certificate.public_key().raw),
        proof: TransportBindingProof::decode(binding.value).unwrap(),
    }
}

/// Dial a raw TLS server that presents `config` and claims to be `node`.
async fn dial_forged(dialer: &RunningApp, config: ServerConfig, node: NodeAid) -> DialError {
    let listener = bind_listener(LOOPBACK.parse().unwrap()).await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let acceptor = TlsAcceptor::from(Arc::new(config));
    let serving = async {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let _ended = acceptor.accept(stream).await;
        }
    };
    tokio::select! {
        reached = dialer.dial::<Catalogue>(&address, node) => match reached {
            Ok(_accepted) => panic!("a forged carrier was accepted"),
            Err(refused) => refused,
        },
        () = serving => panic!("the raw server never stops accepting"),
    }
}

// =============================================================================
// (a), (b) Raw TLS clients and servers
// =============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listener_refuses_tls_1_2() {
    timeout(BOUND, async {
        let host = hosting(Keyed::generate("orders", listening())).await;
        let address = only_address(&host);
        let member = Forged::member_of("orders");
        let extensions = || vec![member.binding(Criticality::Critical)];

        // The same certificate passes over TLS 1.3, so only the version is refused.
        let current = answer_to(&address, member.client(extensions())).await;
        assert_eq!(current, Verdict::Linked);
        let outdated = AnyServer::default()
            .config(&TLS12)
            .with_client_cert_resolver(member.certified(extensions()));
        assert_eq!(
            answer_to(&address, outdated).await,
            Verdict::Alert(AlertDescription::ProtocolVersion)
        );
        host.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listener_refuses_a_client_without_one_critical_binding_of_its_own_key() {
    timeout(BOUND, async {
        let host = hosting(Keyed::generate("orders", listening())).await;
        let address = only_address(&host);
        let member = Forged::member_of("orders");
        assert_eq!(
            answer_to(&address, member.bound_client()).await,
            Verdict::Linked
        );

        // The binding of another node, copied from its public certificate.
        let mut stolen = Forged::member_of("orders");
        stolen.proof = Forged::member_of("orders").proof;
        for refused in [
            member.client(Vec::new()),
            member.client(vec![member.binding(Criticality::Optional)]),
            stolen.bound_client(),
        ] {
            assert_eq!(answer_to(&address, refused).await, REFUSED);
        }
        host.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

/// The alert tells a refused peer nothing about the reason.
const REFUSED: Verdict = Verdict::Alert(AlertDescription::CertificateUnknown);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dialer_names_what_is_wrong_with_a_servers_carrier() {
    timeout(BOUND, async {
        let dialer = calling(Keyed::generate("billing", listening())).await;
        let server = Forged::member_of("orders");
        let node = server.proof.node_aid.clone();

        let missing = dial_forged(&dialer, server.server(Vec::new()), node.clone()).await;
        assert!(
            matches!(carrier_refusal(&missing), CarrierRefusal::MissingBinding),
            "{missing:?}"
        );

        let optional = server.server(vec![server.binding(Criticality::Optional)]);
        let optional = dial_forged(&dialer, optional, node).await;
        assert!(
            matches!(
                carrier_refusal(&optional),
                CarrierRefusal::BindingNotCritical
            ),
            "{optional:?}"
        );

        let mut stolen = Forged::member_of("orders");
        stolen.proof = Forged::member_of("orders").proof;
        let claimed = stolen.proof.node_aid.clone();
        let stolen = stolen.server(vec![stolen.binding(Criticality::Critical)]);
        let stolen = dial_forged(&dialer, stolen, claimed).await;
        assert!(
            matches!(
                carrier_refusal(&stolen),
                CarrierRefusal::Binding(TransportBindingRefusal::KeyMismatch)
            ),
            "{stolen:?}"
        );
        dialer.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

// =============================================================================
// (c) Admission grants and rotating identifiers
// =============================================================================

/// A handshake reads the clock in whole seconds, so the current one has not passed for it.
fn just_expired() -> u64 {
    now_ms().checked_sub(1_000).unwrap()
}

/// Why a node that shows `granted` cannot join the mesh that `issuer` admits to.
async fn own_refusal(
    issuer: &Signer,
    network: Network,
    make: impl FnOnce(&NodeAid) -> MeshAdmissionGrant,
) -> StartupError {
    let admission = MeshAdmission::AcdcIssuedBy(PrincipalAid::from(issuer.node()));
    let identity = Keyed::generate("orders", network.with_admission(admission));
    let granted = make(identity.node_aid());
    let opened = App::begin()
        .test_identity(identity.granted(&granted))
        .open()
        .await;
    opened.expect_err("the node's own mesh refuses its grant")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_admitting_mesh_links_the_holders_of_valid_grants_only() {
    timeout(BOUND, async {
        let issuer = Signer::generate();
        let admission = || MeshAdmission::AcdcIssuedBy(PrincipalAid::from(issuer.node()));
        let admitted = |network: Network| {
            let identity = Keyed::generate("orders", network.with_admission(admission()));
            let granted = grant(&issuer, identity.node_aid(), "orders");
            identity.granted(&granted)
        };
        let identity = admitted(listening());
        let host_node = identity.node_aid().clone();
        let host = hosting(identity).await;
        let address = only_address(&host);

        let member = calling(admitted(linked_to(&address))).await;
        assert_eq!(first_record(&member.remote::<Ledger>(host_node)).await, 1);

        let holder = Forged::member_of("orders");
        let node = holder.proof.node_aid.clone();
        let valid = holder.granted(&grant(&issuer, &node, "orders"));
        assert_eq!(
            answer_to(&address, valid.bound_client()).await,
            Verdict::Linked
        );

        let ungranted = Forged::member_of("orders").bound_client();
        assert_eq!(answer_to(&address, ungranted).await, REFUSED);
        let stranger = Signer::generate();
        for wrong in [
            |grant: &mut MeshAdmissionGrant| grant.expires_at_ms = just_expired(),
            |grant: &mut MeshAdmissionGrant| grant.deployment = deployment("billing"),
            |grant: &mut MeshAdmissionGrant| grant.scope = BindingScope::FederatedPointToPoint,
        ] {
            let outsider = Forged::member_of("orders");
            let mut grant = grant(&issuer, &outsider.proof.node_aid, "orders");
            wrong(&mut grant);
            let outsider = outsider.granted(&signed_by(&issuer, grant));
            assert_eq!(answer_to(&address, outsider.bound_client()).await, REFUSED);
        }
        let outsider = Forged::member_of("orders");
        let foreign = grant(&stranger, &outsider.proof.node_aid, "orders");
        let outsider = outsider.granted(&foreign);
        assert_eq!(answer_to(&address, outsider.bound_client()).await, REFUSED);

        member.shutdown().await.unwrap();
        host.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_learns_at_startup_what_is_wrong_with_its_grant() {
    timeout(BOUND, async {
        let issuer = Signer::generate();
        let expired = own_refusal(&issuer, listening(), |holder| {
            let mut grant = grant(&issuer, holder, "orders");
            grant.expires_at_ms = just_expired();
            signed_by(&issuer, grant)
        })
        .await;
        assert!(
            matches!(
                carrier_refusal(&expired),
                CarrierRefusal::Binding(TransportBindingRefusal::AdmissionExpired)
            ),
            "{expired:?}"
        );

        let elsewhere = own_refusal(&issuer, listening(), |holder| {
            grant(&issuer, holder, "billing")
        })
        .await;
        assert!(
            matches!(
                carrier_refusal(&elsewhere),
                CarrierRefusal::Binding(TransportBindingRefusal::AdmissionBinding)
            ),
            "{elsewhere:?}"
        );

        let stranger = Signer::generate();
        let foreign = own_refusal(&issuer, listening(), |holder| {
            grant(&stranger, holder, "orders")
        })
        .await;
        assert!(
            matches!(
                carrier_refusal(&foreign),
                CarrierRefusal::Binding(TransportBindingRefusal::AdmissionIssuer { found })
                    if *found == PrincipalAid::from(stranger.node())
            ),
            "{foreign:?}"
        );

        // Membership is less than a router needs.
        let router = roomy(Network::router(at(LOOPBACK)));
        let narrow = own_refusal(&issuer, router, |holder| grant(&issuer, holder, "orders")).await;
        assert!(
            matches!(
                carrier_refusal(&narrow),
                CarrierRefusal::Binding(TransportBindingRefusal::AdmissionBinding)
            ),
            "{narrow:?}"
        );
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transferable_node_keeps_its_identifier_across_a_key_rotation() {
    timeout(BOUND, async {
        let keys = Arc::new(RotatingKeys::generate());
        let node = keys.node.clone();
        assert!(node.to_qb64().starts_with('E'));
        let identity = Keyed::new(Keys::Rotating(Arc::clone(&keys)), "orders", listening());
        let host = hosting(identity).await;
        let address = only_address(&host);

        let early = calling(Keyed::generate("billing", listening())).await;
        let before = early
            .dial::<Catalogue>(&address, node.clone())
            .await
            .unwrap();
        assert_eq!(before.read().await.unwrap(), 1);

        keys.rotate();
        host.rotate_tls_carrier().await.unwrap();
        assert_eq!(presented(&address).await.proof.node_aid, node);
        let late = calling(Keyed::generate("billing", listening())).await;
        let after = late
            .dial::<Catalogue>(&address, node.clone())
            .await
            .unwrap();
        assert_eq!(after.read().await.unwrap(), 2);
        assert_eq!(before.read().await.unwrap(), 3);

        // The key that was rotated away signs a binding with the full log.
        let mut stale = Forged::member_of("orders");
        stale.proof.node_aid = node.clone();
        stale.proof.key_events = Some(keys.stages[1].log.clone());
        let message = stale.proof.signed_bytes().unwrap();
        stale.proof.signature = keys.stages[0].sign(&message);
        let server = stale.server(vec![stale.binding(Criticality::Critical)]);
        let refused = dial_forged(&late, server, node.clone()).await;
        assert!(
            matches!(
                carrier_refusal(&refused),
                CarrierRefusal::Binding(TransportBindingRefusal::Signature {
                    signer,
                    cause: AidSignatureRefusal::Mismatch,
                }) if *signer == PrincipalAid::from(node.clone())
            ),
            "{refused:?}"
        );

        // Without its log, nobody knows the keys of an identifier that can rotate them.
        stale.proof.key_events = None;
        let message = stale.proof.signed_bytes().unwrap();
        stale.proof.signature = keys.stages[1].sign(&message);
        let server = stale.server(vec![stale.binding(Criticality::Critical)]);
        let unresolved = dial_forged(&late, server, node).await;
        assert!(
            matches!(
                carrier_refusal(&unresolved),
                CarrierRefusal::Binding(TransportBindingRefusal::Signature {
                    cause: AidSignatureRefusal::KeyStateUnresolved,
                    ..
                })
            ),
            "{unresolved:?}"
        );

        for app in [early, late, host] {
            app.shutdown().await.unwrap();
        }
    })
    .await
    .unwrap();
}

// =============================================================================
// (d) Carrier rotation without downtime
// =============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_carrier_rotation_keeps_open_links_and_binds_new_ones_to_the_new_key() {
    timeout(BOUND, async {
        let identity = Keyed::generate("orders", listening());
        let node = identity.node_aid().clone();
        let host = hosting(identity).await;
        let address = only_address(&host);
        let first = presented(&address).await;
        assert_eq!(first.proof.tls_spki_blake3, first.spki_digest);
        assert_eq!(presented(&address).await, first);

        let member = calling(Keyed::generate("orders", linked_to(&address))).await;
        let from_member = member.remote::<Ledger>(node.clone());
        assert_eq!(first_record(&from_member).await, 1);
        let dialer = calling(Keyed::generate("billing", listening())).await;
        // A reference over a closed link is refused, so its next read proves the link is open.
        let over_first_link = dialer
            .dial::<Catalogue>(&address, node.clone())
            .await
            .unwrap();
        assert_eq!(over_first_link.read().await.unwrap(), 1);

        host.rotate_tls_carrier().await.unwrap();
        let second = presented(&address).await;
        assert_ne!(second.spki_digest, first.spki_digest);
        assert_eq!(second.proof.tls_spki_blake3, second.spki_digest);
        assert_eq!(second.proof.node_aid, node);
        assert_eq!(second.proof.runtime_id, first.proof.runtime_id);

        assert_eq!(over_first_link.read().await.unwrap(), 2);
        assert_eq!(from_member.record().await.unwrap(), 2);
        let late = calling(Keyed::generate("orders", linked_to(&address))).await;
        assert_eq!(first_record(&late.remote::<Ledger>(node)).await, 3);

        for app in [late, dialer, member, host] {
            app.shutdown().await.unwrap();
        }
    })
    .await
    .unwrap();
}

// =============================================================================
// (e) The runtime a link proves
// =============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_whose_node_is_linked_under_another_runtime_is_refused() {
    timeout(BOUND, async {
        let simulated = |node: &NodeAid, network: Network| {
            SimulatedMeshIdentity::new(node.clone(), deployment("orders"), network, PROOF_SECRET)
        };
        let nodes = [(); 3].map(|()| Signer::generate().node());
        let [router_node, host_node, caller_node] = &nodes;
        let router = roomy(Network::router(at(LOOPBACK)));
        let router = calling(simulated(router_node, router)).await;
        let router_address = only_address(&router);
        let network = listening().with_upstream(at(&router_address));
        let host = hosting(simulated(host_node, network)).await;
        let host_address = only_address(&host);

        // Linked to the host itself, so the host knows the one runtime of this node.
        let genuine = calling(simulated(caller_node, linked_to(&host_address))).await;
        let from_genuine = genuine.remote::<Ledger>(host_node.clone());
        assert_eq!(first_record(&from_genuine).await, 1);

        // The same node and proofs from another runtime, reaching the host over the router.
        let network = roomy(Network::client(at(&router_address)));
        let second = calling(simulated(caller_node, network)).await;
        let from_second = second.remote::<Ledger>(host_node.clone());
        let observer = roomy(Network::client(at(&router_address)));
        let observer_node = Signer::generate().node();
        let observer = calling(simulated(&observer_node, observer)).await;
        // The path over the router works, for a node that has no other link.
        let over_router = observer.remote::<Ledger>(host_node.clone());
        assert_eq!(first_record(&over_router).await, 2);

        for _attempt in 0..3 {
            let refused = from_second.record().await;
            assert!(
                matches!(
                    refused,
                    Err(RemoteCallError::Refused(RemoteRefusal::Unreachable)
                        | RemoteCallError::Uncertain(_))
                ),
                "{refused:?}"
            );
        }
        // None of the refused calls ran.
        assert_eq!(from_genuine.entries().await.unwrap(), 2);

        // Once the linked runtime is gone, nothing contradicts the second one.
        genuine.shutdown().await.unwrap();
        assert_eq!(first_record_after_uncertainty(&from_second).await, 3);

        for app in [second, observer, host, router] {
            app.shutdown().await.unwrap();
        }
    })
    .await
    .unwrap();
}

/// Record once the host no longer refuses this caller. A refused call never ran.
async fn first_record_after_uncertainty(ledger: &RemoteRef<Ledger>) -> u64 {
    loop {
        if let Ok(count) = ledger.record().await {
            break count;
        }
        sleep(Duration::from_millis(20)).await;
    }
}

// =============================================================================
// (f) Revocation
// =============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_revoked_cluster_member_is_cut_off_and_kept_out() {
    timeout(BOUND, async {
        let identity = Keyed::generate("orders", listening());
        let node = identity.node_aid().clone();
        let mut app = App::begin().test_identity(identity).open().await.unwrap();
        let local = app.actor(Ledger::default().expose()).await.unwrap();
        let control = app.mesh_control();
        let host = app.ready().await.unwrap();
        let address = only_address(&host);

        let revoked = Forged::member_of("orders");
        assert_eq!(
            answer_to(&address, revoked.bound_client()).await,
            Verdict::Linked
        );
        let member = Keyed::generate("orders", linked_to(&address));
        let member_aid = PrincipalAid::from(member.node_aid().clone());
        let member = calling(member).await;
        let other = calling(Keyed::generate("orders", linked_to(&address))).await;
        let from_member = member.remote::<Ledger>(node.clone());
        let from_other = other.remote::<Ledger>(node);
        assert_eq!(first_record(&from_member).await, 1);
        assert_eq!(first_record(&from_other).await, 2);

        let _report = control.evict_principal_permanently(member_aid).await;
        let cut = from_member.record().await;
        assert!(
            matches!(
                cut,
                Err(RemoteCallError::Refused(RemoteRefusal::Unreachable)
                    | RemoteCallError::Uncertain(_))
            ),
            "{cut:?}"
        );
        assert_eq!(
            local.entries().await.unwrap(),
            2,
            "the refused call never ran"
        );
        assert_eq!(from_other.record().await.unwrap(), 3);

        let revoked_aid = PrincipalAid::from(revoked.proof.node_aid.clone());
        let _report = control.evict_principal_permanently(revoked_aid).await;
        assert_eq!(answer_to(&address, revoked.bound_client()).await, REFUSED);

        for app in [member, other, host] {
            app.shutdown().await.unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revocation_ends_federated_links_from_either_end() {
    timeout(
        BOUND,
        Box::pin(async {
            let identity = Keyed::generate("orders", listening());
            let node = identity.node_aid().clone();
            let mut app = App::begin().test_identity(identity).open().await.unwrap();
            let local = app
                .actor(Catalogue::default().expose_federated())
                .await
                .unwrap();
            let host_control = app.mesh_control();
            let host = app.ready().await.unwrap();
            let address = only_address(&host);

            // The host revokes a dialer.
            let identity = Keyed::generate("billing", listening());
            let dialer_aid = PrincipalAid::from(identity.node_aid().clone());
            let dialer = calling(identity).await;
            let catalogue = dialer
                .dial::<Catalogue>(&address, node.clone())
                .await
                .unwrap();
            assert_eq!(catalogue.read().await.unwrap(), 1);
            let _report = host_control.evict_principal_permanently(dialer_aid).await;
            let cut = catalogue.read().await;
            assert!(
                matches!(
                    cut,
                    Err(RemoteCallError::Refused(RemoteRefusal::Unreachable)
                        | RemoteCallError::Uncertain(_))
                ),
                "{cut:?}"
            );
            assert_eq!(local.read().await.unwrap(), 2, "the refused read never ran");

            // A dialer revokes the host.
            let identity = Keyed::generate("billing", listening());
            let app = App::begin().test_identity(identity).open().await.unwrap();
            let dialer_control = app.mesh_control();
            let revoking = app.ready().await.unwrap();
            let catalogue = revoking
                .dial::<Catalogue>(&address, node.clone())
                .await
                .unwrap();
            assert_eq!(catalogue.read().await.unwrap(), 3);
            let _report = dialer_control
                .evict_principal_permanently(PrincipalAid::from(node.clone()))
                .await;
            let closed = catalogue.read().await;
            assert!(
                matches!(closed, Err(RemoteCallError::Refused(_))),
                "{closed:?}"
            );
            let again = revoking.dial::<Catalogue>(&address, node.clone()).await;
            assert!(
                matches!(&again, Err(DialError::Revoked { node: refused }) if *refused == node),
                "{:?}",
                again.err()
            );
            assert_eq!(local.read().await.unwrap(), 4, "the refused read never ran");

            for app in [dialer, revoking, host] {
                app.shutdown().await.unwrap();
            }
        }),
    )
    .await
    .unwrap();
}

// =============================================================================
// (g) Isolated applications in one process
// =============================================================================

#[bombay::main]
async fn two_isolated_deployments_in_one_process() {
    timeout(BOUND, async {
        let identity = Keyed::generate("orders", listening()).deny("wipe");
        let orders_node = identity.node_aid().clone();
        let mut app = App::begin().test_identity(identity).open().await.unwrap();
        app.actor(Catalogue::default().expose_federated())
            .await
            .unwrap();
        let ledger = app.actor(Ledger::default().expose()).await.unwrap();
        let orders_control = app.mesh_control();
        let orders = app.ready().await.unwrap();
        let identity = Keyed::generate("billing", listening());
        let billing_node = identity.node_aid().clone();
        let billing = hosting(identity).await;
        let address = only_address(&orders);
        assert_ne!(address, only_address(&billing));

        // A call to the own node takes no link, and every check still applies.
        let own = orders.remote::<Ledger>(orders_node.clone());
        assert_eq!(
            own.asked_by().await.unwrap(),
            format!("{} Send", orders_node.to_qb64())
        );
        assert_eq!(own.record().await.unwrap(), 1);
        let denied = own.wipe().await;
        assert!(
            matches!(
                denied,
                Err(RemoteCallError::Denied(AuthorizationDenial::Forbidden))
            ),
            "{denied:?}"
        );
        assert_eq!(own.entries().await.unwrap(), 1, "the denied wipe never ran");

        // Neither deployment sees the other's nodes in its mesh.
        let across = billing.remote::<Ledger>(orders_node.clone()).record().await;
        assert!(
            matches!(
                across,
                Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
            ),
            "{across:?}"
        );

        // A dial names the node it wants.
        let wrong = billing
            .dial::<Catalogue>(&address, billing_node.clone())
            .await
            .err()
            .unwrap();
        assert!(
            matches!(
                carrier_refusal(&wrong),
                CarrierRefusal::Binding(TransportBindingRefusal::UnexpectedNode { found })
                    if *found == orders_node
            ),
            "{wrong:?}"
        );

        // A dialed link leads to the federated actors only.
        let public = billing
            .dial::<Catalogue>(&address, orders_node.clone())
            .await
            .unwrap();
        assert_eq!(public.read().await.unwrap(), 1);
        let private = billing
            .dial::<Ledger>(&address, orders_node.clone())
            .await
            .unwrap();
        let refused = private.record().await;
        assert!(
            matches!(
                refused,
                Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
            ),
            "{refused:?}"
        );
        assert_eq!(ledger.entries().await.unwrap(), 1);

        // A node that is revoked cannot even call itself.
        let _report = orders_control
            .evict_principal_permanently(PrincipalAid::from(orders_node))
            .await;
        let revoked = own.record().await;
        assert!(
            matches!(
                revoked,
                Err(RemoteCallError::Refused(RemoteRefusal::ResponderGrant(
                    ResponderGrantRefusal::UnauthorizedHost
                )))
            ),
            "{revoked:?}"
        );
        assert_eq!(ledger.entries().await.unwrap(), 1);

        orders.shutdown().await.unwrap();
        // The other deployment is unaffected.
        let own = billing.remote::<Ledger>(billing_node).record().await;
        assert_eq!(own.unwrap(), 1);
        billing.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

#[test]
fn applications_in_one_process_are_isolated_and_check_every_call() {
    two_isolated_deployments_in_one_process();
}

// =============================================================================
// Cloneable `MeshDialer` and configurable `Network::with_max_dialed_sessions`
// =============================================================================

const _: fn() = || {
    fn assert_send_sync_unpin<T: Clone + Send + Sync + Unpin + 'static>() {}
    assert_send_sync_unpin::<MeshDialer>();
};

#[derive(Clone)]
struct FederationCaller {
    dialer: MeshDialer,
}

#[bombay::actor]
impl FederationCaller {
    async fn read_federated(&self, locator: String, expected: NodeAid) -> Result<u64, String> {
        let catalogue = self
            .dialer
            .dial::<Catalogue>(&locator, expected)
            .await
            .map_err(|err| err.to_string())?;
        catalogue.read().await.map_err(|err| err.to_string())
    }

    async fn record_peer(&self, peer: NodeAid) -> Result<u64, String> {
        self.dialer
            .remote::<Ledger>(peer)
            .record()
            .await
            .map_err(|err| err.to_string())
    }

    async fn fan_out_entries(&self, peers: Vec<NodeAid>) -> Result<Vec<u64>, String> {
        let outcome = self
            .dialer
            .remote_fan_out::<Ledger>(peers)
            .map_err(|err| err.to_string())?
            .entries()
            .await
            .map_err(|err| err.to_string())?;
        Ok(outcome
            .replies
            .into_iter()
            .map(|reply| reply.output)
            .collect())
    }
}

async fn assert_unmeshed_dialer_refuses() {
    let unmeshed = App::begin().open().await.unwrap().ready().await.unwrap();
    let unmeshed_dialer = unmeshed.dialer();
    let sample_aid = Signer::generate().node();
    assert!(matches!(
        unmeshed_dialer
            .dial::<Catalogue>("127.0.0.1:9", sample_aid.clone())
            .await,
        Err(DialError::NoIdentity)
    ));
    assert!(matches!(
        unmeshed_dialer.remote_fan_out::<Ledger>(vec![sample_aid]),
        Err(RemoteRefusal::NoIdentity)
    ));
    unmeshed.shutdown().await.unwrap();
}

async fn await_freed_federated_slot(locator: &str, expected: NodeAid) -> u64 {
    let successor = calling(Keyed::generate("shipping", listening())).await;
    let freed_catalogue = timeout(Duration::from_secs(2), async {
        loop {
            if let Ok(handle) = successor.dial::<Catalogue>(locator, expected.clone()).await {
                break handle;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("revoking the federated host must close the dialed session and free its slot");
    let count = freed_catalogue.read().await.unwrap();
    successor.shutdown().await.unwrap();
    count
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_actor_given_app_dialer_dials_federated_nodes_and_queries_peers_post_ready() {
    timeout(BOUND, async {
        assert_unmeshed_dialer_refuses().await;

        // Federated host in another deployment with a single inbound session slot so
        // outbound revocation proves the dialed TLS session is actually closed.
        let mut single_slot = listening();
        single_slot.max_sessions = NonZeroUsize::MIN;
        let federated_keys = Keyed::generate("billing", single_slot);
        let federated_node = federated_keys.node_aid().clone();
        let federated_host = hosting(federated_keys).await;
        let federated_locator = only_address(&federated_host);

        // Local mesh peer exposing Ledger + caller node holding MeshDialer inside an actor.
        let peer_keys = Keyed::generate("orders", listening());
        let peer_node = peer_keys.node_aid().clone();
        let peer_host = hosting(peer_keys).await;
        let peer_locator = only_address(&peer_host);

        let caller_keys = Keyed::generate("orders", linked_to(&peer_locator));
        let mut caller_open = App::begin()
            .test_identity(caller_keys)
            .open()
            .await
            .unwrap();
        let caller_control = caller_open.mesh_control();
        let open_dialer = caller_open.dialer();

        // `OpenApp::dialer()` works before `caller_open.ready().await`.
        let pre_ready_catalogue = open_dialer
            .dial::<Catalogue>(&federated_locator, federated_node.clone())
            .await
            .unwrap();
        assert_eq!(pre_ready_catalogue.read().await.unwrap(), 1);
        assert_eq!(
            first_record(&open_dialer.remote::<Ledger>(peer_node.clone())).await,
            1
        );

        let bridge = caller_open
            .actor(FederationCaller {
                dialer: open_dialer.clone(),
            })
            .await
            .unwrap();
        let caller_running = caller_open.ready().await.unwrap();
        let post_ready_dialer = caller_running.dialer();

        let stop = caller_running.stop_handle();
        let runner = tokio::spawn(async move {
            caller_running.stopped().await;
            caller_running.shutdown().await.unwrap();
        });

        assert_eq!(
            bridge
                .read_federated(federated_locator.clone(), federated_node.clone())
                .await
                .unwrap(),
            Ok(2)
        );
        assert_eq!(bridge.record_peer(peer_node.clone()).await.unwrap(), Ok(2));
        assert_eq!(
            bridge
                .fan_out_entries(vec![peer_node.clone()])
                .await
                .unwrap(),
            Ok(vec![2])
        );

        // Revoking the federated host while `caller_running` stays alive tears down the
        // dialed session, frees `federated_host`'s single session slot, and refuses re-dials.
        let evicted = caller_control
            .evict_principal_permanently(PrincipalAid::from(federated_node.clone()))
            .await;
        assert_eq!(
            evicted,
            EvictionReport {
                evicted_replay_sessions: 0,
                evicted_routes: 0,
                evicted_topic_handles: 0,
                floor_state: RevocationFloorState::Exact,
            }
        );
        let redial_revoked = post_ready_dialer
            .dial::<Catalogue>(&federated_locator, federated_node.clone())
            .await;
        assert!(
            matches!(&redial_revoked, Err(DialError::Revoked { node }) if *node == federated_node),
            "expected DialError::Revoked for {federated_node}, got {redial_revoked:?}"
        );
        assert_eq!(
            await_freed_federated_slot(&federated_locator, federated_node).await,
            3
        );

        stop.stop();
        runner.await.unwrap();
        assert_closed_dialer_refuses(&open_dialer, &post_ready_dialer, peer_node).await;

        peer_host.shutdown().await.unwrap();
        federated_host.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

async fn assert_closed_dialer_refuses(
    open_dialer: &MeshDialer,
    post_ready_dialer: &MeshDialer,
    peer_node: NodeAid,
) {
    let after_close = open_dialer
        .dial::<Catalogue>("127.0.0.1:9", Signer::generate().node())
        .await;
    assert!(
        matches!(after_close, Err(DialError::Closed)),
        "expected DialError::Closed after shutdown, got {after_close:?}"
    );
    let remote_after_close = post_ready_dialer.remote::<Ledger>(peer_node).record().await;
    assert!(
        matches!(
            remote_after_close,
            Err(RemoteCallError::Refused(
                RemoteRefusal::PoolStopped | RemoteRefusal::Transport(_)
            ))
        ),
        "expected RemoteRefusal::PoolStopped or Transport after shutdown, got {remote_after_close:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn network_with_max_dialed_sessions_honors_custom_session_capacity() {
    timeout(BOUND, async {
        let default_net = listening();
        assert_eq!(
            default_net.max_dialed_sessions(),
            DEFAULT_MAX_DIALED_SESSIONS
        );
        let cap_two = NonZeroUsize::new(2).unwrap();
        let custom_net = default_net.with_max_dialed_sessions(cap_two);
        assert_eq!(custom_net.max_dialed_sessions(), cap_two);

        let first_keys = Keyed::generate("domain-first", listening());
        let first_node = first_keys.node_aid().clone();
        let first_host = hosting(first_keys).await;
        let first_locator = only_address(&first_host);

        let second_keys = Keyed::generate("domain-second", listening());
        let second_node = second_keys.node_aid().clone();
        let second_host = hosting(second_keys).await;
        let second_locator = only_address(&second_host);

        let third_keys = Keyed::generate("domain-third", listening());
        let third_node = third_keys.node_aid().clone();
        let third_host = hosting(third_keys).await;
        let third_locator = only_address(&third_host);

        let caller = calling(Keyed::generate("caller-domain", custom_net)).await;
        let dialer = caller.dialer();

        let first_ref = dialer
            .dial::<Catalogue>(&first_locator, first_node.clone())
            .await
            .unwrap();
        let second_ref = dialer
            .dial::<Catalogue>(&second_locator, second_node)
            .await
            .unwrap();
        // Both stay alive at capacity 2, and calling `first_ref` then `second_ref` makes
        // `first_ref` the least recently used session.
        assert_eq!(first_ref.read().await.unwrap(), 1);
        assert_eq!(second_ref.read().await.unwrap(), 1);

        // Dialing a 3rd federated peer exceeds capacity 2 and evicts + closes `first_ref`.
        let third_ref = dialer
            .dial::<Catalogue>(&third_locator, third_node)
            .await
            .unwrap();
        assert_eq!(third_ref.read().await.unwrap(), 1);
        assert_eq!(second_ref.read().await.unwrap(), 2);
        let evicted_first = first_ref.read().await;
        assert!(
            matches!(evicted_first, Err(RemoteCallError::Refused(_))),
            "expected LRU session to be evicted at custom max_dialed_sessions=2, got {evicted_first:?}"
        );

        // Re-dialing the first host opens a fresh session and reaches its preserved state.
        let redialed_first = dialer
            .dial::<Catalogue>(&first_locator, first_node)
            .await
            .unwrap();
        assert_eq!(redialed_first.read().await.unwrap(), 2);

        caller.shutdown().await.unwrap();
        third_host.shutdown().await.unwrap();
        second_host.shutdown().await.unwrap();
        first_host.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}
