//! Loop 2 adversarial Red-Team re-attacks & mutant killers for Bombay v0.28.0 Cycle B:
//! - Tightening #3: Exhaustive cross-repo Zenoh key-template vs `BombayLinkAuthorizer` /
//!   `MeshLinkAuthorizer` matrix across `ClusterMember`, `ClusterRouter`, `FederatedPointToPoint`,
//!   and unauthenticated links (positive routing + negative spoofing/scope isolation), plus
//!   `red_witness_loop2_*` for valid `"node"` / `"discover"` protocol & job-queue blackholing.
//! - Tightening #1: Virtual-clock past (`1_700_000_000_500` ms) & future (`4_000_000_000_500` ms)
//!   millisecond epoch verification (zero host `SystemTime::now()` bleed) + exact 1ms sub-second
//!   expiry (`expires_at_ms - 1`, `expires_at_ms`, `expires_at_ms + 1`) and `MAX_CLOCK_LEAD_MILLIS`
//!   (`300_000` ms vs `+ 1`) live TLS 1.3 carrier boundaries (zero `rcgen`).
//! - Tightening #2: Forwarded `.via(gateway)` vs direct-link `ReplayWindow` provenance isolation
//!   (pre-link & post-disconnect forwarded sequences never tainting direct sequences, runtime
//!   dispute checks, or `has_reached`, while forwarded replays are rejected and `evict_principal`
//!   purges both domains).
//! - Tightening #4a & #4b: Immediate `ask_routed` / `handle_routed` / `read_linearizable_routed` /
//!   `state_routed` right after `app.ready()` with zero sleep + cyclic/stale `NotOwned` hop bound
//!   (`MAX_ROUTED_REDIRECT_HOPS`), and `TxWorkspace::put_until` commit-time expiry consistency
//!   (`stored == None` writes zero dead rows; `stored == Some` deletes and clears resident cache).
//! - Pass 1B & Pass 1C Re-Attacks: `ShardGuard::confirm` zero-read/zero-scan inside window +
//!   store-clock jump fencing + multi-step sharded aggregate stale-writer fencing + multi-chunk
//!   partial claim & `hand_off` release retry; `SupervisorGroup` `OneForAll`/`RestForOne`
//!   stale-sibling refusal + `try_tell` `Full` backpressure + causal `restarts` visibility +
//!   `red_witness_loop2_*` for `LocalClient::send` false `Ok(())` on dropped recovering messages;
//!   `Saga` multi-rollback standby reclaim; `TableProjection` `ClusterLease` rolling upgrade &
//!   downgrade guard; `VirtualActors` concurrent passivate-race storm & panic-in-hydrate recovery.
#![cfg(all(feature = "durable", feature = "remote", feature = "axum"))]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "adversarial red-team suite asserts exact setup and invariant outcomes"
)]

use core::convert::Infallible;
use core::future::{Future, ready};
use core::num::{NonZeroU16, NonZeroU32, NonZeroU64, NonZeroUsize};
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use core::time::Duration;
use std::borrow::Cow;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use behavior::{Actions, BehaviorActed};
use bombay::actors::ActorExt;
use bombay::durable::{
    Decision, DurableState, DurableStateError, DurableStateHosting, Hosted, IntakeStart,
    JobQueueHosting, MemberId, ProjectedEvent, ProjectionSchemaPolicy, ProjectionStatus,
    ProjectionTables, ProtocolName as DurableProtocolName, RoutedCommand, RoutedStateCommand,
    SagaHosting, ShardCount, ShardLeaseConfig, ShardRefusal, StateCommand, StateEffect,
    StateTableSchema, StoreConfig, TableChangeset, TableProjectionHosting, TableProjectionOwner,
    TableProjector, WorkspaceError,
};
use bombay::http::bind_listener;
use bombay::ports::identity::{
    AuthorityRevision, AuthorizationDenial, AuthorizationRefusal, CallerSession, DeploymentId,
    EvidenceClaims, ForwardingRefusal, IdentityAssurance, NodeAid, PrincipalAid, ProtectionInput,
    ProtocolName, RequestBinding, RuntimeSessionId, TenantId, VerificationFailure,
    VerificationInput,
};
use bombay::ports::job::{
    JobAttempt, JobOutcome, JobQueueName, JobQueueSchema, JobTimings, JobWorker,
    ManualPersistentClock, PersistentTimestamp,
};
use bombay::ports::topic::{TopicName, TopicPublisherConfig, TopicSubscriberConfig};
use bombay::prelude::*;
use bombay::remote::{
    AidSignature, AidSignatureRefusal, BindingScope, CarrierRefusal, ConnectionEndpoints,
    DialError, ForwardingConfig, MeshAdmission, MeshAdmissionGrant, MeshIdentity, Network,
    QueryLimits, RemoteActor, RemoteCallError, RemoteRef, RemoteRefusal, RevocationFloorState,
    TopicRecv, TopicSubscriber, TransportBindingProof, TransportBindingRefusal,
};
use bombay::testing::{SimulatedMeshIdentity, SimulatedProofError};
use bombay::{
    CallReply, LocalCallError, LocalTrySendError, MailboxCapacity, MethodCalls, Reply, RunningApp,
    ShutdownError, SupervisorGroup, VirtualActorPolicy, VirtualActorsSpec, calls, yield_now,
};
use bombay_durable_drivers::memory::InMemoryStore;
use cesr::core::indexer::code::IndexMode;
use cesr::core::matter::code::{DigestCode, VerKeyCode};
use cesr::crypto::{SignatureAlgorithm, SigningKeyMaterial, digest as cesr_digest};
use cesr_stream::group::ControllerIdxSigs;
use futures_util::TryStreamExt;
use futures_util::future::join_all;
use futures_util::stream::MapErr;
use jumphash::JumpHasher;
use keri_codec::{InceptionBuilder, RotationBuilder, SerializedEvent};
use keri_events::{Digest, VerifyingKey};
use mnesis::{AggregateState, DomainEvent, Events, Handle, Id, Message, React, Saga, Version};
use mnesis_store::bytes::Bytes;
use mnesis_store::checkpoint::{
    CheckpointError, CheckpointHydrated, CheckpointStore, CheckpointWrite,
};
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandWrite,
    GuardedCommit, GuardedWrite, InboxError, PolicyChange, PolicyInbox, PolicyRead, PolicyRevision,
    PolicyValue,
};
use mnesis_store::state::{Hydrated, SnapshotStore};
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, CommittedBatch, ExpectedEntry, ExpiredCursor,
    ExpiredPage, ExpiryTick, ManualClock, ScanLimit, ScopedTableBatch, StateTableStore, TableBatch,
    TableBatchesError, TableEntry, TableError, TableKey, TableMutation, TablePage, TableRange,
};
use mnesis_store::{
    AllWatermarkStore, AppendError, ErrorProvenance, PendingBatch, RawEventStore, Store,
    StoreError, StreamKey, WakeSource,
};
use parking_lot::Mutex;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::aws_lc_rs::sign::any_eddsa_type;
use rustls::crypto::{verify_tls12_signature, verify_tls13_signature_with_raw_key};
use rustls::pki_types::{
    CertificateDer, PrivatePkcs8KeyDer, ServerName, SubjectPublicKeyInfoDer, UnixTime,
};
use rustls::sign::{CertifiedKey, SingleCertAndKey};
use rustls::version::TLS13;
use rustls::{
    ClientConfig, DigitallySignedStruct, Error as TlsError, ServerConfig, SignatureScheme,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, mpsc};
use tokio::time::{Instant, sleep, timeout};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use x509_parser::prelude::{FromDer, X509Certificate};
use zenoh::link::{
    BombayLinkAuthorizer, LinkFrameAction, LinkFrameAuthorizer, VerifiedLinkIdentity,
    VerifiedLinkScope, default_pq_tls13_provider,
};

const TEST_BOUND: Duration = Duration::from_secs(120);
const SHORT_TIMEOUT: Duration = Duration::from_millis(450);
const POSITIVE_CALL_TIMEOUT: Duration = Duration::from_secs(5);
const LOOPBACK_EPHEMERAL: &str = "127.0.0.1:0";
const SPKI_CONTEXT: &str = "bombay.tls.spki.v1";
const SHARD_KEY_CONTEXT: &str = "bombay.placement.shard.v1";
const SIM_SECRET: u64 = 0x0c28_1002;
const NEVER_EXPIRES_MS: u64 = u64::MAX;
const MAX_CLOCK_LEAD_MS: u64 = 300_000;

// =============================================================================
// Shared KERI & X.509v3 DER Carrier Fixtures (Zero `rcgen`, Zero `RootCertStore`)
// =============================================================================

struct KeyStage {
    key: SigningKeyMaterial,
    key_log: Bytes,
}

impl KeyStage {
    fn sign(&self, message: &[u8]) -> Bytes {
        self.key
            .sign_indexed(message, 0, IndexMode::Both)
            .unwrap()
            .to_qb64()
            .into()
    }
}

struct DerivedStageKey {
    key: SigningKeyMaterial,
    verkey: VerifyingKey<'static>,
    next_digest: Digest<'static>,
}

fn random_stage_key() -> DerivedStageKey {
    let mut seed = [0_u8; 32];
    getrandom::fill(&mut seed).unwrap();
    let key = SigningKeyMaterial::from_seed(SignatureAlgorithm::Ed25519, &seed).unwrap();
    let verkey = VerifyingKey::from_matter(key.verfer(VerKeyCode::Ed25519).unwrap());
    let next_digest =
        Digest::from_matter(cesr_digest(DigestCode::Blake3_256, &verkey.to_qb64b()).unwrap());
    DerivedStageKey {
        key,
        verkey,
        next_digest,
    }
}

struct KeriPrincipal {
    node: NodeAid,
    principal: PrincipalAid,
    stage0: KeyStage,
}

fn frame_kel_event(event: &SerializedEvent, key: &SigningKeyMaterial) -> Vec<u8> {
    let sig = key
        .sign_indexed(event.as_bytes(), 0, IndexMode::Both)
        .unwrap();
    let group = ControllerIdxSigs::from_indexed_signatures(&[sig]).unwrap();
    event.frame_v1(&group, None).unwrap()
}

impl KeriPrincipal {
    fn establish() -> Self {
        let s0 = random_stage_key();
        let s1 = random_stage_key();
        let icp_event = InceptionBuilder::new()
            .keys(vec![s0.verkey])
            .next_keys(vec![s1.next_digest])
            .build()
            .unwrap();
        let identifier = icp_event.identifier().unwrap();
        let log_0 = frame_kel_event(&icp_event, &s0.key);
        let node = NodeAid::try_from(identifier).unwrap();
        let principal = PrincipalAid::from(node.clone());
        Self {
            node,
            principal,
            stage0: KeyStage {
                key: s0.key,
                key_log: log_0.into(),
            },
        }
    }
}

fn fresh_keri_principal() -> Arc<KeriPrincipal> {
    Arc::new(KeriPrincipal::establish())
}

fn deployment_id(name: &str) -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from(name)).unwrap()
}

fn runtime_session_id(name: &str) -> RuntimeSessionId {
    RuntimeSessionId::try_from(Box::<str>::from(name)).unwrap()
}

fn protocol_name(name: &str) -> DurableProtocolName {
    DurableProtocolName::try_from(Box::<str>::from(name)).unwrap()
}

fn unix_now_ms() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

fn endpoints(locator: &str) -> ConnectionEndpoints {
    ConnectionEndpoints::new(vec![locator.to_owned()])
}

fn spacious(mut net: Network) -> Network {
    let cap = NonZeroUsize::new(64).unwrap();
    net.max_sessions = cap;
    net.max_pending_links = cap;
    net.max_tls_connections = cap;
    net.open_timeout = Duration::from_secs(3);
    net
}

fn listening_peer() -> Network {
    spacious(Network::peer(Some(endpoints(LOOPBACK_EPHEMERAL)), None))
}

fn connecting_peer(addr: &str) -> Network {
    spacious(Network::peer(None, Some(endpoints(addr))))
}

fn first_locator(app: &RunningApp) -> String {
    app.bound_locators()
        .into_iter()
        .next()
        .expect("bound listener locator")
}

fn mint_grant(
    issuer: &KeriPrincipal,
    holder: &NodeAid,
    domain: &str,
    scope: BindingScope,
    expires_at_ms: u64,
) -> MeshAdmissionGrant {
    let mut grant = MeshAdmissionGrant {
        issuer: issuer.principal.clone(),
        holder: holder.clone(),
        deployment: deployment_id(domain),
        scope,
        expires_at_ms,
        key_events: Some(issuer.stage0.key_log.clone()),
        signature: Bytes::new(),
    };
    let signed = grant.signed_bytes().unwrap();
    grant.signature = issuer.stage0.sign(&signed);
    grant
}

struct KeriMeshNode {
    principal: Arc<KeriPrincipal>,
    simulated: SimulatedMeshIdentity,
    grant: Option<Bytes>,
}

impl KeriMeshNode {
    fn new(principal: Arc<KeriPrincipal>, domain: &str, network: Network) -> Self {
        let simulated = SimulatedMeshIdentity::new(
            principal.node.clone(),
            deployment_id(domain),
            network,
            SIM_SECRET,
        );
        Self {
            principal,
            simulated,
            grant: None,
        }
    }

    fn fresh(domain: &str, network: Network) -> Self {
        Self::new(fresh_keri_principal(), domain, network)
    }

    fn with_grant(mut self, grant: &MeshAdmissionGrant) -> Self {
        self.grant = Some(grant.encode().unwrap().into());
        self
    }
}

impl MeshIdentity for KeriMeshNode {
    type Error = SimulatedProofError;

    fn node_aid(&self) -> &NodeAid {
        self.simulated.node_aid()
    }

    fn deployment(&self) -> &DeploymentId {
        self.simulated.deployment()
    }

    fn tenant(&self) -> &TenantId {
        self.simulated.tenant()
    }

    fn network(&self) -> &Network {
        self.simulated.network()
    }

    fn assurance(&self) -> IdentityAssurance {
        IdentityAssurance::Cryptographic
    }

    fn query_limits(&self) -> QueryLimits {
        self.simulated.query_limits()
    }

    fn authorize_router(&self, router: &NodeAid) -> Result<(), AuthorizationRefusal> {
        self.simulated.authorize_router(router)
    }

    fn authorize_inbound(
        &self,
        claims: &EvidenceClaims,
        request: &RequestBinding,
    ) -> Result<(), AuthorizationDenial> {
        self.simulated.authorize_inbound(claims, request)
    }

    fn authorize_topic_subscribe(
        &self,
        subscriber: &CallerSession,
        topic: &TopicName,
    ) -> Result<(), AuthorizationDenial> {
        self.simulated.authorize_topic_subscribe(subscriber, topic)
    }

    fn authorize_forwarding(
        &self,
        _claims: &EvidenceClaims,
        _request: &RequestBinding,
    ) -> Result<(), ForwardingRefusal> {
        Ok(())
    }

    async fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> Result<Box<[u8]>, SimulatedProofError> {
        self.simulated.protect(input).await
    }

    async fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>> {
        self.simulated.verify(input).await
    }

    fn key_events(&self) -> Option<Bytes> {
        Some(self.principal.stage0.key_log.clone())
    }

    fn admission_grant(&self) -> Option<Bytes> {
        self.grant.clone()
    }

    fn sign_transport_binding(&self, message: &[u8]) -> Result<Bytes, AidSignatureRefusal> {
        Ok(self.principal.stage0.sign(message))
    }

    fn verify_transport_binding(
        &self,
        proof: &TransportBindingProof,
    ) -> Result<(), AidSignatureRefusal> {
        let message = proof
            .signed_bytes()
            .map_err(|cause| AidSignatureRefusal::Unencodable(Box::new(cause)))?;
        self.verify_aid_signature(AidSignature {
            signer: &PrincipalAid::from(proof.node_aid.clone()),
            key_events: proof.key_events.as_ref(),
            message: &message,
            signature: &proof.signature,
        })
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum ExtensionCriticality {
    Critical,
    NonCritical,
}

fn der_len(len: usize) -> Vec<u8> {
    if len < 128 {
        vec![u8::try_from(len).unwrap()]
    } else if len <= 0xff {
        vec![0x81, u8::try_from(len).unwrap()]
    } else {
        let hi = u8::try_from((len >> 8) & 0xff).unwrap();
        let lo = u8::try_from(len & 0xff).unwrap();
        vec![0x82, hi, lo]
    }
}

fn der_tlv(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + 4 + body.len());
    out.push(tag);
    out.extend_from_slice(&der_len(body.len()));
    out.extend_from_slice(body);
    out
}

/// Pure DER X.509v3 leaf Ed25519 carrier builder (`IsCa::NoCa` — no `BasicConstraints` CA,
/// zero `rcgen`) for live TLS 1.3 `LinkPolicy::verify` boundary testing.
struct RawEd25519Carrier {
    spki_blake3: [u8; 32],
    spki_der: Vec<u8>,
    pkcs8_der: Vec<u8>,
}

impl RawEd25519Carrier {
    fn generate() -> Self {
        let mut seed = [0_u8; 32];
        getrandom::fill(&mut seed).unwrap();
        let mut pkcs8_der = vec![
            0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22,
            0x04, 0x20,
        ];
        pkcs8_der.extend_from_slice(&seed);
        let signing_key = any_eddsa_type(&PrivatePkcs8KeyDer::from(pkcs8_der.as_slice())).unwrap();
        let spki_der = signing_key.public_key().unwrap().as_ref().to_vec();
        let spki_blake3 = blake3::derive_key(SPKI_CONTEXT, &spki_der);
        Self {
            spki_blake3,
            spki_der,
            pkcs8_der,
        }
    }

    fn certify(
        &self,
        proof: &TransportBindingProof,
        criticality: ExtensionCriticality,
    ) -> Arc<CertifiedKey> {
        let signing_key =
            any_eddsa_type(&PrivatePkcs8KeyDer::from(self.pkcs8_der.as_slice())).unwrap();
        let ed25519_alg = der_tlv(0x30, &[0x06, 0x03, 0x2b, 0x65, 0x70]);
        let cn_attr = der_tlv(
            0x30,
            &[
                0x06, 0x03, 0x55, 0x04, 0x03, 0x0c, 0x06, b'b', b'o', b'm', b'b', b'a', b'y',
            ],
        );
        let rdn_name = der_tlv(0x30, &der_tlv(0x31, &cn_attr));
        let mut validity_body = Vec::new();
        validity_body.extend_from_slice(&der_tlv(0x18, b"20200101000000Z"));
        validity_body.extend_from_slice(&der_tlv(0x18, b"20991231235959Z"));
        let validity = der_tlv(0x30, &validity_body);

        // OID 1.3.6.1.4.1.99999.28.1
        let binding_oid = [
            0x06, 0x0a, 0x2b, 0x06, 0x01, 0x04, 0x01, 0x86, 0x8d, 0x1f, 0x1c, 0x01,
        ];
        let encoded_proof = proof.encode().unwrap();
        let mut ext_body = Vec::new();
        ext_body.extend_from_slice(&binding_oid);
        if criticality == ExtensionCriticality::Critical {
            ext_body.extend_from_slice(&[0x01, 0x01, 0xff]);
        }
        ext_body.extend_from_slice(&der_tlv(0x04, &encoded_proof));
        let ext_seq = der_tlv(0x30, &der_tlv(0x30, &ext_body));
        let v3_extensions = der_tlv(0xa3, &ext_seq);

        let mut tbs_body = Vec::new();
        tbs_body.extend_from_slice(&[0xa0, 0x03, 0x02, 0x01, 0x02]);
        tbs_body.extend_from_slice(&[0x02, 0x01, 0x01]);
        tbs_body.extend_from_slice(&ed25519_alg);
        tbs_body.extend_from_slice(&rdn_name);
        tbs_body.extend_from_slice(&validity);
        tbs_body.extend_from_slice(&rdn_name);
        tbs_body.extend_from_slice(&self.spki_der);
        tbs_body.extend_from_slice(&v3_extensions);
        let tbs_der = der_tlv(0x30, &tbs_body);

        let signer = signing_key
            .choose_scheme(&[SignatureScheme::ED25519])
            .unwrap();
        let raw_sig = signer.sign(&tbs_der).unwrap();
        let mut bit_string_body = Vec::with_capacity(1 + raw_sig.len());
        bit_string_body.push(0x00);
        bit_string_body.extend_from_slice(&raw_sig);
        let sig_bit_string = der_tlv(0x03, &bit_string_body);

        let mut cert_body = Vec::new();
        cert_body.extend_from_slice(&tbs_der);
        cert_body.extend_from_slice(&ed25519_alg);
        cert_body.extend_from_slice(&sig_bit_string);
        let cert_der = CertificateDer::from(der_tlv(0x30, &cert_body));
        assert!(
            X509Certificate::from_der(cert_der.as_ref()).is_ok(),
            "generated DER carrier must parse cleanly under x509-parser"
        );
        Arc::new(CertifiedKey::new(vec![cert_der], signing_key))
    }
}

#[derive(Debug)]
struct AcceptPeerServerCert {
    provider: Arc<rustls::crypto::CryptoProvider>,
}

impl ServerCertVerifier for AcceptPeerServerCert {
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
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        let (_, parsed) = X509Certificate::from_der(cert)
            .map_err(|cause| TlsError::General(format!("unparseable X.509 DER: {cause}")))?;
        verify_tls13_signature_with_raw_key(
            message,
            &SubjectPublicKeyInfoDer::from(parsed.public_key().raw),
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

async fn run_bounded(fut: Pin<Box<dyn Future<Output = ()> + Send>>) {
    timeout(TEST_BOUND, fut)
        .await
        .expect("Loop 2 test exceeded 120s safety bound");
}

// =============================================================================
// Remote Actors for Loop 2 Re-Attacks
// =============================================================================

#[derive(Clone, Default)]
struct Loop2Vault {
    count: Arc<AtomicU64>,
}

#[bombay::actor(remote)]
impl Loop2Vault {
    fn record(&mut self) -> u64 {
        self.count.fetch_add(1, Ordering::AcqRel) + 1
    }

    #[bombay(read_only)]
    fn commits(&self) -> u64 {
        self.count.load(Ordering::Acquire)
    }
}

/// Valid `#[bombay::actor(remote = "discover")]` actor per `crates/bombay/src/remote/keys.rs:40`
/// (`// The protocol comes last: an actor may be called node or discover.`).
#[derive(Clone, Default)]
struct DiscoverNamedRemoteActor {
    hits: Arc<AtomicU64>,
}

#[bombay::actor(remote = "discover")]
impl DiscoverNamedRemoteActor {
    fn ping(&mut self) -> u64 {
        self.hits.fetch_add(1, Ordering::AcqRel) + 1
    }
}

async fn await_remote_vault(vault: &RemoteRef<Loop2Vault>) -> u64 {
    timeout(Duration::from_secs(20), async {
        loop {
            match vault
                .clone()
                .with_timeout(POSITIVE_CALL_TIMEOUT)
                .record()
                .await
            {
                Ok(total) => break total,
                Err(RemoteCallError::Refused(RemoteRefusal::Unreachable)) => {
                    sleep(Duration::from_millis(20)).await;
                }
                Err(other) => panic!("unexpected remote vault error: {other:?}"),
            }
        }
    })
    .await
    .expect("remote vault did not become reachable")
}

// =============================================================================
// 1. Tightening #3 — Exhaustive Cross-Repo Zenoh Key-Template vs `BombayLinkAuthorizer` Matrix
// =============================================================================

#[bombay::test(multi_thread, worker_threads = 2)]
async fn loop2_tightening_3_exhaustive_zenoh_key_template_vs_link_authorizer_matrix() {
    let self_p = fresh_keri_principal();
    let other_p = fresh_keri_principal();
    let router_p = fresh_keri_principal();
    let self_aid = self_p.node.to_qb64();
    let other_aid = other_p.node.to_qb64();

    let member_self = VerifiedLinkIdentity {
        node_aid: self_aid.clone().into(),
        runtime_id: "rt-self".into(),
        link_scope: VerifiedLinkScope::ClusterMember,
    };
    let member_other = VerifiedLinkIdentity {
        node_aid: other_aid.clone().into(),
        runtime_id: "rt-other".into(),
        link_scope: VerifiedLinkScope::ClusterMember,
    };
    let router_peer = VerifiedLinkIdentity {
        node_aid: router_p.node.to_qb64().into(),
        runtime_id: "rt-router".into(),
        link_scope: VerifiedLinkScope::ClusterRouter,
    };
    let federated_self = VerifiedLinkIdentity {
        node_aid: self_aid.clone().into(),
        runtime_id: "rt-fed-self".into(),
        link_scope: VerifiedLinkScope::FederatedPointToPoint,
    };
    let federated_other = VerifiedLinkIdentity {
        node_aid: other_aid.clone().into(),
        runtime_id: "rt-fed-other".into(),
        link_scope: VerifiedLinkScope::FederatedPointToPoint,
    };

    let all_actions = [
        LinkFrameAction::Put,
        LinkFrameAction::Delete,
        LinkFrameAction::DeclareSubscriber,
        LinkFrameAction::DeclareQueryable,
        LinkFrameAction::DeclareToken,
        LinkFrameAction::Query,
        LinkFrameAction::Reply,
        LinkFrameAction::LinkState,
    ];

    let k_ready_own = "bombay/v1-ready/rt-self".to_owned();

    let k_rpc_self = format!("bombay/v1/mesh/node/{self_aid}/Loop2Vault");
    let k_rpc_other = format!("bombay/v1/mesh/node/{other_aid}/Loop2Vault");
    let k_complete_self = format!("bombay/v1/mesh/node/{self_aid}/rt-self/Loop2Vault");
    let k_shard_self = format!("bombay/v1/mesh/node/{self_aid}/bombay-shard-group");
    let k_shard_other = format!("bombay/v1/mesh/node/{other_aid}/bombay-shard-group");
    let k_fed_rpc_self = format!("bombay/v1/federated/node/{self_aid}/Loop2Vault");
    let k_fed_rpc_other = format!("bombay/v1/federated/node/{other_aid}/Loop2Vault");
    let k_fed_disc_self = format!("bombay/v1/federated/discover/{self_aid}/Loop2Vault");
    let k_fed_disc_other = format!("bombay/v1/federated/discover/{other_aid}/Loop2Vault");
    let k_gw_resolve_self = format!("bombay/v1-gw/node/{self_aid}/resolve");
    let k_gw_resolve_other = format!("bombay/v1-gw/node/{other_aid}/resolve");
    let k_gw_forward_self = format!("bombay/v1-gw/node/{self_aid}/forward");
    let k_gw_forward_other = format!("bombay/v1-gw/node/{other_aid}/forward");
    let k_pull_disc_self = format!("bombay/v1/mesh/discover/{self_aid}");
    let k_pull_disc_other = format!("bombay/v1/mesh/discover/{other_aid}");
    let k_push_disc_self = format!("bombay/v1-disc/discover/{self_aid}");
    let k_push_disc_other = format!("bombay/v1-disc/discover/{other_aid}");
    let k_ready_single = "bombay/v1-ready/0123456789abcdef".to_owned();
    let k_ready_wildcard = "bombay/v1-ready/*".to_owned();
    let k_topic_standard = "bombay/v1-topic/orders/tenant-a/invoice-events".to_owned();
    let k_topic_marker_segments = "bombay/v1-topic/orders/node/discover".to_owned();
    let k_topic_gate_self = format!("bombay/v1/mesh/node/{self_aid}/topic-sub/topic-sub-0001");
    let k_topic_gate_other = format!("bombay/v1/mesh/node/{other_aid}/topic-sub/topic-sub-0001");
    let k_job_self = format!("bombay/v1/mesh/node/{self_aid}/job/invoice_dispatch");
    let k_job_other = format!("bombay/v1/mesh/node/{other_aid}/job/invoice_dispatch");

    let all_keys = [
        &k_rpc_self,
        &k_rpc_other,
        &k_complete_self,
        &k_shard_self,
        &k_shard_other,
        &k_fed_rpc_self,
        &k_fed_rpc_other,
        &k_fed_disc_self,
        &k_fed_disc_other,
        &k_gw_resolve_self,
        &k_gw_resolve_other,
        &k_gw_forward_self,
        &k_gw_forward_other,
        &k_pull_disc_self,
        &k_pull_disc_other,
        &k_push_disc_self,
        &k_push_disc_other,
        &k_ready_single,
        &k_ready_wildcard,
        &k_topic_standard,
        &k_topic_marker_segments,
        &k_topic_gate_self,
        &k_topic_gate_other,
        &k_job_self,
        &k_job_other,
    ];

    // 1. Unauthenticated (`None`) link MUST be denied across every key and action except
    //    `Query | Reply` on `bombay/v1-ready/*` (`link_authorizer.rs:84-87`).
    for key in all_keys {
        for action in all_actions {
            let is_readiness_probe = (key == &k_ready_single || key == &k_ready_wildcard)
                && matches!(action, LinkFrameAction::Query | LinkFrameAction::Reply);
            assert_eq!(
                BombayLinkAuthorizer.allow_inbound(None, action, key),
                is_readiness_probe,
                "unexpected unauthenticated verdict for {action:?} {key}"
            );
        }
    }

    // 2. Positive routing for `ClusterMember(self_aid)` + negative spoofing isolation for `member_other`.
    let self_owned_queryables = [
        &k_rpc_self,
        &k_complete_self,
        &k_shard_self,
        &k_fed_rpc_self,
        &k_fed_disc_self,
        &k_gw_resolve_self,
        &k_gw_forward_self,
        &k_pull_disc_self,
        &k_topic_gate_self,
        &k_job_self,
    ];
    for key in self_owned_queryables {
        for action in [LinkFrameAction::DeclareQueryable, LinkFrameAction::Reply] {
            assert!(
                BombayLinkAuthorizer.allow_inbound(Some(&member_self), action, key),
                "ClusterMember self-owned route must allow {action:?} on {key}"
            );
            assert!(
                !BombayLinkAuthorizer.allow_inbound(Some(&member_other), action, key),
                "foreign ClusterMember must be denied {action:?} spoofing {key}"
            );
        }
        for action in [
            LinkFrameAction::Put,
            LinkFrameAction::Delete,
            LinkFrameAction::DeclareToken,
        ] {
            assert!(
                !BombayLinkAuthorizer.allow_inbound(Some(&member_other), action, key),
                "foreign ClusterMember must be denied {action:?} on {key}"
            );
        }
    }

    let foreign_query_targets = [
        &k_rpc_other,
        &k_shard_other,
        &k_gw_resolve_other,
        &k_gw_forward_other,
        &k_pull_disc_other,
        &k_topic_gate_other,
        &k_job_other,
        &k_ready_single,
        &k_ready_wildcard,
    ];
    for key in foreign_query_targets {
        assert!(
            BombayLinkAuthorizer.allow_inbound(Some(&member_self), LinkFrameAction::Query, key),
            "ClusterMember must be allowed to Query peer route {key}"
        );
    }

    for action in [LinkFrameAction::Put, LinkFrameAction::Delete] {
        assert!(BombayLinkAuthorizer.allow_inbound(Some(&member_self), action, &k_push_disc_self));
        assert!(
            !BombayLinkAuthorizer.allow_inbound(Some(&member_other), action, &k_push_disc_self),
            "foreign ClusterMember must never forge push discovery {action:?} for self_aid"
        );
    }
    assert!(BombayLinkAuthorizer.allow_inbound(
        Some(&member_self),
        LinkFrameAction::DeclareSubscriber,
        &k_push_disc_other
    ));

    for spoof_wildcard in [
        "bombay/v1/mesh/node/*/Loop2Vault",
        "bombay/v1/mesh/node/**/Loop2Vault",
        "bombay/v1/mesh/node/*/bombay-shard-group",
        "bombay/v1-gw/node/*/resolve",
        "bombay/v1-disc/discover/*",
        "bombay/v1/federated/node/*/Loop2Vault",
    ] {
        for action in [
            LinkFrameAction::DeclareQueryable,
            LinkFrameAction::Reply,
            LinkFrameAction::Put,
            LinkFrameAction::Delete,
        ] {
            assert!(
                !BombayLinkAuthorizer.allow_inbound(Some(&member_self), action, spoof_wildcard),
                "wildcard owner spoofing must be denied: {action:?} {spoof_wildcard}"
            );
        }
    }

    // 3. `ClusterRouter`: relays valid Bombay prefixes, refuses non-Bombay prefixes.
    for key in all_keys {
        for action in [
            LinkFrameAction::DeclareQueryable,
            LinkFrameAction::DeclareSubscriber,
            LinkFrameAction::Query,
            LinkFrameAction::Reply,
            LinkFrameAction::Put,
        ] {
            assert!(
                BombayLinkAuthorizer.allow_inbound(Some(&router_peer), action, key),
                "ClusterRouter must relay valid Bombay route {action:?} {key}"
            );
        }
    }
    for malformed_key in ["", "bombay//v1", "/bombay/v1", "bombay/v1/"] {
        for action in all_actions {
            assert!(!BombayLinkAuthorizer.allow_inbound(Some(&router_peer), action, malformed_key));
            assert!(!BombayLinkAuthorizer.allow_inbound(Some(&member_self), action, malformed_key));
            assert!(!BombayLinkAuthorizer.allow_inbound(
                Some(&federated_self),
                action,
                malformed_key
            ));
            assert!(!BombayLinkAuthorizer.allow_inbound(None, action, malformed_key));
        }
    }

    // 4. `FederatedPointToPoint`: strict isolation from all cluster keys and all declarations.
    //    (`Query | Reply` are permitted only on `bombay/v1/federated/**` non-wildcard routes and
    //    `bombay/v1-ready/*`; cryptographic responder binding is enforced by Bombay's envelope verifier.)
    for fed_target in [&k_fed_rpc_other, &k_fed_disc_other] {
        assert!(BombayLinkAuthorizer.allow_inbound(
            Some(&federated_self),
            LinkFrameAction::Query,
            fed_target
        ));
    }
    for fed_own in [&k_fed_rpc_self, &k_fed_disc_self] {
        assert!(BombayLinkAuthorizer.allow_inbound(
            Some(&federated_self),
            LinkFrameAction::Reply,
            fed_own
        ));
        for forbidden_decl in [
            LinkFrameAction::DeclareQueryable,
            LinkFrameAction::DeclareSubscriber,
            LinkFrameAction::DeclareToken,
            LinkFrameAction::Put,
            LinkFrameAction::Delete,
        ] {
            assert!(!BombayLinkAuthorizer.allow_inbound(
                Some(&federated_self),
                forbidden_decl,
                fed_own
            ));
        }
    }
    let cluster_only_keys = [
        &k_rpc_self,
        &k_rpc_other,
        &k_complete_self,
        &k_shard_self,
        &k_shard_other,
        &k_gw_resolve_self,
        &k_gw_forward_self,
        &k_pull_disc_self,
        &k_push_disc_self,
        &k_topic_standard,
        &k_topic_marker_segments,
        &k_topic_gate_self,
        &k_job_self,
    ];
    for cluster_key in cluster_only_keys {
        for action in all_actions {
            assert!(
                !BombayLinkAuthorizer.allow_inbound(Some(&federated_other), action, cluster_key),
                "FederatedPointToPoint must be completely isolated from cluster key {action:?} {cluster_key}"
            );
        }
    }
    for ready_key in [&k_ready_single, &k_ready_wildcard] {
        for forbidden_decl in [
            LinkFrameAction::DeclareQueryable,
            LinkFrameAction::DeclareSubscriber,
            LinkFrameAction::DeclareToken,
            LinkFrameAction::Put,
            LinkFrameAction::Delete,
            LinkFrameAction::LinkState,
        ] {
            assert!(!BombayLinkAuthorizer.allow_inbound(
                Some(&federated_other),
                forbidden_decl,
                ready_key
            ));
        }
    }
    assert!(BombayLinkAuthorizer.allow_inbound(
        Some(&member_self),
        LinkFrameAction::DeclareQueryable,
        &k_ready_own,
    ));
    assert!(!BombayLinkAuthorizer.allow_inbound(
        Some(&member_other),
        LinkFrameAction::DeclareQueryable,
        &k_ready_own,
    ));
    assert!(!BombayLinkAuthorizer.allow_inbound(
        Some(&member_self),
        LinkFrameAction::DeclareQueryable,
        &k_ready_single,
    ));
    assert!(!BombayLinkAuthorizer.allow_inbound(
        Some(&member_self),
        LinkFrameAction::DeclareQueryable,
        &k_ready_wildcard,
    ));
    assert!(BombayLinkAuthorizer.allow_inbound(
        Some(&router_peer),
        LinkFrameAction::LinkState,
        "*"
    ));
    assert!(!BombayLinkAuthorizer.allow_inbound(
        Some(&member_self),
        LinkFrameAction::LinkState,
        "*"
    ));
    assert!(!BombayLinkAuthorizer.allow_inbound(
        Some(&federated_self),
        LinkFrameAction::LinkState,
        "*"
    ));
    assert!(!BombayLinkAuthorizer.allow_inbound(None, LinkFrameAction::LinkState, "*"));

    // 5. Live `MeshLinkAuthorizer` check on topic named `"discover"`:
    run_bounded(Box::pin(async {
        let pub_id = KeriMeshNode::fresh("orders", listening_peer());
        let mut pub_open = App::begin().test_identity(pub_id).open().await.unwrap();
        let pub_owner = pub_open.actor(Loop2Vault::default()).await.unwrap();
        let pub_topics = pub_open.topics();
        let pub_app = pub_open.ready().await.unwrap();
        let pub_addr = first_locator(&pub_app);

        let sub_id = KeriMeshNode::fresh("orders", connecting_peer(&pub_addr));
        let mut sub_open = App::begin().test_identity(sub_id).open().await.unwrap();
        let sub_owner = sub_open.actor(Loop2Vault::default()).await.unwrap();
        let sub_topics = sub_open.topics();
        let sub_app = sub_open.ready().await.unwrap();

        let topic = TopicName::try_from("discover").unwrap();
        let publisher = pub_topics
            .publisher::<Loop2Vault, u64>(
                &pub_owner,
                topic.clone(),
                TopicPublisherConfig::standard(),
            )
            .await
            .unwrap();
        let mut subscriber = sub_topics
            .subscriber::<Loop2Vault, u64>(&sub_owner, topic, TopicSubscriberConfig::standard())
            .await
            .unwrap();

        drop(publisher.wait_for_subscribers(Duration::from_secs(2)).await);
        let _receipt = publisher.publish(&42_u64).await.unwrap();
        let received = timeout(Duration::from_secs(4), async {
            loop {
                if let TopicRecv::Delivered(delivery) = subscriber.recv().await {
                    break *delivery.payload();
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(received, 42_u64);

        drop(subscriber);
        drop(publisher);
        sub_app.shutdown().await.unwrap();
        pub_app.shutdown().await.unwrap();
    }))
    .await;
}

/// `[LOOP2-BUG-1]` (`crates/bombay/src/remote/tls/link_acl.rs:69-72`,
/// `crates/bombay/src/remote/keys.rs:40`, `../bombay-zenoh/zenoh/src/api/link_authorizer.rs:123-138`):
/// `crates/bombay/src/remote/keys.rs:40` explicitly documents and allows remote protocols named
/// `"node"` or `"discover"`, and `JobQueueName::new("discover")` / `JobQueueName::new("node")`
/// are valid Bombay job queue names (`bombay/v1/mesh/node/<aid>/job/{discover,node}`).
/// Yet `MeshLinkAuthorizer` only bypassed `BombayLinkAuthorizer` for `bombay/v1-topic/**`,
/// leaving `BombayLinkAuthorizer::names_only_owner` and `names_federated_key` rejecting every
/// cluster RPC, fan-out `AllComplete`, remote job route, and federated RPC/discovery route whose
/// trailing protocol/queue/runtime segment is `"node"` or `"discover"`, silently blackholing
/// `#[bombay::actor(remote = "discover")]` across both `ClusterMember` and `FederatedPointToPoint`!
#[bombay::test(multi_thread, worker_threads = 2)]
async fn red_witness_loop2_acl_blackholes_valid_node_and_discover_protocols_and_job_queues() {
    run_bounded(Box::pin(async {
        let host_p = fresh_keri_principal();
        let peer_p = fresh_keri_principal();
        let host_aid = host_p.node.to_qb64();

        assert!(ProtocolName::try_from(Box::<str>::from("discover")).is_ok());
        assert!(ProtocolName::try_from(Box::<str>::from("node")).is_ok());
        assert!(JobQueueName::new("discover").is_ok());
        assert!(JobQueueName::new("node").is_ok());

        let member_host = VerifiedLinkIdentity {
            node_aid: host_aid.clone().into(),
            runtime_id: "rt-host".into(),
            link_scope: VerifiedLinkScope::ClusterMember,
        };
        let federated_peer = VerifiedLinkIdentity {
            node_aid: peer_p.node.to_qb64().into(),
            runtime_id: "rt-fed-peer".into(),
            link_scope: VerifiedLinkScope::FederatedPointToPoint,
        };

        let valid_owner_routes = [
            format!("bombay/v1/mesh/node/{host_aid}/discover"),
            format!("bombay/v1/mesh/node/{host_aid}/node"),
            format!("bombay/v1/mesh/node/{host_aid}/rt-host/discover"),
            format!("bombay/v1/mesh/node/{host_aid}/job/discover"),
            format!("bombay/v1/mesh/node/{host_aid}/job/node"),
        ];
        let mut matrix_allowed_all = true;
        for route in &valid_owner_routes {
            if !BombayLinkAuthorizer.allow_inbound(
                Some(&member_host),
                LinkFrameAction::DeclareQueryable,
                route,
            ) || !BombayLinkAuthorizer.allow_inbound(
                Some(&member_host),
                LinkFrameAction::Reply,
                route,
            ) {
                matrix_allowed_all = false;
            }
        }
        for fed_route in [
            format!("bombay/v1/federated/node/{host_aid}/discover"),
            format!("bombay/v1/federated/discover/{host_aid}/discover"),
            format!("bombay/v1/federated/node/{host_aid}/node"),
        ] {
            if !BombayLinkAuthorizer.allow_inbound(
                Some(&federated_peer),
                LinkFrameAction::Query,
                &fed_route,
            ) {
                matrix_allowed_all = false;
            }
        }

        let host_id = KeriMeshNode::new(Arc::clone(&host_p), "orders", listening_peer());
        let host_node = host_id.node_aid().clone();
        let mut host_open = App::begin().test_identity(host_id).open().await.unwrap();
        host_open
            .actor(DiscoverNamedRemoteActor::default().expose_federated())
            .await
            .unwrap();
        let host = host_open.ready().await.unwrap();
        let host_addr = first_locator(&host);

        let cluster_caller = App::begin()
            .test_identity(KeriMeshNode::new(
                Arc::clone(&peer_p),
                "orders",
                connecting_peer(&host_addr),
            ))
            .open()
            .await
            .unwrap()
            .ready()
            .await
            .unwrap();
        let cluster_rpc = timeout(Duration::from_secs(20), async {
            loop {
                match cluster_caller
                    .remote::<DiscoverNamedRemoteActor>(host_node.clone())
                    .with_timeout(POSITIVE_CALL_TIMEOUT)
                    .ping()
                    .await
                {
                    Ok(v) => break Ok(v),
                    Err(RemoteCallError::Refused(RemoteRefusal::Unreachable)) => {
                        sleep(Duration::from_millis(25)).await;
                    }
                    Err(other) => break Err(other),
                }
            }
        })
        .await;

        let fed_caller = App::begin()
            .test_identity(KeriMeshNode::fresh("billing", listening_peer()))
            .open()
            .await
            .unwrap()
            .ready()
            .await
            .unwrap();
        let dialed = fed_caller
            .dial::<DiscoverNamedRemoteActor>(&host_addr, host_node)
            .await
            .unwrap();
        let federated_rpc = timeout(Duration::from_secs(15), async {
            loop {
                match dialed.clone().with_timeout(POSITIVE_CALL_TIMEOUT).ping().await {
                    Ok(v) => break Ok(v),
                    Err(RemoteCallError::Refused(RemoteRefusal::Unreachable)) => {
                        sleep(Duration::from_millis(20)).await;
                    }
                    Err(other) => break Err(other),
                }
            }
        })
        .await;

        fed_caller.shutdown().await.unwrap();
        cluster_caller.shutdown().await.unwrap();
        host.shutdown().await.unwrap();

        assert!(
            matrix_allowed_all && matches!(cluster_rpc, Ok(Ok(1))) && matches!(federated_rpc, Ok(Ok(2))),
            "LOOP2-BUG-1 ACL BLACKHOLE: MeshLinkAuthorizer / BombayLinkAuthorizer silently dropped valid `remote = \"discover\"` / `\"node\"` routes! matrix_allowed_all={matrix_allowed_all}, cluster_rpc={cluster_rpc:?}, federated_rpc={federated_rpc:?}"
        );
    }))
    .await;
}

// =============================================================================
// 2. Tightening #1 Re-Attack — Virtual-Clock Past/Future Epochs & Exact 1ms Expiry/Lead Boundaries
// =============================================================================

#[bombay::test(multi_thread, worker_threads = 2)]
async fn loop2_tightening_1_virtual_clock_past_future_epochs_and_exact_1ms_lead_and_expiry() {
    run_bounded(Box::pin(async {
        let issuer = fresh_keri_principal();
        let holder = fresh_keri_principal();
        let carrier_key = RawEd25519Carrier::generate();

        // Part A: Past (`1_700_000_000_500` ms) & Future (`4_000_000_000_500` ms) virtual epochs
        // at sub-second offsets (`..._501` ms), proving zero host `SystemTime::now()` bleed and
        // exact 1ms expiry boundaries (`expires_at_ms - 1`, `expires_at_ms`, `expires_at_ms + 1`)!
        for virtual_base_ms in [1_700_000_000_500_u64, 4_000_000_000_500_u64] {
            let expires_at_ms = virtual_base_ms + 1;
            let grant = mint_grant(
                &issuer,
                &holder.node,
                "orders",
                BindingScope::ClusterMember,
                expires_at_ms,
            );
            let mut proof = TransportBindingProof {
                node_aid: holder.node.clone(),
                deployment: deployment_id("orders"),
                runtime_id: runtime_session_id("rt-virtual"),
                tls_spki_blake3: carrier_key.spki_blake3,
                issued_at_ms: virtual_base_ms.saturating_sub(1_000),
                expires_at_ms,
                scope: BindingScope::ClusterMember,
                key_events: Some(holder.stage0.key_log.clone()),
                admission_grant: Some(grant.encode().unwrap().into()),
                signature: Bytes::new(),
            };
            proof.signature = holder.stage0.sign(&proof.signed_bytes().unwrap());

            let accepted = proof.admission(&issuer.principal, expires_at_ms - 1);
            assert_eq!(
                accepted.expect("expires_at_ms - 1 must be accepted at virtual epoch"),
                grant
            );

            let at_expiry = proof.admission(&issuer.principal, expires_at_ms);
            assert!(
                matches!(at_expiry, Err(TransportBindingRefusal::AdmissionExpired)),
                "exact expires_at_ms ({expires_at_ms}) must fail closed as AdmissionExpired, got {at_expiry:?}"
            );

            let past_expiry = proof.admission(&issuer.principal, expires_at_ms + 1);
            assert!(
                matches!(past_expiry, Err(TransportBindingRefusal::AdmissionExpired)),
                "expires_at_ms + 1 must fail closed as AdmissionExpired, got {past_expiry:?}"
            );
        }

        // Part B: Live TLS 1.3 `LinkPolicy::verify` sub-second expiry (`Expired`) and
        // `MAX_CLOCK_LEAD_MILLIS` (`300_000` ms vs `+` -> `NotYetValid`) boundaries over real
        // TLS 1.3 handshakes without `rcgen`!
        let dialer = App::begin()
            .test_identity(KeriMeshNode::fresh("billing", listening_peer()))
            .open()
            .await
            .unwrap()
            .ready()
            .await
            .unwrap();

        let dial_raw_carrier = |proof: TransportBindingProof, criticality: ExtensionCriticality| {
            let certified = carrier_key.certify(&proof, criticality);
            let target_node = proof.node_aid.clone();
            let dialer_handle = &dialer;
            async move {
                let server_cfg = Arc::new(
                    ServerConfig::builder_with_provider(default_pq_tls13_provider())
                        .with_protocol_versions(&[&TLS13])
                        .unwrap()
                        .with_no_client_auth()
                        .with_cert_resolver(Arc::new(SingleCertAndKey::from(certified))),
                );
                let listener = bind_listener(SocketAddr::from(([127, 0, 0, 1], 0)))
                    .await
                    .unwrap();
                let addr = listener.local_addr().unwrap().to_string();
                let acceptor = TlsAcceptor::from(server_cfg);
                let (accepted_tx, mut accepted_rx) = mpsc::channel(1);
                let server_task = tokio::spawn(async move {
                    if let Ok((tcp, _)) = listener.accept().await
                        && let Ok(mut tls) = acceptor.accept(tcp).await
                    {
                        let mut greeting = [0_u8; 1];
                        if let Ok(Ok(n)) = timeout(
                            Duration::from_millis(1_000),
                            tokio::io::AsyncReadExt::read(&mut tls, &mut greeting),
                        )
                        .await
                            && n > 0
                        {
                            let _noted = accepted_tx.try_send(());
                        }
                    }
                });

                let outcome = dialer_handle.dial::<Loop2Vault>(&addr, target_node).await;
                drop(server_task.await);
                let handshake_accepted = accepted_rx.try_recv().is_ok();
                (outcome, handshake_accepted)
            }
        };

        // Pre-establish all KERI principals before sampling millisecond wall clocks so setup
        // work never shifts sub-second or clock-lead boundaries.
        let raw_peer_expired = fresh_keri_principal();
        let raw_peer_future_over = fresh_keri_principal();
        let raw_peer_future_ok = fresh_keri_principal();
        let raw_peer_non_crit = fresh_keri_principal();
        let make_signed_proof =
            |peer: &KeriPrincipal, issued_at_ms: u64, expires_at_ms: u64| {
                let mut proof = TransportBindingProof {
                    node_aid: peer.node.clone(),
                    deployment: deployment_id("orders"),
                    runtime_id: runtime_session_id("rt-raw"),
                    tls_spki_blake3: carrier_key.spki_blake3,
                    issued_at_ms,
                    expires_at_ms,
                    scope: BindingScope::FederatedPointToPoint,
                    key_events: Some(peer.stage0.key_log.clone()),
                    admission_grant: None,
                    signature: Bytes::new(),
                };
                proof.signature = peer.stage0.sign(&proof.signed_bytes().unwrap());
                proof
            };

        loop {
            let rem = unix_now_ms() % 1_000;
            if (250..700).contains(&rem) {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
        let now_subsec = unix_now_ms();
        let subsec_expired_ms = now_subsec - 50;
        assert_eq!(
            subsec_expired_ms / 1_000,
            now_subsec / 1_000,
            "sub-second expiry must share the same whole Unix second"
        );

        // 1. Sub-second expired `TransportBindingProof` -> `CarrierRefusal::Binding(Expired)`.
        let (expired_res, expired_hs) = dial_raw_carrier(
            make_signed_proof(&raw_peer_expired, subsec_expired_ms - 1_000, subsec_expired_ms),
            ExtensionCriticality::Critical,
        )
        .await;
        assert!(!expired_hs);
        assert!(
            matches!(
                &expired_res,
                Err(DialError::Refused(cause))
                    if matches!(&**cause, CarrierRefusal::Binding(TransportBindingRefusal::Expired))
            ),
            "sub-second expired carrier must fail with TransportBindingRefusal::Expired, got {expired_res:?}"
        );

        // 2. Future-lead ABOVE `MAX_CLOCK_LEAD_MILLIS` (`+ 15_000` ms) -> `NotYetValid`.
        let now_lead = unix_now_ms();
        let (future_over_res, future_over_hs) = dial_raw_carrier(
            make_signed_proof(
                &raw_peer_future_over,
                now_lead + MAX_CLOCK_LEAD_MS + 15_000,
                now_lead + MAX_CLOCK_LEAD_MS + 60_000,
            ),
            ExtensionCriticality::Critical,
        )
        .await;
        assert!(
            !future_over_hs,
            "future_over_hs was unexpectedly true! future_over_res={future_over_res:?}"
        );
        assert!(
            matches!(
                &future_over_res,
                Err(DialError::Refused(cause))
                    if matches!(&**cause, CarrierRefusal::Binding(TransportBindingRefusal::NotYetValid))
            ),
            "issued_at_ms above now + MAX_CLOCK_LEAD_MILLIS must fail with NotYetValid, got {future_over_res:?}"
        );

        // 3. Future-lead INSIDE `MAX_CLOCK_LEAD_MILLIS` (`- 500` ms) -> TLS handshake ACCEPTED!
        let now_ok = unix_now_ms();
        let (future_ok_res, future_ok_hs) = dial_raw_carrier(
            make_signed_proof(
                &raw_peer_future_ok,
                now_ok + MAX_CLOCK_LEAD_MS - 500,
                now_ok + MAX_CLOCK_LEAD_MS + 60_000,
            ),
            ExtensionCriticality::Critical,
        )
        .await;
        assert!(
            future_ok_hs && !matches!(future_ok_res, Err(DialError::Refused(_))),
            "issued_at_ms within MAX_CLOCK_LEAD_MILLIS must pass LinkPolicy::verify, got {future_ok_res:?}"
        );

        // 4. Non-critical binding extension -> `CarrierRefusal::BindingNotCritical`.
        let now_nc = unix_now_ms();
        let (non_crit_res, _) = dial_raw_carrier(
            make_signed_proof(&raw_peer_non_crit, now_nc, now_nc + 60_000),
            ExtensionCriticality::NonCritical,
        )
        .await;
        assert!(
            matches!(
                &non_crit_res,
                Err(DialError::Refused(cause))
                    if matches!(&**cause, CarrierRefusal::BindingNotCritical)
            ),
            "non-critical binding extension must fail with BindingNotCritical, got {non_crit_res:?}"
        );

        // 5. Sub-second expired `MeshAdmissionGrant` on inbound TLS 1.3 handshake against a live
        //    `AcdcIssuedBy` Bombay listener -> rejected during TLS handshake, while `+ 5_000` ms succeeds!
        let host_holder = fresh_keri_principal();
        let host_grant = mint_grant(
            &issuer,
            &host_holder.node,
            "orders",
            BindingScope::ClusterMember,
            NEVER_EXPIRES_MS,
        );
        let host_id = KeriMeshNode::new(
            host_holder,
            "orders",
            listening_peer().with_admission(MeshAdmission::AcdcIssuedBy(issuer.principal.clone())),
        )
        .with_grant(&host_grant);
        let mut host_open = App::begin().test_identity(host_id).open().await.unwrap();
        host_open
            .actor(Loop2Vault::default().expose())
            .await
            .unwrap();
        let host_app = host_open.ready().await.unwrap();
        let host_addr = first_locator(&host_app);

        let grant_client_expired = fresh_keri_principal();
        let grant_client_valid = fresh_keri_principal();
        loop {
            let rem = unix_now_ms() % 1_000;
            if (250..700).contains(&rem) {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
        let now_grant = unix_now_ms();
        let try_inbound_grant = |client_holder: &KeriPrincipal, grant_expires_at_ms: u64| {
            let client_carrier = RawEd25519Carrier::generate();
            let g = mint_grant(
                &issuer,
                &client_holder.node,
                "orders",
                BindingScope::ClusterMember,
                grant_expires_at_ms,
            );
            let mut p = TransportBindingProof {
                node_aid: client_holder.node.clone(),
                deployment: deployment_id("orders"),
                runtime_id: runtime_session_id("rt-client-grant"),
                tls_spki_blake3: client_carrier.spki_blake3,
                issued_at_ms: now_grant - 500,
                expires_at_ms: now_grant + 60_000,
                scope: BindingScope::ClusterMember,
                key_events: Some(client_holder.stage0.key_log.clone()),
                admission_grant: Some(g.encode().unwrap().into()),
                signature: Bytes::new(),
            };
            p.signature = client_holder.stage0.sign(&p.signed_bytes().unwrap());
            let certified = client_carrier.certify(&p, ExtensionCriticality::Critical);
            let provider = default_pq_tls13_provider();
            let client_cfg = Arc::new(
                ClientConfig::builder_with_provider(Arc::clone(&provider))
                    .with_protocol_versions(&[&TLS13])
                    .unwrap()
                    .dangerous()
                    .with_custom_certificate_verifier(Arc::new(AcceptPeerServerCert { provider }))
                    .with_client_cert_resolver(Arc::new(SingleCertAndKey::from(certified))),
            );
            let target_addr = host_addr.clone();
            async move {
                let tcp = tokio::net::TcpStream::connect(&target_addr).await.unwrap();
                let connector = TlsConnector::from(client_cfg);
                let server_name = ServerName::try_from("localhost").unwrap();
                match connector.connect(server_name, tcp).await {
                    Ok(mut tls) => {
                        let mut probe = [0_u8; 1];
                        let res = timeout(
                            Duration::from_secs(2),
                            tokio::io::AsyncReadExt::read(&mut tls, &mut probe),
                        )
                        .await;
                        res.is_err()
                    }
                    Err(_) => false,
                }
            }
        };

        let expired_inbound_accepted =
            try_inbound_grant(&grant_client_expired, now_grant - 50).await;
        let valid_inbound_accepted =
            try_inbound_grant(&grant_client_valid, now_grant + 5_000).await;

        host_app.shutdown().await.unwrap();
        dialer.shutdown().await.unwrap();

        assert!(
            !expired_inbound_accepted && valid_inbound_accepted,
            "inbound sub-second expired grant must fail TLS 1.3 verification while +5000ms succeeds: expired_ok={expired_inbound_accepted}, valid_ok={valid_inbound_accepted}"
        );
    }))
    .await;
}

// =============================================================================
// 3. Tightening #2 Re-Attack — Forwarded `.via(gateway)` vs Direct-Link `ReplayWindow` Isolation
// =============================================================================

#[bombay::test(multi_thread, worker_threads = 4)]
async fn loop2_tightening_2_forwarded_via_gateway_vs_direct_replay_provenance_isolation() {
    run_bounded(Box::pin(async {
        let router_p = fresh_keri_principal();
        let gateway_p = fresh_keri_principal();
        let host_p = fresh_keri_principal();
        let peer_a_p = fresh_keri_principal();
        let other_p = fresh_keri_principal();

        let gateway_node = gateway_p.node.clone();
        let host_node = host_p.node.clone();

        let router = App::begin()
            .test_identity(KeriMeshNode::new(
                Arc::clone(&router_p),
                "orders",
                spacious(Network::router(endpoints(LOOPBACK_EPHEMERAL))),
            ))
            .open()
            .await
            .unwrap()
            .ready()
            .await
            .unwrap();
        let router_addr = first_locator(&router);

        let mut host_open = App::begin()
            .test_identity(KeriMeshNode::new(
                Arc::clone(&host_p),
                "orders",
                listening_peer().with_upstream(endpoints(&router_addr)),
            ))
            .open()
            .await
            .unwrap();
        let local_vault = host_open
            .actor(Loop2Vault::default().expose())
            .await
            .unwrap();
        let host_control = host_open.mesh_control();
        let host_topics = host_open.topics();
        let host = host_open.ready().await.unwrap();
        let host_addr = first_locator(&host);

        let gateway_net = spacious(Network::router(endpoints(LOOPBACK_EPHEMERAL))).with_upstream(
            ConnectionEndpoints::new(vec![router_addr.clone(), host_addr.clone()]),
        );
        let gateway = App::begin()
            .test_identity(KeriMeshNode::new(
                Arc::clone(&gateway_p),
                "orders",
                gateway_net,
            ))
            .with_forwarding(ForwardingConfig::standard())
            .open()
            .await
            .unwrap()
            .ready()
            .await
            .unwrap();
        let gateway_addr = first_locator(&gateway);

        // Step 1 (Pre-link / empty `proven_runtimes` on `host`):
        // Before ANY direct link exists from `PeerA` to `host`, `spoof_via_gw` (acting as `PeerA`)
        // sends 6 forwarded `.via(gateway)` requests (`seq = 0..5`)!
        let spoof_via_gw = App::begin()
            .test_identity(KeriMeshNode::new(
                Arc::clone(&peer_a_p),
                "orders",
                connecting_peer(&gateway_addr),
            ))
            .open()
            .await
            .unwrap()
            .ready()
            .await
            .unwrap();
        let forwarded_ref = spoof_via_gw
            .remote::<Loop2Vault>(host_node.clone())
            .via(gateway_node.clone());
        assert_eq!(await_remote_vault(&forwarded_ref).await, 1);
        for expected in 2..=6 {
            assert_eq!(forwarded_ref.record().await.unwrap(), expected);
        }

        // Step 2: Legitimate `PeerA` links DIRECTLY to `host` and starts its own direct sequence
        // stream from `seq = 0` — completely untainted by the 6 forwarded sequences!
        let mut peer_a_direct_open = App::begin()
            .test_identity(KeriMeshNode::new(
                Arc::clone(&peer_a_p),
                "orders",
                connecting_peer(&host_addr),
            ))
            .open()
            .await
            .unwrap();
        let peer_a_owner = peer_a_direct_open.actor(Loop2Vault::default()).await.unwrap();
        let peer_a_topics = peer_a_direct_open.topics();
        let peer_a_direct = peer_a_direct_open.ready().await.unwrap();
        let direct_ref = peer_a_direct.remote::<Loop2Vault>(host_node.clone());
        assert_eq!(await_remote_vault(&direct_ref).await, 7);
        assert_eq!(direct_ref.record().await.unwrap(), 8);

        // Meanwhile, an unforwarded call from `spoof_router` (acting as `PeerA` over router) MUST
        // be refused by `check_link` (`LinkRuntime`) because `forwarded_sessions` never tainted
        // `direct_sessions` or `proven_runtimes`!
        let spoof_router = App::begin()
            .test_identity(KeriMeshNode::new(
                Arc::clone(&peer_a_p),
                "orders",
                spacious(Network::client(endpoints(&router_addr))),
            ))
            .open()
            .await
            .unwrap()
            .ready()
            .await
            .unwrap();
        let unforwarded_spoof = spoof_router
            .remote::<Loop2Vault>(host_node.clone())
            .with_timeout(SHORT_TIMEOUT)
            .record()
            .await;
        assert!(
            unforwarded_spoof.is_err(),
            "unforwarded spoof must fail check_link when PeerA has an active direct link: {unforwarded_spoof:?}"
        );
        assert_eq!(local_vault.commits().await.unwrap(), 8);

        // Step 3: Verify `OtherPeer` calling `.via(gateway)` never taints `is_runtime_claimed_by_other`
        // or prevents `evict_principal(PeerA)` from cutting `PeerA`'s live topic subscription AND
        // purging BOTH direct and forwarded sessions of `PeerA`!
        let other_via_gw = App::begin()
            .test_identity(KeriMeshNode::new(
                Arc::clone(&other_p),
                "orders",
                connecting_peer(&gateway_addr),
            ))
            .open()
            .await
            .unwrap()
            .ready()
            .await
            .unwrap();
        assert_eq!(
            await_remote_vault(
                &other_via_gw
                    .remote::<Loop2Vault>(host_node.clone())
                    .via(gateway_node.clone())
            )
            .await,
            9
        );

        let topic = TopicName::try_from("alerts").unwrap();
        let publisher = host_topics
            .publisher::<Loop2Vault, u64>(
                &local_vault,
                topic.clone(),
                TopicPublisherConfig::standard(),
            )
            .await
            .unwrap();
        let mut sub_a = peer_a_topics
            .subscriber::<Loop2Vault, u64>(&peer_a_owner, topic, TopicSubscriberConfig::standard())
            .await
            .unwrap();
        drop(
            publisher
                .wait_for_subscribers(Duration::from_secs(2))
                .await,
        );
        let _receipt = publisher.publish(&101_u64).await.unwrap();
        let first_event = timeout(Duration::from_secs(3), async {
            loop {
                if let TopicRecv::Delivered(ev) = sub_a.recv().await {
                    break *ev.payload();
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(first_event, 101_u64);
        drop(sub_a);
        drop(publisher);

        // Disconnect `peer_a_direct`, send post-disconnect `.via(gateway)` call (`10`), then
        // `evict_principal(PeerA, AuthorityRevision::new(1))` -> BOTH direct and forwarded calls
        // from `PeerA` at revision 0 MUST now be denied!
        peer_a_direct.shutdown().await.unwrap();
        assert_eq!(forwarded_ref.record().await.unwrap(), 10);

        let eviction_report = host_control
            .evict_principal(peer_a_p.principal.clone(), AuthorityRevision::new(1))
            .await;
        assert!(
            eviction_report.evicted_replay_sessions >= 2,
            "evict_principal must purge tracked sessions across BOTH direct and forwarded domains: {eviction_report:?}"
        );

        let post_evict_forwarded = forwarded_ref.with_timeout(SHORT_TIMEOUT).record().await;
        assert!(
            post_evict_forwarded.is_err(),
            "evict_principal(PeerA, rev=1) must fence forwarded .via(gateway) requests at rev=0: {post_evict_forwarded:?}"
        );
        assert_eq!(local_vault.commits().await.unwrap(), 10);

        for app in [
            other_via_gw,
            spoof_router,
            spoof_via_gw,
            gateway,
            host,
            router,
        ] {
            app.shutdown().await.unwrap();
        }
    }))
    .await;
}

// =============================================================================
// 4. Tightening #4a & #4b — `ask_routed` / `handle_routed` & `TxWorkspace::put_until`
// =============================================================================

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, thiserror::Error)]
enum Loop2DomainError {
    #[error("domain rule rejected")]
    Rejected,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
struct Loop2AccountKey {
    shard_seed: u16,
    account: u16,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
struct Loop2AccountState {
    balance: i64,
}

impl DurableState for Loop2AccountState {
    const NAME: &'static str = "loop2_accounts";
    type Id = Loop2AccountKey;
    type Error = Loop2DomainError;

    fn key(id: &Self::Id) -> TableKey {
        let mut raw = [0_u8; 4];
        raw[..2].copy_from_slice(&id.shard_seed.to_be_bytes());
        raw[2..4].copy_from_slice(&id.account.to_be_bytes());
        TableKey::try_from_slice(&raw).unwrap()
    }

    fn shard_key(id: &Self::Id) -> Cow<'_, [u8]> {
        Cow::Owned(id.shard_seed.to_be_bytes().to_vec())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
struct CreditBalance(i64);

impl StateCommand<Loop2AccountState> for CreditBalance {
    type Reply = i64;

    fn decide(
        self,
        current: Option<&Loop2AccountState>,
    ) -> Result<StateEffect<Loop2AccountState, i64>, Loop2DomainError> {
        if self.0 == i64::MIN {
            return Err(Loop2DomainError::Rejected);
        }
        let next = current.map_or(0, |s| s.balance) + self.0;
        Ok(StateEffect::persist(
            Loop2AccountState { balance: next },
            next,
        ))
    }
}

impl RoutedStateCommand<Loop2AccountState> for CreditBalance {
    const WIRE_NAME: &'static str = "credit_balance";
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, DomainEvent)]
enum Loop2LedgerEvent {
    Added(i64),
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
struct Loop2LedgerTotal(i64);

impl AggregateState for Loop2LedgerTotal {
    type Event = Loop2LedgerEvent;

    fn initial() -> Self {
        Self(0)
    }

    fn apply(self, event: &Loop2LedgerEvent) -> Self {
        let Loop2LedgerEvent::Added(delta) = *event;
        Self(self.0 + delta)
    }
}

#[mnesis::aggregate(state = Loop2LedgerTotal, error = Loop2DomainError, id = String)]
struct Loop2Ledger;

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
struct PostDelta(i64);

impl Handle<PostDelta> for Loop2Ledger {
    fn handle(
        _: &Loop2LedgerTotal,
        cmd: PostDelta,
    ) -> Result<Option<Events<Loop2LedgerEvent>>, Loop2DomainError> {
        if cmd.0 == i64::MIN {
            return Err(Loop2DomainError::Rejected);
        }
        Ok(Some(Events::new(Loop2LedgerEvent::Added(cmd.0))))
    }
}

impl RoutedCommand<Loop2Ledger> for PostDelta {
    const WIRE_NAME: &'static str = "post_delta";
}

fn reference_shard(bytes: &[u8], count: u16) -> u16 {
    let mut hasher = blake3::Hasher::new_derive_key(SHARD_KEY_CONTEXT);
    hasher.update(bytes);
    let mut seed = [0_u8; 8];
    hasher.finalize_xof().fill(&mut seed);
    let slot = JumpHasher::new_with_keys(0, 0).slot(&u64::from_le_bytes(seed), u32::from(count));
    u16::try_from(slot).unwrap()
}

/// `[LOOP2-BUG-3]` (`crates/bombay/src/durable/sharding/worker.rs:248`,
/// `crates/bombay/src/durable/sharding/clerk.rs:277-284`,
/// `crates/bombay/src/durable/sharding/forward.rs:245-252`):
/// Right after a joining node finishes `OpenApp::ready().await` (`app_b`), an immediate
/// zero-sleep `ask_routed` / `handle_routed` forwards to assigner `app_a`. Because `app_a` has
/// not yet scanned `__bombay_cluster_members` since `app_b` wrote its heartbeat, `ShardInlet::deliver`
/// calls `clerk.refreshed().await`, which nudges `app_a`'s `ShardWorker` and waits for ONE
/// `published.changed()`. Inside `ShardWorker::round()` (`worker.rs:248`), `self.publish()` fires
/// immediately after `self.renew()` — **BEFORE** `self.assign()` and `self.read_roster()` run!
/// That premature `self.publish()` wakes `clerk.refreshed()` with the stale pre-join roster,
/// causing `app_a` to falsely reject `app_b`'s routed call with
/// `NotApplied("the sending node is not a member of the group")`!
#[bombay::test(multi_thread, worker_threads = 4)]
async fn red_witness_loop2_immediate_routed_call_after_ready_rejected_not_a_member() {
    run_bounded(Box::pin(async {
        let shared = Store::new(InMemoryStore::new());
        let shards = ShardCount::new(NonZeroU16::new(8).unwrap());
        let lease = ShardLeaseConfig::standard()
            .lease(Duration::from_secs(6), Duration::from_secs(1))
            .unwrap()
            .acquisition_patience(Duration::from_millis(500));

        let open_peer = |store: Store<InMemoryStore>, id: SimulatedMeshIdentity| {
            let lease_cfg = lease.clone();
            async move {
                let mut open = App::begin()
                    .store(StoreConfig::new(store).shards(shards))
                    .test_identity(id)
                    .open()
                    .await
                    .unwrap();
                let accounts = open
                    .durable_state(
                        DurableStateHosting::<Loop2AccountState>::new()
                            .cluster_sharded(lease_cfg.clone())
                            .routes::<CreditBalance>(),
                    )
                    .await
                    .unwrap();
                let ledgers = open
                    .entity(
                        Loop2Ledger
                            .family(protocol_name("loop2-ledgers"))
                            .cluster_sharded(lease_cfg)
                            .route::<PostDelta, _>(),
                    )
                    .await
                    .unwrap();
                let app = open.ready().await.unwrap();
                (app, accounts, ledgers)
            }
        };

        let node_a_aid: NodeAid = "EBfdlu8R27Fbx-ehrqwImnK-8Cm79sqbAQ4MmvEAYqao"
            .parse()
            .unwrap();
        let node_b_aid: NodeAid = "EKYLUMmNPZeEs77Zvclf0bSN5IN-mLfLpx2ySb-HDlk4"
            .parse()
            .unwrap();

        let (app_a, accounts_a, _ledgers_a) = open_peer(
            shared.clone(),
            SimulatedMeshIdentity::new(
                node_a_aid,
                deployment_id("sharded"),
                spacious(Network::router(endpoints(LOOPBACK_EPHEMERAL))),
                SIM_SECRET,
            ),
        )
        .await;
        let addr_a = first_locator(&app_a);

        let k0 = (0_u16..300)
            .find(|s| reference_shard(&s.to_be_bytes(), 8) == 0)
            .map(|shard_seed| Loop2AccountKey {
                shard_seed,
                account: 1,
            })
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while accounts_a.get(k0).read_linearizable().await.is_err() {
            assert!(Instant::now() < deadline);
            sleep(Duration::from_millis(10)).await;
        }

        let (app_b, accounts_b, ledgers_b) = open_peer(
            shared,
            SimulatedMeshIdentity::new(
                node_b_aid,
                deployment_id("sharded"),
                spacious(Network::client(endpoints(&addr_a))),
                SIM_SECRET,
            ),
        )
        .await;

        // ZERO caller sleep right after `open.ready().await`: must succeed without
        // `"the sending node is not a member of the group"`!
        let state_outcome = accounts_b.get(k0).ask_routed(CreditBalance(25)).await;
        let agg_outcome = ledgers_b
            .get("acct-immediate")
            .handle_routed(PostDelta(40))
            .await;

        app_b.shutdown().await.unwrap();
        app_a.shutdown().await.unwrap();

        assert!(
            matches!(state_outcome, Ok(25))
                && matches!(agg_outcome, Ok(Decision::Changed(Loop2LedgerTotal(40)))),
            "LOOP2-BUG-3 PREMATURE PUBLISH RACE: immediate routed call after ready() failed with state={state_outcome:?}, agg={agg_outcome:?}"
        );
    }))
    .await;
}

#[bombay::test(multi_thread, worker_threads = 4)]
async fn loop2_tightening_4a_routed_post_join_and_split_brain_hop_bound() {
    run_bounded(Box::pin(async {
        let shared = Store::new(InMemoryStore::new());
        let (spy_shared, spy_counters) = CountingSpyStore::wrap(shared.clone());
        let shards = ShardCount::new(NonZeroU16::new(8).unwrap());
        let lease = ShardLeaseConfig::standard()
            .lease(Duration::from_secs(3), Duration::from_millis(600))
            .unwrap()
            .acquisition_patience(Duration::from_millis(400));

        let open_peer = |store: Store<CountingSpyStore<InMemoryStore>>,
                         id: SimulatedMeshIdentity| {
            let lease_cfg = lease.clone();
            async move {
                let mut open = App::begin()
                    .store(StoreConfig::new(store).shards(shards))
                    .test_identity(id)
                    .open()
                    .await
                    .unwrap();
                let accounts = open
                    .durable_state(
                        DurableStateHosting::<Loop2AccountState>::new()
                            .cluster_sharded(lease_cfg.clone())
                            .routes::<CreditBalance>(),
                    )
                    .await
                    .unwrap();
                let ledgers = open
                    .entity(
                        Loop2Ledger
                            .family(protocol_name("loop2-ledgers"))
                            .cluster_sharded(lease_cfg)
                            .route::<PostDelta, _>(),
                    )
                    .await
                    .unwrap();
                let app = open.ready().await.unwrap();
                (app, accounts, ledgers)
            }
        };

        let node_a_aid: NodeAid = "EBfdlu8R27Fbx-ehrqwImnK-8Cm79sqbAQ4MmvEAYqao"
            .parse()
            .unwrap();
        let node_b_aid: NodeAid = "EKYLUMmNPZeEs77Zvclf0bSN5IN-mLfLpx2ySb-HDlk4"
            .parse()
            .unwrap();
        let node_c_aid: NodeAid = "EA4SFtMfn4ZoWCKJQVJMeIWWmvGHJoz1Lwe0gHyHOJ8G"
            .parse()
            .unwrap();

        let (app_a, accounts_a, ledgers_a) = open_peer(
            spy_shared.clone(),
            SimulatedMeshIdentity::new(
                node_a_aid,
                deployment_id("sharded"),
                spacious(Network::router(endpoints(LOOPBACK_EPHEMERAL))),
                SIM_SECRET,
            ),
        )
        .await;
        let addr_a = first_locator(&app_a);

        let k0 = (0_u16..300)
            .find(|s| reference_shard(&s.to_be_bytes(), 8) == 0)
            .map(|shard_seed| Loop2AccountKey {
                shard_seed,
                account: 1,
            })
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while accounts_a.get(k0).read_linearizable().await.is_err() {
            assert!(Instant::now() < deadline);
            sleep(Duration::from_millis(10)).await;
        }

        let (app_b, accounts_b, ledgers_b) = open_peer(
            spy_shared,
            SimulatedMeshIdentity::new(
                node_b_aid,
                deployment_id("sharded"),
                spacious(Network::client(endpoints(&addr_a))),
                SIM_SECRET,
            ),
        )
        .await;

        // Once Node A's renewal tick observes Node B in `__bombay_cluster_members`, verify routed
        // commands & linearizable reads across all 8 shards:
        let join_deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if accounts_b.get(k0).read_linearizable_routed().await.is_ok() {
                break;
            }
            assert!(Instant::now() < join_deadline);
            sleep(Duration::from_millis(25)).await;
        }
        for shard_target in 0_u16..8 {
            let key = (0_u16..500)
                .find(|s| reference_shard(&s.to_be_bytes(), 8) == shard_target)
                .map(|shard_seed| Loop2AccountKey {
                    shard_seed,
                    account: 7,
                })
                .unwrap();
            let total = accounts_b
                .get(key)
                .ask_routed(CreditBalance(25))
                .await
                .unwrap();
            assert_eq!(total, 25);
            let read_back = accounts_b
                .get(key)
                .read_linearizable_routed()
                .await
                .unwrap();
            assert_eq!(read_back, Some(Loop2AccountState { balance: 25 }));
        }
        let agg_decision = ledgers_b
            .get("acct-hop")
            .handle_routed(PostDelta(40))
            .await
            .unwrap();
        assert_eq!(agg_decision, Decision::Changed(Loop2LedgerTotal(40)));
        assert_eq!(
            ledgers_a.get("acct-hop").state_routed().await.unwrap(),
            Loop2LedgerTotal(40)
        );

        // Split-brain / stale-fence hop bound (`MAX_ROUTED_REDIRECT_HOPS = 2`):
        let (isolated_c, _) = CountingSpyStore::wrap(Store::new(InMemoryStore::new()));
        let (app_c, accounts_c, ledgers_c) = open_peer(
            isolated_c,
            SimulatedMeshIdentity::new(
                node_c_aid,
                deployment_id("sharded"),
                spacious(Network::client(endpoints(&addr_a))),
                SIM_SECRET,
            ),
        )
        .await;

        if let Some(lease_stream) = spy_counters.captured_table("__bombay_shard_leases") {
            let fence_page = shared
                .raw()
                .scan_entries(
                    &lease_stream,
                    &TableRange::prefix(&[1_u8]).unwrap(),
                    ScanLimit::new(64).unwrap(),
                )
                .await
                .unwrap();
            if !fence_page.entries.is_empty() {
                let mut tamper = TableBatch::builder();
                for entry in &fence_page.entries {
                    tamper.put(entry.key.clone(), Bytes::from_static(b"ghost-holder"), None);
                }
                shared
                    .raw()
                    .commit_table_batch(&lease_stream, &tamper.build().unwrap())
                    .await
                    .unwrap();
            }
        }

        let bounded_state = timeout(
            Duration::from_secs(3),
            accounts_b.get(k0).ask_routed(CreditBalance(1)),
        )
        .await
        .expect("routed state call must terminate within hop bound without hanging");
        assert!(
            bounded_state.is_err(),
            "fenced split-brain shard must refuse deterministically: {bounded_state:?}"
        );

        let bounded_agg = timeout(
            Duration::from_secs(3),
            ledgers_c.get("acct-split").handle_routed(PostDelta(1)),
        )
        .await;
        assert!(bounded_agg.is_ok(), "routed aggregate call must never hang");
        drop(accounts_c);

        app_c.shutdown().await.unwrap();
        app_b.shutdown().await.unwrap();
        app_a.shutdown().await.unwrap();
    }))
    .await;
}

#[bombay::test]
async fn loop2_tightening_4b_tx_workspace_put_until_expired_commit_consistency() {
    let manual = ManualPersistentClock::starting_at(PersistentTimestamp::from_unix_millis(50_000));
    let raw_store = Store::new(InMemoryStore::new());
    let (spy_store, spy_counters) = CountingSpyStore::wrap(raw_store.clone());
    let mut open = App::begin().store(spy_store).open().await.unwrap();
    let accounts = open
        .durable_state(DurableStateHosting::<Loop2AccountState>::new().clock(manual.clock()))
        .await
        .unwrap();
    let running = open.ready().await.unwrap();

    // Case A (`stored == None`): `ws.put_until` with an already-expired timestamp (`50_000` == now):
    let k_absent = Loop2AccountKey {
        shard_seed: 1,
        account: 10,
    };
    let inside_absent = running
        .transaction()
        .write(&accounts, &k_absent)
        .run(|ws| -> Result<Option<Loop2AccountState>, WorkspaceError> {
            ws.put_until(
                &accounts,
                &k_absent,
                &Loop2AccountState { balance: 999 },
                PersistentTimestamp::from_unix_millis(50_000),
            )?;
            ws.get(&accounts, &k_absent)
        })
        .await
        .unwrap();
    assert_eq!(inside_absent, None);

    let family_stream = spy_counters
        .captured_table(Loop2AccountState::NAME)
        .expect("transaction touched loop2_accounts table");

    let raw_absent_key = Loop2AccountState::key(&k_absent);
    let raw_absent_entry = raw_store
        .raw()
        .get_entry(&family_stream, &raw_absent_key)
        .await
        .unwrap();
    assert_eq!(
        raw_absent_entry, None,
        "Case A (`stored == None`): expired put_until wrote dead row to storage: {raw_absent_entry:?}"
    );
    let mut check_absent_a = TableBatch::builder();
    check_absent_a.expect(raw_absent_key, ExpectedEntry::Absent);
    raw_store
        .raw()
        .commit_table_batch(&family_stream, &check_absent_a.build().unwrap())
        .await
        .expect("Case A: ExpectedEntry::Absent must succeed when stored == None");

    // Case B (`stored == Some(live_v1)` with ALREADY-RESIDENT `DurableStateEntity` actor):
    let k_live = Loop2AccountKey {
        shard_seed: 1,
        account: 20,
    };
    assert_eq!(
        accounts.get(k_live).ask(CreditBalance(100)).await.unwrap(),
        100
    );
    assert_eq!(
        accounts.get(k_live).read_linearizable().await.unwrap(),
        Some(Arc::new(Loop2AccountState { balance: 100 }))
    );

    let raw_live_key = Loop2AccountState::key(&k_live);
    assert!(
        raw_store
            .raw()
            .get_entry(&family_stream, &raw_live_key)
            .await
            .unwrap()
            .is_some(),
        "Case B setup must have stored row under raw_live_key"
    );

    let inside_live = running
        .transaction()
        .write(&accounts, &k_live)
        .run(|ws| -> Result<Option<Loop2AccountState>, WorkspaceError> {
            ws.put_until(
                &accounts,
                &k_live,
                &Loop2AccountState { balance: 200 },
                PersistentTimestamp::from_unix_millis(49_999),
            )?;
            ws.get(&accounts, &k_live)
        })
        .await
        .unwrap();
    assert_eq!(inside_live, None);

    let raw_after = raw_store
        .raw()
        .get_entry(&family_stream, &raw_live_key)
        .await
        .unwrap();
    assert_eq!(
        raw_after, None,
        "Case B (`stored == Some`): expired put_until left dead row in raw storage: {raw_after:?}"
    );

    let mut check_absent_b = TableBatch::builder();
    check_absent_b.expect(raw_live_key, ExpectedEntry::Absent);
    raw_store
        .raw()
        .commit_table_batch(&family_stream, &check_absent_b.build().unwrap())
        .await
        .expect(
            "Case B: ExpectedEntry::Absent must succeed after expired put_until deleted stored row",
        );

    let resident_after = accounts.get(k_live).read_linearizable().await.unwrap();
    assert_eq!(
        resident_after, None,
        "Case B: resident DurableStateEntity retained stale/dead state in RAM: {resident_after:?}"
    );

    running.shutdown().await.unwrap();
}

// =============================================================================
// 5. Pass 1B & Pass 1C Re-Attacks — Sharding Spy, SupervisorGroup, Saga, Projection, VirtualActors
// =============================================================================

#[derive(Debug, thiserror::Error)]
enum SpyStoreError<Cause> {
    #[error("transient refusal with NotApplied provenance")]
    TransientRefused,
    #[error("inner backend error")]
    Inner(#[source] Cause),
}

impl<Cause: StoreError> StoreError for SpyStoreError<Cause> {
    fn provenance(&self) -> ErrorProvenance {
        match self {
            Self::TransientRefused => ErrorProvenance::NotApplied,
            Self::Inner(cause) => cause.provenance(),
        }
    }
}

#[derive(Default)]
struct EntityGetPause {
    entered: AtomicUsize,
    on_enter: Notify,
    release: Notify,
    released: AtomicBool,
}

#[derive(Default)]
struct SpyCounters {
    lease_gets: AtomicUsize,
    lease_scans: AtomicUsize,
    entity_gets: AtomicUsize,
    last_entity_mutations: AtomicUsize,
    fail_chunk_index: Mutex<Option<usize>>,
    seen_claim_chunks: AtomicUsize,
    fail_next_release: AtomicBool,
    seen_tables: Mutex<Vec<StreamKey>>,
    pause_entity_gets: Mutex<Option<Arc<EntityGetPause>>>,
}

impl SpyCounters {
    fn record_table(&self, raw: &[u8]) {
        let mut tables = self.seen_tables.lock();
        if !tables.iter().any(|existing| existing.as_bytes() == raw) {
            tables.push(StreamKey::from_slice(raw));
        }
    }

    fn captured_table(&self, needle: &str) -> Option<StreamKey> {
        self.seen_tables
            .lock()
            .iter()
            .find(|k| contains_name(k.as_bytes(), needle))
            .cloned()
    }
}

struct CountingSpyStore<Backend> {
    inner: Store<Backend>,
    counters: Arc<SpyCounters>,
    point_lock_budget: Option<NonZeroUsize>,
}

impl<Backend: DurableStoreBackend> CountingSpyStore<Backend> {
    fn wrap(inner: Store<Backend>) -> (Store<Self>, Arc<SpyCounters>) {
        let counters = Arc::new(SpyCounters::default());
        let wrapped = Store::new(Self {
            inner,
            counters: Arc::clone(&counters),
            point_lock_budget: None,
        });
        (wrapped, counters)
    }

    fn wrap_with_lock_budget(
        inner: Store<Backend>,
        budget: NonZeroUsize,
    ) -> (Store<Self>, Arc<SpyCounters>) {
        let counters = Arc::new(SpyCounters::default());
        let wrapped = Store::new(Self {
            inner,
            counters: Arc::clone(&counters),
            point_lock_budget: Some(budget),
        });
        (wrapped, counters)
    }
}

fn contains_name(bytes: &[u8], needle: &str) -> bool {
    bytes
        .windows(needle.len())
        .any(|window| window == needle.as_bytes())
}

fn map_spy_table_err<Cause: StoreError>(
    err: TableError<Cause>,
) -> TableError<SpyStoreError<Cause>> {
    match err {
        TableError::Rejected(rej) => TableError::Rejected(rej),
        TableError::NotApplied(c) => TableError::NotApplied(SpyStoreError::Inner(c)),
        TableError::Store(c) => TableError::Store(SpyStoreError::Inner(c)),
        other => panic!("unexpected TableError: {other}"),
    }
}

fn map_spy_batches_err<Cause: StoreError>(
    err: TableBatchesError<Cause>,
) -> TableBatchesError<SpyStoreError<Cause>> {
    match err {
        TableBatchesError::DuplicateTable { table } => TableBatchesError::DuplicateTable { table },
        TableBatchesError::TableRejected { table, rejection } => {
            TableBatchesError::TableRejected { table, rejection }
        }
        TableBatchesError::NotApplied(c) => TableBatchesError::NotApplied(SpyStoreError::Inner(c)),
        TableBatchesError::Store(c) => TableBatchesError::Store(SpyStoreError::Inner(c)),
        other => panic!("unexpected TableBatchesError: {other}"),
    }
}

fn map_spy_append_err<Cause: StoreError>(
    err: AppendError<Cause>,
) -> AppendError<SpyStoreError<Cause>> {
    match err {
        AppendError::Conflict {
            stream_id,
            expected,
            actual,
        } => AppendError::Conflict {
            stream_id,
            expected,
            actual,
        },
        AppendError::NotApplied(c) => AppendError::NotApplied(SpyStoreError::Inner(c)),
        AppendError::Store(c) => AppendError::Store(SpyStoreError::Inner(c)),
        other => panic!("unexpected AppendError: {other}"),
    }
}

fn map_spy_inbox_err<Cause: StoreError>(
    err: InboxError<Cause>,
) -> InboxError<SpyStoreError<Cause>> {
    match err {
        InboxError::NotApplied(c) => InboxError::NotApplied(SpyStoreError::Inner(c)),
        InboxError::Store(c) => InboxError::Store(SpyStoreError::Inner(c)),
        other => panic!("unexpected InboxError: {other}"),
    }
}

impl<Backend: DurableStoreBackend> StateTableStore for CountingSpyStore<Backend> {
    type Error = SpyStoreError<<Backend as StateTableStore>::Error>;

    async fn get_entry(
        &self,
        table: &impl Id,
        key: &TableKey,
    ) -> Result<Option<TableEntry>, TableError<Self::Error>> {
        self.counters.record_table(table.as_ref());
        if contains_name(table.as_ref(), "__bombay_shard_leases") {
            self.counters.lease_gets.fetch_add(1, Ordering::AcqRel);
        }
        if contains_name(table.as_ref(), "loop2_accounts")
            || contains_name(table.as_ref(), "loop2_receipts")
        {
            self.counters.entity_gets.fetch_add(1, Ordering::AcqRel);
        }
        let entry = self
            .inner
            .raw()
            .get_entry(table, key)
            .await
            .map_err(map_spy_table_err)?;
        if contains_name(table.as_ref(), "loop2_accounts") {
            let pause = self.counters.pause_entity_gets.lock().clone();
            if let Some(gate) = pause
                && !gate.released.load(Ordering::Acquire)
            {
                let mut waiter = Box::pin(gate.release.notified());
                waiter.as_mut().enable();
                gate.entered.fetch_add(1, Ordering::AcqRel);
                gate.on_enter.notify_waiters();
                if !gate.released.load(Ordering::Acquire) {
                    waiter.await;
                }
            }
        }
        Ok(entry)
    }

    async fn scan_entries(
        &self,
        table: &impl Id,
        range: &TableRange,
        limit: ScanLimit,
    ) -> Result<TablePage, TableError<Self::Error>> {
        self.counters.record_table(table.as_ref());
        if contains_name(table.as_ref(), "__bombay_shard_leases") {
            self.counters.lease_scans.fetch_add(1, Ordering::AcqRel);
        }
        self.inner
            .raw()
            .scan_entries(table, range, limit)
            .await
            .map_err(map_spy_table_err)
    }

    async fn scan_expired_entries(
        &self,
        table: &impl Id,
        as_of: ExpiryTick,
        after: Option<&ExpiredCursor>,
        limit: ScanLimit,
    ) -> Result<ExpiredPage, TableError<Self::Error>> {
        self.inner
            .raw()
            .scan_expired_entries(table, as_of, after, limit)
            .await
            .map_err(map_spy_table_err)
    }

    async fn commit_table_batch(
        &self,
        table: &impl Id,
        batch: &TableBatch,
    ) -> Result<CommittedBatch, TableError<Self::Error>> {
        let key = StreamKey::from_slice(table.as_ref());
        let scoped = [ScopedTableBatch { table: &key, batch }];
        match self.commit_table_batches(&scoped).await {
            Ok(mut list) => Ok(list.pop().unwrap()),
            Err(TableBatchesError::TableRejected { rejection, .. }) => {
                Err(TableError::Rejected(rejection))
            }
            Err(TableBatchesError::NotApplied(c)) => Err(TableError::NotApplied(c)),
            Err(TableBatchesError::Store(c)) => Err(TableError::Store(c)),
            Err(other) => panic!("unexpected batch error: {other}"),
        }
    }

    async fn commit_table_batches(
        &self,
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<Vec<CommittedBatch>, TableBatchesError<Self::Error>> {
        let mut refuse = false;
        for scoped in tables {
            self.counters.record_table(scoped.table.as_bytes());
            if contains_name(scoped.table.as_bytes(), "loop2_accounts")
                || contains_name(scoped.table.as_bytes(), "loop2_receipts")
            {
                self.counters
                    .last_entity_mutations
                    .store(scoped.batch.mutations().len(), Ordering::Release);
            }
            if contains_name(scoped.table.as_bytes(), "__bombay_shard_leases") {
                let has_claim = scoped
                    .batch
                    .conditions()
                    .iter()
                    .any(|cond| matches!(cond.expected, ExpectedEntry::AbsentOrStoreExpired));
                let has_release = scoped
                    .batch
                    .mutations()
                    .iter()
                    .any(|m| matches!(m, TableMutation::Delete { .. }));
                if has_claim {
                    let idx = self
                        .counters
                        .seen_claim_chunks
                        .fetch_add(1, Ordering::AcqRel);
                    let mut target = self.counters.fail_chunk_index.lock();
                    if *target == Some(idx) {
                        *target = None;
                        refuse = true;
                    }
                }
                if has_release
                    && self
                        .counters
                        .fail_next_release
                        .swap(false, Ordering::AcqRel)
                {
                    refuse = true;
                }
            }
        }
        if refuse {
            return Err(TableBatchesError::NotApplied(
                SpyStoreError::TransientRefused,
            ));
        }
        self.inner
            .raw()
            .commit_table_batches(tables)
            .await
            .map_err(map_spy_batches_err)
    }

    fn point_lock_keys(&self) -> Option<NonZeroUsize> {
        self.point_lock_budget
            .or_else(|| self.inner.raw().point_lock_keys())
    }

    fn current_store_tick(&self) -> Option<ExpiryTick> {
        self.inner.raw().current_store_tick()
    }
}

impl<Backend: DurableStoreBackend> CheckpointStore<Vec<u8>, Backend::AllPosition>
    for CountingSpyStore<Backend>
{
    type Error = SpyStoreError<<Backend as StateTableStore>::Error>;

    async fn hydrate_checkpoint(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
    ) -> Result<CheckpointHydrated<Vec<u8>, Backend::AllPosition>, Self::Error> {
        self.inner
            .raw()
            .hydrate_checkpoint(id, schema_version)
            .await
            .map_err(SpyStoreError::Inner)
    }

    async fn commit_checkpoint(
        &self,
        id: &impl Id,
        write: CheckpointWrite<'_, Vec<u8>, Backend::AllPosition>,
    ) -> Result<NonZeroU64, CheckpointError<Self::Error>> {
        self.inner
            .raw()
            .commit_checkpoint(id, write)
            .await
            .map_err(|err| match err {
                CheckpointError::Rejected(r) => CheckpointError::Rejected(r),
                CheckpointError::NotApplied(c) => {
                    CheckpointError::NotApplied(SpyStoreError::Inner(c))
                }
                CheckpointError::Store(c) => CheckpointError::Store(SpyStoreError::Inner(c)),
                other => panic!("unexpected CheckpointError: {other}"),
            })
    }
}

impl<Backend: DurableStoreBackend> AtomicProjectionStore<Backend::AllPosition>
    for CountingSpyStore<Backend>
{
    async fn commit_checkpoint_with_tables(
        &self,
        checkpoint_id: &impl Id,
        checkpoint: CheckpointWrite<'_, Vec<u8>, Backend::AllPosition>,
        tables_to_clear: &[&StreamKey],
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<NonZeroU64, AtomicCheckpointError<<Self as StateTableStore>::Error>> {
        for scoped in tables {
            self.counters.record_table(scoped.table.as_bytes());
        }
        self.inner
            .raw()
            .commit_checkpoint_with_tables(checkpoint_id, checkpoint, tables_to_clear, tables)
            .await
            .map_err(|err| match err {
                AtomicCheckpointError::CheckpointRejected(r) => {
                    AtomicCheckpointError::CheckpointRejected(r)
                }
                AtomicCheckpointError::Tables(t) => {
                    AtomicCheckpointError::Tables(map_spy_batches_err(t))
                }
                other => panic!("unexpected AtomicCheckpointError: {other}"),
            })
    }
}

type SpyEventMapper<Backend> =
    fn(<Backend as RawEventStore>::Error) -> SpyStoreError<<Backend as RawEventStore>::Error>;

impl<Backend: DurableStoreBackend> RawEventStore for CountingSpyStore<Backend> {
    type Error = SpyStoreError<<Backend as RawEventStore>::Error>;
    type Stream = MapErr<Backend::Stream, SpyEventMapper<Backend>>;
    type AllPosition = Backend::AllPosition;
    type AllStream = MapErr<Backend::AllStream, SpyEventMapper<Backend>>;

    async fn append(
        &self,
        id: &StreamKey,
        expected_version: Option<Version>,
        batch: PendingBatch<'_>,
    ) -> Result<Self::AllPosition, AppendError<Self::Error>> {
        self.inner
            .raw()
            .append(id, expected_version, batch)
            .await
            .map_err(map_spy_append_err)
    }

    async fn read_stream(
        &self,
        id: &StreamKey,
        from: Version,
    ) -> Result<Self::Stream, Self::Error> {
        let map_fn: SpyEventMapper<Backend> = SpyStoreError::Inner;
        self.inner
            .raw()
            .read_stream(id, from)
            .await
            .map(|s| s.map_err(map_fn))
            .map_err(SpyStoreError::Inner)
    }

    async fn read_all(
        &self,
        from: Option<Self::AllPosition>,
    ) -> Result<Self::AllStream, Self::Error> {
        let map_fn: SpyEventMapper<Backend> = SpyStoreError::Inner;
        self.inner
            .raw()
            .read_all(from)
            .await
            .map(|s| s.map_err(map_fn))
            .map_err(SpyStoreError::Inner)
    }
}

impl<Backend: DurableStoreBackend> CommandInbox for CountingSpyStore<Backend> {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, InboxError<Self::Error>> {
        self.inner
            .raw()
            .transfer_authority(stream, expected)
            .await
            .map_err(map_spy_inbox_err)
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<Self::AllPosition>, InboxError<Self::Error>> {
        self.inner
            .raw()
            .lookup_command(stream, key)
            .await
            .map_err(map_spy_inbox_err)
    }

    async fn commit_command(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandCommit<Self::AllPosition>, AppendError<Self::Error>> {
        self.inner
            .raw()
            .commit_command(stream, write)
            .await
            .map_err(map_spy_append_err)
    }
}

impl<Backend: DurableStoreBackend> PolicyInbox for CountingSpyStore<Backend> {
    async fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<Self::AllPosition>, InboxError<Self::Error>> {
        self.inner
            .raw()
            .read_policy(stream, key)
            .await
            .map_err(map_spy_inbox_err)
    }

    async fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> Result<PolicyChange, InboxError<Self::Error>> {
        self.inner
            .raw()
            .compare_policy(stream, expected, value)
            .await
            .map_err(map_spy_inbox_err)
    }

    async fn commit_guarded(
        &self,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> Result<GuardedCommit<Self::AllPosition>, AppendError<Self::Error>> {
        self.inner
            .raw()
            .commit_guarded(stream, expected_policy, write)
            .await
            .map_err(map_spy_append_err)
    }
}

impl<Backend: DurableStoreBackend> SnapshotStore<Vec<u8>, Version> for CountingSpyStore<Backend> {
    type Error = SpyStoreError<<Backend as SnapshotStore<Vec<u8>, Version>>::Error>;

    async fn hydrate(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
    ) -> Result<Hydrated<Vec<u8>, Version>, Self::Error> {
        SnapshotStore::<Vec<u8>, Version>::hydrate(self.inner.raw(), id, schema_version)
            .await
            .map_err(SpyStoreError::Inner)
    }

    async fn commit(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
        position: Version,
        snapshot: &Vec<u8>,
    ) -> Result<(), Self::Error> {
        SnapshotStore::<Vec<u8>, Version>::commit(
            self.inner.raw(),
            id,
            schema_version,
            position,
            snapshot,
        )
        .await
        .map_err(SpyStoreError::Inner)
    }
}

impl<Backend: DurableStoreBackend> AllWatermarkStore for CountingSpyStore<Backend> {
    async fn await_readable_head(
        &self,
    ) -> Result<Option<Self::AllPosition>, <Self as RawEventStore>::Error> {
        self.inner
            .raw()
            .await_readable_head()
            .await
            .map_err(SpyStoreError::Inner)
    }
}

impl<Backend: DurableStoreBackend> WakeSource for CountingSpyStore<Backend> {
    type Registration = <Backend as WakeSource>::Registration;
    type Error = <Backend as WakeSource>::Error;

    fn register(
        &self,
        stream: Option<&[u8]>,
    ) -> Result<Self::Registration, <Self as WakeSource>::Error> {
        self.inner.raw().register(stream)
    }

    fn wake(&self, stream: &[u8]) {
        self.inner.raw().wake(stream);
    }
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn loop2_pass1b_shard_guard_zero_io_inside_window_and_clock_jump_fencing() {
    run_bounded(Box::pin(async {
        let clock = Arc::new(ManualClock::new(1_000_000));
        let ticks: Arc<ManualClock> = Arc::clone(&clock);
        let shared = InMemoryStore::new().with_clock(ticks).into_store();
        let (spy_a, counters_a) = CountingSpyStore::wrap(shared.clone());

        let shards = ShardCount::new(NonZeroU16::new(2).unwrap());
        let lease = ShardLeaseConfig::standard()
            .lease(Duration::from_secs(20), Duration::from_secs(4))
            .unwrap()
            .acquisition_patience(Duration::from_millis(300));

        let mut open_a = App::begin()
            .store(StoreConfig::new(spy_a).shards(shards))
            .open()
            .await
            .unwrap();
        let accounts_a = open_a
            .durable_state(
                DurableStateHosting::<Loop2AccountState>::new().cluster_sharded(lease.clone()),
            )
            .await
            .unwrap();
        let ledgers_a = open_a
            .entity(
                Loop2Ledger
                    .family(protocol_name("spy-ledgers"))
                    .cluster_sharded(lease.clone()),
            )
            .await
            .unwrap();
        let app_a = open_a.ready().await.unwrap();

        let key = Loop2AccountKey {
            shard_seed: 1,
            account: 1,
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while accounts_a.get(key).read_linearizable().await.is_err() {
            assert!(Instant::now() < deadline);
            sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            accounts_a.get(key).ask(CreditBalance(100)).await.unwrap(),
            100
        );
        assert_eq!(
            ledgers_a.get("L1").handle(PostDelta(50)).await.unwrap(),
            Decision::Changed(Loop2LedgerTotal(50))
        );

        let gets_before = counters_a.lease_gets.load(Ordering::Acquire);
        let scans_before = counters_a.lease_scans.load(Ordering::Acquire);

        for _ in 0..50 {
            let val = accounts_a.get(key).read_linearizable().await.unwrap();
            assert_eq!(val, Some(Arc::new(Loop2AccountState { balance: 100 })));
        }
        let gets_inside = counters_a.lease_gets.load(Ordering::Acquire);
        let scans_inside = counters_a.lease_scans.load(Ordering::Acquire);
        assert_eq!(
            gets_inside, gets_before,
            "ShardGuard::confirm performed {gets_inside} vs {gets_before} get_entry calls inside safe lease window!"
        );
        assert_eq!(
            scans_inside, scans_before,
            "ShardGuard::confirm performed {scans_inside} vs {scans_before} scan_entries calls inside safe lease window!"
        );

        clock.advance_ms(25_000);
        let mut open_b = App::begin()
            .store(StoreConfig::new(shared).shards(shards))
            .open()
            .await
            .unwrap();
        let accounts_b = open_b
            .durable_state(
                DurableStateHosting::<Loop2AccountState>::new().cluster_sharded(lease.clone()),
            )
            .await
            .unwrap();
        let ledgers_b = open_b
            .entity(
                Loop2Ledger
                    .family(protocol_name("spy-ledgers"))
                    .cluster_sharded(lease),
            )
            .await
            .unwrap();
        let app_b = open_b.ready().await.unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while accounts_b.get(key).read_linearizable().await.is_err() {
            assert!(Instant::now() < deadline);
            sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            accounts_b.get(key).ask(CreditBalance(150)).await.unwrap(),
            250
        );
        assert_eq!(
            ledgers_b.get("L1").state().await.unwrap(),
            Loop2LedgerTotal(50)
        );

        let stale_read = accounts_a.get(key).read_linearizable().await;
        let gets_after_jump = counters_a.lease_gets.load(Ordering::Acquire);
        assert!(
            gets_after_jump > gets_inside,
            "store-clock jump must force ShardGuard::confirm fallback get_entry on fence row"
        );
        assert!(
            stale_read.is_err(),
            "Node A served stale linearizable read after store-clock jump & Node B takeover: {stale_read:?}"
        );

        let stale_agg_append = ledgers_a.get("L1").handle(PostDelta(999)).await;
        assert!(
            stale_agg_append.is_err(),
            "stale Node A appended to sharded aggregate after Node B takeover: {stale_agg_append:?}"
        );
        assert_eq!(
            ledgers_b.get("L1").state().await.unwrap(),
            Loop2LedgerTotal(50)
        );

        app_b.shutdown().await.unwrap();
        app_a.shutdown().await.unwrap();
    }))
    .await;
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn loop2_pass1b_shard_worker_3_chunk_partial_claim_and_handoff_release_retry() {
    run_bounded(Box::pin(async {
        let clock = Arc::new(ManualClock::new(1_000_000));
        let ticks: Arc<ManualClock> = Arc::clone(&clock);
        let shared = InMemoryStore::new().with_clock(ticks).into_store();
        let (spy_a, counters_a) =
            CountingSpyStore::wrap_with_lock_budget(shared.clone(), NonZeroUsize::new(32).unwrap());
        *counters_a.fail_chunk_index.lock() = Some(2);

        let shards = ShardCount::new(NonZeroU16::new(40).unwrap());
        let lease = ShardLeaseConfig::standard()
            .lease(Duration::from_secs(6), Duration::from_millis(900))
            .unwrap()
            .acquisition_patience(Duration::from_millis(250));

        let mut open_a = App::begin()
            .store(StoreConfig::new(spy_a).shards(shards))
            .open()
            .await
            .unwrap();
        let accounts_a = open_a
            .durable_state(
                DurableStateHosting::<Loop2AccountState>::new().cluster_sharded(lease.clone()),
            )
            .await
            .unwrap();
        let app_a = open_a.ready().await.unwrap();

        let claim_deadline_a = Instant::now() + Duration::from_secs(10);
        for target_shard in [0_u16, 20, 39] {
            let key = (0_u16..2_000)
                .find(|s| reference_shard(&s.to_be_bytes(), 40) == target_shard)
                .map(|shard_seed| Loop2AccountKey {
                    shard_seed,
                    account: 1,
                })
                .unwrap();
            loop {
                match accounts_a.get(key).read_linearizable().await {
                    Ok(val) => {
                        assert_eq!(val, None);
                        break;
                    }
                    Err(_) if Instant::now() < claim_deadline_a => {
                        sleep(Duration::from_millis(25)).await;
                    }
                    Err(err) => panic!(
                        "shard {target_shard} remained unserved after 3-chunk partial claim recovery: {err:?}"
                    ),
                }
            }
        }

        counters_a.fail_next_release.store(true, Ordering::Release);
        let mut open_b = App::begin()
            .store(StoreConfig::new(shared).shards(shards))
            .open()
            .await
            .unwrap();
        let accounts_b = open_b
            .durable_state(DurableStateHosting::<Loop2AccountState>::new().cluster_sharded(lease))
            .await
            .unwrap();
        let app_b = open_b.ready().await.unwrap();

        let handoff_deadline = Instant::now() + Duration::from_secs(10);
        for target_shard in [0_u16, 7, 19, 31, 39] {
            let key = (0_u16..2_000)
                .find(|s| reference_shard(&s.to_be_bytes(), 40) == target_shard)
                .map(|shard_seed| Loop2AccountKey {
                    shard_seed,
                    account: 1,
                })
                .unwrap();
            loop {
                let served = matches!(accounts_a.get(key).read_linearizable().await, Ok(None))
                    || matches!(accounts_b.get(key).read_linearizable().await, Ok(None));
                if served {
                    break;
                }
                assert!(
                    Instant::now() < handoff_deadline,
                    "shard {target_shard} stranded unserved after transient hand_off release failure!"
                );
                sleep(Duration::from_millis(40)).await;
            }
        }

        app_b.shutdown().await.unwrap();
        app_a.shutdown().await.unwrap();
    }))
    .await;
}

// --- Pass 1C: `SupervisorGroup` Stale-Sibling Refusal, `try_tell` Full, Causal `restarts` ---

#[derive(Clone)]
struct CohortSibling {
    generation: u64,
    hold_entered: Arc<Notify>,
    hold_release: Arc<Notify>,
    pokes: Arc<AtomicU64>,
}

#[bombay::actor]
impl CohortSibling {
    const fn generation(&self) -> u64 {
        self.generation
    }

    fn poke(&mut self) {
        self.pokes.fetch_add(1, Ordering::AcqRel);
    }

    async fn hold_turn(&self) -> u64 {
        let mut waiter = Box::pin(self.hold_release.notified());
        waiter.as_mut().enable();
        self.hold_entered.notify_waiters();
        waiter.await;
        self.generation
    }
}

#[derive(Clone)]
struct CohortTrigger {
    generation: u64,
    sibling: ActorRef<CohortSibling>,
}

#[bombay::actor]
impl CohortTrigger {
    const fn generation(&self) -> u64 {
        self.generation
    }

    fn crash_now(&mut self) -> u64 {
        panic!("deliberate CohortTrigger crash at gen {}", self.generation);
    }

    async fn ask_sibling_generation(&self) -> Result<u64, String> {
        self.sibling
            .generation()
            .await
            .map_err(|err| format!("{err:?}"))
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum CohortPolicy {
    OneForAll,
    RestForOne,
}

type SiblingCall = <CohortSibling as MethodCalls>::Call;

#[bombay::test(multi_thread, worker_threads = 2)]
async fn loop2_pass1c_supervisor_group_stale_sibling_refusal_try_tell_full_and_causal_restarts() {
    run_bounded(Box::pin(async {
        for policy in [CohortPolicy::OneForAll, CohortPolicy::RestForOne] {
            let trig_gen = Arc::new(AtomicU64::new(0));
            let sib_gen = Arc::new(AtomicU64::new(0));
            let hold_entered = Arc::new(Notify::new());
            let hold_release = Arc::new(Notify::new());
            let pokes = Arc::new(AtomicU64::new(0));

            let tg = Arc::clone(&trig_gen);
            let sg = Arc::clone(&sib_gen);
            let he = Arc::clone(&hold_entered);
            let hr = Arc::clone(&hold_release);
            let pk = Arc::clone(&pokes);

            let base = match policy {
                CohortPolicy::OneForAll => SupervisorGroup::one_for_all(),
                CohortPolicy::RestForOne => SupervisorGroup::rest_for_one(),
            };
            let spec = base
                .actor_with(move |ctx| CohortTrigger {
                    generation: tg.fetch_add(1, Ordering::AcqRel) + 1,
                    sibling: ctx.actor::<CohortSibling, _>(),
                })
                .actor_factory(move || CohortSibling {
                    generation: sg.fetch_add(1, Ordering::AcqRel) + 1,
                    hold_entered: Arc::clone(&he),
                    hold_release: Arc::clone(&hr),
                    pokes: Arc::clone(&pk),
                });

            let mut open = App::begin().open().await.unwrap();
            let group = open.supervisor(spec).await.unwrap();
            let running = open.ready().await.unwrap();

            let trigger = group.actor::<CohortTrigger, _>();
            let sibling = group.actor::<CohortSibling, _>();
            assert_eq!(trigger.generation().await.unwrap(), 1);
            assert_eq!(sibling.generation().await.unwrap(), 1);

            let mut entered_wait = Box::pin(hold_entered.notified());
            entered_wait.as_mut().enable();
            let sib_hold = sibling.clone();
            let hold_task = tokio::spawn(async move { sib_hold.hold_turn().await });
            entered_wait.await;

            let crash_res = trigger.crash_now().await;
            assert!(matches!(crash_res, Err(LocalCallError::Unanswered)));

            let gen2 = loop {
                if let Ok(g) = trigger.generation().await {
                    break g;
                }
                yield_now().await;
            };
            assert_eq!(gen2, 2);

            let snap_during = running.supervision_tree();
            assert!(
                snap_during.nodes[0].restarts >= 1,
                "causal restarts visibility violated: replacement gen 2 answered while restarts == {}",
                snap_during.nodes[0].restarts
            );

            let stale_probe = trigger.ask_sibling_generation().await.unwrap();
            assert!(
                stale_probe.is_err(),
                "CohortTrigger gen 2 reached stale CohortSibling gen 1 during turnover: {stale_probe:?}"
            );

            let try_tell_res = calls::try_tell(&sibling).poke();
            assert!(
                matches!(try_tell_res, Err(LocalTrySendError::Full(()))),
                "calls::try_tell during cohort turnover must return Full backpressure, got {try_tell_res:?}"
            );

            hold_release.notify_waiters();
            drop(hold_task.await);
            let sib_gen2 = loop {
                if let Ok(g) = sibling.generation().await
                    && g == 2
                {
                    break g;
                }
                yield_now().await;
            };
            assert_eq!(sib_gen2, 2);
            assert_eq!(running.supervision_tree().nodes[0].restarts, 2);
            assert_eq!(pokes.load(Ordering::Acquire), 0);

            // Deliberate supervised crash makes shutdown report `FailuresFound` (`Unclean`).
            assert!(running.shutdown().await.is_err());
        }
    }))
    .await;
}

/// `[LOOP2-BUG-2]` (`crates/bombay/src/application/supervisor_group/roster.rs:210-214` vs
/// `crates/bombay/src/application/actor.rs:556-579`):
/// `LocalClient::send` (`calls::local(&member).send(msg).await`) documents that `Ok(())` proves
/// mailbox admission while any failure to receive returns `Err(LocalCallError::...)`.
/// Yet `PeerRoute::submit` (`roster.rs:210-214`) checks `if self.signs.admit(All::ROLE).is_err()`,
/// increments `unavailable_rejections`, **drops `call` without sending it to `self.proxy`**, and
/// returns **`Ok(())`**, causing `LocalClient::send` to falsely return `Ok(())` while silently
/// destroying fire-and-forget messages during `SupervisorGroup` recovery!
#[bombay::test(multi_thread, worker_threads = 2)]
async fn red_witness_loop2_supervisor_group_local_send_lies_ok_when_recovering_drops_message() {
    run_bounded(Box::pin(async {
        let trig_gen = Arc::new(AtomicU64::new(0));
        let sib_gen = Arc::new(AtomicU64::new(0));
        let hold_entered = Arc::new(Notify::new());
        let hold_release = Arc::new(Notify::new());
        let pokes = Arc::new(AtomicU64::new(0));

        let tg = Arc::clone(&trig_gen);
        let sg = Arc::clone(&sib_gen);
        let he = Arc::clone(&hold_entered);
        let hr = Arc::clone(&hold_release);
        let pk = Arc::clone(&pokes);

        let mut open = App::begin()
            .mailbox_capacity(MailboxCapacity::new(64).unwrap())
            .open()
            .await
            .unwrap();
        let group = open
            .supervisor(
                SupervisorGroup::one_for_all()
                    .actor_with(move |ctx| CohortTrigger {
                        generation: tg.fetch_add(1, Ordering::AcqRel) + 1,
                        sibling: ctx.actor::<CohortSibling, _>(),
                    })
                    .actor_factory(move || CohortSibling {
                        generation: sg.fetch_add(1, Ordering::AcqRel) + 1,
                        hold_entered: Arc::clone(&he),
                        hold_release: Arc::clone(&hr),
                        pokes: Arc::clone(&pk),
                    }),
            )
            .await
            .unwrap();
        let running = open.ready().await.unwrap();

        let trigger = group.actor::<CohortTrigger, _>();
        let sibling = group.actor::<CohortSibling, _>();

        let mut entered_wait = Box::pin(hold_entered.notified());
        entered_wait.as_mut().enable();
        let sib_hold = sibling.clone();
        let hold_task = tokio::spawn(async move { sib_hold.hold_turn().await });
        entered_wait.await;

        drop(trigger.crash_now().await);
        while !matches!(trigger.generation().await, Ok(2)) {
            yield_now().await;
        }

        assert!(matches!(
            calls::try_tell(&sibling).poke(),
            Err(LocalTrySendError::Full(()))
        ));

        let send_outcome = calls::local(&sibling)
            .send(SiblingCall::poke(CallReply::detached()))
            .await;

        hold_release.notify_waiters();
        drop(hold_task.await);
        while !matches!(sibling.generation().await, Ok(2)) {
            yield_now().await;
        }
        sleep(Duration::from_millis(25)).await;
        let delivered = pokes.load(Ordering::Acquire);
        drop(running.shutdown().await);

        assert!(
            send_outcome.is_err() || delivered == 1,
            "LOOP2-BUG-2 SILENT MESSAGE LOSS: PeerRoute::submit dropped message during SupervisorGroup recovery (`delivered == {delivered}`) yet returned `send_outcome == {send_outcome:?}`!"
        );
    }))
    .await;
}

// --- Pass 1B Re-Attacks: `Saga` Multi-Rollback Reclaim, `TableProjection` Downgrade Guard, `VirtualActors` ---

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
struct Loop2SagaState {
    processed: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, DomainEvent)]
enum Loop2SagaEvent {
    Counted(i64),
}

impl AggregateState for Loop2SagaState {
    type Event = Loop2SagaEvent;

    fn initial() -> Self {
        Self::default()
    }

    fn apply(self, _: &Loop2SagaEvent) -> Self {
        Self {
            processed: self.processed + 1,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Loop2SagaJob(i64);

impl Message for Loop2SagaJob {}

#[mnesis::aggregate(state = Loop2SagaState, error = Infallible, id = String)]
struct Loop2Saga;

impl Saga for Loop2Saga {
    type CorrelationKey = String;
    type Command = Loop2SagaJob;

    fn intent_for(event: &Loop2SagaEvent) -> Option<Loop2SagaJob> {
        let Loop2SagaEvent::Counted(v) = *event;
        Some(Loop2SagaJob(v))
    }
}

impl React<Loop2LedgerEvent> for Loop2Saga {
    fn correlate(_: &Loop2LedgerEvent) -> Option<String> {
        Some("global".to_owned())
    }

    fn react(
        _: &Loop2SagaState,
        event: &Loop2LedgerEvent,
    ) -> Result<Option<Events<Loop2SagaEvent>>, Infallible> {
        let Loop2LedgerEvent::Added(v) = *event;
        Ok(Some(Events::new(Loop2SagaEvent::Counted(v))))
    }
}

struct Loop2SagaQueue;

impl JobQueueSchema for Loop2SagaQueue {
    const NAME: &'static str = "loop2_saga_out";
    type Payload = Loop2SagaJob;
}

#[derive(Clone)]
struct CountingSagaWorker {
    ran: Arc<AtomicU64>,
}

impl JobWorker<Loop2SagaQueue> for CountingSagaWorker {
    type Error = Infallible;

    fn run(
        &self,
        _: JobAttempt<Loop2SagaJob>,
    ) -> impl Future<Output = Result<JobOutcome, Infallible>> {
        self.ran.fetch_add(1, Ordering::AcqRel);
        ready(Ok(JobOutcome::Done))
    }
}

#[derive(Debug, thiserror::Error)]
#[error("deliberate startup failure")]
struct AbortStartup;

struct RefusingInitActor;

#[bombay::actor(message = behavior::Never, error = AbortStartup)]
impl RefusingInitActor {
    fn init(&mut self) -> behavior::BehaviorActed<Self> {
        Err(AbortStartup)
    }
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn loop2_pass1b_saga_multi_supersede_rollback_reclaim_and_live_takeover() {
    run_bounded(Box::pin(async {
        let shared = Store::new(InMemoryStore::new());
        let timings = JobTimings::standard(Duration::from_secs(30)).unwrap();
        let ran_jobs = Arc::new(AtomicU64::new(0));

        let mut open_a = App::begin().store(shared.clone()).open().await.unwrap();
        let ledgers_a = open_a
            .entity(Loop2Ledger.family(protocol_name("saga-src")))
            .await
            .unwrap();
        let saga_a = open_a
            .saga(
                SagaHosting::new(Loop2Saga, protocol_name("loop2-saga"))
                    .on_queue(
                        JobQueueHosting::new(
                            CountingSagaWorker {
                                ran: Arc::clone(&ran_jobs),
                            },
                            timings,
                        )
                        .intake_start(IntakeStart::Beginning),
                    )
                    .react_from_family::<Loop2LedgerEvent, 0>(protocol_name("saga-src")),
            )
            .await
            .unwrap();
        let app_a = open_a.ready().await.unwrap();

        ledgers_a.get("e1").handle(PostDelta(10)).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(4);
        while saga_a.processed_count() < 1 || ran_jobs.load(Ordering::Acquire) < 1 {
            assert!(Instant::now() < deadline);
            sleep(Duration::from_millis(10)).await;
        }

        for round in 2_u64..=3 {
            let mut open_fail = App::begin().store(shared.clone()).open().await.unwrap();
            let _saga_fail = open_fail
                .saga(
                    SagaHosting::new(Loop2Saga, protocol_name("loop2-saga"))
                        .on_queue(
                            JobQueueHosting::new(
                                CountingSagaWorker {
                                    ran: Arc::clone(&ran_jobs),
                                },
                                timings,
                            )
                            .intake_start(IntakeStart::Beginning),
                        )
                        .react_from_family::<Loop2LedgerEvent, 0>(protocol_name("saga-src")),
                )
                .await
                .unwrap();
            assert!(
                open_fail
                    .actor(RefusingInitActor.stop_on_shutdown())
                    .await
                    .is_err()
            );

            ledgers_a.get("e1").handle(PostDelta(10)).await.unwrap();
            let wait_reclaim = Instant::now() + Duration::from_secs(4);
            while saga_a.processed_count() < round || ran_jobs.load(Ordering::Acquire) < round {
                assert!(
                    Instant::now() < wait_reclaim,
                    "Replica A failed to reclaim saga cursor on rollback round {round}"
                );
                sleep(Duration::from_millis(15)).await;
            }
        }

        let mut open_d = App::begin().store(shared).open().await.unwrap();
        let saga_d = open_d
            .saga(
                SagaHosting::new(Loop2Saga, protocol_name("loop2-saga"))
                    .on_queue(
                        JobQueueHosting::new(
                            CountingSagaWorker {
                                ran: Arc::clone(&ran_jobs),
                            },
                            timings,
                        )
                        .intake_start(IntakeStart::Beginning),
                    )
                    .react_from_family::<Loop2LedgerEvent, 0>(protocol_name("saga-src")),
            )
            .await
            .unwrap();
        let app_d = open_d.ready().await.unwrap();

        ledgers_a.get("e1").handle(PostDelta(10)).await.unwrap();
        let wait_d = Instant::now() + Duration::from_secs(4);
        while saga_a.processed_count() + saga_d.processed_count() < 4
            || ran_jobs.load(Ordering::Acquire) < 4
        {
            assert!(Instant::now() < wait_d);
            sleep(Duration::from_millis(15)).await;
        }

        assert_eq!(ran_jobs.load(Ordering::Acquire), 4);
        app_d.shutdown().await.unwrap();
        app_a.shutdown().await.unwrap();
    }))
    .await;
}

struct Loop2ProjTable;

impl StateTableSchema for Loop2ProjTable {
    const NAME: &'static str = "loop2_proj_summary";
}

struct TaggedProjector {
    version_tag: u8,
}

impl TableProjector for TaggedProjector {
    type Event = Loop2LedgerEvent;
    type Tables = Loop2ProjTable;
    type Error = Infallible;

    async fn plan_batch(
        &self,
        tables: &ProjectionTables<'_, Loop2ProjTable>,
        batch: &[ProjectedEvent<Loop2LedgerEvent>],
    ) -> Result<TableChangeset<Loop2ProjTable>, Infallible> {
        let mut changes = TableChangeset::new();
        let row_key = TableKey::try_from_slice(b"total").unwrap();
        let existing = tables.get::<Loop2ProjTable, _>(&row_key).await.unwrap();
        let prev = existing
            .as_ref()
            .and_then(|e| e.value.get(1..9))
            .map_or(0_i64, |b| i64::from_be_bytes(b.try_into().unwrap()));
        let delta: i64 = batch
            .iter()
            .map(|ev| match ev.event {
                Loop2LedgerEvent::Added(v) => v,
            })
            .sum();
        let mut encoded = [0_u8; 9];
        encoded[0] = self.version_tag;
        encoded[1..].copy_from_slice(&(prev + delta).to_be_bytes());
        changes
            .on::<Loop2ProjTable, _>()
            .put(row_key, Bytes::copy_from_slice(&encoded), None);
        Ok(changes)
    }
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn loop2_pass1b_table_projection_cluster_lease_rolling_upgrade_and_downgrade_guard() {
    run_bounded(Box::pin(async {
        let clock = Arc::new(ManualClock::new(1_000_000));
        let ticks: Arc<ManualClock> = Arc::clone(&clock);
        let raw_shared = InMemoryStore::new().with_clock(ticks).into_store();
        let (shared, proj_spy) = CountingSpyStore::wrap(raw_shared.clone());
        let row_key = TableKey::try_from_slice(b"total").unwrap();

        let mut open_v1 = App::begin().store(shared.clone()).open().await.unwrap();
        let ledgers = open_v1.entity(Loop2Ledger).await.unwrap();
        let proj_v1 = open_v1
            .table_projection(
                TableProjectionHosting::new(
                    protocol_name("loop2-rolling"),
                    TableProjectionOwner::ClusterLease {
                        lease_ttl: Duration::from_secs(2),
                    },
                    TaggedProjector { version_tag: 1 },
                )
                .schema_version(NonZeroU32::new(1).unwrap())
                .on_schema_mismatch(ProjectionSchemaPolicy::FailClosed),
            )
            .await
            .unwrap();
        let app_v1 = open_v1.ready().await.unwrap();

        ledgers.get("x").handle(PostDelta(30)).await.unwrap();
        proj_v1
            .follower()
            .catch_up(Duration::from_secs(4))
            .await
            .unwrap();

        let mut open_v2 = App::begin().store(shared.clone()).open().await.unwrap();
        let ledgers_v2 = open_v2.entity(Loop2Ledger).await.unwrap();
        let proj_v2 = open_v2
            .table_projection(
                TableProjectionHosting::new(
                    protocol_name("loop2-rolling"),
                    TableProjectionOwner::ClusterLease {
                        lease_ttl: Duration::from_secs(2),
                    },
                    TaggedProjector { version_tag: 2 },
                )
                .schema_version(NonZeroU32::new(2).unwrap())
                .on_schema_mismatch(ProjectionSchemaPolicy::RebuildOnMismatch),
            )
            .await
            .unwrap();
        assert_eq!(proj_v2.follower().status(), ProjectionStatus::Standby);
        let app_v2 = open_v2.ready().await.unwrap();

        app_v1.shutdown().await.unwrap();
        clock.advance_ms(3_000);
        ledgers_v2.get("x").handle(PostDelta(45)).await.unwrap();
        proj_v2
            .follower()
            .catch_up(Duration::from_secs(5))
            .await
            .unwrap();

        let v2_entry = proj_v2
            .table::<Loop2ProjTable, _>()
            .get(&row_key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(v2_entry.value[0], 2);
        assert_eq!(
            i64::from_be_bytes(v2_entry.value[1..9].try_into().unwrap()),
            75
        );

        app_v2.shutdown().await.unwrap();
        clock.advance_ms(3_000);

        let mut open_stale_v1 = App::begin().store(shared.clone()).open().await.unwrap();
        let stale_res = open_stale_v1
            .table_projection(
                TableProjectionHosting::new(
                    protocol_name("loop2-rolling"),
                    TableProjectionOwner::ClusterLease {
                        lease_ttl: Duration::from_secs(2),
                    },
                    TaggedProjector { version_tag: 1 },
                )
                .schema_version(NonZeroU32::new(1).unwrap())
                .on_schema_mismatch(ProjectionSchemaPolicy::RebuildOnMismatch),
            )
            .await;
        if let Ok(stale_proj) = stale_res {
            let stale_app = open_stale_v1.ready().await.unwrap();
            drop(
                stale_proj
                    .follower()
                    .catch_up(Duration::from_millis(250))
                    .await,
            );
            stale_app.shutdown().await.unwrap();
        } else {
            open_stale_v1.shutdown().await.unwrap();
        }

        let proj_table_stream = proj_spy
            .captured_table(Loop2ProjTable::NAME)
            .expect("projected table stream recorded");
        let preserved = raw_shared
            .raw()
            .get_entry(&proj_table_stream, &row_key)
            .await
            .unwrap()
            .expect("v2 projected row must remain intact");
        assert_eq!(
            preserved.value[0], 2,
            "stale v1 pod downgraded/wiped v2 projected table!"
        );
        assert_eq!(
            i64::from_be_bytes(preserved.value[1..9].try_into().unwrap()),
            75
        );
    }))
    .await;
}

#[derive(Default)]
struct StormVirtualActor {
    activations: u64,
}

#[bombay::actor]
impl StormVirtualActor {
    const fn step(&mut self) -> u64 {
        self.activations += 1;
        self.activations
    }
}

#[bombay::test(multi_thread, worker_threads = 4)]
async fn loop2_pass1b_virtual_actors_concurrent_passivate_storm_and_hydrate_panic_recovery() {
    run_bounded(Box::pin(async {
        let remaining_panics = Arc::new(AtomicUsize::new(3));
        let panic_counter = Arc::clone(&remaining_panics);

        let mut open = App::begin().open().await.unwrap();
        let virtuals = open
            .actor(VirtualActorsSpec::<StormVirtualActor, u64, _>::with_factory(
                VirtualActorPolicy::standard(),
                move |key: &u64| {
                    if *key == 404 {
                        let prev = panic_counter.load(Ordering::Acquire);
                        if prev > 0
                            && panic_counter
                                .compare_exchange(
                                    prev,
                                    prev - 1,
                                    Ordering::AcqRel,
                                    Ordering::Acquire,
                                )
                                .is_ok()
                        {
                            panic!("transient factory hydration panic");
                        }
                    }
                    StormVirtualActor::default()
                },
            ))
            .await
            .unwrap();
        let running = open.ready().await.unwrap();

        let flaky_ref = virtuals.for_key(&404);
        for _ in 0..3 {
            let panicked_call = flaky_ref.step().await;
            assert!(panicked_call.is_err());
        }
        assert_eq!(flaky_ref.step().await.unwrap(), 1);
        assert_eq!(flaky_ref.step().await.unwrap(), 2);

        let saw_closed = Arc::new(AtomicBool::new(false));
        let mut workers = Vec::with_capacity(9);
        for _ in 0..8 {
            let handle = virtuals.for_key(&7);
            let bad = Arc::clone(&saw_closed);
            workers.push(tokio::spawn(async move {
                for _ in 0..40 {
                    match handle.step().await {
                        Ok(_) | Err(LocalCallError::Unanswered | LocalCallError::Unread) => {}
                        Err(LocalCallError::Closed) => {
                            bad.store(true, Ordering::Release);
                            break;
                        }
                        Err(other) => panic!("unexpected VirtualActor error: {other:?}"),
                    }
                    yield_now().await;
                }
            }));
        }
        let v_pass = virtuals.clone();
        workers.push(tokio::spawn(async move {
            for _ in 0..60 {
                drop(v_pass.passivate(&7));
                yield_now().await;
            }
        }));
        drop(join_all(workers).await);

        let post_storm = virtuals.for_key(&7).step().await;
        assert!(post_storm.is_ok(), "post-storm call failed: {post_storm:?}");
        // Deliberate factory panics on key 404 record `FailuresFound` in the retirement report.
        drop(running.shutdown().await);

        assert!(
            !saw_closed.load(Ordering::Acquire),
            "concurrent passivate storm surfaced terminal LocalCallError::Closed on live VirtualActors!"
        );
    }))
    .await;
}

// =============================================================================
// 6. Pass 1B Reaping Churn (`F1-1` / `F1-6`) & Cycle B Diff Mutant Killers
// =============================================================================

struct DropTokenMsg(Reply<u64>);

#[derive(Default)]
struct RawReplyDropActor;

#[bombay::actor]
impl RawReplyDropActor {
    fn receive(&mut self, msg: DropTokenMsg) -> BehaviorActed<Self> {
        drop(msg.0);
        Ok(Actions::cont())
    }
}

#[derive(Default)]
struct ReplyDropProbeActor {
    calls: u64,
}

#[bombay::actor]
impl ReplyDropProbeActor {
    fn answer_or_crash(&mut self, crash_now: u64) -> u64 {
        self.calls += 1;
        assert!(crash_now == 0, "deliberate Reply<u64> unwind drop");
        self.calls
    }
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn loop2_pass1b_entity_task_group_and_child_reaping_churn_preserves_panic_evidence() {
    run_bounded(Box::pin(async {
        // Part A (`local/reply.rs:74:9` mutant killer):
        // 1. Direct `Reply<u64>` (`correlate_call`) dropped inside a live message-driven actor
        //    without `.respond(...)` or `.decline()` MUST wake `LocalClient::call` with
        //    `Err(LocalCallError::Unanswered)` via `<impl Drop for Reply<Value>>::drop`!
        let mut open_raw = App::begin().open().await.unwrap();
        let raw_drop_addr = open_raw
            .actor(RawReplyDropActor.stop_on_shutdown())
            .await
            .unwrap();
        let app_raw = open_raw.ready().await.unwrap();
        let raw_dropped = timeout(
            Duration::from_secs(5),
            calls::local(&raw_drop_addr).call(DropTokenMsg),
        )
        .await
        .expect("dropped Reply<u64> must wake LocalClient::call via Drop for Reply");
        assert!(
            matches!(raw_dropped, Err(LocalCallError::Unanswered)),
            "dropped Reply<u64> must return LocalCallError::Unanswered, got {raw_dropped:?}"
        );
        app_raw.shutdown().await.unwrap();

        // 2. Method-level `CallReply<u64>` unwind drop:
        let mut open_reply = App::begin().open().await.unwrap();
        let probe_addr = open_reply
            .actor(ReplyDropProbeActor::default())
            .await
            .unwrap();
        let app_reply = open_reply.ready().await.unwrap();
        assert_eq!(probe_addr.answer_or_crash(0).await.unwrap(), 1);
        let dropped_reply = timeout(Duration::from_secs(5), probe_addr.answer_or_crash(1))
            .await
            .expect("dropped Reply<u64> must wake awaiting caller instead of hanging");
        assert!(
            matches!(dropped_reply, Err(LocalCallError::Unanswered)),
            "unwound Reply<u64> drop must surface LocalCallError::Unanswered, got {dropped_reply:?}"
        );
        assert!(matches!(
            app_reply.shutdown().await,
            Err(ShutdownError::Unclean { .. })
        ));

        // Part B (`EntityTaskGroup::reap` > `MIN_REAPED_RECORDS = 16` churn):
        // 1. Clean 36-activation/passivation churn reaps finished `Ok(())` tasks and shuts down `Ok(())`.
        let mut open_clean = App::begin().open().await.unwrap();
        let clean_virtuals = open_clean
            .actor(VirtualActorsSpec::<StormVirtualActor, u64, _>::with_factory(
                VirtualActorPolicy::standard(),
                |_k: &u64| StormVirtualActor::default(),
            ))
            .await
            .unwrap();
        let app_clean = open_clean.ready().await.unwrap();
        for k in 0_u64..36 {
            assert_eq!(clean_virtuals.for_key(&k).step().await.unwrap(), 1);
            assert!(clean_virtuals.passivate(&k).is_ok());
        }
        app_clean
            .shutdown()
            .await
            .expect("36 clean VirtualActors reap cycles must shut down cleanly");

        // 2. One early factory panic (`k == 0`) followed by 36 clean activation/passivation cycles
        //    forces repeated `EntityTaskGroup::reap` sweeps and MUST retain `EntityTaskRecord::Failed`!
        let fault_once = Arc::new(AtomicBool::new(true));
        let fault_flag = Arc::clone(&fault_once);
        let mut open_dirty = App::begin().open().await.unwrap();
        let dirty_virtuals = open_dirty
            .actor(VirtualActorsSpec::<StormVirtualActor, u64, _>::with_factory(
                VirtualActorPolicy::standard(),
                move |k: &u64| {
                    assert!(
                        !(*k == 0 && fault_flag.swap(false, Ordering::AcqRel)),
                        "early entity task failure before 36 reap sweeps"
                    );
                    StormVirtualActor::default()
                },
            ))
            .await
            .unwrap();
        let app_dirty = open_dirty.ready().await.unwrap();
        assert!(dirty_virtuals.for_key(&0).step().await.is_err());
        for k in 1_u64..=36 {
            assert_eq!(dirty_virtuals.for_key(&k).step().await.unwrap(), 1);
            assert!(dirty_virtuals.passivate(&k).is_ok());
        }
        let dirty_shutdown = app_dirty.shutdown().await;
        assert!(
            matches!(dirty_shutdown, Err(ShutdownError::Unclean { .. })),
            "EntityTaskGroup::reap lost early task failure across 36 reap cycles: {dirty_shutdown:?}"
        );
    }))
    .await;
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
struct Loop2ReceiptState {
    amount: i64,
}

impl DurableState for Loop2ReceiptState {
    const NAME: &'static str = "loop2_receipts";
    type Id = u16;
    type Error = Loop2DomainError;

    fn key(id: &Self::Id) -> TableKey {
        TableKey::try_from_slice(&id.to_be_bytes()).unwrap()
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
struct RecordReceipt(i64);

impl StateCommand<Loop2ReceiptState> for RecordReceipt {
    type Reply = i64;

    fn decide(
        self,
        current: Option<&Loop2ReceiptState>,
    ) -> Result<StateEffect<Loop2ReceiptState, i64>, Loop2DomainError> {
        let next = current.map_or(0, |s| s.amount) + self.0;
        Ok(StateEffect::persist(
            Loop2ReceiptState { amount: next },
            next,
        ))
    }
}

#[derive(Clone, Copy, Debug)]
struct InspectAccountBalance;

impl StateCommand<Loop2AccountState> for InspectAccountBalance {
    type Reply = Option<i64>;

    fn decide(
        self,
        current: Option<&Loop2AccountState>,
    ) -> Result<StateEffect<Loop2AccountState, Option<i64>>, Loop2DomainError> {
        Ok(StateEffect::keep(current.map(|s| s.balance)))
    }
}

#[derive(Clone, Copy, Debug)]
struct InspectReceiptAmount;

impl StateCommand<Loop2ReceiptState> for InspectReceiptAmount {
    type Reply = Option<i64>;

    fn decide(
        self,
        current: Option<&Loop2ReceiptState>,
    ) -> Result<StateEffect<Loop2ReceiptState, Option<i64>>, Loop2DomainError> {
        Ok(StateEffect::keep(current.map(|s| s.amount)))
    }
}

#[bombay::test(multi_thread, worker_threads = 4)]
async fn loop2_mutant_killers_tx_rows_committed_sharding_and_tls_display() {
    run_bounded(Box::pin(async {
        // 1. Domain formatting & `MeshAdmissionGrant::signed_bytes` field-sensitivity mutant killers
        //    (`tls_binding.rs:174, 367`, `shard_assignment.rs:29, 37`, `shard_hash.rs:58, 75`).
        assert_eq!(BindingScope::ClusterMember.to_string(), "cluster member");
        assert_eq!(BindingScope::ClusterRouter.to_string(), "cluster router");
        assert_eq!(BindingScope::FederatedPointToPoint.to_string(), "federated");
        assert_eq!(ShardCount::standard().to_string(), "256");
        assert_eq!(ShardCount::standard().shard(7).unwrap().to_string(), "7");
        let sample_member = MemberId::from_bytes([
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x10, 0x32, 0x54, 0x76, 0x98, 0xba,
            0xdc, 0xfe,
        ]);
        assert_eq!(
            sample_member.to_string(),
            "0123456789abcdef1032547698badcfe"
        );
        assert_eq!(
            format!("{sample_member:?}"),
            "MemberId(0123456789abcdef1032547698badcfe)"
        );

        let issuer_a = fresh_keri_principal();
        let issuer_b = fresh_keri_principal();
        let g_base = mint_grant(
            &issuer_a,
            &issuer_b.node,
            "orders",
            BindingScope::ClusterMember,
            99_000,
        );
        let g_scope = MeshAdmissionGrant {
            scope: BindingScope::ClusterRouter,
            ..g_base.clone()
        };
        let g_exp = MeshAdmissionGrant {
            expires_at_ms: 99_001,
            ..g_base.clone()
        };
        let sb_base = g_base.signed_bytes().unwrap();
        assert!(sb_base.starts_with(b"bombay.mesh.admission.v1\0"));
        assert_ne!(sb_base, g_scope.signed_bytes().unwrap());
        assert_ne!(sb_base, g_exp.signed_bytes().unwrap());

        // 2. All 10 `durable/transaction/rows.rs` mutant killers (`content`, `has_passed` `<=` vs `>`,
        //    `ReadOnlyRow` guard, `drop_expired`, `row.stored.is_some()` guard, and multi-entity
        //    multi-table `WorkspaceRows::committed` revision propagation).
        let manual =
            ManualPersistentClock::starting_at(PersistentTimestamp::from_unix_millis(80_000));
        let raw_store = Store::new(InMemoryStore::new());
        let (spy_store, spy_counters) = CountingSpyStore::wrap(raw_store);
        let mut open_tx = App::begin().store(spy_store).open().await.unwrap();
        let accounts = open_tx
            .durable_state(DurableStateHosting::<Loop2AccountState>::new().clock(manual.clock()))
            .await
            .unwrap();
        let receipts = open_tx
            .durable_state(DurableStateHosting::<Loop2ReceiptState>::new().clock(manual.clock()))
            .await
            .unwrap();
        let app_tx = open_tx.ready().await.unwrap();

        let id_ro = Loop2AccountKey {
            shard_seed: 0,
            account: 1,
        };
        let id_absent = Loop2AccountKey {
            shard_seed: 0,
            account: 2,
        };
        let id_live_1ms = Loop2AccountKey {
            shard_seed: 0,
            account: 3,
        };

        // `ReadOnlyRow` (`rows.rs:180:26`) + `stored == None` expired `put_until` (`0` mutations,
        // `rows.rs:239:46`) + `now + 1ms` live `put_until` (`rows.rs:99:18`, `111:59`):
        spy_counters
            .last_entity_mutations
            .store(99, Ordering::Release);
        app_tx
            .transaction()
            .read(&accounts, &id_ro)
            .write(&accounts, &id_absent)
            .run(|ws| -> Result<(), WorkspaceError> {
                let put_ro = ws.put(&accounts, &id_ro, &Loop2AccountState { balance: 1 });
                assert!(
                    matches!(put_ro, Err(WorkspaceError::ReadOnlyRow { .. })),
                    "read-only put must fail with ReadOnlyRow: {put_ro:?}"
                );
                let del_ro = ws.delete(&accounts, &id_ro);
                assert!(
                    matches!(del_ro, Err(WorkspaceError::ReadOnlyRow { .. })),
                    "read-only delete must fail with ReadOnlyRow: {del_ro:?}"
                );
                ws.put_until(
                    &accounts,
                    &id_absent,
                    &Loop2AccountState { balance: 77 },
                    PersistentTimestamp::from_unix_millis(80_000),
                )?;
                assert_eq!(ws.get(&accounts, &id_absent)?, None);
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(
            spy_counters.last_entity_mutations.load(Ordering::Acquire),
            0,
            "expired put_until on stored == None must emit 0 TableMutations (only ExpectedEntry::Absent)"
        );

        let committed_1ms = app_tx
            .transaction()
            .write(&accounts, &id_live_1ms)
            .run(|ws| -> Result<Option<Loop2AccountState>, WorkspaceError> {
                ws.put_until(
                    &accounts,
                    &id_live_1ms,
                    &Loop2AccountState { balance: 88 },
                    PersistentTimestamp::from_unix_millis(80_001),
                )?;
                ws.get(&accounts, &id_live_1ms)
            })
            .await
            .unwrap();
        assert_eq!(committed_1ms, Some(Loop2AccountState { balance: 88 }));
        assert_eq!(
            accounts
                .get(id_live_1ms)
                .ask(InspectAccountBalance)
                .await
                .unwrap(),
            Some(88)
        );

        // Multi-entity, multi-table `WorkspaceRows::committed` (`rows.rs:277, 278, 285`):
        // Resident `a_first < a_second` in `loop2_accounts` + resident `r_one` in `loop2_receipts`.
        let a_first = Loop2AccountKey {
            shard_seed: 0,
            account: 10,
        };
        let a_second = Loop2AccountKey {
            shard_seed: 0,
            account: 20,
        };
        let r_one = 0_u16;
        assert_eq!(accounts.get(a_first).ask(CreditBalance(10)).await.unwrap(), 10);
        assert_eq!(
            accounts.get(a_second).ask(CreditBalance(20)).await.unwrap(),
            20
        );
        assert_eq!(receipts.get(r_one).ask(RecordReceipt(30)).await.unwrap(), 30);

        app_tx
            .transaction()
            .write(&accounts, &a_first)
            .write(&accounts, &a_second)
            .write(&receipts, &r_one)
            .run(|ws| -> Result<(), WorkspaceError> {
                ws.put(&accounts, &a_first, &Loop2AccountState { balance: 110 })?;
                ws.put(&accounts, &a_second, &Loop2AccountState { balance: 220 })?;
                ws.put(&receipts, &r_one, &Loop2ReceiptState { amount: 330 })?;
                Ok(())
            })
            .await
            .unwrap();

        // `a_second` (last put in `loop2_accounts`) and `r_one` (last put in `loop2_receipts`)
        // received `CommittedRow::Known(Some(entry))`, so resident turns inspect & mutate with
        // ZERO `get_entry` store reads and ZERO `Superseded` conflicts!
        spy_counters.entity_gets.store(0, Ordering::Release);
        assert_eq!(
            accounts
                .get(a_second)
                .ask(InspectAccountBalance)
                .await
                .unwrap(),
            Some(220)
        );
        assert_eq!(
            receipts
                .get(r_one)
                .ask(InspectReceiptAmount)
                .await
                .unwrap(),
            Some(330)
        );
        assert_eq!(
            spy_counters.entity_gets.load(Ordering::Acquire),
            0,
            "last_put residents in each table must retain Known(Some(entry)) without store re-read"
        );
        assert_eq!(
            accounts.get(a_second).ask(CreditBalance(5)).await.unwrap(),
            225
        );
        assert_eq!(
            receipts.get(r_one).ask(RecordReceipt(5)).await.unwrap(),
            335
        );
        assert_eq!(spy_counters.entity_gets.load(Ordering::Acquire), 0);

        // `a_first` (non-last put in `loop2_accounts`) received `CommittedRow::RevisionUnknown`
        // (`EvictUncertain`), so it performs exactly 1 `get_entry` read to learn its real revision
        // and then commits `CreditBalance(5)` cleanly without `Superseded`!
        assert_eq!(
            accounts.get(a_first).ask(CreditBalance(5)).await.unwrap(),
            115
        );
        assert_eq!(
            spy_counters.entity_gets.load(Ordering::Acquire),
            1,
            "non-last_put resident must re-read once under RevisionUnknown instead of holding a wrong revision"
        );
        app_tx.shutdown().await.unwrap();

        // 3. `SeatPlan::leave` (`shard_assignment.rs:205:9`) + `settle` (`shard_assignment.rs:165:44`)
        //    on live `ShardWorker` with `ShardCount = 14` across 3 cluster members (`A, B, C`):
        //    `A` claims all 14 shards first; when `B` and `C` join, `A` must stabilize at **5**
        //    shards (`5 + 5 + 4 = 14`), whereas mutating `SeatPlan::leave` to `()` over-drains `A`
        //    from 6 down to **4** shards in Round 5!
        let count_14 = ShardCount::new(NonZeroU16::new(14).unwrap());
        let fast_lease = ShardLeaseConfig::standard()
            .lease(Duration::from_millis(600), Duration::from_millis(120))
            .unwrap()
            .acquisition_patience(Duration::from_millis(80));
        let store_14 = Store::new(InMemoryStore::new());
        let shard_keys_14: Vec<Loop2AccountKey> = (0_u16..14)
            .map(|target| {
                let shard_seed = (0_u16..2_000)
                    .find(|s| reference_shard(&s.to_be_bytes(), 14) == target)
                    .unwrap();
                Loop2AccountKey {
                    shard_seed,
                    account: target,
                }
            })
            .collect();

        let open_node_14 = |aid: &str| {
            let s = store_14.clone();
            let lease_cfg = fast_lease.clone();
            let node_aid: NodeAid = aid.parse().unwrap();
            async move {
                let mut open = App::begin()
                    .store(StoreConfig::new(s).shards(count_14))
                    .test_identity(SimulatedMeshIdentity::new(
                        node_aid,
                        deployment_id("rebalance14"),
                        listening_peer(),
                        SIM_SECRET,
                    ))
                    .open()
                    .await
                    .unwrap();
                let acc = open
                    .durable_state(
                        DurableStateHosting::<Loop2AccountState>::new().cluster_sharded(lease_cfg),
                    )
                    .await
                    .unwrap();
                let app = open.ready().await.unwrap();
                (app, acc)
            }
        };

        let (node_a, acc_a) =
            open_node_14("EBfdlu8R27Fbx-ehrqwImnK-8Cm79sqbAQ4MmvEAYqao").await;
        let claim_all_deadline = Instant::now() + Duration::from_secs(5);
        for key in &shard_keys_14 {
            while acc_a.get(*key).read_linearizable().await.is_err() {
                assert!(Instant::now() < claim_all_deadline);
                sleep(Duration::from_millis(10)).await;
            }
        }

        let (node_b, acc_b) =
            open_node_14("EKYLUMmNPZeEs77Zvclf0bSN5IN-mLfLpx2ySb-HDlk4").await;
        let (node_c, acc_c) =
            open_node_14("EA4SFtMfn4ZoWCKJQVJMeIWWmvGHJoz1Lwe0gHyHOJ8G").await;

        let count_owned = |acc: &bombay::durable::StateEntities<Loop2AccountState>| {
            let keys = shard_keys_14.clone();
            let handle = acc.clone();
            async move {
                let mut owned = 0_usize;
                for key in keys {
                    if handle.get(key).read_linearizable().await.is_ok() {
                        owned += 1;
                    }
                }
                owned
            }
        };

        let rebalance_deadline = Instant::now() + Duration::from_secs(8);
        let (owned_a, owned_b, owned_c) = loop {
            let oa = count_owned(&acc_a).await;
            let ob = count_owned(&acc_b).await;
            let oc = count_owned(&acc_c).await;
            if oa + ob + oc == 14 && ob >= 4 && oc >= 4 {
                // Allow one extra worker tick to confirm the distribution is at fixed point.
                sleep(Duration::from_millis(160)).await;
                let oa2 = count_owned(&acc_a).await;
                let ob2 = count_owned(&acc_b).await;
                let oc2 = count_owned(&acc_c).await;
                if (oa2, ob2, oc2) == (oa, ob, oc) {
                    break (oa2, ob2, oc2);
                }
            }
            assert!(
                Instant::now() < rebalance_deadline,
                "14-shard 3-node cluster did not converge: ({oa}, {ob}, {oc})"
            );
            sleep(Duration::from_millis(40)).await;
        };
        assert_eq!(
            owned_a, 5,
            "SeatPlan::leave regression: initial holder A must retain 5 of 14 shards, got ({owned_a}, {owned_b}, {owned_c})"
        );
        assert_eq!(owned_a + owned_b + owned_c, 14);

        // Shut down `node_b` and verify remaining 14 shards converge cleanly to `(7, 7)` on `(A, C)`:
        node_b.shutdown().await.unwrap();
        let leave_deadline = Instant::now() + Duration::from_secs(8);
        loop {
            let oa = count_owned(&acc_a).await;
            let oc = count_owned(&acc_c).await;
            if (oa, oc) == (7, 7) {
                break;
            }
            assert!(
                Instant::now() < leave_deadline,
                "remaining 2 nodes did not converge to (7, 7): ({oa}, {oc})"
            );
            sleep(Duration::from_millis(40)).await;
        }

        node_c.shutdown().await.unwrap();
        node_a.shutdown().await.unwrap();
    }))
    .await;
}

// =============================================================================
// R3 Council Surgical Defect-Inversion Regressions (`A1`, `A2`, `X1`, `X2`, `X3`, `B-F1`, `B-F5`)
// =============================================================================

struct RotatingKeriPrincipal {
    principal: PrincipalAid,
    stage0: KeyStage,
    stage1: KeyStage,
}

impl RotatingKeriPrincipal {
    fn establish() -> Self {
        let s0 = random_stage_key();
        let s1 = random_stage_key();
        let s2 = random_stage_key();

        let icp_event = InceptionBuilder::new()
            .keys(vec![s0.verkey])
            .next_keys(vec![s1.next_digest])
            .build()
            .unwrap();
        let identifier = icp_event.identifier().unwrap();
        let rot1_event = RotationBuilder::new()
            .prefix(identifier.clone())
            .prior_event_said(icp_event.said().clone())
            .keys(vec![s1.verkey])
            .prior_witnesses(Vec::new())
            .next_keys(vec![s2.next_digest])
            .build()
            .unwrap();

        let log_0 = frame_kel_event(&icp_event, &s0.key);
        let log_1 = [log_0.clone(), frame_kel_event(&rot1_event, &s1.key)].concat();
        let node = NodeAid::try_from(identifier).unwrap();
        Self {
            principal: PrincipalAid::from(node),
            stage0: KeyStage {
                key: s0.key,
                key_log: log_0.into(),
            },
            stage1: KeyStage {
                key: s1.key,
                key_log: log_1.into(),
            },
        }
    }

    fn mint_stage_grant(
        &self,
        stage: &KeyStage,
        holder: &NodeAid,
        domain: &str,
        scope: BindingScope,
        expires_at_ms: u64,
    ) -> MeshAdmissionGrant {
        let mut grant = MeshAdmissionGrant {
            issuer: self.principal.clone(),
            holder: holder.clone(),
            deployment: deployment_id(domain),
            scope,
            expires_at_ms,
            key_events: Some(stage.key_log.clone()),
            signature: Bytes::new(),
        };
        let signed = grant.signed_bytes().unwrap();
        grant.signature = stage.sign(&signed);
        grant
    }
}

#[bombay::test(multi_thread, worker_threads = 4)]
async fn r3_council_a2_x1_x2_bf5_scope_isolated_standing_refuses_router_escalation_and_retains_expiry()
 {
    run_bounded(Box::pin(async {
        let issuer = RotatingKeriPrincipal::establish();
        let host_p = fresh_keri_principal();
        let attacker_p = fresh_keri_principal();
        let dual_scope_p = fresh_keri_principal();
        let behind_dual_p = fresh_keri_principal();
        let short_member_p = fresh_keri_principal();
        let fresh_peer_p = fresh_keri_principal();

        // `host` enforces `AcdcIssuedBy(issuer)` and boots with a `stage1` (`sn = 1`) grant, so
        // `host`'s `LinkStanding` already knows `issuer` rotated past `stage0` (`sn = 0`).
        let host_grant = issuer.mint_stage_grant(
            &issuer.stage1,
            &host_p.node,
            "orders",
            BindingScope::ClusterMember,
            NEVER_EXPIRES_MS,
        );
        let host_node = host_p.node.clone();
        let mut host_open = App::begin()
            .test_identity(
                KeriMeshNode::new(
                    Arc::clone(&host_p),
                    "orders",
                    listening_peer()
                        .with_admission(MeshAdmission::AcdcIssuedBy(issuer.principal.clone())),
                )
                .with_grant(&host_grant),
            )
            .open()
            .await
            .unwrap();
        let local_vault = host_open
            .actor(Loop2Vault::default().expose())
            .await
            .unwrap();
        let host = host_open.ready().await.unwrap();
        let host_addr = first_locator(&host);

        // Connect a valid `stage1` router bridge (`bridge_router`) to `host` for sub-test (iii).
        let bridge_router_p = fresh_keri_principal();
        let bridge_router_grant = issuer.mint_stage_grant(
            &issuer.stage1,
            &bridge_router_p.node,
            "orders",
            BindingScope::ClusterRouter,
            NEVER_EXPIRES_MS,
        );
        let bridge_router = App::begin()
            .test_identity(
                KeriMeshNode::new(
                    Arc::clone(&bridge_router_p),
                    "orders",
                    spacious(Network::router(endpoints(LOOPBACK_EPHEMERAL)))
                        .with_upstream(endpoints(&host_addr)),
                )
                .with_grant(&bridge_router_grant),
            )
            .open()
            .await
            .unwrap()
            .ready()
            .await
            .unwrap();
        let bridge_router_addr = first_locator(&bridge_router);

        // (i) `A2` + `X1`: `attacker_p` first links as a valid `stage1` `ClusterMember`
        // (`member_until = Some(NEVER_EXPIRES_MS)`), then attempts a TLS 1.3 handshake claiming
        // `BindingScope::ClusterRouter` with a grant signed by rotated-out `issuer.stage0`!
        let attacker_member_grant = issuer.mint_stage_grant(
            &issuer.stage1,
            &attacker_p.node,
            "orders",
            BindingScope::ClusterMember,
            NEVER_EXPIRES_MS,
        );
        let attacker_member = App::begin()
            .test_identity(
                KeriMeshNode::new(
                    Arc::clone(&attacker_p),
                    "orders",
                    connecting_peer(&host_addr)
                        .with_admission(MeshAdmission::AcdcIssuedBy(issuer.principal.clone())),
                )
                .with_grant(&attacker_member_grant),
            )
            .open()
            .await
            .unwrap()
            .ready()
            .await
            .unwrap();
        assert_eq!(
            await_remote_vault(&attacker_member.remote::<Loop2Vault>(host_node.clone())).await,
            1
        );

        let probe_router_handshake = |grant: MeshAdmissionGrant| {
            let holder = Arc::clone(&attacker_p);
            let target_addr = host_addr.clone();
            async move {
                let now_ms = unix_now_ms();
                let carrier = RawEd25519Carrier::generate();
                let mut proof = TransportBindingProof {
                    node_aid: holder.node.clone(),
                    deployment: deployment_id("orders"),
                    runtime_id: runtime_session_id("rt-r3-router-probe"),
                    tls_spki_blake3: carrier.spki_blake3,
                    issued_at_ms: now_ms - 500,
                    expires_at_ms: now_ms + 60_000,
                    scope: BindingScope::ClusterRouter,
                    key_events: Some(holder.stage0.key_log.clone()),
                    admission_grant: Some(grant.encode().unwrap().into()),
                    signature: Bytes::new(),
                };
                proof.signature = holder.stage0.sign(&proof.signed_bytes().unwrap());
                let certified = carrier.certify(&proof, ExtensionCriticality::Critical);
                let provider = default_pq_tls13_provider();
                let client_cfg = Arc::new(
                    ClientConfig::builder_with_provider(Arc::clone(&provider))
                        .with_protocol_versions(&[&TLS13])
                        .unwrap()
                        .dangerous()
                        .with_custom_certificate_verifier(Arc::new(AcceptPeerServerCert {
                            provider,
                        }))
                        .with_client_cert_resolver(Arc::new(SingleCertAndKey::from(certified))),
                );
                let tcp = tokio::net::TcpStream::connect(&target_addr).await.unwrap();
                let connector = TlsConnector::from(client_cfg);
                let server_name = ServerName::try_from("localhost").unwrap();
                match connector.connect(server_name, tcp).await {
                    Ok(mut tls) => {
                        let mut probe = [0_u8; 1];
                        timeout(
                            Duration::from_secs(2),
                            tokio::io::AsyncReadExt::read(&mut tls, &mut probe),
                        )
                        .await
                        .is_err()
                    }
                    Err(_) => false,
                }
            }
        };

        let stale_stage0_router_grant = issuer.mint_stage_grant(
            &issuer.stage0,
            &attacker_p.node,
            "orders",
            BindingScope::ClusterRouter,
            NEVER_EXPIRES_MS,
        );
        assert!(
            !probe_router_handshake(stale_stage0_router_grant).await,
            "rotated-out issuer key signing ClusterRouter grant must be refused at TLS handshake!"
        );

        // (ii) `X2` + `A2`: Short `ClusterRouter` grant `R` + longer `ClusterMember` grant `T > R`
        // for the SAME `dual_scope_p` node MUST cut router relay privileges at `R` while keeping
        // `ClusterMember` calls alive until `T`!
        let now_dual = unix_now_ms();
        let r_expires_ms = now_dual + 5_000;
        let t_expires_ms = now_dual + 60_000;
        let short_router_grant = issuer.mint_stage_grant(
            &issuer.stage1,
            &dual_scope_p.node,
            "orders",
            BindingScope::ClusterRouter,
            r_expires_ms,
        );
        let long_member_grant = issuer.mint_stage_grant(
            &issuer.stage1,
            &dual_scope_p.node,
            "orders",
            BindingScope::ClusterMember,
            t_expires_ms,
        );
        let behind_dual_grant = issuer.mint_stage_grant(
            &issuer.stage1,
            &behind_dual_p.node,
            "orders",
            BindingScope::ClusterMember,
            NEVER_EXPIRES_MS,
        );

        let dual_router_app = App::begin()
            .test_identity(
                KeriMeshNode::new(
                    Arc::clone(&dual_scope_p),
                    "orders",
                    spacious(Network::router(endpoints(LOOPBACK_EPHEMERAL)))
                        .with_upstream(endpoints(&host_addr))
                        .with_admission(MeshAdmission::AcdcIssuedBy(issuer.principal.clone())),
                )
                .with_grant(&short_router_grant),
            )
            .open()
            .await
            .unwrap()
            .ready()
            .await
            .unwrap();
        let dual_router_addr = first_locator(&dual_router_app);

        let dual_member_app = App::begin()
            .test_identity(
                KeriMeshNode::new(
                    Arc::clone(&dual_scope_p),
                    "orders",
                    connecting_peer(&host_addr)
                        .with_admission(MeshAdmission::AcdcIssuedBy(issuer.principal.clone())),
                )
                .with_grant(&long_member_grant),
            )
            .open()
            .await
            .unwrap()
            .ready()
            .await
            .unwrap();

        let behind_dual_app = App::begin()
            .test_identity(
                KeriMeshNode::new(
                    Arc::clone(&behind_dual_p),
                    "orders",
                    spacious(Network::client(endpoints(&dual_router_addr)))
                        .with_admission(MeshAdmission::AcdcIssuedBy(issuer.principal.clone())),
                )
                .with_grant(&behind_dual_grant),
            )
            .open()
            .await
            .unwrap()
            .ready()
            .await
            .unwrap();

        // Both router-relayed and direct-member calls succeed before `R`.
        assert_eq!(
            await_remote_vault(&behind_dual_app.remote::<Loop2Vault>(host_node.clone())).await,
            2
        );
        assert_eq!(
            await_remote_vault(&dual_member_app.remote::<Loop2Vault>(host_node.clone())).await,
            3
        );

        while unix_now_ms() <= r_expires_ms + 80 {
            sleep(Duration::from_millis(40)).await;
        }
        assert!(unix_now_ms() + 10_000 < t_expires_ms);

        // Past `R` (while still long before `T`), `dual_router_app` can NO LONGER relay for
        // `behind_dual_app`, while `dual_member_app`'s own `ClusterMember` link still works!
        let relayed_after_r = behind_dual_app
            .remote::<Loop2Vault>(host_node.clone())
            .with_timeout(SHORT_TIMEOUT)
            .record()
            .await;
        assert!(
            matches!(
                relayed_after_r,
                Err(RemoteCallError::Uncertain(_) | RemoteCallError::Refused(_))
            ),
            "longer ClusterMember grant T > R extended ClusterRouter relay privileges past R: {relayed_after_r:?}"
        );
        assert_eq!(
            dual_member_app
                .remote::<Loop2Vault>(host_node.clone())
                .record()
                .await
                .unwrap(),
            4
        );

        // (iii) `B-F5`: `short_member_p` links directly to `host` with a short member grant `M`,
        // disconnects before/around expiry, ANOTHER fresh peer connects to `host` (calling
        // `standing.admit`), and `short_member_p` then calls `host` through `bridge_router` ->
        // MUST remain refused (`Some(false)` retained, NOT wiped to `None -> unwrap_or(true)`)!
        let m_expires_ms = unix_now_ms() + 5_000;
        let short_member_grant = issuer.mint_stage_grant(
            &issuer.stage1,
            &short_member_p.node,
            "orders",
            BindingScope::ClusterMember,
            m_expires_ms,
        );
        let short_direct = App::begin()
            .test_identity(
                KeriMeshNode::new(
                    Arc::clone(&short_member_p),
                    "orders",
                    connecting_peer(&host_addr)
                        .with_admission(MeshAdmission::AcdcIssuedBy(issuer.principal.clone())),
                )
                .with_grant(&short_member_grant),
            )
            .open()
            .await
            .unwrap()
            .ready()
            .await
            .unwrap();
        assert_eq!(
            await_remote_vault(&short_direct.remote::<Loop2Vault>(host_node.clone())).await,
            5
        );
        short_direct.shutdown().await.unwrap();

        let short_via_bridge = App::begin()
            .test_identity(KeriMeshNode::new(
                Arc::clone(&short_member_p),
                "orders",
                spacious(Network::client(endpoints(&bridge_router_addr))),
            ))
            .open()
            .await
            .unwrap()
            .ready()
            .await
            .unwrap();

        while unix_now_ms() <= m_expires_ms + 80 {
            sleep(Duration::from_millis(40)).await;
        }

        // Connect `fresh_peer_p` AFTER `short_member_p` expired, triggering `standing.admit`!
        let fresh_peer_grant = issuer.mint_stage_grant(
            &issuer.stage1,
            &fresh_peer_p.node,
            "orders",
            BindingScope::ClusterMember,
            NEVER_EXPIRES_MS,
        );
        let fresh_peer_app = App::begin()
            .test_identity(
                KeriMeshNode::new(
                    Arc::clone(&fresh_peer_p),
                    "orders",
                    connecting_peer(&host_addr)
                        .with_admission(MeshAdmission::AcdcIssuedBy(issuer.principal.clone())),
                )
                .with_grant(&fresh_peer_grant),
            )
            .open()
            .await
            .unwrap()
            .ready()
            .await
            .unwrap();
        assert_eq!(
            await_remote_vault(&fresh_peer_app.remote::<Loop2Vault>(host_node.clone())).await,
            6
        );

        let expired_relayed = short_via_bridge
            .remote::<Loop2Vault>(host_node.clone())
            .with_timeout(SHORT_TIMEOUT)
            .record()
            .await;
        assert!(
            matches!(
                expired_relayed,
                Err(RemoteCallError::Refused(_) | RemoteCallError::Uncertain(_))
            ),
            "B-F5 regression: expired member grant was wiped by later admit() and accepted over router: {expired_relayed:?}"
        );
        assert_eq!(local_vault.commits().await.unwrap(), 6);

        for app in [
            fresh_peer_app,
            short_via_bridge,
            behind_dual_app,
            dual_member_app,
            dual_router_app,
            attacker_member,
            bridge_router,
            host,
        ] {
            app.shutdown().await.unwrap();
        }
    }))
    .await;
}

async fn recv_topic_until(sub: &mut TopicSubscriber<u64, KeriMeshNode>, target: u64) -> u64 {
    timeout(Duration::from_secs(3), async {
        loop {
            if let TopicRecv::Delivered(ev) = sub.recv().await {
                let value = *ev.payload();
                if value != 101_u64 || target == 101_u64 {
                    break value;
                }
            }
        }
    })
    .await
    .unwrap()
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn r3_council_a1_x3_permanently_evicted_peer_cuts_outbound_topic_delivery_on_open_link() {
    run_bounded(Box::pin(async {
        let host_p = fresh_keri_principal();
        let evicted_p = fresh_keri_principal();
        let good_p = fresh_keri_principal();

        let mut host_open = App::begin()
            .test_identity(KeriMeshNode::new(
                Arc::clone(&host_p),
                "orders",
                listening_peer(),
            ))
            .open()
            .await
            .unwrap();
        let host_owner = host_open.actor(Loop2Vault::default()).await.unwrap();
        let host_control = host_open.mesh_control();
        let host_topics = host_open.topics();
        let host_app = host_open.ready().await.unwrap();
        let host_addr = first_locator(&host_app);

        let mut evicted_open = App::begin()
            .test_identity(KeriMeshNode::new(
                Arc::clone(&evicted_p),
                "orders",
                connecting_peer(&host_addr),
            ))
            .open()
            .await
            .unwrap();
        let evicted_owner = evicted_open.actor(Loop2Vault::default()).await.unwrap();
        let evicted_topics = evicted_open.topics();
        let evicted_app = evicted_open.ready().await.unwrap();

        let mut good_open = App::begin()
            .test_identity(KeriMeshNode::new(
                Arc::clone(&good_p),
                "orders",
                connecting_peer(&host_addr),
            ))
            .open()
            .await
            .unwrap();
        let good_owner = good_open.actor(Loop2Vault::default()).await.unwrap();
        let good_topics = good_open.topics();
        let good_app = good_open.ready().await.unwrap();

        let topic = TopicName::try_from("x3-egress-feed").unwrap();
        let publisher = host_topics
            .publisher::<Loop2Vault, u64>(
                &host_owner,
                topic.clone(),
                TopicPublisherConfig::standard(),
            )
            .await
            .unwrap();
        let mut sub_evicted = evicted_topics
            .subscriber::<Loop2Vault, u64>(
                &evicted_owner,
                topic.clone(),
                TopicSubscriberConfig::standard(),
            )
            .await
            .unwrap();
        let mut sub_good = good_topics
            .subscriber::<Loop2Vault, u64>(&good_owner, topic, TopicSubscriberConfig::standard())
            .await
            .unwrap();

        timeout(Duration::from_secs(4), async {
            let mut got_evicted = false;
            let mut got_good = false;
            while !got_evicted || !got_good {
                let _r1 = publisher.publish(&101_u64).await.unwrap();
                if !got_evicted
                    && let Ok(TopicRecv::Delivered(ev)) =
                        timeout(Duration::from_millis(40), sub_evicted.recv()).await
                {
                    assert_eq!(*ev.payload(), 101_u64);
                    got_evicted = true;
                }
                if !got_good
                    && let Ok(TopicRecv::Delivered(ev)) =
                        timeout(Duration::from_millis(40), sub_good.recv()).await
                {
                    assert_eq!(*ev.payload(), 101_u64);
                    got_good = true;
                }
            }
        })
        .await
        .unwrap();

        // Publish one exact pre-eviction fence `102_u64` so all warmup `101_u64` frames are
        // drained on both open links before eviction is armed.
        let _fence = publisher.publish(&102_u64).await.unwrap();
        assert_eq!(recv_topic_until(&mut sub_evicted, 102_u64).await, 102_u64);
        assert_eq!(recv_topic_until(&mut sub_good, 102_u64).await, 102_u64);

        // Permanently evict `evicted_p` on `host_app` while its TLS 1.3 link remains open!
        let report = host_control
            .evict_principal_permanently(evicted_p.principal.clone())
            .await;
        assert_eq!(report.floor_state, RevocationFloorState::Exact);

        // Subsequent publications from `host_app` MUST still reach `good_app`, and MUST be
        // dropped by `MeshLinkAuthorizer::allow_outbound` (`X3`) before leaving `host_app`
        // toward `evicted_app`!
        let _r2 = publisher.publish(&202_u64).await.unwrap();
        let _r3 = publisher.publish(&303_u64).await.unwrap();
        assert_eq!(recv_topic_until(&mut sub_good, 202_u64).await, 202_u64);
        assert_eq!(recv_topic_until(&mut sub_good, 303_u64).await, 303_u64);

        let leaked = timeout(Duration::from_millis(300), sub_evicted.recv()).await;
        assert!(
            leaked.is_err(),
            "X3 regression: permanently evicted peer received outbound topic Push over open link: {leaked:?}"
        );

        drop(sub_good);
        drop(sub_evicted);
        drop(publisher);
        for app in [good_app, evicted_app, host_app] {
            app.shutdown().await.unwrap();
        }
    }))
    .await;
}

#[bombay::test(multi_thread, worker_threads = 4)]
async fn r3_council_bf1_shard_guard_confirm_fences_slow_read_after_quiesce_handoff_release() {
    run_bounded(Box::pin(async {
        let clock = Arc::new(ManualClock::new(1_000_000));
        let ticks: Arc<ManualClock> = Arc::clone(&clock);
        let shared = InMemoryStore::new().with_clock(ticks).into_store();

        let shards = ShardCount::new(NonZeroU16::new(2).unwrap());
        // `ttl = 1_500ms, guard = 300ms` -> `window = 1_200ms`, `renew_every = 400ms`:
        // `quiesce()` times out after `400ms`, `release()` deletes the lease row, and `poke()`
        // wakes Node B immediately (~405ms), leaving ~795ms remaining inside `serves_until`!
        let lease = ShardLeaseConfig::standard()
            .lease(Duration::from_millis(1_500), Duration::from_millis(300))
            .unwrap()
            .acquisition_patience(Duration::from_millis(80));

        let seed_for_shard = |target_shard: u16| {
            (0_u16..2_000)
                .find(|s| reference_shard(&s.to_be_bytes(), 2) == target_shard)
                .unwrap()
        };
        let key_s0 = Loop2AccountKey {
            shard_seed: seed_for_shard(0),
            account: 777,
        };
        let key_s1 = Loop2AccountKey {
            shard_seed: seed_for_shard(1),
            account: 777,
        };
        let probe_s0 = Loop2AccountKey {
            shard_seed: seed_for_shard(0),
            account: 1,
        };
        let probe_s1 = Loop2AccountKey {
            shard_seed: seed_for_shard(1),
            account: 1,
        };

        // Pre-populate `balance = 100` on both shards before Node A opens so Node A's slow
        // `read_linearizable()` turns load `balance = 100` under their admitted `ShardGuard`s.
        {
            let mut seed_open = App::begin()
                .store(StoreConfig::new(shared.clone()).shards(shards))
                .open()
                .await
                .unwrap();
            let seed_accounts = seed_open
                .durable_state(
                    DurableStateHosting::<Loop2AccountState>::new().cluster_sharded(lease.clone()),
                )
                .await
                .unwrap();
            let seed_app = seed_open.ready().await.unwrap();
            let claim_deadline = Instant::now() + Duration::from_secs(5);
            for k in [key_s0, key_s1] {
                while seed_accounts.get(k).read_linearizable().await.is_err() {
                    assert!(Instant::now() < claim_deadline);
                    sleep(Duration::from_millis(10)).await;
                }
                assert_eq!(seed_accounts.get(k).ask(CreditBalance(100)).await.unwrap(), 100);
            }
            seed_app.shutdown().await.unwrap();
        }

        let aid_a: NodeAid = "EBfdlu8R27Fbx-ehrqwImnK-8Cm79sqbAQ4MmvEAYqao"
            .parse()
            .unwrap();
        let aid_b: NodeAid = "EKYLUMmNPZeEs77Zvclf0bSN5IN-mLfLpx2ySb-HDlk4"
            .parse()
            .unwrap();

        let (spy_a, counters_a) = CountingSpyStore::wrap(shared.clone());
        let mut open_a = App::begin()
            .store(StoreConfig::new(spy_a).shards(shards))
            .test_identity(SimulatedMeshIdentity::new(
                aid_a,
                deployment_id("bf1-quiesce"),
                listening_peer(),
                SIM_SECRET,
            ))
            .open()
            .await
            .unwrap();
        let accounts_a = open_a
            .durable_state(
                DurableStateHosting::<Loop2AccountState>::new().cluster_sharded(lease.clone()),
            )
            .await
            .unwrap();
        let app_a = open_a.ready().await.unwrap();
        let addr_a = first_locator(&app_a);

        let claim_deadline = Instant::now() + Duration::from_secs(5);
        for probe in [probe_s0, probe_s1] {
            while accounts_a.get(probe).read_linearizable().await.is_err() {
                assert!(Instant::now() < claim_deadline);
                sleep(Duration::from_millis(10)).await;
            }
        }

        // Arm the async pause gate so Node A's `read_linearizable()` on `key_s0` and `key_s1`
        // both acquire their `ShardGuard`, load `balance = 100` into RAM, and suspend BEFORE
        // calling `ShardGuard::confirm()`.
        let gate = Arc::new(EntityGetPause::default());
        *counters_a.pause_entity_gets.lock() = Some(Arc::clone(&gate));

        let acc_a0 = accounts_a.clone();
        let acc_a1 = accounts_a.clone();
        let slow_read_0 = tokio::spawn(async move { acc_a0.get(key_s0).read_linearizable().await });
        let slow_read_1 = tokio::spawn(async move { acc_a1.get(key_s1).read_linearizable().await });

        timeout(Duration::from_secs(5), async {
            while gate.entered.load(Ordering::Acquire) < 2 {
                gate.on_enter.notified().await;
            }
        })
        .await
        .expect("both slow read_linearizable turns must hold ShardGuards and load pre-handoff 100");

        // Join Node B: Node A's `hand_off()` hits `quiesce()` timeout (`400ms`), closes the
        // handed-off shard's `turns` semaphore, and voluntarily `release()`s its lease row
        // while `ManualClock` (`1_000_000`) and `Instant::now() < serves_until` (`1.2s`!) are STILL
        // inside Node A's original lease window!
        let mut open_b = App::begin()
            .store(StoreConfig::new(shared).shards(shards))
            .test_identity(SimulatedMeshIdentity::new(
                aid_b,
                deployment_id("bf1-quiesce"),
                connecting_peer(&addr_a),
                SIM_SECRET,
            ))
            .open()
            .await
            .unwrap();
        let accounts_b = open_b
            .durable_state(DurableStateHosting::<Loop2AccountState>::new().cluster_sharded(lease))
            .await
            .unwrap();
        let app_b = open_b.ready().await.unwrap();

        let handoff_deadline = Instant::now() + Duration::from_secs(6);
        let moved_shard: u16 = loop {
            if matches!(accounts_b.get(key_s0).ask(CreditBalance(250)).await, Ok(350)) {
                break 0;
            }
            if matches!(accounts_b.get(key_s1).ask(CreditBalance(250)).await, Ok(350)) {
                break 1;
            }
            assert!(
                Instant::now() < handoff_deadline,
                "Node B never claimed handed-off shard after Node A quiesce + release"
            );
            sleep(Duration::from_millis(10)).await;
        };

        let lease_gets_before_resume = counters_a.lease_gets.load(Ordering::Acquire);
        *counters_a.pause_entity_gets.lock() = None;
        gate.released.store(true, Ordering::Release);
        gate.release.notify_waiters();

        let out_0 = slow_read_0.await.unwrap();
        let out_1 = slow_read_1.await.unwrap();
        let (moved_out, kept_out) = if moved_shard == 0 {
            (out_0, out_1)
        } else {
            (out_1, out_0)
        };

        assert_eq!(
            kept_out.expect("kept shard read_linearizable must succeed"),
            Some(Arc::new(Loop2AccountState { balance: 100 }))
        );
        assert!(
            matches!(
                moved_out,
                Err(DurableStateError::Shard(ShardRefusal::Moved { .. }))
            ),
            "B-F1 regression: slow read on handed-off shard returned stale pre-handoff RAM value after Node B committed 350: {moved_out:?}"
        );
        assert!(
            counters_a.lease_gets.load(Ordering::Acquire) > lease_gets_before_resume,
            "closed shard semaphore must force ShardGuard::confirm to verify fence key in storage"
        );

        app_b.shutdown().await.unwrap();
        app_a.shutdown().await.unwrap();
    }))
    .await;
}
