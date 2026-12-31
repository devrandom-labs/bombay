//! Adversarial red-team verification for Cycle B: KERI self-certifying TLS 1.3,
//! ACDC mesh admission, carrier rotation, revocation floors, `RemoteRef` / `dial`
//! session pooling, outbound/loopback concurrency caps, topic/job/HTTP traps,
//! and stepwise cancellation safety.
#![cfg(all(feature = "remote", feature = "axum"))]
#![allow(
    clippy::unwrap_used,
    reason = "adversarial test fixtures assert setup invariants directly"
)]

use core::fmt;
use core::future::{Future, ready};
use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use core::pin::Pin;
use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use core::task::{Context, Waker};
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::{Arc, LazyLock};
use std::time::{SystemTime, UNIX_EPOCH};

use bombay::http::{Router, bind_listener, routing::get};
use bombay::ports::identity::{
    ActorName, AdvertisedProtocol, AdvertisementEndpoint, AdvertisementLimits,
    AdvertisementRouteInput, AdvertisementVersion, AdvertisementWithdrawal, AuthorityRevision,
    AuthorityTime, AuthorizationDenial, AuthorizationRefusal, CallerSession,
    CompatibilityRequirement, DeploymentId, DiscoveryEpoch, EvidenceClaims, ForwardingSupport,
    IdentityAssurance, NodeAdvertisement, NodeAdvertisementInput, NodeAid, PrincipalAid,
    ProofEvidence, ProofPurpose, ProtectionInput, ProtocolName, RequestBinding, RouteCache,
    RouteCacheConfig, RouteResolution, RouteTime, RuntimeSessionId, ScopedActorId, TenantId,
    VerificationFailure, VerificationInput,
};
use bombay::ports::job::{
    IdempotencyKey, JobAttempt, JobDelivery, JobId, JobOrigin, JobOutcome, JobQueueName,
    JobQueueSchema, JobWorker, Occurrence, PriorAttempt,
};
use bombay::ports::topic::{
    SubscriberOverflowPolicy, TopicName, TopicProvenanceConfig, TopicProvenanceTracker,
    TopicPublisherConfig, TopicPublisherId, TopicReplayCapacity, TopicSequenceProvenance,
    TopicSubscriberConfig, TopicSubscriberGate, TopicSubscriptionEnd,
};
use bombay::remote::{
    AidSignature, AidSignatureRefusal, BindingScope, ConnectionEndpoints, ForwardingConfig,
    ForwardingRefusal, InboundJobDelivery, JobDeliveryOutcome, JobPeerResolver, JobResponder,
    MeshAdmission, MeshAdmissionGrant, MeshIdentity, Network, QueryLimits, RemoteActor,
    RemoteCallError, RemoteRef, RemoteRefusal, ResolvedJobPeer, TopicRecv, TransportBindingProof,
    TransportBindingRefusal,
};
use bombay::testing::{SimulatedMeshIdentity, SimulatedProofError};
use bombay::{
    App, MethodCalls, RunningApp, ShutdownBudget, ShutdownError, StartupError, time::sleep,
    time::timeout,
};
use bytes::Bytes;
use cesr::core::indexer::code::IndexMode;
use cesr::core::matter::code::{DigestCode, VerKeyCode};
use cesr::crypto::{SignatureAlgorithm, SigningKeyMaterial, digest as cesr_digest};
use cesr_stream::group::ControllerIdxSigs;
use futures_util::future::join_all;
use keri_codec::{InceptionBuilder, RotationBuilder, SerializedEvent};
use keri_events::{Digest, VerifyingKey};
use proptest::collection::vec as prop_vec;
use proptest::prelude::{Just, ProptestConfig, Strategy};
use proptest::prop_oneof;
use proptest::test_runner::TestRunner;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::sync::{Barrier, Notify};

const TEST_BOUND: Duration = Duration::from_secs(60);
const SHORT_CALL_TIMEOUT: Duration = Duration::from_millis(500);
const POSITIVE_CALL_TIMEOUT: Duration = Duration::from_secs(5);
const LOOPBACK_EPHEMERAL: &str = "127.0.0.1:0";
const SPKI_CONTEXT: &str = "bombay.tls.spki.v1";
const SIM_SECRET: u64 = 0x0c28_b00b;
const FORGER_SECRET: u64 = 0xdead_f00d;
const NEVER_EXPIRES_MS: u64 = u64::MAX;

// =============================================================================
// Remote Actors Under Test
// =============================================================================

/// Federated actor supporting fast pings, barrier-held turns, and paced sleeps.
#[derive(Clone)]
struct ControlledCatalogue {
    reads: Arc<AtomicU64>,
    active_turns: Arc<AtomicUsize>,
    peak_turns: Arc<AtomicUsize>,
    release_epoch: Arc<AtomicUsize>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
    hold_duration: Duration,
}

impl Default for ControlledCatalogue {
    fn default() -> Self {
        Self {
            reads: Arc::new(AtomicU64::new(0)),
            active_turns: Arc::new(AtomicUsize::new(0)),
            peak_turns: Arc::new(AtomicUsize::new(0)),
            release_epoch: Arc::new(AtomicUsize::new(0)),
            entered: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
            hold_duration: Duration::ZERO,
        }
    }
}

#[bombay::actor(remote)]
impl ControlledCatalogue {
    fn ping(&mut self) -> u64 {
        self.reads.fetch_add(1, Ordering::AcqRel).saturating_add(1)
    }

    #[bombay(read_only)]
    async fn gated_read(&self) -> u64 {
        let mut waiter = Box::pin(self.release.notified());
        waiter.as_mut().enable();
        let concurrent = self.active_turns.fetch_add(1, Ordering::AcqRel) + 1;
        self.peak_turns.fetch_max(concurrent, Ordering::AcqRel);
        let guard = ActiveCounterGuard {
            counter: Arc::clone(&self.active_turns),
        };
        self.entered.notify_waiters();
        if self.release_epoch.load(Ordering::Acquire) == 0 {
            waiter.await;
        }
        let value = self.reads.fetch_add(1, Ordering::AcqRel).saturating_add(1);
        drop(guard);
        value
    }

    #[bombay(read_only)]
    async fn paced_read(&self) -> u64 {
        let concurrent = self.active_turns.fetch_add(1, Ordering::AcqRel) + 1;
        self.peak_turns.fetch_max(concurrent, Ordering::AcqRel);
        let guard = ActiveCounterGuard {
            counter: Arc::clone(&self.active_turns),
        };
        sleep(self.hold_duration).await;
        let value = self.reads.fetch_add(1, Ordering::AcqRel).saturating_add(1);
        drop(guard);
        value
    }
}

/// Cluster-scoped private actor unreachable over federated dialed sessions.
#[derive(Clone, Default)]
struct ClusterVault {
    commits: u64,
}

#[bombay::actor(remote)]
impl ClusterVault {
    fn record(&mut self) -> u64 {
        self.commits = self.commits.saturating_add(1);
        self.commits
    }

    const fn commits(&self) -> u64 {
        self.commits
    }
}

/// Second distinct local actor type used to own a sibling topic publisher.
#[derive(Clone, Default)]
struct SecondaryPublisherOwner {
    ticks: u64,
}

#[bombay::actor]
impl SecondaryPublisherOwner {
    const fn tick(&mut self) -> u64 {
        self.ticks = self.ticks.saturating_add(1);
        self.ticks
    }
}

struct ActiveCounterGuard {
    counter: Arc<AtomicUsize>,
}

impl Drop for ActiveCounterGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}

// =============================================================================
// First-Party KERI Multi-Rotation Keyring (`icp -> rot -> rot`, Zero `rcgen`)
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

/// A transferable KERI principal (`E...`) with 3 establishment stages (`sn = 0, 1, 2`).
struct RotatingPrincipal {
    node: NodeAid,
    principal: PrincipalAid,
    stages: [KeyStage; 3],
    active: AtomicUsize,
}

fn frame_signed_event(event: &SerializedEvent, key: &SigningKeyMaterial) -> Vec<u8> {
    let sig = key
        .sign_indexed(event.as_bytes(), 0, IndexMode::Both)
        .unwrap();
    let group = ControllerIdxSigs::from_indexed_signatures(&[sig]).unwrap();
    event.frame_v1(&group, None).unwrap()
}

impl RotatingPrincipal {
    fn establish() -> Self {
        let s0 = random_stage_key();
        let s1 = random_stage_key();
        let s2 = random_stage_key();
        let s3 = random_stage_key();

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

        let rot2_event = RotationBuilder::new()
            .prefix(identifier.clone())
            .prior_event_said(rot1_event.said().clone())
            .keys(vec![s2.verkey])
            .prior_witnesses(Vec::new())
            .sn(2)
            .next_keys(vec![s3.next_digest])
            .build()
            .unwrap();

        let log_0 = frame_signed_event(&icp_event, &s0.key);
        let log_1 = [log_0.clone(), frame_signed_event(&rot1_event, &s1.key)].concat();
        let log_2 = [log_1.clone(), frame_signed_event(&rot2_event, &s2.key)].concat();

        let node = NodeAid::try_from(identifier).unwrap();
        let principal = PrincipalAid::from(node.clone());
        Self {
            node,
            principal,
            stages: [
                KeyStage {
                    key: s0.key,
                    key_log: log_0.into(),
                },
                KeyStage {
                    key: s1.key,
                    key_log: log_1.into(),
                },
                KeyStage {
                    key: s2.key,
                    key_log: log_2.into(),
                },
            ],
            active: AtomicUsize::new(0),
        }
    }

    fn set_stage(&self, stage: usize) {
        assert!(stage < self.stages.len(), "stage index out of range");
        self.active.store(stage, Ordering::Release);
    }

    fn current_stage(&self) -> &KeyStage {
        &self.stages[self.active.load(Ordering::Acquire)]
    }

    fn stage(&self, index: usize) -> &KeyStage {
        &self.stages[index]
    }
}

fn fresh_principal() -> Arc<RotatingPrincipal> {
    Arc::new(RotatingPrincipal::establish())
}

#[derive(Clone, Copy)]
enum KeySelection {
    FollowActive,
    PinnedStage(usize),
}

struct CryptoTelemetry {
    active_protect: Arc<AtomicUsize>,
    peak_protect: AtomicUsize,
    active_verify: Arc<AtomicUsize>,
    peak_verify: AtomicUsize,
    verified_bindings: AtomicUsize,
    protect_delay: Duration,
    verify_delay: Duration,
    slow_sequence_zero_delay: Duration,
}

impl Default for CryptoTelemetry {
    fn default() -> Self {
        Self {
            active_protect: Arc::new(AtomicUsize::new(0)),
            peak_protect: AtomicUsize::new(0),
            active_verify: Arc::new(AtomicUsize::new(0)),
            peak_verify: AtomicUsize::new(0),
            verified_bindings: AtomicUsize::new(0),
            protect_delay: Duration::ZERO,
            verify_delay: Duration::ZERO,
            slow_sequence_zero_delay: Duration::ZERO,
        }
    }
}

/// Cryptographic KERI transport-binding identity with telemetry hooks.
struct KeyedNodeIdentity {
    principal: Arc<RotatingPrincipal>,
    selection: KeySelection,
    simulated: SimulatedMeshIdentity,
    grant: Option<Bytes>,
    telemetry: Arc<CryptoTelemetry>,
}

impl KeyedNodeIdentity {
    fn new(
        principal: Arc<RotatingPrincipal>,
        selection: KeySelection,
        domain: &str,
        network: Network,
    ) -> Self {
        let simulated = SimulatedMeshIdentity::new(
            principal.node.clone(),
            deployment_id(domain),
            network,
            SIM_SECRET,
        );
        Self {
            principal,
            selection,
            simulated,
            grant: None,
            telemetry: Arc::new(CryptoTelemetry::default()),
        }
    }

    fn fresh(domain: &str, network: Network) -> Self {
        Self::new(
            fresh_principal(),
            KeySelection::FollowActive,
            domain,
            network,
        )
    }

    fn with_grant(mut self, grant: &MeshAdmissionGrant) -> Self {
        self.grant = Some(grant.encode().unwrap().into());
        self
    }

    fn with_query_limits(mut self, limits: QueryLimits) -> Self {
        self.simulated = self.simulated.with_query_limits(limits);
        self
    }

    fn with_telemetry(mut self, telemetry: Arc<CryptoTelemetry>) -> Self {
        self.telemetry = telemetry;
        self
    }

    fn with_secret(mut self, secret: u64) -> Self {
        let network = self.simulated.network().clone();
        let domain = self.simulated.deployment().clone();
        self.simulated =
            SimulatedMeshIdentity::new(self.principal.node.clone(), domain, network, secret);
        self
    }

    fn deny_advertising(mut self) -> Self {
        self.simulated = self.simulated.deny_advertisement();
        self
    }

    fn selected_stage(&self) -> &KeyStage {
        match self.selection {
            KeySelection::FollowActive => self.principal.current_stage(),
            KeySelection::PinnedStage(index) => self.principal.stage(index),
        }
    }
}

impl MeshIdentity for KeyedNodeIdentity {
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

    fn authorize_advertisement(
        &self,
        advertisement: &bombay::remote::NodeAdvertisement,
    ) -> Result<(), AuthorizationRefusal> {
        self.simulated.authorize_advertisement(advertisement)
    }

    fn authorize_router(&self, router: &NodeAid) -> Result<(), AuthorizationRefusal> {
        self.simulated.authorize_router(router)
    }

    async fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> Result<Box<[u8]>, SimulatedProofError> {
        let is_request = input.subject.purpose() == ProofPurpose::Request;
        let is_seq_zero = input
            .subject
            .request()
            .is_some_and(|binding| binding.sequence == 0);
        if is_request {
            let active = self.telemetry.active_protect.fetch_add(1, Ordering::AcqRel) + 1;
            self.telemetry
                .peak_protect
                .fetch_max(active, Ordering::AcqRel);
        }
        let guard = is_request.then(|| ActiveCounterGuard {
            counter: Arc::clone(&self.telemetry.active_protect),
        });
        if is_request && !self.telemetry.protect_delay.is_zero() {
            sleep(self.telemetry.protect_delay).await;
        }
        if is_request && is_seq_zero && !self.telemetry.slow_sequence_zero_delay.is_zero() {
            sleep(self.telemetry.slow_sequence_zero_delay).await;
        }
        let out = self.simulated.protect(input).await;
        drop(guard);
        out
    }

    async fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>> {
        let out = self.simulated.verify(input).await;
        let is_inbound_req = matches!(
            &out,
            Ok(claims) if matches!(claims.proof, ProofEvidence::Request { .. })
        );
        if is_inbound_req && !self.telemetry.verify_delay.is_zero() {
            let active = self.telemetry.active_verify.fetch_add(1, Ordering::AcqRel) + 1;
            self.telemetry
                .peak_verify
                .fetch_max(active, Ordering::AcqRel);
            let guard = ActiveCounterGuard {
                counter: Arc::clone(&self.telemetry.active_verify),
            };
            sleep(self.telemetry.verify_delay).await;
            drop(guard);
        }
        out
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

    fn sign_transport_binding(&self, message: &[u8]) -> Result<Bytes, AidSignatureRefusal> {
        Ok(self.selected_stage().sign(message))
    }

    fn verify_transport_binding(
        &self,
        proof: &TransportBindingProof,
    ) -> Result<(), AidSignatureRefusal> {
        self.telemetry
            .verified_bindings
            .fetch_add(1, Ordering::AcqRel);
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

    fn key_events(&self) -> Option<Bytes> {
        Some(self.selected_stage().key_log.clone())
    }

    fn admission_grant(&self) -> Option<Bytes> {
        self.grant.clone()
    }
}

// =============================================================================
// Network & Application Fixtures
// =============================================================================

fn run_bounded(
    body: Pin<Box<dyn Future<Output = ()> + Send>>,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        timeout(TEST_BOUND, body).await.unwrap();
    })
}

fn deployment_id(name: &str) -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from(name)).unwrap()
}

fn unix_now_ms() -> u64 {
    let elapsed = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    u64::try_from(elapsed.as_millis()).unwrap()
}

fn endpoints(address: &str) -> ConnectionEndpoints {
    ConnectionEndpoints::new(vec![address.to_owned()])
}

fn spacious(mut network: Network) -> Network {
    let big = NonZeroUsize::new(96).unwrap();
    network.max_sessions = big;
    network.max_pending_links = big;
    network.max_tls_connections = big;
    network.max_retained_queries = NonZeroUsize::new(128).unwrap();
    network
}

fn listening_peer() -> Network {
    spacious(Network::peer(Some(endpoints(LOOPBACK_EPHEMERAL)), None))
}

fn listening_ports(count: usize) -> Network {
    let list: Vec<String> = (0..count).map(|_| LOOPBACK_EPHEMERAL.to_owned()).collect();
    spacious(Network::peer(Some(ConnectionEndpoints::new(list)), None))
}

fn connecting_peer(address: &str) -> Network {
    spacious(Network::peer(None, Some(endpoints(address))))
}

fn first_locator(app: &RunningApp) -> String {
    app.bound_locators().into_iter().next().unwrap()
}

fn mint_grant_at_stage(
    issuer: &RotatingPrincipal,
    stage_index: usize,
    holder: &NodeAid,
    domain: &str,
    scope: BindingScope,
    expires_at_ms: u64,
) -> MeshAdmissionGrant {
    let stage = issuer.stage(stage_index);
    let mut grant = MeshAdmissionGrant {
        issuer: issuer.principal.clone(),
        holder: holder.clone(),
        deployment: deployment_id(domain),
        scope,
        expires_at_ms,
        key_events: Some(stage.key_log.clone()),
        signature: Bytes::new(),
    };
    grant.signature = stage.sign(&grant.signed_bytes().unwrap());
    grant
}

async fn boot_host<Id: MeshIdentity>(identity: Id) -> RunningApp {
    let mut app = App::begin().test_identity(identity).open().await.unwrap();
    app.actor(ControlledCatalogue::default().expose_federated())
        .await
        .unwrap();
    app.actor(ClusterVault::default().expose()).await.unwrap();
    app.ready().await.unwrap()
}

async fn boot_caller<Id: MeshIdentity>(identity: Id) -> RunningApp {
    let app = App::begin().test_identity(identity).open().await.unwrap();
    app.ready().await.unwrap()
}

async fn await_first_commit(vault: &RemoteRef<ClusterVault>) -> u64 {
    timeout(Duration::from_secs(15), async {
        loop {
            match vault
                .clone()
                .with_timeout(POSITIVE_CALL_TIMEOUT)
                .record()
                .await
            {
                Ok(total) => break total,
                Err(RemoteCallError::Refused(RemoteRefusal::Unreachable)) => {
                    sleep(Duration::from_millis(15)).await;
                }
                Err(other) => panic!("unexpected failure while linking cluster member: {other:?}"),
            }
        }
    })
    .await
    .expect("cluster member reaches host within deadline")
}

async fn await_active_turns(active_turns: &AtomicUsize, target: usize) {
    timeout(Duration::from_secs(5), async {
        while active_turns.load(Ordering::Acquire) < target {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("actor reaches expected active turn count within deadline");
}

fn open_turn_gate(release_epoch: &AtomicUsize, release: &Notify) {
    release_epoch.store(1, Ordering::Release);
    release.notify_waiters();
}

/// Poll `future` at most `max_polls` times with a no-op waker and then drop it.
fn poll_bounded_then_drop<Fut: Future>(future: Fut, max_polls: usize) {
    let mut pinned = Box::pin(future);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    for _ in 0..max_polls {
        if Pin::as_mut(&mut pinned).poll(&mut cx).is_ready() {
            break;
        }
    }
}

// =============================================================================
// 1. Zero-Shared-Code Reference Model (`proptest`, `cases = 256`, 35..=50 steps)
// =============================================================================

struct ModelPrincipals {
    nodes: [Arc<RotatingPrincipal>; 4],
    issuers: [Arc<RotatingPrincipal>; 2],
    verifier_identity: KeyedNodeIdentity,
}

static MODEL_PRINCIPALS: LazyLock<ModelPrincipals> = LazyLock::new(|| {
    let nodes = [
        fresh_principal(),
        fresh_principal(),
        fresh_principal(),
        fresh_principal(),
    ];
    let issuers = [fresh_principal(), fresh_principal()];
    let verifier_identity = KeyedNodeIdentity::new(
        Arc::clone(&nodes[0]),
        KeySelection::FollowActive,
        "alpha",
        listening_peer(),
    );
    ModelPrincipals {
        nodes,
        issuers,
        verifier_identity,
    }
});

#[derive(Clone, Copy, Debug)]
enum ScopeCode {
    Member,
    Router,
    Federated,
}

impl ScopeCode {
    const fn to_binding(self) -> BindingScope {
        match self {
            Self::Member => BindingScope::ClusterMember,
            Self::Router => BindingScope::ClusterRouter,
            Self::Federated => BindingScope::FederatedPointToPoint,
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum DomainCode {
    Alpha,
    Beta,
}

impl DomainCode {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Alpha => "alpha",
            Self::Beta => "beta",
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum DialAuthorizationTarget {
    ClusterExposed(DomainCode),
    FederatedDialed(usize),
}

#[derive(Clone, Copy, Debug)]
enum FaultInjection {
    Honest,
    TamperSpki,
    OmitKeyLog,
    WrongSigningStage,
    OmitGrant,
    WrongGrantIssuer,
}

#[derive(Clone, Copy, Debug)]
struct BindingCheckQuery {
    node_idx: usize,
    domain: DomainCode,
    scope: ScopeCode,
    target: DialAuthorizationTarget,
    required_issuer: Option<usize>,
    ttl_ms: u64,
    fault: FaultInjection,
}

#[derive(Clone, Debug)]
enum TraceStep {
    AdvanceClock {
        delta_ms: u64,
    },
    RotateNode {
        node_idx: usize,
    },
    RotateIssuer {
        issuer_idx: usize,
    },
    RotateCarrier {
        node_idx: usize,
        material: u8,
    },
    MintGrant {
        issuer_idx: usize,
        holder_idx: usize,
        domain: DomainCode,
        scope: ScopeCode,
        ttl_ms: u64,
    },
    RevokeNode {
        node_idx: usize,
    },
    RevokeIssuer {
        issuer_idx: usize,
    },
    AdvertiseRoute {
        node_idx: usize,
        runtime_tag: u8,
        seq: u64,
        ttl_ms: u64,
    },
    WithdrawRoute {
        node_idx: usize,
        runtime_tag: u8,
        seq: u64,
    },
    EvaluateDialAndBinding(BindingCheckQuery),
}

#[derive(Clone)]
struct ReferenceGrant {
    issuer_idx: usize,
    holder_idx: usize,
    domain: DomainCode,
    scope: ScopeCode,
    expires_at_ms: u64,
    wire: MeshAdmissionGrant,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum ReferenceSlotState {
    Active { ttl_ms: u64, expires_at_ms: u64 },
    Withdrawn,
}

#[derive(Clone)]
struct ReferenceRouteSlot {
    current_runtime: u8,
    high_water: u64,
    retired_runtimes: BTreeSet<u8>,
    state: ReferenceSlotState,
}

/// Pure `BTreeMap` zero-shared-code reference state machine modeling KERI key rotations
/// (`icp -> rot -> rot`), ACDC grant issuance / expiry / issuer-rotation / issuer-revocation,
/// TLS carrier SPKI rotation, `RouteCache` resolution, and `RemoteRef` / `dial` admission.
struct ReferenceOracle {
    now_ms: u64,
    node_stages: BTreeMap<usize, usize>,
    issuer_stages: BTreeMap<usize, usize>,
    carrier_tags: BTreeMap<usize, [u8; 4]>,
    grants: BTreeMap<usize, ReferenceGrant>,
    revoked_nodes: BTreeSet<usize>,
    revoked_issuers: BTreeSet<usize>,
    route_slots: BTreeMap<usize, ReferenceRouteSlot>,
}

impl ReferenceOracle {
    fn new() -> Self {
        let mut node_stages = BTreeMap::new();
        let mut carrier_tags = BTreeMap::new();
        for idx in 0..4 {
            node_stages.insert(idx, 0);
            carrier_tags.insert(idx, [u8::try_from(idx + 1).unwrap(); 4]);
        }
        let mut issuer_stages = BTreeMap::new();
        for idx in 0..2 {
            issuer_stages.insert(idx, 0);
        }
        Self {
            now_ms: 1_000_000,
            node_stages,
            issuer_stages,
            carrier_tags,
            grants: BTreeMap::new(),
            revoked_nodes: BTreeSet::new(),
            revoked_issuers: BTreeSet::new(),
            route_slots: BTreeMap::new(),
        }
    }

    fn is_route_ready(&self, node_idx: usize) -> bool {
        matches!(
            self.route_slots.get(&node_idx),
            Some(ReferenceRouteSlot {
                state: ReferenceSlotState::Active { expires_at_ms, .. },
                ..
            }) if self.now_ms < *expires_at_ms
        )
    }

    fn expected_authorized(&self, query: &BindingCheckQuery) -> bool {
        let expires_at_ms = self.now_ms.saturating_add(query.ttl_ms);
        if matches!(
            query.fault,
            FaultInjection::TamperSpki
                | FaultInjection::OmitKeyLog
                | FaultInjection::WrongSigningStage
        ) {
            return false;
        }
        if expires_at_ms <= self.now_ms || self.revoked_nodes.contains(&query.node_idx) {
            return false;
        }
        match query.target {
            DialAuthorizationTarget::FederatedDialed(expected_idx) => {
                expected_idx == query.node_idx
            }
            DialAuthorizationTarget::ClusterExposed(exp_domain) => {
                if matches!(query.scope, ScopeCode::Federated)
                    || exp_domain.as_str() != query.domain.as_str()
                {
                    return false;
                }
                if let Some(req_issuer) = query.required_issuer {
                    if matches!(
                        query.fault,
                        FaultInjection::OmitGrant | FaultInjection::WrongGrantIssuer
                    ) {
                        return false;
                    }
                    let Some(grant) = self.grants.get(&query.node_idx) else {
                        return false;
                    };
                    let scope_covered = matches!(
                        (grant.scope, query.scope),
                        (ScopeCode::Router, ScopeCode::Router | ScopeCode::Member)
                            | (ScopeCode::Member, ScopeCode::Member)
                    );
                    if grant.issuer_idx != req_issuer
                        || grant.holder_idx != query.node_idx
                        || grant.domain.as_str() != query.domain.as_str()
                        || !scope_covered
                        || grant.expires_at_ms <= self.now_ms
                        || self.revoked_issuers.contains(&req_issuer)
                    {
                        return false;
                    }
                }
                true
            }
        }
    }
}

fn trace_step_strategy() -> impl Strategy<Value = TraceStep> {
    let domain = prop_oneof![Just(DomainCode::Alpha), Just(DomainCode::Beta)];
    let scope = prop_oneof![
        Just(ScopeCode::Member),
        Just(ScopeCode::Router),
        Just(ScopeCode::Federated),
    ];
    let target = prop_oneof![
        domain
            .clone()
            .prop_map(DialAuthorizationTarget::ClusterExposed),
        (0_usize..4).prop_map(DialAuthorizationTarget::FederatedDialed),
    ];
    let fault = prop_oneof![
        4 => Just(FaultInjection::Honest),
        1 => Just(FaultInjection::TamperSpki),
        1 => Just(FaultInjection::OmitKeyLog),
        1 => Just(FaultInjection::WrongSigningStage),
        1 => Just(FaultInjection::OmitGrant),
        1 => Just(FaultInjection::WrongGrantIssuer),
    ];

    prop_oneof![
        2 => (0_u64..2_500).prop_map(|delta_ms| TraceStep::AdvanceClock { delta_ms }),
        2 => (0_usize..4).prop_map(|node_idx| TraceStep::RotateNode { node_idx }),
        2 => (0_usize..2).prop_map(|issuer_idx| TraceStep::RotateIssuer { issuer_idx }),
        2 => (0_usize..4, 1_u8..250)
            .prop_map(|(node_idx, material)| TraceStep::RotateCarrier { node_idx, material }),
        3 => (0_usize..2, 0_usize..4, domain.clone(), scope.clone(), 0_u64..6_000).prop_map(
            |(issuer_idx, holder_idx, domain, scope, ttl_ms)| TraceStep::MintGrant {
                issuer_idx,
                holder_idx,
                domain,
                scope,
                ttl_ms,
            }
        ),
        1 => (0_usize..4).prop_map(|node_idx| TraceStep::RevokeNode { node_idx }),
        1 => (0_usize..2).prop_map(|issuer_idx| TraceStep::RevokeIssuer { issuer_idx }),
        2 => (0_usize..4, 0_u8..3, 1_u64..25, 200_u64..5_000).prop_map(
            |(node_idx, runtime_tag, seq, ttl_ms)| TraceStep::AdvertiseRoute {
                node_idx,
                runtime_tag,
                seq,
                ttl_ms,
            }
        ),
        1 => (0_usize..4, 0_u8..3, 1_u64..25).prop_map(
            |(node_idx, runtime_tag, seq)| TraceStep::WithdrawRoute {
                node_idx,
                runtime_tag,
                seq,
            }
        ),
        6 => (
            0_usize..4,
            domain,
            scope,
            target,
            prop_oneof![Just(None), (0_usize..2).prop_map(Some)],
            0_u64..6_000,
            fault,
        )
            .prop_map(
                |(node_idx, domain, scope, target, required_issuer, ttl_ms, fault)| {
                    TraceStep::EvaluateDialAndBinding(BindingCheckQuery {
                        node_idx,
                        domain,
                        scope,
                        target,
                        required_issuer,
                        ttl_ms,
                        fault,
                    })
                },
            ),
    ]
}

fn execute_model_trace(steps: &[TraceStep]) {
    let fixtures = &*MODEL_PRINCIPALS;
    let mut oracle = ReferenceOracle::new();
    let mut route_cache = RouteCache::new(
        deployment_id("alpha"),
        TenantId::default(),
        RouteCacheConfig::standard(),
    );

    for step in steps {
        execute_single_model_step(fixtures, &mut oracle, &mut route_cache, step);
    }
}

fn execute_single_model_step(
    fixtures: &ModelPrincipals,
    oracle: &mut ReferenceOracle,
    route_cache: &mut RouteCache,
    step: &TraceStep,
) {
    match *step {
        TraceStep::AdvanceClock { delta_ms } => {
            oracle.now_ms = oracle.now_ms.saturating_add(delta_ms);
        }
        TraceStep::RotateNode { node_idx } => {
            let entry = oracle.node_stages.get_mut(&node_idx).unwrap();
            *entry = (*entry + 1).min(2);
        }
        TraceStep::RotateIssuer { issuer_idx } => {
            let entry = oracle.issuer_stages.get_mut(&issuer_idx).unwrap();
            *entry = (*entry + 1).min(2);
        }
        TraceStep::RotateCarrier { node_idx, material } => {
            oracle.carrier_tags.insert(node_idx, [material; 4]);
        }
        TraceStep::MintGrant {
            issuer_idx,
            holder_idx,
            domain,
            scope,
            ttl_ms,
        } => {
            let stage_idx = oracle.issuer_stages[&issuer_idx];
            let expires_at_ms = oracle.now_ms.saturating_add(ttl_ms);
            let wire = mint_grant_at_stage(
                &fixtures.issuers[issuer_idx],
                stage_idx,
                &fixtures.nodes[holder_idx].node,
                domain.as_str(),
                scope.to_binding(),
                expires_at_ms,
            );
            let decoded = MeshAdmissionGrant::decode(&wire.encode().unwrap()).unwrap();
            assert_eq!(decoded, wire);
            oracle.grants.insert(
                holder_idx,
                ReferenceGrant {
                    issuer_idx,
                    holder_idx,
                    domain,
                    scope,
                    expires_at_ms,
                    wire,
                },
            );
        }
        TraceStep::RevokeNode { node_idx } => {
            oracle.revoked_nodes.insert(node_idx);
            oracle.route_slots.remove(&node_idx);
            drop(route_cache.evict_principal(&fixtures.nodes[node_idx].principal));
        }
        TraceStep::RevokeIssuer { issuer_idx } => {
            oracle.revoked_issuers.insert(issuer_idx);
        }
        TraceStep::AdvertiseRoute {
            node_idx,
            runtime_tag,
            seq,
            ttl_ms,
        } => {
            apply_route_advertisement(
                fixtures,
                oracle,
                route_cache,
                node_idx,
                runtime_tag,
                seq,
                ttl_ms,
            );
        }
        TraceStep::WithdrawRoute {
            node_idx,
            runtime_tag,
            seq,
        } => {
            apply_route_withdrawal(fixtures, oracle, route_cache, node_idx, runtime_tag, seq);
        }
        TraceStep::EvaluateDialAndBinding(ref query) => {
            evaluate_binding_step(fixtures, oracle, query);
        }
    }
}

fn apply_route_advertisement(
    fixtures: &ModelPrincipals,
    oracle: &mut ReferenceOracle,
    route_cache: &mut RouteCache,
    node_idx: usize,
    runtime_tag: u8,
    seq: u64,
    ttl_ms: u64,
) {
    let node = fixtures.nodes[node_idx].node.clone();
    let runtime = RuntimeSessionId::try_from(format!("rt-{runtime_tag}").into_boxed_str()).unwrap();
    let endpoint = AdvertisementEndpoint::try_from(
        format!("bombay/v1/mesh/discover/{}", node.to_qb64()).as_str(),
    )
    .unwrap();
    let protocol = ProtocolName::try_from(Box::<str>::from("ClusterVault")).unwrap();
    let expires_at_ms = oracle.now_ms.saturating_add(ttl_ms);
    let adv = NodeAdvertisement::new(
        NodeAdvertisementInput {
            deployment: deployment_id("alpha"),
            tenant: TenantId::default(),
            node: node.clone(),
            runtime,
            version: AdvertisementVersion {
                epoch: DiscoveryEpoch::Volatile,
                sequence: seq,
            },
            wire_version: NonZeroU64::MIN,
            route: AdvertisementRouteInput::Direct {
                endpoints: vec![endpoint],
                protocols: vec![AdvertisedProtocol {
                    protocol,
                    schema_version: NonZeroU64::MIN,
                }],
                forwarding: ForwardingSupport::Disabled,
            },
            ttl_millis: NonZeroU64::new(ttl_ms).unwrap(),
            expires_at: AuthorityTime(expires_at_ms),
        },
        AdvertisementLimits::standard(),
    )
    .unwrap();
    let time = RouteTime {
        monotonic_millis: oracle.now_ms,
        authority: AuthorityTime(oracle.now_ms),
    };
    drop(route_cache.apply_advertisement(adv, AuthorityTime(expires_at_ms), time));

    match oracle.route_slots.get_mut(&node_idx) {
        None => {
            oracle.route_slots.insert(
                node_idx,
                ReferenceRouteSlot {
                    current_runtime: runtime_tag,
                    high_water: seq,
                    retired_runtimes: BTreeSet::new(),
                    state: ReferenceSlotState::Active {
                        ttl_ms,
                        expires_at_ms,
                    },
                },
            );
        }
        Some(slot) if slot.retired_runtimes.contains(&runtime_tag) => {}
        Some(slot) if slot.current_runtime == runtime_tag => match slot.state {
            ReferenceSlotState::Withdrawn => {}
            ReferenceSlotState::Active {
                ttl_ms: cur_ttl,
                expires_at_ms: cur_exp,
            } => {
                if seq > slot.high_water
                    || (seq == slot.high_water && ttl_ms == cur_ttl && expires_at_ms == cur_exp)
                {
                    slot.high_water = seq;
                    slot.state = ReferenceSlotState::Active {
                        ttl_ms,
                        expires_at_ms,
                    };
                }
            }
        },
        Some(slot) => {
            let live_active = matches!(
                slot.state,
                ReferenceSlotState::Active { expires_at_ms: cur_exp, .. }
                    if oracle.now_ms < cur_exp
            );
            if !live_active {
                slot.retired_runtimes.insert(slot.current_runtime);
                slot.current_runtime = runtime_tag;
                slot.high_water = seq;
                slot.state = ReferenceSlotState::Active {
                    ttl_ms,
                    expires_at_ms,
                };
            }
        }
    }

    assert_route_cache_matches_oracle(route_cache, oracle, &node, node_idx, time);
}

fn assert_route_cache_matches_oracle(
    route_cache: &RouteCache,
    oracle: &ReferenceOracle,
    node: &NodeAid,
    node_idx: usize,
    time: RouteTime,
) {
    let protocol_req = ProtocolName::try_from(Box::<str>::from("ClusterVault")).unwrap();
    let dep_alpha = deployment_id("alpha");
    let tenant_default = TenantId::default();
    let requirement = CompatibilityRequirement {
        deployment: &dep_alpha,
        tenant: &tenant_default,
        wire_version: NonZeroU64::MIN,
        protocol: &protocol_req,
        schema_version: NonZeroU64::MIN,
    };
    let resolved = route_cache.resolve(node, &requirement, time);
    assert_eq!(
        matches!(resolved, RouteResolution::Ready { .. }),
        oracle.is_route_ready(node_idx),
        "RouteCache readiness diverged from ReferenceOracle: {resolved:?}"
    );
}

fn apply_route_withdrawal(
    fixtures: &ModelPrincipals,
    oracle: &mut ReferenceOracle,
    route_cache: &mut RouteCache,
    node_idx: usize,
    runtime_tag: u8,
    seq: u64,
) {
    let node = fixtures.nodes[node_idx].node.clone();
    let runtime = RuntimeSessionId::try_from(format!("rt-{runtime_tag}").into_boxed_str()).unwrap();
    let time = RouteTime {
        monotonic_millis: oracle.now_ms,
        authority: AuthorityTime(oracle.now_ms),
    };
    let withdrawal = AdvertisementWithdrawal {
        deployment: deployment_id("alpha"),
        tenant: TenantId::default(),
        node: node.clone(),
        runtime,
        version: AdvertisementVersion {
            epoch: DiscoveryEpoch::Volatile,
            sequence: seq,
        },
        expires_at: AuthorityTime(oracle.now_ms.saturating_add(5_000)),
    };
    drop(route_cache.apply_withdrawal(
        withdrawal,
        AuthorityTime(oracle.now_ms.saturating_add(5_000)),
        time,
    ));

    match oracle.route_slots.get_mut(&node_idx) {
        None => {
            let mut retired_runtimes = BTreeSet::new();
            retired_runtimes.insert(runtime_tag);
            oracle.route_slots.insert(
                node_idx,
                ReferenceRouteSlot {
                    current_runtime: runtime_tag,
                    high_water: seq,
                    retired_runtimes,
                    state: ReferenceSlotState::Withdrawn,
                },
            );
        }
        Some(slot)
            if slot.current_runtime != runtime_tag
                || slot.retired_runtimes.contains(&runtime_tag) =>
        {
            slot.retired_runtimes.insert(runtime_tag);
        }
        Some(slot) if slot.state == ReferenceSlotState::Withdrawn => {}
        Some(slot) => {
            if seq > slot.high_water {
                slot.retired_runtimes.insert(runtime_tag);
                slot.high_water = seq;
                slot.state = ReferenceSlotState::Withdrawn;
            }
        }
    }

    assert_route_cache_matches_oracle(route_cache, oracle, &node, node_idx, time);
}

fn craft_model_binding_proof(
    fixtures: &ModelPrincipals,
    oracle: &ReferenceOracle,
    query: &BindingCheckQuery,
    presented_spki_digest: [u8; 32],
) -> TransportBindingProof {
    let expires_at_ms = oracle.now_ms.saturating_add(query.ttl_ms);
    let claimed_spki = if matches!(query.fault, FaultInjection::TamperSpki) {
        blake3::derive_key(SPKI_CONTEXT, b"forged-spki")
    } else {
        presented_spki_digest
    };
    let current_stage = oracle.node_stages[&query.node_idx];
    let key_events = if matches!(query.fault, FaultInjection::OmitKeyLog) {
        None
    } else {
        Some(
            fixtures.nodes[query.node_idx]
                .stage(current_stage)
                .key_log
                .clone(),
        )
    };
    let admission_grant = match query.fault {
        FaultInjection::OmitGrant => None,
        FaultInjection::WrongGrantIssuer => {
            let other = query.required_issuer.map_or(0, |idx| (idx + 1) % 2);
            let wrong = mint_grant_at_stage(
                &fixtures.issuers[other],
                oracle.issuer_stages[&other],
                &fixtures.nodes[query.node_idx].node,
                query.domain.as_str(),
                query.scope.to_binding(),
                expires_at_ms,
            );
            Some(Bytes::from(wrong.encode().unwrap()))
        }
        _ => oracle
            .grants
            .get(&query.node_idx)
            .map(|g| Bytes::from(g.wire.encode().unwrap())),
    };
    let mut proof = TransportBindingProof {
        node_aid: fixtures.nodes[query.node_idx].node.clone(),
        deployment: deployment_id(query.domain.as_str()),
        runtime_id: RuntimeSessionId::try_from(Box::<str>::from("rt-model")).unwrap(),
        tls_spki_blake3: claimed_spki,
        issued_at_ms: oracle.now_ms,
        expires_at_ms,
        scope: query.scope.to_binding(),
        key_events,
        admission_grant,
        signature: Bytes::new(),
    };
    let sign_stage = if matches!(query.fault, FaultInjection::WrongSigningStage) {
        (current_stage + 1) % 3
    } else {
        current_stage
    };
    proof.signature = fixtures.nodes[query.node_idx]
        .stage(sign_stage)
        .sign(&proof.signed_bytes().unwrap());
    proof
}

fn evaluate_binding_step(
    fixtures: &ModelPrincipals,
    oracle: &ReferenceOracle,
    query: &BindingCheckQuery,
) {
    let expected = oracle.expected_authorized(query);
    let spki_bytes = oracle.carrier_tags[&query.node_idx];
    let presented_spki_digest = blake3::derive_key(SPKI_CONTEXT, &spki_bytes);
    let proof = craft_model_binding_proof(fixtures, oracle, query, presented_spki_digest);

    let decoded = TransportBindingProof::decode(&proof.encode().unwrap()).unwrap();
    assert_eq!(decoded, proof);

    let spki_ok = decoded.tls_spki_blake3 == presented_spki_digest;
    let time_ok = decoded.expires_at_ms > oracle.now_ms;
    let node_unrevoked = !oracle.revoked_nodes.contains(&query.node_idx);
    let target_ok = match query.target {
        DialAuthorizationTarget::FederatedDialed(exp_idx) => {
            decoded.node_aid == fixtures.nodes[exp_idx].node
        }
        DialAuthorizationTarget::ClusterExposed(exp_dom) => {
            decoded.scope != BindingScope::FederatedPointToPoint
                && decoded.deployment == deployment_id(exp_dom.as_str())
        }
    };
    let sig_ok = fixtures
        .verifier_identity
        .verify_transport_binding(&decoded)
        .is_ok();
    let admission_ok = match (query.target, query.required_issuer) {
        (DialAuthorizationTarget::ClusterExposed(_), Some(req_issuer)) => {
            let issuer_aid = &fixtures.issuers[req_issuer].principal;
            match decoded.admission(issuer_aid, oracle.now_ms) {
                Ok(grant) => {
                    !oracle.revoked_issuers.contains(&req_issuer)
                        && fixtures
                            .verifier_identity
                            .verify_aid_signature(AidSignature {
                                signer: issuer_aid,
                                key_events: grant.key_events.as_ref(),
                                message: &grant.signed_bytes().unwrap(),
                                signature: &grant.signature,
                            })
                            .is_ok()
                }
                Err(
                    TransportBindingRefusal::MissingAdmission
                    | TransportBindingRefusal::AdmissionIssuer { .. }
                    | TransportBindingRefusal::AdmissionBinding
                    | TransportBindingRefusal::AdmissionExpired
                    | _,
                ) => false,
            }
        }
        _ => true,
    };

    let actual = spki_ok && time_ok && node_unrevoked && target_ok && sig_ok && admission_ok;
    assert_eq!(actual, expected, "reference oracle mismatch on {query:?}");
}

#[test]
fn proptest_reference_model_keri_acdc_carrier_revocation_and_replay() {
    let mut runner = TestRunner::new(ProptestConfig::with_cases(256));
    let strategy = prop_vec(trace_step_strategy(), 35..=50);
    runner
        .run(&strategy, |steps| {
            execute_model_trace(&steps);
            Ok(())
        })
        .unwrap();
}

// =============================================================================
// 2. Stepwise Cancellation / Drop-Mid-Await & Failed Boot Torture (Passing)
// =============================================================================

#[bombay::test(multi_thread, worker_threads = 4)]
async fn cancellation_torture_drop_dial_inflight_rpc_and_carrier_rotation() {
    run_bounded(Box::pin(async {
        let catalog = ControlledCatalogue::default();
        let active_turns = Arc::clone(&catalog.active_turns);
        let release_epoch = Arc::clone(&catalog.release_epoch);
        let release = Arc::clone(&catalog.release);

        let host_id = KeyedNodeIdentity::fresh("orders", listening_peer());
        let host_node = host_id.node_aid().clone();
        let mut host_open = App::begin().test_identity(host_id).open().await.unwrap();
        host_open
            .actor(catalog.workers(8).expose_federated())
            .await
            .unwrap();
        let host = host_open.ready().await.unwrap();
        let host_addr = first_locator(&host);

        let tight_limits = QueryLimits {
            max_concurrent_queries: NonZeroUsize::new(8).unwrap(),
            ..QueryLimits::standard()
        };
        let dialer_id =
            KeyedNodeIdentity::fresh("billing", listening_peer()).with_query_limits(tight_limits);
        let dialer = boot_caller(dialer_id).await;

        for budget in [0, 1, 2, 4, 8, 16] {
            poll_bounded_then_drop(
                dialer.dial::<ControlledCatalogue>(&host_addr, host_node.clone()),
                budget,
            );
        }

        let remote_cat = dialer
            .dial::<ControlledCatalogue>(&host_addr, host_node.clone())
            .await
            .unwrap();
        assert_eq!(remote_cat.ping().await.unwrap(), 1);

        let mut cancelled_handles = Vec::new();
        for _ in 0..6 {
            let client = remote_cat.clone();
            cancelled_handles.push(tokio::spawn(async move { client.gated_read().await }));
        }
        let mut surviving_handles = Vec::new();
        for _ in 0..2 {
            let client = remote_cat.clone();
            surviving_handles.push(tokio::spawn(async move { client.gated_read().await }));
        }

        await_active_turns(&active_turns, 4).await;
        for handle in cancelled_handles {
            handle.abort();
        }
        poll_bounded_then_drop(host.rotate_tls_carrier(), 0);
        poll_bounded_then_drop(dialer.rotate_tls_carrier(), 1);
        host.rotate_tls_carrier().await.unwrap();
        dialer.rotate_tls_carrier().await.unwrap();

        open_turn_gate(&release_epoch, &release);
        for handle in surviving_handles {
            let res = handle.await.unwrap();
            assert!(res.is_ok(), "surviving RPC failed: {res:?}");
        }
        sleep(Duration::from_millis(40)).await;

        let burst: Vec<_> = (0..8)
            .map(|_| {
                let client = remote_cat.clone();
                async move { client.ping().await }
            })
            .collect();
        for outcome in join_all(burst).await {
            assert!(
                outcome.is_ok(),
                "leaked query permit after cancellation: {outcome:?}"
            );
        }

        dialer.shutdown().await.unwrap();
        host.shutdown().await.unwrap();
    }))
    .await;
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn failed_boot_and_open_app_rollback_releases_actors_and_sessions() {
    run_bounded(Box::pin(async {
        let seed = boot_caller(KeyedNodeIdentity::fresh("orders", listening_peer())).await;
        let reusable_addr = first_locator(&seed);
        seed.shutdown().await.unwrap();

        let issuer = fresh_principal();
        let ungranted_net = Network::peer(Some(endpoints(&reusable_addr)), None)
            .with_admission(MeshAdmission::AcdcIssuedBy(issuer.principal.clone()));
        let failed_open = App::begin()
            .test_identity(KeyedNodeIdentity::fresh("orders", ungranted_net))
            .open()
            .await;
        assert!(failed_open.is_err(), "ungranted node must fail at open()");

        let net_a = spacious(Network::peer(Some(endpoints(&reusable_addr)), None));
        let mut open_a = App::begin()
            .test_identity(KeyedNodeIdentity::fresh("orders", net_a))
            .open()
            .await
            .unwrap();
        let _cat = open_a
            .actor(ControlledCatalogue::default().expose_federated())
            .await
            .unwrap();
        let bad_pool = open_a
            .actor(ClusterVault::default().workers(0).expose())
            .await;
        assert!(bad_pool.is_err(), "0-worker pool must refuse registration");
        let after_rollback = open_a.actor(ClusterVault::default()).await;
        assert!(
            matches!(after_rollback, Err(StartupError::RolledBack)),
            "post-refusal registration must report RolledBack: {after_rollback:?}"
        );
        open_a.shutdown().await.unwrap();

        let net_b = spacious(Network::peer(Some(endpoints(&reusable_addr)), None));
        let denying_id = KeyedNodeIdentity::fresh("orders", net_b).deny_advertising();
        let mut open_b = App::begin().test_identity(denying_id).open().await.unwrap();
        open_b
            .actor(ClusterVault::default().expose())
            .await
            .unwrap();
        let ready_err = open_b.ready().await;
        assert!(ready_err.is_err(), "denied advertisement must fail ready()");

        let net_c = spacious(Network::peer(Some(endpoints(&reusable_addr)), None));
        let successor_id = KeyedNodeIdentity::fresh("orders", net_c);
        let successor_node = successor_id.node_aid().clone();
        let successor = boot_host(successor_id).await;
        assert_eq!(first_locator(&successor), reusable_addr);

        let caller = boot_caller(KeyedNodeIdentity::fresh("billing", listening_peer())).await;
        let dialed = caller
            .dial::<ControlledCatalogue>(&reusable_addr, successor_node)
            .await
            .unwrap();
        assert_eq!(dialed.ping().await.unwrap(), 1);

        caller.shutdown().await.unwrap();
        successor.shutdown().await.unwrap();
    }))
    .await;
}

// =============================================================================
// 3. Mandatory `red_witness_*` Failing Reproductions (`G3` Defect Inversion)
// =============================================================================

/// Attack A: Node `P` rotates `K0 (sn=0) -> K1 (sn=1)` and proves `sn=1` to Target `T`.
/// An impersonator holding rotated-away `K0` presents ONLY the truncated `sn=0` inception
/// event `[icp]`. Target `T` MUST reject the stale `sn=0` rollback on both outbound dial
/// and inbound links.
#[bombay::test(multi_thread, worker_threads = 2)]
async fn red_witness_attack_a_keri_node_truncated_key_log_rollback() {
    run_bounded(Box::pin(async {
        let victim_keys = fresh_principal();
        let victim_node = victim_keys.node.clone();

        victim_keys.set_stage(1);
        let honest_p = boot_host(KeyedNodeIdentity::new(
            Arc::clone(&victim_keys),
            KeySelection::FollowActive,
            "orders",
            listening_peer(),
        ))
        .await;
        let honest_p_addr = first_locator(&honest_p);

        let target_id = KeyedNodeIdentity::fresh("billing", listening_peer());
        let target_node = target_id.node_aid().clone();
        let target = boot_host(target_id).await;
        let target_addr = first_locator(&target);

        let verified_v1 = target
            .dial::<ControlledCatalogue>(&honest_p_addr, victim_node.clone())
            .await
            .unwrap();
        assert_eq!(verified_v1.ping().await.unwrap(), 1);

        let rollback_attacker = boot_host(KeyedNodeIdentity::new(
            Arc::clone(&victim_keys),
            KeySelection::PinnedStage(0),
            "orders",
            listening_peer(),
        ))
        .await;
        let attacker_addr = first_locator(&rollback_attacker);

        let outbound_rollback = target
            .dial::<ControlledCatalogue>(&attacker_addr, victim_node)
            .await;

        let inbound_rollback = match rollback_attacker
            .dial::<ControlledCatalogue>(&target_addr, target_node)
            .await
        {
            Ok(client) => client.ping().await.is_ok(),
            Err(_) => false,
        };

        for app in [rollback_attacker, target, honest_p] {
            app.shutdown().await.unwrap();
        }

        assert!(
            outbound_rollback.is_err(),
            "Attack A: Target accepted truncated sn=0 key-log rollback from rotated-away K0 on outbound dial!"
        );
        assert!(
            !inbound_rollback,
            "Attack A: Target accepted truncated sn=0 key-log rollback from rotated-away K0 on inbound link!"
        );
    }))
    .await;
}

/// Attack B: Transferable ACDC admission issuer `I` rotates `K0 (sn=0) -> K1 (sn=1)`.
/// Target `T` boots with and verifies an `sn=1` grant from `I`. An attacker holding
/// rotated-away issuer key `K0` mints a forged `MeshAdmissionGrant` carrying only `I`'s
/// truncated `sn=0` inception event and joins `T`'s cluster. `T` MUST reject the forged grant!
#[bombay::test(multi_thread, worker_threads = 2)]
async fn red_witness_attack_b_acdc_issuer_truncated_key_log_rollback() {
    run_bounded(Box::pin(async {
        let issuer = fresh_principal();
        issuer.set_stage(1);
        let admission = || MeshAdmission::AcdcIssuedBy(issuer.principal.clone());

        let host_keys = fresh_principal();
        let host_grant = mint_grant_at_stage(
            &issuer,
            1,
            &host_keys.node,
            "orders",
            BindingScope::ClusterMember,
            NEVER_EXPIRES_MS,
        );
        let host_id = KeyedNodeIdentity::new(
            Arc::clone(&host_keys),
            KeySelection::FollowActive,
            "orders",
            listening_peer().with_admission(admission()),
        )
        .with_grant(&host_grant);
        let host_node = host_id.node_aid().clone();
        let mut host_open = App::begin().test_identity(host_id).open().await.unwrap();
        let local_vault = host_open
            .actor(ClusterVault::default().expose())
            .await
            .unwrap();
        let host = host_open.ready().await.unwrap();
        let host_addr = first_locator(&host);

        let m1_keys = fresh_principal();
        let m1_grant = mint_grant_at_stage(
            &issuer,
            1,
            &m1_keys.node,
            "orders",
            BindingScope::ClusterMember,
            NEVER_EXPIRES_MS,
        );
        let m1 = boot_caller(
            KeyedNodeIdentity::new(
                m1_keys,
                KeySelection::FollowActive,
                "orders",
                connecting_peer(&host_addr).with_admission(admission()),
            )
            .with_grant(&m1_grant),
        )
        .await;
        assert_eq!(
            await_first_commit(&m1.remote::<ClusterVault>(host_node.clone())).await,
            1
        );

        let attacker_keys = fresh_principal();
        let forged_sn0_grant = mint_grant_at_stage(
            &issuer,
            0,
            &attacker_keys.node,
            "orders",
            BindingScope::ClusterMember,
            NEVER_EXPIRES_MS,
        );
        let attacker = boot_caller(
            KeyedNodeIdentity::new(
                attacker_keys,
                KeySelection::FollowActive,
                "orders",
                spacious(Network::client(endpoints(&host_addr))).with_admission(admission()),
            )
            .with_grant(&forged_sn0_grant),
        )
        .await;
        let forged_attempt = attacker
            .remote::<ClusterVault>(host_node)
            .with_timeout(SHORT_CALL_TIMEOUT)
            .record()
            .await;
        let final_commits = local_vault.commits().await.unwrap();

        for app in [attacker, m1, host] {
            app.shutdown().await.unwrap();
        }

        assert!(
            forged_attempt.is_err() && final_commits == 1,
            "Attack B: Target admitted forged grant signed by rotated-away issuer key K0 (sn=0): {forged_attempt:?}, commits={final_commits}"
        );
    }))
    .await;
}

/// Attack C1: Peer `P` connects to Target `T` with a short-lived `MeshAdmissionGrant`
/// (`expires_at_ms = now + 3_000ms`). Once real time advances past `expires_at_ms` while
/// the TLS carrier link remains open, subsequent RPCs over the open link MUST fail closed!
#[bombay::test(multi_thread, worker_threads = 2)]
async fn red_witness_attack_c1_open_link_expired_admission_grant_rejected() {
    run_bounded(Box::pin(async {
        let issuer = fresh_principal();
        let admission = || MeshAdmission::AcdcIssuedBy(issuer.principal.clone());

        let host_keys = fresh_principal();
        let host_grant = mint_grant_at_stage(
            &issuer,
            0,
            &host_keys.node,
            "orders",
            BindingScope::ClusterMember,
            NEVER_EXPIRES_MS,
        );
        let host_id = KeyedNodeIdentity::new(
            Arc::clone(&host_keys),
            KeySelection::FollowActive,
            "orders",
            listening_peer().with_admission(admission()),
        )
        .with_grant(&host_grant);
        let host_node = host_id.node_aid().clone();
        let mut host_open = App::begin().test_identity(host_id).open().await.unwrap();
        let local_vault = host_open
            .actor(ClusterVault::default().expose())
            .await
            .unwrap();
        let host = host_open.ready().await.unwrap();
        let host_addr = first_locator(&host);

        let peer_keys = fresh_principal();
        let expires_at_ms = unix_now_ms().saturating_add(3_000);
        let short_grant = mint_grant_at_stage(
            &issuer,
            0,
            &peer_keys.node,
            "orders",
            BindingScope::ClusterMember,
            expires_at_ms,
        );
        let peer = boot_caller(
            KeyedNodeIdentity::new(
                peer_keys,
                KeySelection::FollowActive,
                "orders",
                connecting_peer(&host_addr).with_admission(admission()),
            )
            .with_grant(&short_grant),
        )
        .await;

        let vault_ref = peer.remote::<ClusterVault>(host_node);
        assert_eq!(await_first_commit(&vault_ref).await, 1);

        while unix_now_ms() <= expires_at_ms.saturating_add(100) {
            sleep(Duration::from_millis(40)).await;
        }

        let post_expiry = vault_ref.with_timeout(SHORT_CALL_TIMEOUT).record().await;
        let final_commits = local_vault.commits().await.unwrap();

        peer.shutdown().await.unwrap();
        host.shutdown().await.unwrap();

        assert!(
            post_expiry.is_err() && final_commits == 1,
            "Attack C1: Expired 3_000ms MeshAdmissionGrant continued authorizing RPCs on open 24h TLS carrier: {post_expiry:?}, commits={final_commits}"
        );
    }))
    .await;
}

/// Attack C2: Peer `P` connects to Target `T` under `MeshAdmission::AcdcIssuedBy(issuer)`.
/// `T` then permanently revokes `issuer` via `evict_principal_permanently(issuer)`.
/// Subsequent RPCs from `P` over its already-open link MUST be rejected!
#[bombay::test(multi_thread, worker_threads = 2)]
async fn red_witness_attack_c2_open_link_revoked_admission_issuer_rejected() {
    run_bounded(Box::pin(async {
        let issuer = fresh_principal();
        let admission = || MeshAdmission::AcdcIssuedBy(issuer.principal.clone());

        let host_keys = fresh_principal();
        let host_grant = mint_grant_at_stage(
            &issuer,
            0,
            &host_keys.node,
            "orders",
            BindingScope::ClusterMember,
            NEVER_EXPIRES_MS,
        );
        let host_id = KeyedNodeIdentity::new(
            Arc::clone(&host_keys),
            KeySelection::FollowActive,
            "orders",
            listening_peer().with_admission(admission()),
        )
        .with_grant(&host_grant);
        let host_node = host_id.node_aid().clone();
        let mut host_open = App::begin().test_identity(host_id).open().await.unwrap();
        let local_vault = host_open
            .actor(ClusterVault::default().expose())
            .await
            .unwrap();
        let host_control = host_open.mesh_control();
        let host = host_open.ready().await.unwrap();
        let host_addr = first_locator(&host);

        let peer_keys = fresh_principal();
        let peer_grant = mint_grant_at_stage(
            &issuer,
            0,
            &peer_keys.node,
            "orders",
            BindingScope::ClusterMember,
            NEVER_EXPIRES_MS,
        );
        let peer = boot_caller(
            KeyedNodeIdentity::new(
                peer_keys,
                KeySelection::FollowActive,
                "orders",
                connecting_peer(&host_addr).with_admission(admission()),
            )
            .with_grant(&peer_grant),
        )
        .await;

        let vault_ref = peer.remote::<ClusterVault>(host_node);
        assert_eq!(await_first_commit(&vault_ref).await, 1);

        let _report = host_control
            .evict_principal_permanently(issuer.principal.clone())
            .await;

        let post_revoke = vault_ref.with_timeout(SHORT_CALL_TIMEOUT).record().await;
        let final_commits = local_vault.commits().await.unwrap();

        peer.shutdown().await.unwrap();
        host.shutdown().await.unwrap();

        assert!(
            post_revoke.is_err() && final_commits == 1,
            "Attack C2: Permanently revoking ACDC admission issuer failed to cut already-open link admitted by that issuer: {post_revoke:?}, commits={final_commits}"
        );
    }))
    .await;
}

/// Attack D1: Routed call arriving over Router `R` before `genuine` links directly to `T`
/// inserts `(caller_node, rt_routed)` into `T.replay`. Once `genuine` links directly to `T`
/// proving `rt_direct != rt_routed`, `check_link_runtime` short-circuits on `replay.has_reached`
/// and fails to refuse `rt_routed`!
#[bombay::test(multi_thread, worker_threads = 4)]
async fn red_witness_attack_d1_routed_call_poisons_replay_bypassing_direct_link_runtime() {
    run_bounded(Box::pin(async {
        let sim = |node: &NodeAid, net: Network| {
            SimulatedMeshIdentity::new(node.clone(), deployment_id("orders"), net, SIM_SECRET)
        };
        let router_node = fresh_principal().node.clone();
        let host_node = fresh_principal().node.clone();
        let shared_caller_node = fresh_principal().node.clone();

        let router = boot_caller(sim(
            &router_node,
            spacious(Network::router(endpoints(LOOPBACK_EPHEMERAL))),
        ))
        .await;
        let router_addr = first_locator(&router);

        let mut host_open = App::begin()
            .test_identity(sim(
                &host_node,
                listening_peer().with_upstream(endpoints(&router_addr)),
            ))
            .open()
            .await
            .unwrap();
        let local_vault = host_open
            .actor(ClusterVault::default().expose())
            .await
            .unwrap();
        let host = host_open.ready().await.unwrap();
        let host_addr = first_locator(&host);

        let routed_spoof = boot_caller(sim(
            &shared_caller_node,
            spacious(Network::client(endpoints(&router_addr))),
        ))
        .await;
        let from_routed = routed_spoof.remote::<ClusterVault>(host_node.clone());
        assert_eq!(await_first_commit(&from_routed).await, 1);

        let genuine_direct =
            boot_caller(sim(&shared_caller_node, connecting_peer(&host_addr))).await;
        let from_genuine = genuine_direct.remote::<ClusterVault>(host_node);
        assert_eq!(await_first_commit(&from_genuine).await, 2);

        let poisoned_bypass = from_routed.with_timeout(SHORT_CALL_TIMEOUT).record().await;
        let final_commits = local_vault.commits().await.unwrap();

        for app in [genuine_direct, routed_spoof, host, router] {
            app.shutdown().await.unwrap();
        }

        assert!(
            poisoned_bypass.is_err() && final_commits == 2,
            "Attack D1: Replay cache entry from pre-link routed call permanently bypassed check_link_runtime after direct link established: {poisoned_bypass:?}, commits={final_commits}"
        );
    }))
    .await;
}

/// Attack D2: Even when `genuine_direct` is ALREADY directly linked to `T` first (so
/// unforwarded calls from `spoof` over Router `R` ARE initially refused), sending ONE
/// forwarded call `.via(gateway)` skips `check_link_runtime` (`forwarding.is_some()`),
/// poisons `T.replay` with `(shared_caller_node, rt_spoof)`, and unlocks all subsequent
/// unforwarded calls from `spoof`!
#[bombay::test(multi_thread, worker_threads = 4)]
async fn red_witness_attack_d2_forwarded_call_poisons_replay_bypassing_active_direct_link_runtime()
{
    run_bounded(Box::pin(async {
        let keyed = |principal: &Arc<RotatingPrincipal>, net: Network| {
            KeyedNodeIdentity::new(
                Arc::clone(principal),
                KeySelection::FollowActive,
                "orders",
                net,
            )
        };
        let router_keys = fresh_principal();
        let gateway_keys = fresh_principal();
        let host_keys = fresh_principal();
        let shared_caller_keys = fresh_principal();
        let gateway_node = gateway_keys.node.clone();
        let host_node = host_keys.node.clone();

        let router = boot_caller(keyed(
            &router_keys,
            spacious(Network::router(endpoints(LOOPBACK_EPHEMERAL))),
        ))
        .await;
        let router_addr = first_locator(&router);

        let mut host_open = App::begin()
            .test_identity(keyed(
                &host_keys,
                listening_peer().with_upstream(endpoints(&router_addr)),
            ))
            .open()
            .await
            .unwrap();
        let local_vault = host_open
            .actor(ClusterVault::default().expose())
            .await
            .unwrap();
        let host = host_open.ready().await.unwrap();
        let host_addr = first_locator(&host);

        let gateway_net = spacious(Network::router(endpoints(LOOPBACK_EPHEMERAL))).with_upstream(
            ConnectionEndpoints::new(vec![router_addr.clone(), host_addr.clone()]),
        );
        let gateway_open = App::begin()
            .test_identity(keyed(&gateway_keys, gateway_net))
            .with_forwarding(ForwardingConfig::standard())
            .open()
            .await
            .unwrap();
        let gateway = gateway_open.ready().await.unwrap();

        let genuine_direct =
            boot_caller(keyed(&shared_caller_keys, connecting_peer(&host_addr))).await;
        let from_genuine = genuine_direct.remote::<ClusterVault>(host_node.clone());
        assert_eq!(await_first_commit(&from_genuine).await, 1);

        let spoof = boot_caller(keyed(
            &shared_caller_keys,
            spacious(Network::client(endpoints(&router_addr))),
        ))
        .await;
        let from_spoof = spoof.remote::<ClusterVault>(host_node);
        let initial_unforwarded = from_spoof
            .clone()
            .with_timeout(Duration::from_millis(250))
            .record()
            .await;
        assert!(initial_unforwarded.is_err());
        assert_eq!(local_vault.commits().await.unwrap(), 1);

        let via_gateway = await_first_commit(&from_spoof.clone().via(gateway_node)).await;
        assert_eq!(via_gateway, 2);

        let unforwarded_after_poison = from_spoof.with_timeout(SHORT_CALL_TIMEOUT).record().await;
        let final_commits = local_vault.commits().await.unwrap();

        for app in [spoof, genuine_direct, host, gateway, router] {
            app.shutdown().await.unwrap();
        }

        assert!(
            unforwarded_after_poison.is_err() && final_commits == 2,
            "Attack D2: One forwarded call poisoned replay cache and unlocked direct unforwarded runtime-spoofing bypass: {unforwarded_after_poison:?}, commits={final_commits}"
        );
    }))
    .await;
}

/// Attack E1: Displacing a `DialedSession` from the bounded LRU cache while an RPC is
/// actively in flight on its `RemoteRef<A>` MUST NOT eagerly close the underlying Zenoh
/// session and kill the in-flight RPC mid-call!
#[bombay::test(multi_thread, worker_threads = 4)]
async fn red_witness_attack_e1_dial_eviction_aborts_inflight_rpc() {
    run_bounded(Box::pin(async {
        let catalog = ControlledCatalogue::default();
        let active_turns = Arc::clone(&catalog.active_turns);
        let release_epoch = Arc::clone(&catalog.release_epoch);
        let release = Arc::clone(&catalog.release);

        let host_id = KeyedNodeIdentity::fresh("orders", listening_ports(17));
        let host_node = host_id.node_aid().clone();
        let mut host_open = App::begin().test_identity(host_id).open().await.unwrap();
        host_open.actor(catalog.expose_federated()).await.unwrap();
        let host = host_open.ready().await.unwrap();
        let locators = host.bound_locators();
        assert_eq!(locators.len(), 17);

        let dialer = boot_caller(KeyedNodeIdentity::fresh("billing", listening_peer())).await;

        let ref0 = dialer
            .dial::<ControlledCatalogue>(&locators[0], host_node.clone())
            .await
            .unwrap();
        let inflight_ref = ref0.clone();
        let inflight_task = tokio::spawn(async move { inflight_ref.gated_read().await });
        await_active_turns(&active_turns, 1).await;

        for locator in &locators[1..17] {
            let _client = dialer
                .dial::<ControlledCatalogue>(locator, host_node.clone())
                .await
                .unwrap();
        }

        open_turn_gate(&release_epoch, &release);
        let inflight_outcome = inflight_task.await.unwrap();

        dialer.shutdown().await.unwrap();
        host.shutdown().await.unwrap();

        assert!(
            inflight_outcome.is_ok(),
            "Attack E1: LRU cache eviction eagerly closed DialedSession and aborted an active in-flight RPC: {inflight_outcome:?}"
        );
    }))
    .await;
}

/// Attack E2: Recent RPC traffic on an already-dialed `RemoteRef<A>` (`ref0`) MUST promote
/// `ref0`'s session in `DialedSessions` ahead of an idle session (`ref1`) when a subsequent
/// dial triggers LRU eviction!
#[bombay::test(multi_thread, worker_threads = 4)]
async fn red_witness_attack_e2_dial_lru_ignores_rpc_activity() {
    run_bounded(Box::pin(async {
        let host_id = KeyedNodeIdentity::fresh("orders", listening_ports(17));
        let host_node = host_id.node_aid().clone();
        let host = boot_host(host_id).await;
        let locators = host.bound_locators();
        assert_eq!(locators.len(), 17);

        let dialer = boot_caller(KeyedNodeIdentity::fresh("billing", listening_peer())).await;

        let mut refs = Vec::with_capacity(16);
        for locator in &locators[..16] {
            refs.push(
                dialer
                    .dial::<ControlledCatalogue>(locator, host_node.clone())
                    .await
                    .unwrap(),
            );
        }

        for _ in 0..5 {
            assert!(refs[0].ping().await.is_ok());
        }

        let ref16 = dialer
            .dial::<ControlledCatalogue>(&locators[16], host_node)
            .await
            .unwrap();
        assert!(ref16.ping().await.is_ok());

        let hot_ref0_after = refs[0]
            .clone()
            .with_timeout(Duration::from_secs(5))
            .ping()
            .await;

        dialer.shutdown().await.unwrap();
        host.shutdown().await.unwrap();

        assert!(
            hot_ref0_after.is_ok(),
            "Attack E2: DialedSessions evicted actively-used ref0 instead of idle ref1 because RPC activity never promotes LRU order: {hot_ref0_after:?}"
        );
    }))
    .await;
}

/// Attack E3: Firing 8 concurrent cold `running.dial::<A>(locator, expected_aid)` calls to
/// the same peer MUST coalesce via single-flight sharing into 1 TLS handshake / session
/// instead of stampeding the peer with 8 parallel handshakes and failing tight session caps!
#[bombay::test(multi_thread, worker_threads = 4)]
async fn red_witness_attack_e3_cold_dial_stampede_single_flight() {
    run_bounded(Box::pin(async {
        let host_telemetry = Arc::new(CryptoTelemetry::default());
        let mut tight_host_net = Network::peer(Some(endpoints(LOOPBACK_EPHEMERAL)), None);
        tight_host_net.max_sessions = NonZeroUsize::new(2).unwrap();
        tight_host_net.max_pending_links = NonZeroUsize::new(4).unwrap();
        tight_host_net.max_tls_connections = NonZeroUsize::new(2).unwrap();

        let host_id = KeyedNodeIdentity::fresh("orders", tight_host_net)
            .with_telemetry(Arc::clone(&host_telemetry));
        let host_node = host_id.node_aid().clone();
        let host = boot_host(host_id).await;
        let host_addr = first_locator(&host);
        let baseline_verifications = host_telemetry.verified_bindings.load(Ordering::Acquire);

        let dialer =
            Arc::new(boot_caller(KeyedNodeIdentity::fresh("billing", listening_peer())).await);
        let start_gate = Arc::new(Barrier::new(8));

        let mut dial_tasks = Vec::with_capacity(8);
        for _ in 0..8 {
            let app = Arc::clone(&dialer);
            let gate = Arc::clone(&start_gate);
            let addr = host_addr.clone();
            let target = host_node.clone();
            dial_tasks.push(tokio::spawn(async move {
                gate.wait().await;
                let client = app
                    .dial::<ControlledCatalogue>(&addr, target)
                    .await
                    .map_err(|err| format!("dial failed: {err}"))?;
                client
                    .ping()
                    .await
                    .map_err(|err| format!("ping failed: {err}"))
            }));
        }

        let results = join_all(dial_tasks).await;
        let peer_handshakes = host_telemetry
            .verified_bindings
            .load(Ordering::Acquire)
            .saturating_sub(baseline_verifications);
        let all_succeeded = results.iter().all(|join| matches!(join, Ok(Ok(_))));

        Arc::try_unwrap(dialer).unwrap().shutdown().await.unwrap();
        host.shutdown().await.unwrap();

        assert!(
            all_succeeded && peer_handshakes == 1,
            "Attack E3: 8 concurrent cold dials stampeded peer with {peer_handshakes} TLS handshakes instead of single-flight coalescing (all_succeeded={all_succeeded}): {results:?}"
        );
    }))
    .await;
}

/// Attack F1: Configuring a small outbound concurrency cap (`max_concurrent_queries = 2`) and
/// firing 12 concurrent slow RPCs MUST queue requests cleanly behind at most 2 active outbound
/// workers (`peak_protect <= 2`, all 12 succeed) instead of spawning unbounded `JoinSet` tasks
/// and failing 10/12 calls immediately with `Refused(QueryCapacity)`!
#[bombay::test(multi_thread, worker_threads = 4)]
async fn red_witness_attack_f1_outbound_pool_concurrency_cap_queues_slow_calls() {
    run_bounded(Box::pin(async {
        let telemetry = Arc::new(CryptoTelemetry {
            protect_delay: Duration::from_millis(25),
            ..CryptoTelemetry::default()
        });
        let catalog = ControlledCatalogue {
            hold_duration: Duration::from_millis(25),
            ..ControlledCatalogue::default()
        };
        let peak_turns = Arc::clone(&catalog.peak_turns);

        let limits = QueryLimits {
            max_concurrent_queries: NonZeroUsize::new(2).unwrap(),
            ..QueryLimits::standard()
        };
        let identity = KeyedNodeIdentity::fresh("orders", listening_peer())
            .with_query_limits(limits)
            .with_telemetry(Arc::clone(&telemetry));
        let own_node = identity.node_aid().clone();

        let mut open_app = App::begin().test_identity(identity).open().await.unwrap();
        open_app
            .actor(catalog.workers(2).expose_federated())
            .await
            .unwrap();
        let app = open_app.ready().await.unwrap();

        let loopback_ref = app.remote::<ControlledCatalogue>(own_node);
        let calls: Vec<_> = (0..12)
            .map(|_| {
                let client = loopback_ref.clone();
                async move { client.paced_read().await }
            })
            .collect();
        let outcomes = join_all(calls).await;
        let succeeded = outcomes.iter().filter(|res| res.is_ok()).count();
        let observed_peak_protect = telemetry.peak_protect.load(Ordering::Acquire);
        let observed_peak_turns = peak_turns.load(Ordering::Acquire);

        app.shutdown().await.unwrap();

        assert!(
            succeeded == 12 && observed_peak_protect <= 2 && observed_peak_turns <= 2,
            "Attack F1: OutboundMeshPool spawned unbounded JoinSet instead of queueing behind concurrency cap=2 (succeeded={succeeded}/12, peak_protect={observed_peak_protect}, peak_turns={observed_peak_turns})"
        );
    }))
    .await;
}

/// Attack F2: Local-loopback exposure (`Inbound::Local` in `exposure::serve`) drains an
/// uncharged `mpsc::channel(64)` immediately into `answering.spawn(...)` (`JoinSet`),
/// allowing peak concurrent inbound verification/execution tasks to blow past `IN_FLIGHT` (64)!
#[bombay::test(multi_thread, worker_threads = 4)]
async fn red_witness_attack_f2_local_loopback_exposure_unbounded_joinset_exceeds_inflight_cap() {
    run_bounded(Box::pin(async {
        let telemetry = Arc::new(CryptoTelemetry {
            verify_delay: Duration::from_millis(60),
            ..CryptoTelemetry::default()
        });
        let limits = QueryLimits {
            max_concurrent_queries: NonZeroUsize::new(128).unwrap(),
            ..QueryLimits::standard()
        };
        let identity = KeyedNodeIdentity::fresh("orders", listening_peer())
            .with_query_limits(limits)
            .with_telemetry(Arc::clone(&telemetry));
        let own_node = identity.node_aid().clone();

        let mut open_app = App::begin().test_identity(identity).open().await.unwrap();
        open_app
            .actor(ControlledCatalogue::default().expose())
            .await
            .unwrap();
        let app = open_app.ready().await.unwrap();

        let loopback_ref = app.remote::<ControlledCatalogue>(own_node);
        let calls: Vec<_> = (0..96)
            .map(|_| {
                let client = loopback_ref.clone();
                async move { client.ping().await }
            })
            .collect();
        let _outcomes = join_all(calls).await;
        let peak_inbound_verify = telemetry.peak_verify.load(Ordering::Acquire);

        app.shutdown().await.unwrap();

        assert!(
            peak_inbound_verify <= 64,
            "Attack F2: exposure::serve spawned {peak_inbound_verify} concurrent answering tasks on local loopback, exceeding IN_FLIGHT=64!"
        );
    }))
    .await;
}

/// Attack G1: `LinkPolicy::verify` converts `rustls_pki_types::UnixTime` via
/// `now.as_secs().saturating_mul(1_000)`, truncating up to 999ms off the clock and accepting
/// `MeshAdmissionGrant`s that have ALREADY expired in millisecond wall-clock time!
#[bombay::test(multi_thread, worker_threads = 2)]
async fn red_witness_attack_g1_subsecond_expired_grant_accepted_via_second_truncation() {
    run_bounded(Box::pin(async {
        let issuer = fresh_principal();
        let holder = fresh_principal();

        loop {
            let remainder = unix_now_ms() % 1_000;
            if (300..900).contains(&remainder) {
                break;
            }
            sleep(Duration::from_millis(40)).await;
        }

        let now = unix_now_ms();
        let already_expired_ms = now.saturating_sub(100);
        assert!(already_expired_ms < now);

        let expired_grant = mint_grant_at_stage(
            &issuer,
            0,
            &holder.node,
            "orders",
            BindingScope::ClusterMember,
            already_expired_ms,
        );
        let net =
            listening_peer().with_admission(MeshAdmission::AcdcIssuedBy(issuer.principal.clone()));
        let identity = KeyedNodeIdentity::new(holder, KeySelection::FollowActive, "orders", net)
            .with_grant(&expired_grant);

        let opened = App::begin().test_identity(identity).open().await;
        let accepted = opened.is_ok();
        if let Ok(app) = opened {
            app.shutdown().await.unwrap();
        }

        assert!(
            !accepted,
            "Attack G1: LinkPolicy::verify truncated UnixTime to whole seconds and accepted a MeshAdmissionGrant that expired 100ms ago!"
        );
    }))
    .await;
}

/// Attack G2: Raising a finite authority floor (`evict_principal(issuer, AuthorityRevision::new(1))`)
/// on the mesh's `AcdcIssuedBy(issuer)` principal MUST refuse unrevisioned `MeshAdmissionGrant`s
/// from `issuer` (per `RevocationFloors::is_evicted`: unrevisioned roles fail any non-open floor).
#[bombay::test(multi_thread, worker_threads = 2)]
async fn red_witness_attack_g2_finite_issuer_floor_fails_to_revoke_unrevisioned_grants() {
    run_bounded(Box::pin(async {
        let issuer = fresh_principal();
        let admission = || MeshAdmission::AcdcIssuedBy(issuer.principal.clone());

        let host_keys = fresh_principal();
        let host_grant = mint_grant_at_stage(
            &issuer,
            0,
            &host_keys.node,
            "orders",
            BindingScope::ClusterMember,
            NEVER_EXPIRES_MS,
        );
        let host_id = KeyedNodeIdentity::new(
            Arc::clone(&host_keys),
            KeySelection::FollowActive,
            "orders",
            listening_peer().with_admission(admission()),
        )
        .with_grant(&host_grant);
        let host_node = host_id.node_aid().clone();
        let mut host_open = App::begin().test_identity(host_id).open().await.unwrap();
        let local_vault = host_open
            .actor(ClusterVault::default().expose())
            .await
            .unwrap();
        let host_control = host_open.mesh_control();
        let host = host_open.ready().await.unwrap();
        let host_addr = first_locator(&host);

        let _report = host_control
            .evict_principal(issuer.principal.clone(), AuthorityRevision::new(1))
            .await;

        let peer_keys = fresh_principal();
        let stale_grant = mint_grant_at_stage(
            &issuer,
            0,
            &peer_keys.node,
            "orders",
            BindingScope::ClusterMember,
            NEVER_EXPIRES_MS,
        );
        let peer = boot_caller(
            KeyedNodeIdentity::new(
                peer_keys,
                KeySelection::FollowActive,
                "orders",
                spacious(Network::client(endpoints(&host_addr))).with_admission(admission()),
            )
            .with_grant(&stale_grant),
        )
        .await;
        let attempt = peer
            .remote::<ClusterVault>(host_node)
            .with_timeout(SHORT_CALL_TIMEOUT)
            .record()
            .await;
        let commits = local_vault.commits().await.unwrap();

        peer.shutdown().await.unwrap();
        host.shutdown().await.unwrap();

        assert_eq!(commits, 0);
        assert!(
            matches!(
                attempt,
                Err(RemoteCallError::Refused(_) | RemoteCallError::Uncertain(_))
            ),
            "Attack G2: Unrevisioned MeshAdmissionGrant bypassed finite AuthorityRevision(1) floor on its issuer: {attempt:?}"
        );
    }))
    .await;
}

/// Attack G3: `MeshLinkAuthorizer` (`remote/tls/link_acl.rs:46-51`) delegates to
/// `BombayLinkAuthorizer::names_only_owner`, which treats `"discover"` in `OWNER_MARKERS`
/// as an unfollowed owner marker even after `"node/<gateway_aid>"` was already verified —
/// silently dropping `DeclareQueryable` and `Reply` on `bombay/v1-gw/node/<gateway>/discover`
/// and breaking two-hop gateway forwarding (`App::enable_forwarding` / `RemoteRef::via`) for
/// every `ClusterMember` (`Network::peer`) gateway!
#[bombay::test(multi_thread, worker_threads = 4)]
async fn red_witness_attack_g3_link_acl_blocks_cluster_member_gateway_discover_route() {
    run_bounded(Box::pin(async {
        let host_id = KeyedNodeIdentity::fresh("orders", listening_peer());
        let host_node = host_id.node_aid().clone();
        let mut host_open = App::begin().test_identity(host_id).open().await.unwrap();
        host_open
            .actor(ClusterVault::default().expose())
            .await
            .unwrap();
        let host = host_open.ready().await.unwrap();
        let host_addr = first_locator(&host);

        let gateway_net = spacious(Network::peer(
            Some(endpoints(LOOPBACK_EPHEMERAL)),
            Some(endpoints(&host_addr)),
        ));
        let gateway_id = KeyedNodeIdentity::fresh("orders", gateway_net);
        let gateway_node = gateway_id.node_aid().clone();
        let gateway_open = App::begin()
            .test_identity(gateway_id)
            .with_forwarding(ForwardingConfig::standard())
            .open()
            .await
            .unwrap();
        let gateway = gateway_open.ready().await.unwrap();
        let gateway_addr = first_locator(&gateway);

        let caller = boot_caller(KeyedNodeIdentity::fresh(
            "orders",
            connecting_peer(&gateway_addr),
        ))
        .await;
        let forwarded_ref = caller.remote::<ClusterVault>(host_node).via(gateway_node);
        let outcome = timeout(Duration::from_secs(15), async {
            loop {
                match forwarded_ref
                    .clone()
                    .with_timeout(POSITIVE_CALL_TIMEOUT)
                    .record()
                    .await
                {
                    Ok(total) => break Ok(total),
                    Err(RemoteCallError::Refused(RemoteRefusal::Unreachable)) => {
                        sleep(Duration::from_millis(25)).await;
                    }
                    Err(other) => break Err(other),
                }
            }
        })
        .await;

        for app in [caller, gateway, host] {
            app.shutdown().await.unwrap();
        }

        assert!(
            matches!(outcome, Ok(Ok(1))),
            "Attack G3: MeshLinkAuthorizer / BombayLinkAuthorizer dropped ClusterMember gateway route bombay/v1-gw/node/<gw>/discover due to trailing 'discover' marker: {outcome:?}"
        );
    }))
    .await;
}

// =============================================================================
// 4. Supplemental Pre-Approved Repository Scan Traps (`[TRAP-F1-*]`)
// =============================================================================

/// `[TRAP-F1-2]`: One churning principal `(P, r0..r4095)` opening 4,096 distinct runtime
/// sessions fills `REPLAY_SESSIONS` (4,096) on `host`, permanently locking out a distinct
/// honest principal `(Q, r0)` until node restart!
#[bombay::test(multi_thread, worker_threads = 8)]
async fn red_witness_trap_f1_2_replay_window_session_capacity_permanent_lockout() {
    let body: Pin<Box<dyn Future<Output = ()> + Send>> = Box::pin(async {
        let host_sim = |node: &NodeAid| {
            let mut n = listening_peer();
            let cap = NonZeroUsize::new(8_192).unwrap();
            n.max_sessions = cap;
            n.max_pending_links = cap;
            n.max_tls_connections = cap;
            n.max_retained_queries = NonZeroUsize::new(512).unwrap();
            n.open_timeout = Duration::from_secs(5);
            SimulatedMeshIdentity::new(node.clone(), deployment_id("orders"), n, SIM_SECRET)
        };
        let client_sim = |node: &NodeAid, host_addr: &str| {
            let mut n = Network::client(endpoints(host_addr));
            let cap = NonZeroUsize::new(4).unwrap();
            n.max_sessions = cap;
            n.max_pending_links = cap;
            n.max_tls_connections = cap;
            n.open_timeout = Duration::from_secs(5);
            SimulatedMeshIdentity::new(node.clone(), deployment_id("orders"), n, SIM_SECRET)
        };

        let host_node = fresh_principal().node.clone();
        let churn_node = fresh_principal().node.clone();
        let honest_node = fresh_principal().node.clone();

        let host = boot_host(host_sim(&host_node)).await;
        let host_addr = first_locator(&host);

        let admitted = Arc::new(AtomicUsize::new(0));
        let mut churn_tasks = Vec::with_capacity(8);
        for _ in 0..8 {
            let addr = host_addr.clone();
            let churn = churn_node.clone();
            let target = host_node.clone();
            let counter = Arc::clone(&admitted);
            churn_tasks.push(tokio::spawn(async move {
                while counter.load(Ordering::Acquire) < 4_096 {
                    let Ok(open_app) = App::begin()
                        .test_identity(client_sim(&churn, &addr))
                        .open()
                        .await
                    else {
                        continue;
                    };
                    let Ok(client_app) = open_app.ready().await else {
                        continue;
                    };
                    let res = client_app
                        .remote::<ClusterVault>(target.clone())
                        .with_timeout(Duration::from_secs(5))
                        .record()
                        .await;
                    drop(client_app.shutdown().await);
                    if res.is_ok() {
                        counter.fetch_add(1, Ordering::AcqRel);
                    }
                }
            }));
        }
        drop(join_all(churn_tasks).await);

        let honest_app = boot_caller(client_sim(&honest_node, &host_addr)).await;
        let honest_outcome = honest_app
            .remote::<ClusterVault>(host_node)
            .with_timeout(Duration::from_secs(5))
            .record()
            .await;

        honest_app.shutdown().await.unwrap();
        host.shutdown().await.unwrap();

        assert!(
            honest_outcome.unwrap() >= 4_097,
            "[TRAP-F1-2]: Churning principal exhausted REPLAY_SESSIONS=4096 and permanently locked out distinct honest principal Q"
        );
    });
    timeout(Duration::from_secs(600), body).await.unwrap();
}

/// `[TRAP-F1-4]`: `RunningApp::serve` / `serve_until_shutdown` has no HTTP request-head
/// deadline or shutdown drain bound, allowing a single partial-header TCP socket to hang
/// shutdown indefinitely past `ShutdownBudget`!
#[bombay::test(multi_thread, worker_threads = 2)]
async fn red_witness_trap_f1_4_public_http_serve_hangs_past_shutdown_budget_on_partial_head() {
    run_bounded(Box::pin(async {
        let probe = bind_listener("127.0.0.1:0".parse::<SocketAddr>().unwrap())
            .await
            .unwrap();
        let addr = probe.local_addr().unwrap();
        drop(probe);

        let budget =
            ShutdownBudget::new(Duration::from_millis(500), Duration::from_millis(100)).unwrap();
        let open_app = App::begin().shutdown_budget(budget).open().await.unwrap();
        let running = open_app.ready().await.unwrap();
        let stop = running.stop_handle();

        let router = Router::new().route("/health", get(|| async { "ok" }));
        let serve_task = tokio::spawn(async move { running.serve(addr, router).await });

        let mut slow_client = loop {
            if let Ok(stream) = TcpStream::connect(addr).await {
                break stream;
            }
            sleep(Duration::from_millis(10)).await;
        };
        slow_client
            .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n")
            .await
            .unwrap();
        sleep(Duration::from_millis(50)).await;

        stop.stop();
        let bounded = timeout(Duration::from_millis(2_200), serve_task).await;
        drop(slow_client);

        assert!(
            matches!(bounded, Ok(Ok(Ok(())))),
            "[TRAP-F1-4]: RunningApp::serve hung past ShutdownBudget (500ms) for >2.2s on an incomplete HTTP request head: {bounded:?}"
        );
    }))
    .await;
}

/// `[TRAP-F1-5]`: `StartedApp::retire` awaits unbounded `mesh.withdraw()` BEFORE
/// `custody.retire()` enforces `ShutdownBudget`, so one hung remote call blocks
/// `running.shutdown()` forever!
#[bombay::test(multi_thread, worker_threads = 2)]
async fn red_witness_trap_f1_5_mesh_shutdown_ignores_budget_on_hung_remote_call() {
    run_bounded(Box::pin(async {
        let catalog = ControlledCatalogue::default();
        let active_turns = Arc::clone(&catalog.active_turns);
        let release_epoch = Arc::clone(&catalog.release_epoch);
        let release = Arc::clone(&catalog.release);

        let budget =
            ShutdownBudget::new(Duration::from_millis(500), Duration::from_millis(100)).unwrap();
        let host_id = KeyedNodeIdentity::fresh("orders", listening_peer());
        let host_node = host_id.node_aid().clone();
        let mut host_open = App::begin()
            .shutdown_budget(budget)
            .test_identity(host_id)
            .open()
            .await
            .unwrap();
        host_open.actor(catalog.expose_federated()).await.unwrap();
        let host = host_open.ready().await.unwrap();
        let host_addr = first_locator(&host);

        let caller = boot_caller(KeyedNodeIdentity::fresh("billing", listening_peer())).await;
        let client = caller
            .dial::<ControlledCatalogue>(&host_addr, host_node)
            .await
            .unwrap();
        let hung_call = tokio::spawn(async move { client.gated_read().await });
        await_active_turns(&active_turns, 1).await;

        let shutdown_outcome = timeout(Duration::from_millis(2_200), host.shutdown()).await;
        open_turn_gate(&release_epoch, &release);
        drop(hung_call.await);
        caller.shutdown().await.unwrap();

        let settled = shutdown_outcome.expect(
            "[TRAP-F1-5]: running.shutdown() hung forever in mesh.withdraw() instead of honoring 500ms ShutdownBudget!",
        );
        assert!(
            matches!(settled, Err(ShutdownError::Unclean { .. })),
            "[TRAP-F1-5]: expected ShutdownError::Unclean on hung remote turn, got {settled:?}"
        );
    }))
    .await;
}

/// `[TRAP-F1-7]`: Two actors on the same node publishing to the same `verified_with_replay(16)`
/// topic declare colliding `topic_admission_key(node_aid, topic)` queryables without actor
/// disambiguation, dropping sibling publisher events from replay!
#[bombay::test(multi_thread, worker_threads = 4)]
async fn red_witness_trap_f1_7_multi_actor_same_node_topic_replay_drops_sibling_events() {
    run_bounded(Box::pin(async {
        let host_id = KeyedNodeIdentity::fresh("orders", listening_peer());
        let host_node = host_id.node_aid().clone();
        let mut host_open = App::begin().test_identity(host_id).open().await.unwrap();
        let owner_a = host_open.actor(ClusterVault::default()).await.unwrap();
        let owner_b = host_open
            .actor(SecondaryPublisherOwner::default())
            .await
            .unwrap();
        let host_topics = host_open.topics();
        let host = host_open.ready().await.unwrap();
        let host_addr = first_locator(&host);

        let topic = TopicName::try_from("events/ledger").unwrap();
        let gate = TopicSubscriberGate::verified_with_replay(TopicReplayCapacity::new(16).unwrap());
        let cfg_a = TopicPublisherConfig::standard()
            .with_actor_name(ActorName::try_from(Box::<str>::from("pub-alpha")).unwrap())
            .with_subscriber_gate(gate);
        let cfg_b = TopicPublisherConfig::standard()
            .with_actor_name(ActorName::try_from(Box::<str>::from("pub-beta")).unwrap())
            .with_subscriber_gate(gate);

        let pub_a = host_topics
            .publisher::<ClusterVault, u64>(&owner_a, topic.clone(), cfg_a)
            .await
            .unwrap();
        let pub_b = host_topics
            .publisher::<SecondaryPublisherOwner, u64>(&owner_b, topic.clone(), cfg_b)
            .await
            .unwrap();

        for val in [10_u64, 11, 12] {
            let _receipt = pub_a.publish(&val).await.unwrap();
        }
        for val in [20_u64, 21, 22] {
            let _receipt = pub_b.publish(&val).await.unwrap();
        }

        let mut sub_open = App::begin()
            .test_identity(KeyedNodeIdentity::fresh(
                "orders",
                connecting_peer(&host_addr),
            ))
            .open()
            .await
            .unwrap();
        let sub_owner = sub_open.actor(ClusterVault::default()).await.unwrap();
        let sub_topics = sub_open.topics();
        let sub_app = sub_open.ready().await.unwrap();

        let subscriber = sub_topics
            .subscriber::<ClusterVault, u64>(&sub_owner, topic, TopicSubscriberConfig::standard())
            .await
            .unwrap();

        let admission = timeout(Duration::from_secs(5), async {
            loop {
                match subscriber
                    .request_replay(&host_node, None, SHORT_CALL_TIMEOUT)
                    .await
                {
                    Ok(adm) => break adm,
                    Err(_) => sleep(Duration::from_millis(20)).await,
                }
            }
        })
        .await
        .unwrap();

        let replayed_count = admission.replayed.len();

        drop(subscriber);
        drop(pub_a);
        drop(pub_b);
        sub_app.shutdown().await.unwrap();
        host.shutdown().await.unwrap();

        assert_eq!(
            replayed_count, 6,
            "[TRAP-F1-7]: Multi-actor topic replay on same node returned only {replayed_count}/6 events, dropping sibling local publisher's events!"
        );
    }))
    .await;
}

struct DemoJobQueue;

impl JobQueueSchema for DemoJobQueue {
    const NAME: &'static str = "settlement-jobs";
    type Payload = Vec<u8>;
}

#[derive(Clone)]
struct FixedPeerResolver(NodeAid);

#[derive(Debug)]
struct NeverResolverError;

impl fmt::Display for NeverResolverError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("never")
    }
}

impl core::error::Error for NeverResolverError {}

impl JobPeerResolver<DemoJobQueue> for FixedPeerResolver {
    type Error = NeverResolverError;

    fn resolve(
        &self,
        _attempt: &JobAttempt<Vec<u8>>,
    ) -> impl Future<Output = Result<ResolvedJobPeer, Self::Error>> + Send {
        ready(Ok(ResolvedJobPeer::new(self.0.clone())))
    }
}

struct CountingJobResponder(Arc<AtomicUsize>);

impl JobResponder for CountingJobResponder {
    fn deliver(
        &self,
        _delivery: InboundJobDelivery,
    ) -> impl Future<Output = JobDeliveryOutcome> + Send + '_ {
        self.0.fetch_add(1, Ordering::AcqRel);
        ready(JobDeliveryOutcome::Committed)
    }
}

fn sample_job_attempt() -> JobAttempt<Vec<u8>> {
    let queue = JobQueueName::new(DemoJobQueue::NAME).unwrap();
    let origin = JobOrigin::Caller(IdempotencyKey::from_random([7_u8; 16]));
    let delivery = JobDelivery::received(
        queue,
        origin,
        JobId::from_bytes([3_u8; 32]),
        Occurrence::Single,
        vec![1_u8, 2, 3],
    );
    JobAttempt::new(
        delivery,
        vec![1_u8, 2, 3],
        NonZeroU32::MIN,
        PriorAttempt::Resolved,
    )
}

/// `[TRAP-F1-8]`: When local outbound query permits are saturated (0 permits available so
/// zero bytes leave the node), `ZenohJobTransport::run` returns `JobOutcome::Retry` (burning
/// durable retry attempts toward `AttemptsExhausted`) instead of `JobOutcome::Later(_)`!
#[bombay::test(multi_thread, worker_threads = 2)]
async fn red_witness_trap_f1_8_unsent_remote_job_without_permit_burns_attempt_with_retry() {
    run_bounded(Box::pin(async {
        let catalog = ControlledCatalogue::default();
        let active_turns = Arc::clone(&catalog.active_turns);
        let release_epoch = Arc::clone(&catalog.release_epoch);
        let release = Arc::clone(&catalog.release);

        let limits = QueryLimits {
            max_concurrent_queries: NonZeroUsize::new(1).unwrap(),
            ..QueryLimits::standard()
        };
        let identity =
            KeyedNodeIdentity::fresh("orders", listening_peer()).with_query_limits(limits);
        let own_node = identity.node_aid().clone();

        let mut open_app = App::begin().test_identity(identity).open().await.unwrap();
        open_app.actor(catalog.expose()).await.unwrap();
        let control = open_app.mesh_control();
        let app = open_app.ready().await.unwrap();

        let own_ref = app.remote::<ControlledCatalogue>(own_node.clone());
        let held_call = tokio::spawn(async move { own_ref.gated_read().await });
        await_active_turns(&active_turns, 1).await;

        let transport = control.job_transport(FixedPeerResolver(own_node));
        let outcome = transport.run(sample_job_attempt()).await.unwrap();

        open_turn_gate(&release_epoch, &release);
        drop(held_call.await);
        app.shutdown().await.unwrap();

        assert!(
            matches!(outcome, JobOutcome::Later(_)),
            "[TRAP-F1-8]: Unsent job with 0 available local permits returned {outcome:?} (burns durable attempts) instead of JobOutcome::Later(_)!"
        );
    }))
    .await;
}

/// `[TRAP-F1-14]`: In `TopicProvenanceTracker`, observing an unseen older volatile runtime
/// frame `(R1, seq=9)` after live `(R2, seq=5)` retires live `R2` into `retired_runtimes`,
/// permanently rejecting `(R2, seq=6)` and all future frames from live `R2` as `StaleSession`!
#[test]
fn red_witness_trap_f1_14_unseen_older_runtime_frame_retires_live_volatile_publisher() {
    let mut tracker = TopicProvenanceTracker::new(TopicProvenanceConfig::standard());
    let pub_principal = fresh_principal();
    let actor = ScopedActorId {
        controller: pub_principal.principal.clone(),
        name: ActorName::try_from(Box::<str>::from("Feed")).unwrap(),
    };
    let publisher = |rt: &str| TopicPublisherId {
        node: pub_principal.node.clone(),
        principal: pub_principal.principal.clone(),
        runtime: RuntimeSessionId::try_from(Box::<str>::from(rt)).unwrap(),
        actor: actor.clone(),
    };

    let live_r2 = publisher("runtime-2-live");
    let stale_r1 = publisher("runtime-1-old");

    assert_eq!(
        tracker
            .observe(&live_r2, DiscoveryEpoch::Volatile, 5)
            .unwrap(),
        TopicSequenceProvenance::Initial { sequence: 5 }
    );
    let _replayed_old = tracker
        .observe(&stale_r1, DiscoveryEpoch::Volatile, 9)
        .unwrap();
    let next_r2 = tracker
        .observe(&live_r2, DiscoveryEpoch::Volatile, 6)
        .unwrap();
    assert!(
        !next_r2.is_rejected(),
        "[TRAP-F1-14]: Unseen older runtime frame retired live volatile runtime R2, causing (R2, seq=6) to be permanently rejected as {next_r2:?}!"
    );
}

/// `[TRAP-F1-15]`: Allocating `sequence = 0` before an awaited slow `MeshIdentity::protect`
/// while 64 sibling requests issue `1..=64` and arrive at the target causes `sequence = 0`
/// (`distance = 64 >= 64`) to be silently dropped as `ReplayRefusal::TooOld`!
#[bombay::test(multi_thread, worker_threads = 4)]
async fn red_witness_trap_f1_15_outbound_64_concurrency_self_rejects_slow_protect_as_too_old() {
    run_bounded(Box::pin(async {
        let host_id = KeyedNodeIdentity::fresh("orders", listening_peer());
        let host_node = host_id.node_aid().clone();
        let host = boot_host(host_id).await;
        let host_addr = first_locator(&host);

        let caller_telemetry = Arc::new(CryptoTelemetry {
            slow_sequence_zero_delay: Duration::from_millis(300),
            ..CryptoTelemetry::default()
        });
        let active_protect = Arc::clone(&caller_telemetry.active_protect);
        let caller_id = KeyedNodeIdentity::fresh("orders", connecting_peer(&host_addr))
            .with_telemetry(caller_telemetry);
        let caller = boot_caller(caller_id).await;
        let client = caller
            .remote::<ControlledCatalogue>(host_node)
            .with_timeout(POSITIVE_CALL_TIMEOUT);

        let call_zero_client = client.clone();
        let call_zero = tokio::spawn(async move { call_zero_client.ping().await });
        await_active_turns(&active_protect, 1).await;

        for _wave in 0..2 {
            let fast_siblings: Vec<_> = (0..32)
                .map(|_| {
                    let c = client.clone();
                    async move { c.ping().await }
                })
                .collect();
            for res in join_all(fast_siblings).await {
                let count = res.expect("sibling call failed");
                assert!(count >= 1);
            }
        }

        let seq_zero_count = call_zero
            .await
            .unwrap()
            .expect("[TRAP-F1-15]: In-flight sequence 0 delayed in protect() was self-rejected as ReplayRefusal::TooOld after 64 fast siblings arrived");

        caller.shutdown().await.unwrap();
        host.shutdown().await.unwrap();

        assert!(seq_zero_count >= 1);
    }))
    .await;
}

/// `[TRAP-F1-18]`: `Mesh::admit_job` (`remote/job/exposure.rs:746-759`) omits
/// `check_link_runtime`, accepting inbound remote jobs from a spoofed runtime over a router
/// even when the caller node has an active direct TLS link proving a different runtime!
#[bombay::test(multi_thread, worker_threads = 4)]
async fn red_witness_trap_f1_18_job_route_skips_check_link_runtime() {
    run_bounded(Box::pin(async {
        let sim = |node: &NodeAid, net: Network| {
            SimulatedMeshIdentity::new(node.clone(), deployment_id("orders"), net, SIM_SECRET)
        };
        let router_node = fresh_principal().node.clone();
        let host_node = fresh_principal().node.clone();
        let shared_caller_node = fresh_principal().node.clone();

        let router = boot_caller(sim(
            &router_node,
            spacious(Network::router(endpoints(LOOPBACK_EPHEMERAL))),
        ))
        .await;
        let router_addr = first_locator(&router);

        let mut host_open = App::begin()
            .test_identity(sim(
                &host_node,
                listening_peer().with_upstream(endpoints(&router_addr)),
            ))
            .open()
            .await
            .unwrap();
        host_open
            .actor(ClusterVault::default().expose())
            .await
            .unwrap();
        let host_control = host_open.mesh_control();
        let host = host_open.ready().await.unwrap();
        let host_addr = first_locator(&host);

        let delivered_jobs = Arc::new(AtomicUsize::new(0));
        let queue_name = JobQueueName::new(DemoJobQueue::NAME).unwrap();
        let job_exposure = host_control
            .expose_jobs(
                &queue_name,
                CountingJobResponder(Arc::clone(&delivered_jobs)),
            )
            .await
            .unwrap();

        let genuine_direct =
            boot_caller(sim(&shared_caller_node, connecting_peer(&host_addr))).await;
        assert_eq!(
            await_first_commit(&genuine_direct.remote::<ClusterVault>(host_node.clone())).await,
            1
        );

        // Positive control: a non-conflicting routed caller delivers a job cleanly over the same router.
        let distinct_routed_node = fresh_principal().node.clone();
        let honest_routed_open = App::begin()
            .test_identity(sim(
                &distinct_routed_node,
                spacious(Network::client(endpoints(&router_addr))),
            ))
            .open()
            .await
            .unwrap();
        let honest_routed_control = honest_routed_open.mesh_control();
        let honest_routed_app = honest_routed_open.ready().await.unwrap();
        assert_eq!(
            await_first_commit(&honest_routed_app.remote::<ClusterVault>(host_node.clone())).await,
            2
        );
        let honest_job_client = honest_routed_control
            .job_transport(FixedPeerResolver(host_node.clone()))
            .with_timeout(POSITIVE_CALL_TIMEOUT)
            .unwrap();
        assert!(
            matches!(
                honest_job_client.run(sample_job_attempt()).await,
                Ok(JobOutcome::Done)
            ),
            "positive routed job control must succeed over router -> host"
        );
        assert_eq!(delivered_jobs.load(Ordering::Acquire), 1);

        let spoof_open = App::begin()
            .test_identity(sim(
                &shared_caller_node,
                spacious(Network::client(endpoints(&router_addr))),
            ))
            .open()
            .await
            .unwrap();
        let spoof_control = spoof_open.mesh_control();
        let spoof_app = spoof_open.ready().await.unwrap();

        let job_client = spoof_control
            .job_transport(FixedPeerResolver(host_node))
            .with_timeout(SHORT_CALL_TIMEOUT)
            .unwrap();
        let _job_res = job_client.run(sample_job_attempt()).await;
        let total_delivered = delivered_jobs.load(Ordering::Acquire);

        job_exposure.withdraw().await.unwrap();
        for app in [honest_routed_app, spoof_app, genuine_direct, host, router] {
            app.shutdown().await.unwrap();
        }

        assert_eq!(
            total_delivered, 1,
            "[TRAP-F1-18]: Inbound job exposure skipped check_link_runtime and executed job from mismatched routed runtime!"
        );
    }))
    .await;
}

/// `[TRAP-F1-19]`: `TopicIngressShared::admit_sample` buffers and counts raw unverified
/// Zenoh samples BEFORE cryptographic verification, allowing unverified forged packets to
/// permanently trip `TopicSubscriptionEnd::Overflowed` on a `FailSubscription` subscriber!
#[bombay::test(multi_thread, worker_threads = 4)]
async fn red_witness_trap_f1_19_unverified_topic_samples_trip_permanent_overflow() {
    run_bounded(Box::pin(async {
        let mut sub_open = App::begin()
            .test_identity(KeyedNodeIdentity::fresh("orders", listening_peer()))
            .open()
            .await
            .unwrap();
        let sub_owner = sub_open.actor(ClusterVault::default()).await.unwrap();
        let sub_topics = sub_open.topics();
        let sub_app = sub_open.ready().await.unwrap();
        let sub_addr = first_locator(&sub_app);

        let topic = TopicName::try_from("alerts/security").unwrap();
        let sub_cfg = TopicSubscriberConfig::standard()
            .with_capacity(NonZeroUsize::new(3).unwrap())
            .with_overflow_policy(SubscriberOverflowPolicy::FailSubscription);
        let mut subscriber = sub_topics
            .subscriber::<ClusterVault, u64>(&sub_owner, topic.clone(), sub_cfg)
            .await
            .unwrap();

        let mut forger_open = App::begin()
            .test_identity(
                KeyedNodeIdentity::fresh("orders", connecting_peer(&sub_addr))
                    .with_secret(FORGER_SECRET),
            )
            .open()
            .await
            .unwrap();
        let forger_owner = forger_open.actor(ClusterVault::default()).await.unwrap();
        let forger_topics = forger_open.topics();
        let forger_app = forger_open.ready().await.unwrap();
        let forger_pub = forger_topics
            .publisher::<ClusterVault, u64>(
                &forger_owner,
                topic.clone(),
                TopicPublisherConfig::standard(),
            )
            .await
            .unwrap();
        drop(
            forger_pub
                .wait_for_subscribers(Duration::from_secs(2))
                .await,
        );

        for forged_val in 0..5_u64 {
            drop(forger_pub.publish(&forged_val).await);
        }
        sleep(Duration::from_millis(80)).await;

        let honest_pub = sub_topics
            .publisher::<ClusterVault, u64>(&sub_owner, topic, TopicPublisherConfig::standard())
            .await
            .unwrap();
        let _receipt = honest_pub.publish(&777_u64).await.unwrap();

        let received = timeout(POSITIVE_CALL_TIMEOUT, subscriber.recv())
            .await
            .unwrap();
        let overflowed = matches!(
            &received,
            TopicRecv::Ended(TopicSubscriptionEnd::Overflowed { .. })
        );
        let delivered_ok = matches!(&received, TopicRecv::Delivered(d) if *d.payload() == 777);

        drop(honest_pub);
        drop(forger_pub);
        drop(subscriber);
        forger_app.shutdown().await.unwrap();
        sub_app.shutdown().await.unwrap();

        assert!(
            delivered_ok && !overflowed,
            "[TRAP-F1-19]: Unverified forged topic samples permanently tripped FailSubscription overflow and killed honest subscription: {received:?}"
        );
    }))
    .await;
}

/// `[TRAP-F1-25]`: After `MeshControl::evict_principal_permanently` permanently evicts the
/// node's publisher principal, `MeshTopics::publisher` (`remote/topic/publisher/open.rs:395-403`)
/// checks only `identity.authorize_topic` without checking `Mesh` revocation floors, allowing
/// a permanently evicted principal to open a new `TopicPublisher` and publish!
#[bombay::test(multi_thread, worker_threads = 2)]
async fn red_witness_trap_f1_25_evicted_principal_reopens_topic_publisher() {
    run_bounded(Box::pin(async {
        let identity = KeyedNodeIdentity::fresh("orders", listening_peer());
        let own_principal = PrincipalAid::from(identity.node_aid().clone());
        let mut open_app = App::begin().test_identity(identity).open().await.unwrap();
        let owner = open_app.actor(ClusterVault::default()).await.unwrap();
        let control = open_app.mesh_control();
        let topics = open_app.topics();
        let app = open_app.ready().await.unwrap();

        let _report = control.evict_principal_permanently(own_principal).await;

        let topic = TopicName::try_from("audit/events").unwrap();
        let reopened = match topics
            .publisher::<ClusterVault, u64>(&owner, topic, TopicPublisherConfig::standard())
            .await
        {
            Ok(publisher) => publisher.publish(&42_u64).await.is_ok(),
            Err(_) => false,
        };

        app.shutdown().await.unwrap();

        assert!(
            !reopened,
            "[TRAP-F1-25]: Permanently evicted principal succeeded in reopening a TopicPublisher and publishing!"
        );
    }))
    .await;
}
