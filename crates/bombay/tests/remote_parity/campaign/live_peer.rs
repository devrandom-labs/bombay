//! Live campaign child roles (`#486` Decisions 1 and 6): a router child rendering
//! [`RouterPolicy`] into Zenoh `access_control` behind the `RouterReady` barrier, a
//! client-mode caller, and a client-mode host whose identity is wrapped in
//! [`RecordingHostIdentity`] so unanswered inbound refusals become typed evidence.

use core::future::Future;
use core::num::NonZeroU64;
use core::sync::atomic::{AtomicU8, Ordering};
use core::time::Duration;
use std::collections::BTreeSet;
use std::env::{self, VarError};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep};
use zenoh_config::Config;

#[cfg(test)]
use crate::ports::identity::InvalidEvidence;
use crate::ports::identity::{
    AdvertisedProtocol, AuthorityTime, AuthorizationDenial, AuthorizationRefusal, DeploymentId,
    DiscoveryEpoch, EvidenceClaims, ForwardingRefusal, IdentityAssurance, NodeAdvertisement,
    NodeAid, PrincipalAid, ProtectionInput, ProtocolName, RequestBinding, RouteCacheConfig,
    RuntimeSessionId, TenantId, VerificationContext, VerificationFailure, VerificationInput,
};
use crate::ports::topic::{TopicAuthorityRequest, TopicName, TopicPublicationBinding};
use crate::remote::{ConfiguredIdentity, RemoteActor, RemoteRef};
use crate::remote_adapter::envelope::decode_request;
use crate::remote_adapter::mesh::node_key;
use crate::remote_adapter::{
    DiscoveryPublishPhase, ExpectedEpoch, MeshIdentity, Network, OwnedResponderAuthority,
    OwnershipEpoch, PlacedSessionEnd, QueryLimits, ResponderGrantRefusal, TransportSession,
    actor_key, json as wire_json,
};
use crate::{App, RunningApp};

use super::super::peer::{
    CALLER_AID, HOST_AID, HostPolicy, ParityCallerIdentity, ParityHostIdentity, ProofMode,
    SiblingParityCounter, emit_line, endpoints_for, host_identity, parity_deployment, parse_aid,
    roots_for, spawn_stdin_lines,
};
use super::fault::{AclBlock, AclDirection, RestrictedAcl, RouterPolicy};
use super::law::{
    AttemptOrigin, CallId, CallerOutcome, CampaignMethod, HostRefusal, PreSendRefusal,
    classify_remote_call,
};

pub(super) const ENV_ROLE: &str = "BOMBAY_CAMPAIGN_ROLE";
pub(super) const ENV_ADDR: &str = "BOMBAY_CAMPAIGN_ADDR";
pub(super) const ENV_CERTS: &str = "BOMBAY_CAMPAIGN_CERTS";
pub(super) const LINE_PREFIX: &str = "BOMBAY_CAMPAIGN_LINE:";

/// Campaign calls during cuts settle by this deadline; dropped requests are honest `Uncertain`.
const CAMPAIGN_CALL_TIMEOUT: Duration = Duration::from_secs(2);
/// Forged requests are always dropped unanswered by the host, so they never need longer.
const FORGED_CALL_TIMEOUT: Duration = Duration::from_millis(600);
/// The post-heal recovery probe must complete, so it tolerates a loaded CI host.
const RECOVERY_CALL_TIMEOUT: Duration = Duration::from_secs(20);
/// Bounded by the orchestrator's 30 s per-line wait so a stuck child reports its own cause.
const CHILD_PHASE_BOUND: Duration = Duration::from_secs(25);
const POLL: Duration = Duration::from_millis(25);
const ROUTER_BIND_ATTEMPTS: u8 = 40;

/// Live campaign roles; `Standby` and `Authority` land with the placement steps (`4a`).
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum CampaignRole {
    Router(RouterPolicy),
    Caller,
    Host,
}

/// Emitted by every peer child right after `App::start()`; `runtime_id` is the mesh
/// session's `ZenohId`, so it is also the peer's only router ACL subject.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct CampaignPeerReady {
    pub(super) pid: u32,
    pub(super) node_aid: String,
    pub(super) runtime_id: String,
    pub(super) zids: Vec<String>,
}

/// Emitted by the router child once every expected peer is connected and every expected
/// host route is matched by a querier.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct RouterReady {
    pub(super) router_pid: u32,
    pub(super) connected_zids: Vec<String>,
}

/// Expected connected peers and declared routes the router must observe before `RouterReady`.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct RouterAwait {
    pub(super) zids: Vec<String>,
    pub(super) routes: Vec<String>,
}

/// One mutating effect the host's counter applied, keyed by the caller-chosen [`CallId`].
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct HostApply {
    pub(super) call: CallId,
    pub(super) value: u64,
}

/// One inbound request the host refused before any actor ran.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct HostObservedRefusal {
    pub(super) call: CallId,
    pub(super) kind: HostRefusal,
}

/// Caller-side settlement of one [`LiveCall`].
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct CallerSettlement {
    pub(super) call: CallId,
    pub(super) outcome: CallerOutcome,
}

/// Deadline class of one caller call.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum CallBudget {
    Campaign,
    Recovery,
}

/// One caller call against the host's counter (or, for `AbsentActor`, an unexposed protocol).
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct LiveCall {
    pub(super) call: CallId,
    pub(super) method: CampaignMethod,
    pub(super) origin: AttemptOrigin,
    pub(super) budget: CallBudget,
}

/// Every control line a campaign child writes to stdout.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum CampaignLine {
    PeerReady(CampaignPeerReady),
    RouterListening {
        router_pid: u32,
    },
    RouterReady(RouterReady),
    Applied(HostApply),
    Refused(HostObservedRefusal),
    Settled(CallerSettlement),
    RouteWarm,
    /// The caller's last warm-up read settled with this outcome instead of completing.
    RouteCold(CallerOutcome),
    Synced,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum LiveRouterCommand {
    AwaitPeers(RouterAwait),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum LiveCallerCommand {
    Call(LiveCall),
    WarmRoute,
}

/// Restart is never a peer command: the orchestrator SIGKILLs and respawns the child.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum LiveHostCommand {
    Report,
}

// ---------------------------------------------------------------------------
// Host counter and refusal-recording identity
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
struct CampaignCounter {
    value: u64,
    applied: Vec<HostApply>,
}

#[bombay::actor(remote)]
impl CampaignCounter {
    fn increment(&mut self, call: CallId, by: u64) -> u64 {
        self.value = self
            .value
            .checked_add(by)
            .expect("campaign counter stays below u64::MAX");
        self.applied.push(HostApply {
            call,
            value: self.value,
        });
        self.value
    }

    const fn value(&self) -> u64 {
        self.value
    }

    fn take_applied(&mut self) -> Vec<HostApply> {
        core::mem::take(&mut self.applied)
    }
}

/// Test-only host identity capturing `HostRefusal::Unverified` from `MeshIdentity::verify`
/// (`src/remote/mesh.rs` `verify_inbound_proofs`) with zero edits to `src/remote/exposure.rs`.
/// Every `MeshIdentity` method, defaults included, forwards to `inner` explicitly.
struct RecordingHostIdentity<Inner: MeshIdentity> {
    inner: Inner,
    observed: Arc<Mutex<Vec<CampaignLine>>>,
}

/// Only a definitive `Invalid` verdict proves a forged request; `Stale` and `Unavailable`
/// refuse it without proving anything about its proof.
const fn verification_refusal<Cause>(failure: &VerificationFailure<Cause>) -> HostRefusal {
    match failure {
        VerificationFailure::Invalid(_) => HostRefusal::Unverified,
        VerificationFailure::Stale(_) | VerificationFailure::Unavailable(_) => {
            HostRefusal::VerificationInconclusive
        }
    }
}

/// The campaign `CallId` carried in a decoded `CampaignCounter::increment` request, if any.
fn campaign_call_id(protected: &[u8]) -> Option<CallId> {
    let decoded = decode_request(protected).ok()?;
    if decoded.binding.scope.protocol.as_str() != <CampaignCounter as RemoteActor>::PROTOCOL {
        return None;
    }
    let (call, _by): (CallId, u64) = serde_json::from_value(decoded.arguments.into_json()?).ok()?;
    Some(call)
}

impl<Inner: MeshIdentity> MeshIdentity for RecordingHostIdentity<Inner> {
    type Error = Inner::Error;

    fn node_aid(&self) -> &NodeAid {
        self.inner.node_aid()
    }

    fn principal(&self) -> PrincipalAid {
        self.inner.principal()
    }

    fn grant_issuer(&self, target: &NodeAid, protocol: &ProtocolName) -> PrincipalAid {
        self.inner.grant_issuer(target, protocol)
    }

    fn authority_revision(&self, target: &NodeAid, protocol: &ProtocolName) -> u64 {
        self.inner.authority_revision(target, protocol)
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

    fn wire_limits(&self) -> wire_json::Limits {
        self.inner.wire_limits()
    }

    fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, Self::Error>> + Send + 'a {
        self.inner.protect(input)
    }

    async fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<Self::Error>> {
        let verdict = self.inner.verify(input).await;
        if let Err(failure) = &verdict
            && matches!(input.context, VerificationContext::InboundRequest { .. })
            && let Some(call) = campaign_call_id(input.protected)
        {
            self.observed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(CampaignLine::Refused(HostObservedRefusal {
                    call,
                    kind: verification_refusal(failure),
                }));
        }
        verdict
    }

    fn authorize_inbound(
        &self,
        claims: &EvidenceClaims,
        request: &RequestBinding,
    ) -> Result<(), AuthorizationDenial> {
        self.inner.authorize_inbound(claims, request)
    }

    fn authorize_forwarding(
        &self,
        claims: &EvidenceClaims,
        request: &RequestBinding,
    ) -> Result<(), ForwardingRefusal> {
        self.inner.authorize_forwarding(claims, request)
    }

    fn discovery_epoch(&self) -> DiscoveryEpoch {
        self.inner.discovery_epoch()
    }

    fn discovery_ttl_millis(&self) -> NonZeroU64 {
        self.inner.discovery_ttl_millis()
    }

    fn authority_time(&self) -> AuthorityTime {
        self.inner.authority_time()
    }

    fn advertisement_expires_at(&self) -> AuthorityTime {
        self.inner.advertisement_expires_at()
    }

    fn route_cache_config(&self) -> RouteCacheConfig {
        self.inner.route_cache_config()
    }

    fn authorize_advertisement(
        &self,
        advertisement: &NodeAdvertisement,
    ) -> Result<(), AuthorizationRefusal> {
        self.inner.authorize_advertisement(advertisement)
    }

    fn authorize_redirect(&self, from: &NodeAid, to: &NodeAid) -> Result<(), AuthorizationRefusal> {
        self.inner.authorize_redirect(from, to)
    }

    fn query_limits(&self) -> QueryLimits {
        self.inner.query_limits()
    }

    fn authorize_hosting(
        &self,
        binding: &RequestBinding,
        expected_epoch: ExpectedEpoch,
    ) -> Result<Option<OwnershipEpoch>, ResponderGrantRefusal> {
        self.inner.authorize_hosting(binding, expected_epoch)
    }

    fn responder_authority(&self, request: &RequestBinding) -> Option<OwnedResponderAuthority> {
        self.inner.responder_authority(request)
    }

    fn authorize_topic(&self, request: &TopicAuthorityRequest) -> Result<(), AuthorizationRefusal> {
        self.inner.authorize_topic(request)
    }

    fn authorize_inbound_publication(
        &self,
        claims: &EvidenceClaims,
        binding: &TopicPublicationBinding,
    ) -> Result<(), AuthorizationDenial> {
        self.inner.authorize_inbound_publication(claims, binding)
    }

    fn topic_grant_issuer(&self, topic: &TopicName) -> PrincipalAid {
        self.inner.topic_grant_issuer(topic)
    }

    fn topic_authority_revision(&self, topic: &TopicName) -> u64 {
        self.inner.topic_authority_revision(topic)
    }

    fn topic_publication_expires_at(&self, topic: &TopicName) -> AuthorityTime {
        self.inner.topic_publication_expires_at(topic)
    }

    fn topic_publication_epoch(&self) -> DiscoveryEpoch {
        self.inner.topic_publication_epoch()
    }

    fn prepare_placed_session<'a>(
        &'a self,
        runtime: &'a RuntimeSessionId,
        protocols: &'a [AdvertisedProtocol],
    ) -> impl Future<Output = Result<(), AuthorizationRefusal>> + Send + 'a {
        self.inner.prepare_placed_session(runtime, protocols)
    }

    fn abandon_placed_session(&self) -> impl Future<Output = ()> + Send + '_ {
        self.inner.abandon_placed_session()
    }

    fn end_placed_session(&self, end: PlacedSessionEnd) {
        self.inner.end_placed_session(end);
    }

    fn advertisable_protocols(
        &self,
        phase: DiscoveryPublishPhase,
        declared: Vec<AdvertisedProtocol>,
    ) -> Vec<AdvertisedProtocol> {
        self.inner.advertisable_protocols(phase, declared)
    }
}

/// The exact routes the host declares, its counter and its discovery pull queryable; the
/// router waits until both match before releasing any caller command.
#[must_use]
pub(super) fn host_routes() -> Vec<String> {
    let deployment = parity_deployment();
    let host = parse_aid(HOST_AID);
    vec![
        String::from(
            actor_key(
                &deployment,
                &host,
                <CampaignCounter as RemoteActor>::PROTOCOL,
            )
            .expect("valid campaign host counter route"),
        ),
        String::from(node_key(&deployment, &host).expect("valid campaign host discovery route")),
    ]
}

fn phase_deadline() -> Instant {
    Instant::now()
        .checked_add(CHILD_PHASE_BOUND)
        .expect("campaign phase deadline fits in Instant")
}

/// Whether one more poll plus a call bounded by `call_timeout` still settles before `deadline`.
fn another_call_fits(deadline: Instant, call_timeout: Duration) -> bool {
    call_timeout
        .checked_add(POLL)
        .and_then(|budget| Instant::now().checked_add(budget))
        .is_some_and(|settled_by| settled_by < deadline)
}

// ---------------------------------------------------------------------------
// Router ACL rendering
// ---------------------------------------------------------------------------

/// Render a [`RouterPolicy`] as the Zenoh `access_control` JSON block.
///
/// `Restricted` denies, per block, ingress `{query, put}` or egress `{reply, put}` on both
/// `bombay/v1/*/<target>/**` and `bombay/v1-disc/*/<target>` for the block's subject `ZenohId`s,
/// with `default_permission: allow` so every unnamed flow stays open.
#[must_use]
pub(super) fn render_access_control(policy: &RouterPolicy) -> Value {
    let RouterPolicy::Restricted(acl) = policy else {
        return json!({ "enabled": false, "default_permission": "allow" });
    };
    let mut rules = Vec::with_capacity(acl.rules().len());
    let mut subjects = Vec::with_capacity(acl.rules().len());
    let mut policies = Vec::with_capacity(acl.rules().len());
    for (index, block) in acl.rules().iter().enumerate() {
        rules.push(render_rule(index, block));
        subjects.push(json!({ "id": format!("subject{index}"), "zids": block.subject_zids }));
        policies.push(json!({
            "id": format!("policy{index}"),
            "rules": [format!("rule{index}")],
            "subjects": [format!("subject{index}")],
        }));
    }
    json!({
        "enabled": true,
        "default_permission": "allow",
        "rules": rules,
        "subjects": subjects,
        "policies": policies,
    })
}

fn render_rule(index: usize, block: &AclBlock) -> Value {
    let (messages, flow) = match block.direction {
        AclDirection::DenyIngress => (["query", "put"], "ingress"),
        AclDirection::DenyEgress => (["reply", "put"], "egress"),
    };
    json!({
        "id": format!("rule{index}"),
        "key_exprs": [
            format!("bombay/v1/*/{}/**", block.target_node_aid),
            format!("bombay/v1-disc/*/{}", block.target_node_aid),
        ],
        "messages": messages,
        "flows": [flow],
        "permission": "deny",
    })
}

// ---------------------------------------------------------------------------
// Child entrypoint
// ---------------------------------------------------------------------------

pub(super) async fn run_from_env() {
    let role_raw = match env::var(ENV_ROLE) {
        Ok(value) => value,
        Err(VarError::NotPresent) => return,
        Err(VarError::NotUnicode(raw)) => panic!("non-UTF8 {ENV_ROLE}: {}", raw.display()),
    };
    let role: CampaignRole = serde_json::from_str(&role_raw).expect("valid CampaignRole JSON");
    let addr = env::var(ENV_ADDR).expect("BOMBAY_CAMPAIGN_ADDR set");
    let certs = PathBuf::from(env::var(ENV_CERTS).expect("BOMBAY_CAMPAIGN_CERTS set"));
    match role {
        CampaignRole::Router(policy) => run_router(&policy, &addr, &certs).await,
        CampaignRole::Caller => run_caller(&addr, &certs).await,
        CampaignRole::Host => run_host(&addr, &certs).await,
    }
}

fn emit(line: &CampaignLine) {
    emit_line(LINE_PREFIX, line);
}

async fn next_command<Command: serde::de::DeserializeOwned>(
    lines: &mut mpsc::Receiver<String>,
) -> Option<Command> {
    let raw = lines.recv().await?;
    Some(serde_json::from_str(&raw).expect("valid campaign control command JSON"))
}

fn emit_peer_ready(runtime: &RuntimeSessionId, aid: &str) {
    let runtime_id = runtime.as_str().to_owned();
    emit(&CampaignLine::PeerReady(CampaignPeerReady {
        pid: std::process::id(),
        node_aid: aid.to_owned(),
        zids: vec![runtime_id.clone()],
        runtime_id,
    }));
}

async fn open_router(policy: &RouterPolicy, addr: &str, certs: &Path) -> TransportSession {
    let network = Network::router(endpoints_for(certs, "router", addr), None, roots_for(certs));
    let access_control = render_access_control(policy).to_string();
    let mut attempt = 0_u8;
    loop {
        let mut config = network
            .to_configuration()
            .expect("campaign router network renders");
        config
            .insert_json5("access_control", &access_control)
            .expect("campaign router access_control is valid json5");
        match TransportSession::open_config(config).await {
            Ok(session) => return session,
            Err(error) => {
                attempt = attempt
                    .checked_add(1)
                    .expect("router bind attempts stay below u8::MAX");
                assert!(
                    attempt < ROUTER_BIND_ATTEMPTS,
                    "campaign router failed to bind {addr}: {error}"
                );
                sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

async fn connected_zids(session: &TransportSession) -> BTreeSet<String> {
    session
        .native()
        .info()
        .transports()
        .await
        .map(|transport| transport.zid().to_string())
        .collect()
}

async fn await_router_ready(session: &TransportSession, request: &RouterAwait) -> RouterReady {
    let expected: BTreeSet<String> = request.zids.iter().cloned().collect();
    let mut queriers = Vec::with_capacity(request.routes.len());
    for route in &request.routes {
        queriers.push(
            session
                .native()
                .declare_querier(route.clone())
                .await
                .expect("router declares a readiness querier"),
        );
    }
    let deadline = phase_deadline();
    loop {
        let connected = connected_zids(session).await;
        let mut routes_matched = true;
        for querier in &queriers {
            let status = querier
                .matching_status()
                .await
                .expect("router reads querier matching status");
            routes_matched &= status.matching();
        }
        if routes_matched && expected.is_subset(&connected) {
            return RouterReady {
                router_pid: std::process::id(),
                connected_zids: connected.into_iter().collect(),
            };
        }
        assert!(
            Instant::now() < deadline,
            "router not ready within {CHILD_PHASE_BOUND:?}: expected {expected:?}, connected {connected:?}, routes matched {routes_matched}"
        );
        sleep(POLL).await;
    }
}

async fn run_router(policy: &RouterPolicy, addr: &str, certs: &Path) {
    let session = open_router(policy, addr, certs).await;
    emit(&CampaignLine::RouterListening {
        router_pid: std::process::id(),
    });
    let mut lines = spawn_stdin_lines();
    while let Some(LiveRouterCommand::AwaitPeers(request)) = next_command(&mut lines).await {
        let ready = await_router_ready(&session, &request).await;
        emit(&CampaignLine::RouterReady(ready));
    }
}

// ---------------------------------------------------------------------------
// Caller
// ---------------------------------------------------------------------------

type CampaignCallerApp = RunningApp<(), (), ConfiguredIdentity<ParityCallerIdentity>>;

struct CallerRefs {
    counter: RemoteRef<CampaignCounter, ParityCallerIdentity>,
    absent: RemoteRef<SiblingParityCounter, ParityCallerIdentity>,
    mode: Arc<AtomicU8>,
}

impl CallerRefs {
    fn new(app: &CampaignCallerApp, mode: Arc<AtomicU8>) -> Self {
        let host = parse_aid(HOST_AID);
        Self {
            counter: app.remote::<CampaignCounter>(host.clone()),
            absent: app.remote::<SiblingParityCounter>(host),
            mode,
        }
    }

    async fn settle(&self, live: LiveCall) -> CallerOutcome {
        let CampaignMethod::Increment(delta) = live.method else {
            panic!("live campaign caller issues only Increment calls, got {live:?}");
        };
        match live.origin {
            AttemptOrigin::Authorized => {
                let timeout = match live.budget {
                    CallBudget::Campaign => CAMPAIGN_CALL_TIMEOUT,
                    CallBudget::Recovery => RECOVERY_CALL_TIMEOUT,
                };
                let counter = self.counter.clone().with_timeout(timeout);
                classify_remote_call(counter.increment(live.call, delta).await)
            }
            AttemptOrigin::ForgedIdentity => {
                let counter = self.counter.clone().with_timeout(FORGED_CALL_TIMEOUT);
                self.mode.store(ProofMode::Forged as u8, Ordering::Release);
                let outcome = classify_remote_call(counter.increment(live.call, delta).await);
                self.mode
                    .store(ProofMode::Authentic as u8, Ordering::Release);
                outcome
            }
            AttemptOrigin::AbsentActor => self.settle_absent(delta).await,
        }
    }

    /// An absent protocol refuses before sending only once a host advertisement is cached;
    /// `Unreachable` (no route yet) is retried because nothing was sent.
    async fn settle_absent(&self, delta: u64) -> CallerOutcome {
        let absent = self.absent.clone().with_timeout(CAMPAIGN_CALL_TIMEOUT);
        let deadline = phase_deadline();
        loop {
            let outcome = classify_remote_call(absent.increment(delta).await);
            let unrouted = outcome == CallerOutcome::RefusedPreSend(PreSendRefusal::Unreachable);
            if !unrouted || !another_call_fits(deadline, CAMPAIGN_CALL_TIMEOUT) {
                return outcome;
            }
            sleep(POLL).await;
        }
    }

    /// Read until the host answers; reads never mutate, so they are not campaign attempts.
    /// A route still unrouted or unanswered when the phase bound runs out settles `Err`.
    async fn warm_route(&self) -> Result<(), CallerOutcome> {
        let counter = self.counter.clone().with_timeout(CAMPAIGN_CALL_TIMEOUT);
        let deadline = phase_deadline();
        loop {
            match classify_remote_call(counter.value().await) {
                CallerOutcome::Completed(_) => return Ok(()),
                CallerOutcome::RefusedPreSend(PreSendRefusal::Unreachable)
                | CallerOutcome::Uncertain
                    if another_call_fits(deadline, CAMPAIGN_CALL_TIMEOUT) =>
                {
                    sleep(POLL).await;
                }
                cold => return Err(cold),
            }
        }
    }
}

async fn run_caller(addr: &str, certs: &Path) {
    let mode = Arc::new(AtomicU8::new(ProofMode::Authentic as u8));
    let network = Network::client(endpoints_for(certs, "caller", addr), roots_for(certs));
    let identity = ParityCallerIdentity::new(parse_aid(CALLER_AID), network, Arc::clone(&mode));
    let app = App::new()
        .test_identity(identity)
        .start()
        .await
        .expect("campaign caller starts");
    emit_peer_ready(app.remote_runtime_id(), CALLER_AID);
    let refs = CallerRefs::new(&app, mode);
    let mut lines = spawn_stdin_lines();
    while let Some(command) = next_command::<LiveCallerCommand>(&mut lines).await {
        match command {
            LiveCallerCommand::Call(live) => {
                let outcome = refs.settle(live).await;
                emit(&CampaignLine::Settled(CallerSettlement {
                    call: live.call,
                    outcome,
                }));
            }
            LiveCallerCommand::WarmRoute => {
                let line = refs
                    .warm_route()
                    .await
                    .map_or_else(CampaignLine::RouteCold, |()| CampaignLine::RouteWarm);
                emit(&line);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Host
// ---------------------------------------------------------------------------

async fn run_host(addr: &str, certs: &Path) {
    let observed = Arc::new(Mutex::new(Vec::new()));
    let identity = RecordingHostIdentity::<ParityHostIdentity> {
        inner: host_identity(addr, certs, HostPolicy::AllowAll),
        observed: Arc::clone(&observed),
    };
    let app = App::new()
        .test_identity(identity)
        .actor(CampaignCounter::default().expose())
        .start()
        .await
        .expect("campaign host starts");
    emit_peer_ready(app.remote_runtime_id(), HOST_AID);
    let mut lines = spawn_stdin_lines();
    while let Some(LiveHostCommand::Report) = next_command(&mut lines).await {
        let applied = app
            .actor::<CampaignCounter, _>()
            .take_applied()
            .await
            .expect("campaign host reads its own counter");
        for apply in applied {
            emit(&CampaignLine::Applied(apply));
        }
        let verifications = {
            let mut guard = observed.lock().unwrap_or_else(PoisonError::into_inner);
            core::mem::take(&mut *guard)
        };
        for line in &verifications {
            emit(line);
        }
        emit(&CampaignLine::Synced);
    }
}

#[test]
fn rendered_access_control_passes_the_zenoh_config_schema() {
    let restricted = RestrictedAcl::new(vec![
        AclBlock {
            subject_zids: vec![String::from("a1b2c3d4e5f60718")],
            target_node_aid: String::from(HOST_AID),
            direction: AclDirection::DenyIngress,
        },
        AclBlock {
            subject_zids: vec![String::from("1827364554637281")],
            target_node_aid: String::from(CALLER_AID),
            direction: AclDirection::DenyEgress,
        },
    ])
    .expect("valid campaign ACL");
    for policy in [RouterPolicy::Open, RouterPolicy::Restricted(restricted)] {
        let mut config = Config::default();
        let inserted = config
            .insert_json5(
                "access_control",
                &render_access_control(&policy).to_string(),
            )
            .map_err(|error| error.to_string());
        assert_eq!(inserted, Ok(()), "{policy:?}");
    }
    let mut config = Config::default();
    let misspelled = config.insert_json5(
        "access_control",
        r#"{ "enabled": true, "default_permision": "allow" }"#,
    );
    assert!(
        misspelled.is_err(),
        "the schema rejects a misspelled access_control field"
    );
}

#[test]
fn only_an_invalid_verdict_is_recorded_as_a_forged_refusal() {
    let verdicts: [VerificationFailure; 5] = [
        VerificationFailure::Invalid(InvalidEvidence::Proof(None)),
        VerificationFailure::Invalid(InvalidEvidence::Binding),
        VerificationFailure::Invalid(InvalidEvidence::Assurance),
        VerificationFailure::Stale(None),
        VerificationFailure::Unavailable(None),
    ];
    assert_eq!(
        verdicts.each_ref().map(verification_refusal),
        [
            HostRefusal::Unverified,
            HostRefusal::Unverified,
            HostRefusal::Unverified,
            HostRefusal::VerificationInconclusive,
            HostRefusal::VerificationInconclusive,
        ]
    );
}
