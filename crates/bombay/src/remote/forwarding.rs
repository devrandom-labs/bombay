//! Two-hop authenticated gateway forwarding (`C -> G -> T`).
//!
//! A gateway enabled with [`ForwardingConfig`] exposes two disjoint routes under
//! `bombay/v1-gw/<deployment>/<gateway>/{discover,forward}`:
//! - `/discover` resolves a target node's live runtime and returns both the
//!   gateway runtime and target runtime atomically in one round trip.
//! - `/forward` verifies the original caller's request proof, filters duplicate
//!   bursts through a bounded [`GatewayReplayGuard`], checks gateway forwarding
//!   policy, countersigns the unmodified request bytes and origin proof with
//!   [`ProofPurpose::Forward`], relays to the target, and returns the first
//!   verified target reply or denial verbatim.

use core::num::NonZeroUsize;
use core::time::Duration;
use std::collections::{BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use zenoh::qos::CongestionControl;
use zenoh::query::{ConsolidationMode, Query, QueryTarget};

use super::envelope::{self, DiscoveredForwardRoute};
use super::ingress::Charged;
use super::json;
use super::key::{self, QueryKey};
use super::mesh::{
    DEFAULT_CALL_TIMEOUT, Exposure, InboundRefusal, Mesh, MeshIdentity, MeshStartupError,
    RemoteCallError, RemoteRefusal, Retaining, actor_key, node_key, retaining,
};
use crate::ports::identity::{
    CallerSession, DeploymentId, ForwardingHop, NodeAid, ProofBinding, ProofEvidence, ProofPurpose,
    ProtectionInput, RequestBinding, RuntimeSessionId, VerificationContext, VerificationInput,
};

const GATEWAY_KEY_PREFIX: &str = "bombay/v1-gw";
/// Maximum byte length of a discovery request (target AID) or target runtime reply.
const DISCOVERY_PAYLOAD_LIMIT: usize = 256;

/// How long a gateway waits for a target node's runtime discovery reply unless configured otherwise.
pub const DEFAULT_DISCOVERY_TIMEOUT: Duration = Duration::from_secs(2);

/// Maximum distinct forwarded `(caller, target_runtime, sequence)` keys retained by a gateway's
/// defense-in-depth replay guard before FIFO eviction.
pub(crate) const GATEWAY_REPLAY_ENTRIES: NonZeroUsize = NonZeroUsize::new(4_096).unwrap();

/// Why a [`ForwardingConfig`] cannot be constructed.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ForwardingConfigError {
    /// The Hop 2 forwarding timeout must be greater than zero.
    #[error("forwarding timeout must be greater than zero")]
    ZeroForwardTimeout,
    /// The target runtime discovery timeout must be greater than zero.
    #[error("gateway discovery timeout must be greater than zero")]
    ZeroDiscoveryTimeout,
}

/// Validated timeouts for a node acting as a two-hop authenticated forwarding gateway.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForwardingConfig {
    forward_timeout: Duration,
    discovery_timeout: Duration,
}

impl ForwardingConfig {
    /// Standard gateway timeouts ([`DEFAULT_CALL_TIMEOUT`] and [`DEFAULT_DISCOVERY_TIMEOUT`]).
    #[must_use]
    pub const fn standard() -> Self {
        Self {
            forward_timeout: DEFAULT_CALL_TIMEOUT,
            discovery_timeout: DEFAULT_DISCOVERY_TIMEOUT,
        }
    }

    /// Construct validated gateway timeouts.
    ///
    /// # Errors
    /// Returns [`ForwardingConfigError::ZeroForwardTimeout`] or
    /// [`ForwardingConfigError::ZeroDiscoveryTimeout`] when either timeout is zero.
    pub fn new(
        forward_timeout: Duration,
        discovery_timeout: Duration,
    ) -> Result<Self, ForwardingConfigError> {
        if forward_timeout.is_zero() {
            return Err(ForwardingConfigError::ZeroForwardTimeout);
        }
        if discovery_timeout.is_zero() {
            return Err(ForwardingConfigError::ZeroDiscoveryTimeout);
        }
        Ok(Self {
            forward_timeout,
            discovery_timeout,
        })
    }

    /// Maximum time the gateway waits for the target node's reply on Hop 2.
    #[must_use]
    pub const fn forward_timeout(&self) -> Duration {
        self.forward_timeout
    }

    /// Maximum time the gateway waits for the target node's runtime discovery reply.
    #[must_use]
    pub const fn discovery_timeout(&self) -> Duration {
        self.discovery_timeout
    }
}

impl Default for ForwardingConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// Whether an application exposes gateway forwarding routes when its mesh opens.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum ForwardingMode {
    #[default]
    Disabled,
    Enabled(ForwardingConfig),
}

/// Route key for atomic gateway target-runtime discovery:
/// `bombay/v1-gw/<deployment>/<gateway>/discover`.
pub(crate) fn gateway_discover_key(
    deployment: &DeploymentId,
    gateway: &NodeAid,
) -> Result<QueryKey, key::Error> {
    QueryKey::try_from(format!(
        "{GATEWAY_KEY_PREFIX}/{}/{}/discover",
        deployment.as_str(),
        gateway.to_qb64()
    ))
}

/// Route key for two-hop gateway request forwarding:
/// `bombay/v1-gw/<deployment>/<gateway>/forward`.
pub(crate) fn gateway_forward_key(
    deployment: &DeploymentId,
    gateway: &NodeAid,
) -> Result<QueryKey, key::Error> {
    QueryKey::try_from(format!(
        "{GATEWAY_KEY_PREFIX}/{}/{}/forward",
        deployment.as_str(),
        gateway.to_qb64()
    ))
}

/// One forwarded request identity scoped to caller session, target runtime, and sequence.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct ForwardedKey {
    pub(crate) caller: CallerSession,
    pub(crate) target_runtime: RuntimeSessionId,
    pub(crate) sequence: u64,
}

/// Outcome of recording a forwarded request key in [`GatewayReplayGuard`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ReplayAdmission {
    Fresh,
    Duplicate,
}

/// Bounded FIFO-evicting replay filter protecting gateway signing and Hop 2 capacity against
/// duplicate replay bursts. Target nodes remain the authoritative non-evicting replay boundary.
#[derive(Debug)]
pub(crate) struct GatewayReplayGuard {
    seen: BTreeSet<ForwardedKey>,
    order: VecDeque<ForwardedKey>,
    capacity: NonZeroUsize,
}

impl GatewayReplayGuard {
    pub(crate) fn new(capacity: NonZeroUsize) -> Self {
        Self {
            seen: BTreeSet::new(),
            order: VecDeque::with_capacity(capacity.get().min(1_024)),
            capacity,
        }
    }

    pub(crate) fn contains(&self, key: &ForwardedKey) -> bool {
        self.seen.contains(key)
    }

    pub(crate) fn record(&mut self, key: ForwardedKey) -> ReplayAdmission {
        if self.seen.contains(&key) {
            return ReplayAdmission::Duplicate;
        }
        if self.order.len() == self.capacity.get()
            && let Some(evicted) = self.order.pop_front()
        {
            self.seen.remove(&evicted);
        }
        self.seen.insert(key.clone());
        self.order.push_back(key);
        ReplayAdmission::Fresh
    }
}

struct AdmittedForward {
    binding: RequestBinding,
    upstream_route: QueryKey,
    origin_protected: Vec<u8>,
    origin_proof: Vec<u8>,
}

impl<Id: MeshIdentity> Mesh<Id> {
    /// Declare this node's gateway discovery and forwarding routes, returning both
    /// [`Exposure`] handles to the caller so [`Mesh`] never owns a reference cycle to itself.
    pub(crate) async fn expose_gateway(
        self: &Arc<Self>,
        config: ForwardingConfig,
    ) -> Result<Vec<Exposure>, MeshStartupError> {
        let discover_route = gateway_discover_key(
            self.identity_ref().deployment(),
            self.identity_ref().node_aid(),
        )
        .map_err(MeshStartupError::Key)?;
        let forward_route = gateway_forward_key(
            self.identity_ref().deployment(),
            self.identity_ref().node_aid(),
        )
        .map_err(MeshStartupError::Key)?;

        let Retaining {
            queryable: discover_queryable,
            queue: discover_queue,
        } = retaining(self.session_ref(), discover_route).await?;
        let (discover_stop, discover_stopped) = oneshot::channel();
        let discover_serving = tokio::spawn(serve_gateway_discover(
            Arc::clone(self),
            config,
            discover_queue,
            discover_stopped,
        ));
        let discover_exposure = Exposure::new(discover_queryable, discover_stop, discover_serving);

        let Retaining {
            queryable: forward_queryable,
            queue: forward_queue,
        } = match retaining(self.session_ref(), forward_route).await {
            Ok(retained) => retained,
            Err(error) => {
                let _rolled_back = discover_exposure.withdraw().await;
                return Err(error);
            }
        };
        let (forward_stop, forward_stopped) = oneshot::channel();
        let replay_guard = Arc::new(Mutex::new(GatewayReplayGuard::new(GATEWAY_REPLAY_ENTRIES)));
        let forward_serving = tokio::spawn(serve_gateway_forward(
            Arc::clone(self),
            config,
            replay_guard,
            forward_queue,
            forward_stopped,
        ));
        let forward_exposure = Exposure::new(forward_queryable, forward_stop, forward_serving);

        Ok(vec![discover_exposure, forward_exposure])
    }

    /// Discover both the gateway's and target's live runtimes atomically through `gateway`.
    pub(super) async fn discover_via_gateway(
        &self,
        gateway: &NodeAid,
        target: &NodeAid,
        timeout: Duration,
    ) -> Result<DiscoveredForwardRoute, RemoteCallError<Id::Error>> {
        let route = gateway_discover_key(self.identity_ref().deployment(), gateway)
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Key(cause)))?;
        let replies = self
            .session_ref()
            .native()
            .get(String::from(route))
            .payload(target.to_qb64().into_bytes())
            .target(QueryTarget::BestMatching)
            .consolidation(ConsolidationMode::None)
            .congestion_control(CongestionControl::Drop)
            .timeout(timeout)
            .await
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Transport(cause)))?;
        while let Ok(reply) = replies.recv_async().await {
            let Ok(sample) = reply.result() else {
                continue;
            };
            if sample.payload().len() > self.limits_ref().input_bytes.get() {
                continue;
            }
            let bytes = sample.payload().to_bytes();
            if let Ok(discovered) = envelope::decode_gateway_discovery(&bytes)
                && discovered.gateway_runtime != discovered.target_runtime
                && &discovered.gateway_runtime != self.runtime_ref()
            {
                return Ok(discovered);
            }
        }
        Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
    }

    /// Verify the gateway's `ProofPurpose::Forward` attestation over `(origin_protected, origin_proof)`.
    pub(super) async fn verify_gateway_attestation(
        &self,
        binding: &RequestBinding,
        origin_protected: &[u8],
        origin_proof: &[u8],
        gateway_proof: &[u8],
    ) -> Result<(), InboundRefusal<Id::Error>> {
        let forward_protected =
            envelope::encode_forward_attestation(origin_protected, origin_proof)
                .map_err(InboundRefusal::Envelope)?;
        let forward_claims = self
            .identity_ref()
            .verify(VerificationInput {
                protected: &forward_protected,
                proof: gateway_proof,
                context: VerificationContext::Expected(ProofBinding {
                    purpose: ProofPurpose::Forward,
                    request: binding,
                }),
            })
            .await
            .map_err(InboundRefusal::Unverified)?;
        if forward_claims.binding != *binding
            || !matches!(forward_claims.proof, ProofEvidence::Forward)
        {
            return Err(InboundRefusal::Claims);
        }
        Ok(())
    }
}

async fn serve_gateway_discover<Id: MeshIdentity>(
    mesh: Arc<Mesh<Id>>,
    config: ForwardingConfig,
    mut queue: mpsc::Receiver<Charged<Query>>,
    mut stopped: oneshot::Receiver<()>,
) {
    let mut answering = JoinSet::new();
    loop {
        tokio::select! {
            _withdrawn = &mut stopped => break,
            received = queue.recv() => {
                let Some(retained) = received else { break };
                answering.spawn(answer_gateway_discover(Arc::clone(&mesh), config, retained));
            }
            Some(_answered) = answering.join_next(), if !answering.is_empty() => {}
        }
    }
    queue.close();
    while let Ok(retained) = queue.try_recv() {
        answering.spawn(answer_gateway_discover(Arc::clone(&mesh), config, retained));
    }
    while answering.join_next().await.is_some() {}
}

async fn answer_gateway_discover<Id: MeshIdentity>(
    mesh: Arc<Mesh<Id>>,
    config: ForwardingConfig,
    retained: Charged<Query>,
) {
    let query = &retained.original;
    let Some(target) = parse_discovery_target(query, mesh.identity_ref().node_aid()) else {
        return;
    };
    let Ok(route) = node_key(mesh.identity_ref().deployment(), &target) else {
        return;
    };
    let Ok(replies) = mesh
        .session_ref()
        .native()
        .get(String::from(route))
        .target(QueryTarget::BestMatching)
        .consolidation(ConsolidationMode::None)
        .congestion_control(CongestionControl::Drop)
        .timeout(config.discovery_timeout())
        .await
    else {
        return;
    };
    while let Ok(reply) = replies.recv_async().await {
        let Some(target_runtime) = parse_target_runtime(&reply, mesh.runtime_ref()) else {
            continue;
        };
        let Ok(encoded) = envelope::encode_gateway_discovery(mesh.runtime_ref(), &target_runtime)
        else {
            return;
        };
        drop(query.reply(query.key_expr().clone(), encoded).await);
        return;
    }
}

fn parse_discovery_target(query: &Query, self_node: &NodeAid) -> Option<NodeAid> {
    let payload = query.payload()?;
    if payload.len() > DISCOVERY_PAYLOAD_LIMIT {
        return None;
    }
    let raw = payload.to_bytes();
    let text = core::str::from_utf8(&raw).ok()?;
    let target = text.parse::<NodeAid>().ok()?;
    if &target == self_node {
        return None;
    }
    Some(target)
}

fn parse_target_runtime(
    reply: &zenoh::query::Reply,
    gateway_runtime: &RuntimeSessionId,
) -> Option<RuntimeSessionId> {
    let sample = reply.result().ok()?;
    if sample.payload().len() > DISCOVERY_PAYLOAD_LIMIT {
        return None;
    }
    let bytes = sample.payload().to_bytes();
    let text = core::str::from_utf8(&bytes).ok()?;
    let target_runtime = RuntimeSessionId::try_from(Box::<str>::from(text)).ok()?;
    if &target_runtime == gateway_runtime {
        return None;
    }
    Some(target_runtime)
}

async fn serve_gateway_forward<Id: MeshIdentity>(
    mesh: Arc<Mesh<Id>>,
    config: ForwardingConfig,
    replay_guard: Arc<Mutex<GatewayReplayGuard>>,
    mut queue: mpsc::Receiver<Charged<Query>>,
    mut stopped: oneshot::Receiver<()>,
) {
    let mut forwarding = JoinSet::new();
    loop {
        tokio::select! {
            _withdrawn = &mut stopped => break,
            received = queue.recv() => {
                let Some(retained) = received else { break };
                forwarding.spawn(forward_query(
                    Arc::clone(&mesh),
                    config,
                    Arc::clone(&replay_guard),
                    retained,
                ));
            }
            Some(_forwarded) = forwarding.join_next(), if !forwarding.is_empty() => {}
        }
    }
    queue.close();
    while let Ok(retained) = queue.try_recv() {
        forwarding.spawn(forward_query(
            Arc::clone(&mesh),
            config,
            Arc::clone(&replay_guard),
            retained,
        ));
    }
    while forwarding.join_next().await.is_some() {}
}

async fn verify_and_admit_forward<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    replay_guard: &Mutex<GatewayReplayGuard>,
    query: &Query,
) -> Option<AdmittedForward> {
    let (payload, proof) = (query.payload()?, query.attachment()?);
    let limits = mesh.limits_ref();
    if payload.len() > limits.input_bytes.get() || proof.len() > limits.proof_bytes.get() {
        return None;
    }
    if !mesh.assurance_matches() {
        return None;
    }
    let origin_protected = payload.to_bytes().into_owned();
    let origin_proof = proof.to_bytes().into_owned();
    json::check(&origin_protected, &origin_proof, limits).ok()?;
    let binding = envelope::request_binding(&origin_protected).ok()?;
    if &binding.deployment != mesh.identity_ref().deployment() {
        return None;
    }
    let provenance = binding.forwarding.as_ref()?;
    let current_hop = ForwardingHop {
        gateway: mesh.identity_ref().node_aid().clone(),
        runtime: mesh.runtime_ref().clone(),
    };
    provenance
        .validate_two_hop_gateway(&current_hop, &binding)
        .ok()?;
    let upstream_route = actor_key(
        &binding.deployment,
        &binding.target.node,
        binding.scope.protocol.as_str(),
    )
    .ok()?;
    let claims = mesh
        .identity_ref()
        .verify(VerificationInput {
            protected: &origin_protected,
            proof: &origin_proof,
            context: VerificationContext::InboundRequest {
                deployment: &binding.deployment,
            },
        })
        .await
        .ok()?;
    if claims.binding != binding || !matches!(claims.proof, ProofEvidence::Request(_)) {
        return None;
    }
    let key = ForwardedKey {
        caller: binding.caller.clone(),
        target_runtime: binding.target.runtime.clone(),
        sequence: binding.sequence,
    };
    let already_seen = replay_guard
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .contains(&key);
    if already_seen {
        return None;
    }
    mesh.identity_ref()
        .authorize_forwarding(&claims, &binding)
        .ok()?;
    let admission = replay_guard
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .record(key);
    if admission == ReplayAdmission::Duplicate {
        return None;
    }
    Some(AdmittedForward {
        binding,
        upstream_route,
        origin_protected,
        origin_proof,
    })
}

async fn seal_forward_attachment<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    binding: &RequestBinding,
    origin_protected: &[u8],
    origin_proof: &[u8],
) -> Option<Vec<u8>> {
    let forward_protected =
        envelope::encode_forward_attestation(origin_protected, origin_proof).ok()?;
    let gateway_proof = mesh
        .identity_ref()
        .protect(ProtectionInput {
            protected: &forward_protected,
            binding: ProofBinding {
                purpose: ProofPurpose::Forward,
                request: binding,
            },
        })
        .await
        .ok()?;
    let framed = envelope::encode_forwarded_proofs(origin_proof, &gateway_proof).ok()?;
    if framed.len() > mesh.limits_ref().proof_bytes.get() {
        return None;
    }
    Some(framed)
}

async fn forward_query<Id: MeshIdentity>(
    mesh: Arc<Mesh<Id>>,
    config: ForwardingConfig,
    replay_guard: Arc<Mutex<GatewayReplayGuard>>,
    retained: Charged<Query>,
) {
    let query = &retained.original;
    let Some(AdmittedForward {
        binding,
        upstream_route,
        origin_protected,
        origin_proof,
    }) = verify_and_admit_forward(&mesh, &replay_guard, query).await
    else {
        return;
    };
    let Some(attachment) =
        seal_forward_attachment(&mesh, &binding, &origin_protected, &origin_proof).await
    else {
        return;
    };
    drop(origin_proof);
    let Ok(replies) = mesh
        .session_ref()
        .native()
        .get(String::from(upstream_route))
        .payload(origin_protected)
        .attachment(attachment)
        .target(QueryTarget::BestMatching)
        .consolidation(ConsolidationMode::None)
        .congestion_control(CongestionControl::Drop)
        .timeout(config.forward_timeout())
        .await
    else {
        return;
    };
    while let Ok(reply) = replies.recv_async().await {
        if let Ok(verified) = mesh.verify_reply_sample(&binding, &reply).await {
            drop(
                query
                    .reply(query.key_expr().clone(), verified.protected)
                    .attachment(verified.proof.into_vec())
                    .await,
            );
            return;
        }
    }
}
