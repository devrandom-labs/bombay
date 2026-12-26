//! Two-hop authenticated gateway forwarding (`C -> G -> T`).
//!
//! A gateway enabled with [`ForwardingConfig`] exposes two disjoint routes under
//! `bombay/v1-gw/<deployment>/<gateway>/{discover,forward}`:
//! - `/discover` resolves a target node's live runtime and returns both the
//!   gateway runtime and target runtime atomically in one round trip.
//! - `/forward` verifies the original caller's request proof, filters duplicate
//!   bursts through a bounded [`GatewayReplayGuard`], checks gateway forwarding
//!   policy, countersigns the unmodified request bytes and origin proof with
//!   [`ProofPurpose::Forward`](crate::ports::identity::ProofPurpose::Forward), relays to the target, and returns the first
//!   verified target reply or denial verbatim.

use core::num::NonZeroUsize;
use core::time::Duration;
use std::collections::{BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use zenoh::qos::CongestionControl;
use zenoh::query::{ConsolidationMode, Query, QueryTarget};

use super::discovery;
use super::envelope::{self, RequestHead, SignedDiscovery, encode_gateway_discovery_bundle};
use super::ingress::Charged;
use super::key::{self, QueryKey};
use super::mesh::{
    DEFAULT_CALL_TIMEOUT, Exposure, InboundRefusal, Mesh, MeshIdentity, MeshStartupError,
    Retaining, RouteCompleteness, VerifiedReplyKind, actor_key, node_key, retaining,
};
use super::peer_discovery::VerifiedDiscovery;
use crate::domain::wire::query::{
    DuplicateResponderPolicy, ExpectedEpoch, MilestoneMode, QueryWireDirective, ReplyMilestoneKind,
};
use crate::ports::identity::{
    AdvertisementRoute, CallerSession, DeploymentId, ForwardingHop, NodeAid, ProofEvidence,
    ProofSubject, ProtectionInput, RequestBinding, RuntimeSessionId, VerificationContext,
    VerificationInput,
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
    directive: QueryWireDirective,
    upstream_route: QueryKey,
    origin_protected: Vec<u8>,
    origin_proof: Vec<u8>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ForwardAcceptedState {
    Pending,
    Relayed,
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
        } = retaining(
            self.session_ref(),
            discover_route,
            RouteCompleteness::Incomplete,
        )
        .await?;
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
        } = match retaining(
            self.session_ref(),
            forward_route,
            RouteCompleteness::Incomplete,
        )
        .await
        {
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
                context: VerificationContext::Expected(ProofSubject::Forward(binding)),
            })
            .await
            .map_err(InboundRefusal::Unverified)?;
        if !matches!(&forward_claims.proof, ProofEvidence::Forward(claimed) if claimed == binding) {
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
                answering.spawn(answer_gateway_discover(
                    Arc::clone(&mesh),
                    config,
                    retained,
                ));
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
    if !mesh.assurance_matches() || mesh.current_signed_discovery().is_none() {
        return;
    }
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
    let limits = *mesh.limits_ref();
    let max_replies = mesh
        .identity_ref()
        .query_limits()
        .max_replies_per_query
        .get();
    let mut inspected = 0_usize;
    while let Ok(reply) = replies.recv_async().await {
        inspected = inspected.saturating_add(1);
        if inspected > max_replies {
            return;
        }
        let Ok(sample) = reply.result() else {
            continue;
        };
        let Some(proof) = sample.attachment() else {
            continue;
        };
        if sample.payload().len() > limits.input_bytes.get()
            || proof.len() > limits.proof_bytes.get()
        {
            continue;
        }
        let payload = sample.payload().to_bytes();
        let proof_bytes = proof.to_bytes();
        let Some(VerifiedDiscovery {
            message: discovery::DiscoveryMessage::Advertisement(target_adv),
            ..
        }) = mesh
            .verify_discovery_message(&target, &payload, &proof_bytes)
            .await
        else {
            continue;
        };
        if !matches!(target_adv.route(), AdvertisementRoute::Direct(_)) {
            continue;
        }
        if target_adv.runtime() == mesh.runtime_ref() {
            continue;
        }
        let Some(signed_gateway_discovery) = mesh.current_signed_discovery() else {
            return;
        };
        let target_signed = SignedDiscovery {
            protected: Arc::from(payload.into_owned()),
            proof: Arc::from(proof_bytes.into_owned()),
        };
        let Ok(encoded) =
            encode_gateway_discovery_bundle(&signed_gateway_discovery, &target_signed)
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
    super::binary_envelope::check_wire_envelope(&origin_protected, &origin_proof, limits).ok()?;
    let RequestHead { binding, directive } =
        envelope::decode_request_head(&origin_protected).ok()?;
    if matches!(directive, QueryWireDirective::FanOutRead { .. }) {
        return None;
    }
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
    if !matches!(&claims.proof, ProofEvidence::Request { binding: claimed, .. } if claimed == &binding)
    {
        return None;
    }
    {
        let replay = mesh
            .replay_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        super::mesh::check_request_authority_revision(&replay, &binding, &claims).ok()?;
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
        directive,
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
            subject: ProofSubject::Forward(binding),
        })
        .await
        .ok()?;
    let framed = envelope::encode_forwarded_proofs(origin_proof, &gateway_proof).ok()?;
    if framed.len() > mesh.limits_ref().proof_bytes.get() {
        return None;
    }
    Some(framed)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ForwardRelayAction {
    Continue,
    Stop,
}

async fn send_relayed_reply(query: &Query, verified: super::mesh::VerifiedReply) {
    drop(
        query
            .reply(query.key_expr().clone(), verified.protected)
            .attachment(verified.proof.into_vec())
            .await,
    );
}

async fn relay_verified_reply(
    query: &Query,
    binding: &RequestBinding,
    directive: QueryWireDirective,
    verified: super::mesh::VerifiedReply,
    accepted_state: &mut ForwardAcceptedState,
) -> ForwardRelayAction {
    match verified.kind {
        VerifiedReplyKind::Denial(_) => {
            send_relayed_reply(query, verified).await;
            if matches!(
                directive,
                QueryWireDirective::Command {
                    duplicates: DuplicateResponderPolicy::RefuseConflict,
                    ..
                }
            ) {
                ForwardRelayAction::Continue
            } else {
                ForwardRelayAction::Stop
            }
        }
        VerifiedReplyKind::Reply => {
            let Ok(head) = envelope::peek_reply_head(&verified.protected, binding) else {
                return ForwardRelayAction::Continue;
            };
            match directive {
                QueryWireDirective::Command {
                    duplicates: DuplicateResponderPolicy::RefuseConflict,
                    ..
                } => {
                    send_relayed_reply(query, verified).await;
                    ForwardRelayAction::Continue
                }
                QueryWireDirective::Command {
                    milestones,
                    duplicates: DuplicateResponderPolicy::FirstAuthoritative,
                    expected_epoch,
                } => {
                    if head.responder.host != binding.target
                        || !ExpectedEpoch::from(expected_epoch).matches_option(head.responder.epoch)
                    {
                        return ForwardRelayAction::Continue;
                    }
                    match (milestones, head.milestone) {
                        (MilestoneMode::FinalOnly, ReplyMilestoneKind::Accepted) => {
                            ForwardRelayAction::Continue
                        }
                        (MilestoneMode::AcceptedAndCommitted, ReplyMilestoneKind::Accepted) => {
                            if *accepted_state == ForwardAcceptedState::Pending {
                                *accepted_state = ForwardAcceptedState::Relayed;
                                send_relayed_reply(query, verified).await;
                            }
                            ForwardRelayAction::Continue
                        }
                        (_, ReplyMilestoneKind::Committed | ReplyMilestoneKind::Overloaded) => {
                            send_relayed_reply(query, verified).await;
                            ForwardRelayAction::Stop
                        }
                    }
                }
                QueryWireDirective::Read { expected_epoch } => {
                    if head.responder.host != binding.target
                        || !expected_epoch.matches_option(head.responder.epoch)
                        || head.milestone == ReplyMilestoneKind::Accepted
                    {
                        return ForwardRelayAction::Continue;
                    }
                    send_relayed_reply(query, verified).await;
                    ForwardRelayAction::Continue
                }
                QueryWireDirective::FanOutRead { .. } => ForwardRelayAction::Stop,
            }
        }
    }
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
        directive,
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
    let max_replies = mesh
        .identity_ref()
        .query_limits()
        .max_replies_per_query
        .get();
    let mut inspected = 0_usize;
    let mut accepted_state = ForwardAcceptedState::Pending;
    while let Ok(reply) = replies.recv_async().await {
        inspected = inspected.saturating_add(1);
        if inspected > max_replies {
            return;
        }
        let Ok(verified) = mesh.verify_reply_sample(&binding, &reply).await else {
            continue;
        };
        if mesh.identity_ref().authority_time() >= verified.claims.expires_at {
            continue;
        }
        if relay_verified_reply(query, &binding, directive, verified, &mut accepted_state).await
            == ForwardRelayAction::Stop
        {
            return;
        }
    }
}
