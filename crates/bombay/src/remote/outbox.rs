//! Layer 3 Zenoh [`OutboxTransportPort`] adapter and inbound [`Mesh`] outbox responder
//! (`ADP-08`, `C-05`, `OUT-02`, `OUT-04`, `OUT-05`).
//!
//! Outbox routes live under the mechanically disjoint `bombay/v1/<deployment>/<node>/outbox/<family>`
//! key namespace and advertise protocol `outbox/<family>` with operation `deliver`
//! (`OperationPermission::Send`). Actor routes enforce single-segment protocol names without `/`,
//! preventing cross-protocol or gateway collisions by construction.

mod wire;

use core::fmt;
use core::future::Future;
use core::num::NonZeroU64;
use core::time::Duration;
use std::collections::BTreeMap;
use std::error::Error;
use std::sync::{Arc, PoisonError, Weak};

use tokio::sync::{MutexGuard, mpsc, oneshot};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, timeout_at};
use zenoh::qos::CongestionControl;
use zenoh::query::{ConsolidationMode, Query, QueryTarget, Queryable};

use super::envelope::{self, DecodedTypedRequest, EnvelopeError};
use super::ingress::Charged;
use super::mesh::{
    DEFAULT_CALL_TIMEOUT, InboundRefusal, Mesh, MeshCloseError, MeshIdentity, MeshStartupError,
    RemoteCallError, RemoteRefusal, RemoteUncertainty, Retaining, RouteCompleteness,
    VerifiedReplyKind, retaining,
};
use super::peer_discovery::{DiscoveryPublication, DiscoveryWithdrawnError};
use super::placement::{DiscoveryPublishPhase, next_advertisement_version};
use super::{discovery, json};
use crate::ports::identity::{
    ActorHost, ActorName, AdvertisedProtocol, AdvertisementError, AdvertisementRoute,
    AdvertisementVersion, AuthorizationDenial, CallerSession, CompatibilityRequirement,
    ForwardingSupport, NodeAid, Operation, OperationName, OperationPermission, PrincipalAid,
    ProofSubject, ProtectionInput, ProtocolName, RequestBinding, RequestScope, VerificationFailure,
};
use crate::ports::outbox::{
    OutboxDispatch, OutboxTransportPort, OwnedDeliveryToken, OwnedOutboxRoute, OwnedOutboxStamp,
    OwnedStreamScope, PublicationAck, PublicationConfirmation, PublicationOutcome,
    PublicationRefusal,
};

pub(crate) use wire::is_outbox_protocol;
use wire::{
    OUTBOX_DELIVER_OPERATION, ValidatedOutboxPayload, WireOutboxReply, WireOutboxReplyOutcome,
    WireOutboxRequest,
};
pub use wire::{OUTBOX_WIRE_SCHEMA_VERSION, OutboxRouteError, outbox_key, outbox_protocol_name};

/// Validated target mesh node resolved for one durable outbox recipient stream.
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedOutboxPeer {
    node: NodeAid,
}

impl ResolvedOutboxPeer {
    /// Construct a resolved target peer node for outbox delivery.
    pub const fn new(node: NodeAid) -> Self {
        Self { node }
    }

    /// Borrow the resolved target node's KERI AID.
    #[must_use]
    pub const fn node(&self) -> &NodeAid {
        &self.node
    }
}

/// Narrow Layer 3 peer-resolution seam mapping a durable recipient [`OwnedStreamScope`]
/// to its target [`ResolvedOutboxPeer`].
///
/// # Contract (`PLACE-11`)
///
/// The resolver is the only node authority an outbox send has. [`ZenohOutboxTransport`] sends
/// to the node it returns, or to a redirect hop the identity allows from that node, and uses
/// discovery only to find that node's runtime and check compatibility. It never checks
/// placement or [`MeshIdentity::responder_authority`]. `outbox/<family>` routes need no
/// placement grant, so an evicted host keeps serving its outbox route.
///
/// On a placed mesh, read the recipient entity's row through
/// [`PlacementAuthorityPort::observe`] on its [`PlacementScope`] (for a durable entity,
/// `Namespace::placement`). For a live held lease, return its holder. For an unassigned or
/// vacant row or an expired lease, return a placed candidate the authority's
/// [`MembershipPolicy`] accepts: its fenced writer claims the row or refuses. Never return a node learned from
/// discovery alone, because discovery is never authority. Report an unreadable row as `Err`
/// so the relay retries.
///
/// The recipient entity's writer fence is its placement-assigned durable writer or
/// `GrantGatedEntityRuntime::deliver` (`PLACE-06`), so a placed node's [`OutboxResponder`] must
/// deliver through that fenced writer. An evicted host then refuses the delivery and records no
/// receipt. On a [`PublicationAck::RecipientCommitted`] route, a resolver that breaks this
/// contract costs delivery attempts bounded by the relay's retry policy, not single-writer
/// safety. On a [`PublicationAck::TransportAccepted`] route, a responder that acknowledges
/// before its fenced write settles lets the sender publish a delivery the evicted host then
/// refuses, so that delivery is lost.
///
/// [`PlacementAuthorityPort::observe`]: crate::ports::placement::PlacementAuthorityPort::observe
/// [`PlacementScope`]: crate::ports::placement::PlacementScope
/// [`MembershipPolicy`]: crate::ports::placement::MembershipPolicy
pub trait OutboxPeerResolver: Send + Sync + 'static {
    /// Resolver error conserved when peer resolution is transiently unavailable.
    type Error: Error + Send + Sync + 'static;

    /// Resolve the target mesh node for `recipient`.
    fn resolve(
        &self,
        recipient: &OwnedStreamScope,
    ) -> impl Future<Output = Result<ResolvedOutboxPeer, Self::Error>> + Send;
}

/// Why a [`ZenohOutboxTransport`] configuration parameter was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum OutboxTransportConfigError {
    /// The per-attempt call timeout must be greater than zero.
    #[error("outbox transport timeout must be greater than zero")]
    ZeroTimeout,
}

/// Conserved transport-layer failure from [`ZenohOutboxTransport::publish`] (Law 2).
///
/// `OutboxRelay` treats `Err(ZenohOutboxError)` as [`PublicationOutcome::Uncertain`]
/// while conserving the exact underlying cause in `OutboxCycleReport::failures`.
#[derive(Debug, thiserror::Error)]
pub enum ZenohOutboxError<ProviderError: Error + 'static, ResolverError: Error + 'static> {
    /// Peer resolution failed transiently before sending.
    #[error("outbox peer resolver failed")]
    Resolver(#[source] ResolverError),
    /// The identity provider failed to protect the outbound request before sending.
    #[error("identity provider failed to protect outbox request")]
    Protection(#[source] ProviderError),
    /// The mesh session failed to dispatch the outbox query.
    #[error("outbox mesh session refused the query")]
    Transport(#[source] Box<dyn Error + Send + Sync>),
    /// The outbox request was sent and its outcome is unknown.
    #[error("outbox delivery outcome is uncertain")]
    Uncertain(#[source] RemoteUncertainty<ProviderError>),
}

/// Layer 3 Zenoh [`OutboxTransportPort`] adapter delivering claimed durable outbox intents
/// over the authenticated mTLS mesh.
///
/// # Operational Ceilings
/// - Binary `payload` travels as a JSON byte array under [`MeshIdentity::wire_limits`]
///   (default `input_bytes = 8_192`, up to ~4x JSON expansion -> ~1.8 KiB default raw payload;
///   workloads carrying larger payloads should override `MeshIdentity::wire_limits()`).
/// - Because the target node's shared `ReplayWindow` tracks 64 sequences per `(caller, runtime)`
///   and ingress retains at most `64` queries per exposed route, configure per-target
///   `OutboxRelayConfig::max_in_flight <= 64`.
pub struct ZenohOutboxTransport<Id: MeshIdentity, Resolver: OutboxPeerResolver> {
    mesh: Arc<Mesh<Id>>,
    resolver: Resolver,
    schema_version: NonZeroU64,
    timeout: Duration,
}

impl<Id: MeshIdentity, Resolver: OutboxPeerResolver> ZenohOutboxTransport<Id, Resolver> {
    pub(crate) const fn new(mesh: Arc<Mesh<Id>>, resolver: Resolver) -> Self {
        Self {
            mesh,
            resolver,
            schema_version: OUTBOX_WIRE_SCHEMA_VERSION,
            timeout: DEFAULT_CALL_TIMEOUT,
        }
    }

    /// Override the per-attempt timeout (defaults to [`DEFAULT_CALL_TIMEOUT`]).
    ///
    /// # Errors
    /// Returns [`OutboxTransportConfigError::ZeroTimeout`] when `timeout.is_zero()`.
    pub fn with_timeout(mut self, timeout: Duration) -> Result<Self, OutboxTransportConfigError> {
        if timeout.is_zero() {
            return Err(OutboxTransportConfigError::ZeroTimeout);
        }
        self.timeout = timeout;
        Ok(self)
    }

    /// Override the required outbox wire schema version (defaults to [`OUTBOX_WIRE_SCHEMA_VERSION`]).
    #[must_use]
    pub const fn with_schema_version(mut self, schema_version: NonZeroU64) -> Self {
        self.schema_version = schema_version;
        self
    }

    fn build_request_binding(
        &self,
        target_node: &NodeAid,
        target_runtime: crate::ports::identity::RuntimeSessionId,
        protocol: ProtocolName,
        sequence: u64,
    ) -> Option<RequestBinding> {
        let actor_name = ActorName::try_from(Box::<str>::from(protocol.as_str())).ok()?;
        let operation_name = OperationName::try_from(Box::from(OUTBOX_DELIVER_OPERATION)).ok()?;
        let identity = self.mesh.identity_ref();
        Some(RequestBinding {
            caller: self.mesh.caller_ref().clone(),
            deployment: identity.deployment().clone(),
            scope: RequestScope {
                tenant: identity.tenant().clone(),
                actor: crate::ports::identity::ScopedActorId {
                    controller: PrincipalAid::from(target_node.clone()),
                    name: actor_name,
                },
                protocol,
                operation: Operation {
                    name: operation_name,
                    permission: OperationPermission::Send,
                },
            },
            target: ActorHost {
                node: target_node.clone(),
                runtime: target_runtime,
                generation: 0,
            },
            sequence,
            grant_issuer: identity.grant_issuer(target_node),
            authority_revision: identity.authority_revision(target_node),
            forwarding: None,
        })
    }
}

impl<Id: MeshIdentity, Resolver: OutboxPeerResolver + Clone> Clone
    for ZenohOutboxTransport<Id, Resolver>
{
    fn clone(&self) -> Self {
        Self {
            mesh: Arc::clone(&self.mesh),
            resolver: self.resolver.clone(),
            schema_version: self.schema_version,
            timeout: self.timeout,
        }
    }
}

impl<Id: MeshIdentity, Resolver: OutboxPeerResolver> fmt::Debug
    for ZenohOutboxTransport<Id, Resolver>
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ZenohOutboxTransport")
            .field("mesh", &self.mesh)
            .field("schema_version", &self.schema_version)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

struct PreparedOutboxSend {
    send_key: super::key::QueryKey,
    binding: RequestBinding,
    protected: Vec<u8>,
    proof: Box<[u8]>,
}

enum OutboxPrepareOutcome {
    Ready(Box<PreparedOutboxSend>),
    Refused(PublicationOutcome),
}

const ATTEMPT_REFUSED: OutboxPrepareOutcome =
    OutboxPrepareOutcome::Refused(PublicationOutcome::Refused(PublicationRefusal::Attempt));

impl<Id: MeshIdentity, Resolver: OutboxPeerResolver> ZenohOutboxTransport<Id, Resolver> {
    async fn prepare_send(
        &self,
        dispatch: &OutboxDispatch,
        recipient: &OwnedStreamScope,
        acknowledgement: PublicationAck,
    ) -> Result<OutboxPrepareOutcome, ZenohOutboxError<Id::Error, Resolver::Error>> {
        let identity = self.mesh.identity_ref();
        if recipient.deployment() != identity.deployment().as_str() {
            return Ok(ATTEMPT_REFUSED);
        }
        let Ok(protocol) = outbox_protocol_name(recipient.family()) else {
            return Ok(ATTEMPT_REFUSED);
        };
        let limits = self.mesh.limits_ref();
        if !self.mesh.assurance_matches()
            || dispatch.intent().payload().len() > limits.input_bytes.get()
        {
            return Ok(ATTEMPT_REFUSED);
        }
        let peer = self
            .resolver
            .resolve(recipient)
            .await
            .map_err(ZenohOutboxError::Resolver)?;
        let requirement = CompatibilityRequirement {
            deployment: identity.deployment(),
            tenant: identity.tenant(),
            wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
            protocol: &protocol,
            schema_version: self.schema_version,
        };
        let resolved = match self
            .mesh
            .resolve_direct_target(peer.node(), &requirement, self.timeout)
            .await
        {
            Ok(target) => target,
            Err(RemoteCallError::Refused(RemoteRefusal::Transport(cause))) => {
                return Err(ZenohOutboxError::Transport(cause));
            }
            Err(RemoteCallError::Protection(cause)) => {
                return Err(ZenohOutboxError::Protection(cause));
            }
            Err(RemoteCallError::Uncertain(cause)) => {
                return Err(ZenohOutboxError::Uncertain(cause));
            }
            Err(RemoteCallError::Refused(_) | RemoteCallError::Denied(_)) => {
                return Ok(ATTEMPT_REFUSED);
            }
        };
        let Ok(send_key) = outbox_key(identity.deployment(), &resolved.node, recipient.family())
        else {
            return Ok(ATTEMPT_REFUSED);
        };
        let wire_request = WireOutboxRequest::from_dispatch(dispatch, recipient, acknowledgement);
        let Some(preliminary_binding) = self.build_request_binding(
            &resolved.node,
            resolved.runtime.clone(),
            protocol.clone(),
            u64::MAX,
        ) else {
            return Ok(ATTEMPT_REFUSED);
        };
        let Ok(preliminary_protected) =
            envelope::encode_request(&preliminary_binding, &wire_request)
        else {
            return Ok(ATTEMPT_REFUSED);
        };
        if json::check(&preliminary_protected, &[], limits).is_err() {
            return Ok(ATTEMPT_REFUSED);
        }
        let Ok(sequence) = self.mesh.issue(&resolved.runtime) else {
            return Ok(ATTEMPT_REFUSED);
        };
        let Some(binding) =
            self.build_request_binding(&resolved.node, resolved.runtime, protocol, sequence)
        else {
            return Ok(ATTEMPT_REFUSED);
        };
        let Ok(protected) = envelope::encode_request(&binding, &wire_request) else {
            return Ok(ATTEMPT_REFUSED);
        };
        if json::check(&protected, &[], limits).is_err() {
            return Ok(ATTEMPT_REFUSED);
        }
        let proof = identity
            .protect(ProtectionInput {
                protected: &protected,
                subject: ProofSubject::Request(&binding),
            })
            .await
            .map_err(ZenohOutboxError::Protection)?;
        if proof.len() > limits.proof_bytes.get() {
            return Ok(ATTEMPT_REFUSED);
        }
        Ok(OutboxPrepareOutcome::Ready(Box::new(PreparedOutboxSend {
            send_key,
            binding,
            protected,
            proof,
        })))
    }

    async fn settle_replies(
        &self,
        dispatch: &OutboxDispatch,
        binding: &RequestBinding,
        replies: zenoh::handlers::FifoChannelHandler<zenoh::query::Reply>,
        deadline: Instant,
    ) -> Result<PublicationOutcome, ZenohOutboxError<Id::Error, Resolver::Error>> {
        let identity = self.mesh.identity_ref();
        let max_replies = identity.query_limits().max_replies_per_query.get();
        let mut inspected = 0_usize;
        let mut first_uncertainty = None;
        let mut outcome = None;
        loop {
            let Ok(Ok(reply)) = timeout_at(deadline, replies.recv_async()).await else {
                break;
            };
            inspected = inspected.saturating_add(1);
            if inspected > max_replies {
                break;
            }
            let verified =
                match timeout_at(deadline, self.mesh.verify_reply_sample(binding, &reply)).await {
                    Ok(Ok(verified)) => verified,
                    Ok(Err(uncertainty)) => {
                        first_uncertainty.get_or_insert(uncertainty);
                        continue;
                    }
                    Err(_elapsed) => break,
                };
            if identity.authority_time() >= verified.claims.expires_at {
                first_uncertainty.get_or_insert(RemoteUncertainty::Unverified(
                    VerificationFailure::Stale(None),
                ));
                continue;
            }
            match verified.kind {
                VerifiedReplyKind::Denial(_) => {
                    outcome = Some(PublicationOutcome::Refused(PublicationRefusal::Attempt));
                    break;
                }
                VerifiedReplyKind::Reply => {
                    let decoded = match envelope::decode_reply::<WireOutboxReply>(
                        &verified.protected,
                        binding,
                    ) {
                        Ok(reply_body) => reply_body,
                        Err(cause) => {
                            first_uncertainty.get_or_insert(RemoteUncertainty::Envelope(cause));
                            continue;
                        }
                    };
                    if !decoded.matches_dispatch(dispatch) {
                        first_uncertainty
                            .get_or_insert(RemoteUncertainty::Envelope(EnvelopeError::Binding));
                        continue;
                    }
                    outcome = Some(match decoded.outcome {
                        WireOutboxReplyOutcome::Committed | WireOutboxReplyOutcome::Recorded => {
                            PublicationOutcome::Confirmed(
                                PublicationConfirmation::RecipientCommitted,
                            )
                        }
                        WireOutboxReplyOutcome::TransportAccepted => PublicationOutcome::Confirmed(
                            PublicationConfirmation::TransportAccepted,
                        ),
                        WireOutboxReplyOutcome::Rejected => {
                            PublicationOutcome::Refused(PublicationRefusal::Attempt)
                        }
                        WireOutboxReplyOutcome::Uncertain => PublicationOutcome::Uncertain,
                    });
                    break;
                }
            }
        }
        // Drop the Zenoh reply handler strictly before route invalidation and permit release.
        drop(replies);
        if let Some(settled) = outcome {
            return Ok(settled);
        }
        self.mesh
            .invalidate_route(&binding.target.node, &binding.target.runtime, None);
        Err(ZenohOutboxError::Uncertain(
            first_uncertainty.unwrap_or(RemoteUncertainty::NoReply),
        ))
    }
}

fn bounded_outbox_deadline(timeout: Duration) -> Instant {
    const MAX_CALLER_WAIT: Duration = Duration::from_hours(720);
    let now = Instant::now();
    now.checked_add(timeout)
        .unwrap_or_else(|| now + MAX_CALLER_WAIT)
}

impl<Id: MeshIdentity, Resolver: OutboxPeerResolver> OutboxTransportPort
    for ZenohOutboxTransport<Id, Resolver>
{
    type Error = ZenohOutboxError<Id::Error, Resolver::Error>;

    async fn publish(&self, dispatch: &OutboxDispatch) -> Result<PublicationOutcome, Self::Error> {
        let OwnedOutboxRoute::Durable {
            recipient,
            acknowledgement,
        } = dispatch.intent().route()
        else {
            return Ok(PublicationOutcome::Refused(PublicationRefusal::Attempt));
        };
        let Ok(permit) = Arc::clone(self.mesh.outbound_queries_ref()).try_acquire_owned() else {
            return Ok(PublicationOutcome::Refused(PublicationRefusal::Attempt));
        };
        let prepared = match self
            .prepare_send(dispatch, recipient, *acknowledgement)
            .await?
        {
            OutboxPrepareOutcome::Ready(prepared) => prepared,
            OutboxPrepareOutcome::Refused(outcome) => return Ok(outcome),
        };
        let deadline = bounded_outbox_deadline(self.timeout);
        let zenoh_timeout = self.timeout.saturating_add(Duration::from_secs(1));
        let replies = self
            .mesh
            .session_ref()
            .native()
            .get(String::from(prepared.send_key))
            .payload(prepared.protected)
            .attachment(prepared.proof.into_vec())
            .target(QueryTarget::BestMatching)
            .consolidation(ConsolidationMode::None)
            .congestion_control(CongestionControl::Drop)
            .timeout(zenoh_timeout)
            .await
            .map_err(ZenohOutboxError::Transport)?;
        // `settle_replies` drops `replies` strictly before `permit` is released.
        let settled = self
            .settle_replies(dispatch, &prepared.binding, replies, deadline)
            .await;
        drop(permit);
        settled
    }
}

/// One verified, replay-checked, authorized inbound outbox delivery admitted by the mesh.
#[must_use]
pub struct InboundOutboxDelivery {
    caller: CallerSession,
    scope: RequestScope,
    stamp: OwnedOutboxStamp,
    recipient: OwnedStreamScope,
    acknowledgement: PublicationAck,
    payload: Arc<[u8]>,
}

impl InboundOutboxDelivery {
    /// Borrow the verified original caller session.
    #[must_use]
    pub const fn caller(&self) -> &CallerSession {
        &self.caller
    }

    /// Borrow the verified inbound request scope.
    #[must_use]
    pub const fn scope(&self) -> &RequestScope {
        &self.scope
    }

    /// Borrow the unique delivery token for `OUT-05` recipient deduplication.
    #[must_use]
    pub const fn token(&self) -> &OwnedDeliveryToken {
        self.stamp.token()
    }

    /// Borrow the full attempt correlation stamp `(token, epoch, revision)`.
    #[must_use]
    pub const fn stamp(&self) -> &OwnedOutboxStamp {
        &self.stamp
    }

    /// Borrow the durable recipient stream scope.
    #[must_use]
    pub const fn recipient(&self) -> &OwnedStreamScope {
        &self.recipient
    }

    /// Return the acknowledgement level requested by the sender's route.
    pub const fn acknowledgement(&self) -> PublicationAck {
        self.acknowledgement
    }

    /// Borrow the immutable outbox payload bytes.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }
}

// Redacts raw `payload` and `entity_id` bytes from diagnostic output (`OBS-05`).
impl fmt::Debug for InboundOutboxDelivery {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("InboundOutboxDelivery")
            .field("caller", &self.caller)
            .field("scope", &self.scope)
            .field("epoch", &self.stamp.epoch())
            .field("revision", &self.stamp.revision())
            .field("ordinal", &self.stamp.token().ordinal())
            .field("recipient_deployment", &self.recipient.deployment())
            .field("recipient_family", &self.recipient.family())
            .field("acknowledgement", &self.acknowledgement)
            .field("payload_len", &self.payload.len())
            .finish_non_exhaustive()
    }
}

/// Authoritative recipient outcome reported by an [`OutboxResponder`].
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutboxDeliveryOutcome {
    /// Recipient durably committed the delivery for the first time (`Handled::Decided(Changed | NoOp)`).
    Committed,
    /// Recipient deduplicated a previously committed [`OwnedDeliveryToken`] (`Handled::Recorded`, `OUT-05`).
    Recorded,
    /// Transport/ingress accepted the delivery without proving durable recipient commit.
    TransportAccepted,
    /// Recipient authoritatively rejected this attempt without recording a rejection receipt
    /// (e.g. unrecorded `Decision::Rejected`). Mapped to `PublicationRefusal::Attempt` by the sender.
    Rejected,
    /// Recipient hit a transient or uncertain failure (e.g. `EntityError::Busy` or `UncertainDelivery`).
    Uncertain,
}

/// Inbound Layer 3 responder receiving verified outbox deliveries for one exposed `<family>`.
pub trait OutboxResponder: Send + Sync + 'static {
    /// Handle one verified inbound outbox delivery and report its authoritative outcome.
    fn deliver(
        &self,
        delivery: InboundOutboxDelivery,
    ) -> impl Future<Output = OutboxDeliveryOutcome> + Send + '_;
}

/// Move-only RAII token for an exposed inbound outbox route on a live mesh node.
#[must_use = "call withdraw().await to stop serving this outbox route and update discovery cleanly"]
pub struct OutboxExposure<Id: MeshIdentity> {
    mesh: Arc<Mesh<Id>>,
    protocol: Option<ProtocolName>,
}

impl<Id: MeshIdentity> OutboxExposure<Id> {
    /// Stop admitting new deliveries, drain retained queries, and republish this node's
    /// discovery advertisement without this outbox family (preserving remaining routes and
    /// never publishing a runtime-retiring `AdvertisementWithdrawal` while the mesh stays live).
    /// On a placed node the republished advertisement also drops any actor protocol whose grant
    /// is no longer live, until `RunningApp::republish_discovery` lists it again.
    ///
    /// # Errors
    /// Returns [`MeshCloseError`] if undeclaring the queryable, joining the serving task, or
    /// republishing the updated discovery advertisement fails, including when the node's
    /// discovery epoch is behind its published one; the route is stopped first, so the published
    /// advertisement keeps listing it until a later republish succeeds.
    pub async fn withdraw(mut self) -> Result<(), MeshCloseError> {
        let guard = self.mesh.discovery_update_ref().lock().await;
        let Some(protocol) = self.protocol.take() else {
            return Ok(());
        };
        let entry = {
            let mut exposures = self
                .mesh
                .outbox_exposures_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match &mut *exposures {
                OutboxExposures::Open { active, .. } => active.remove(&protocol),
                OutboxExposures::Closed => None,
            }
        };
        let Some(entry) = entry else {
            return Ok(());
        };

        let mut retire =
            RetireOnDrop::new(&self.mesh, protocol, Some(entry.stop), Some(entry.serving));
        let mut failure = None;
        if let Err(error) = retire.stop_and_await().await {
            MeshCloseError::combine(&mut failure, error);
        }

        let is_published = {
            let slot = self
                .mesh
                .discovery_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            matches!(*slot, DiscoveryPublication::Published { .. })
        };
        if is_published {
            match self.mesh.prepare_stable_outbox_advertisement(None).await {
                Ok(prepared) => {
                    if let Err(error) = self
                        .mesh
                        .publish_discovery_locked(&guard, prepared.prepared)
                        .await
                    {
                        MeshCloseError::combine(
                            &mut failure,
                            MeshCloseError::Withdraw(Box::new(error)),
                        );
                    }
                }
                Err(error) => {
                    MeshCloseError::combine(
                        &mut failure,
                        MeshCloseError::Withdraw(Box::new(error)),
                    );
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

impl<Id: MeshIdentity> fmt::Debug for OutboxExposure<Id> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OutboxExposure")
            .field("mesh", &self.mesh)
            .field("protocol", &self.protocol)
            .finish_non_exhaustive()
    }
}

impl<Id: MeshIdentity> Drop for OutboxExposure<Id> {
    fn drop(&mut self) {
        let Some(protocol) = self.protocol.take() else {
            return;
        };
        let mut exposures = self
            .mesh
            .outbox_exposures_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let OutboxExposures::Open {
            active,
            retiring,
            drop_epoch,
        } = &mut *exposures
        {
            retiring.retain(|item| !item.serving.is_finished());
            if let Some(entry) = active.remove(&protocol) {
                let _already_ended: Result<(), ()> = entry.stop.send(());
                retiring.push(RetiringOutbox {
                    protocol,
                    serving: entry.serving,
                });
                *drop_epoch = drop_epoch.saturating_add(1);
            }
        }
    }
}

/// One active dynamically exposed outbox route owned by [`Mesh`].
pub(crate) struct OutboxEntry {
    stop: oneshot::Sender<()>,
    serving: JoinHandle<Result<(), MeshCloseError>>,
}

/// One dropped or cancelled outbox serving task still draining its queryable.
pub(crate) struct RetiringOutbox {
    protocol: ProtocolName,
    serving: JoinHandle<Result<(), MeshCloseError>>,
}

/// Lifecycle state of all dynamic inbound outbox exposures owned by one [`Mesh`].
pub(crate) enum OutboxExposures {
    Open {
        active: BTreeMap<ProtocolName, OutboxEntry>,
        retiring: Vec<RetiringOutbox>,
        drop_epoch: u64,
    },
    Closed,
}

impl OutboxExposures {
    pub(crate) const fn open() -> Self {
        Self::Open {
            active: BTreeMap::new(),
            retiring: Vec::new(),
            drop_epoch: 0,
        }
    }
}

/// Cancel-safety guard ensuring an in-flight outbox serving task is signalled and parked in
/// `Mesh::outbox_exposures.retiring` before `discovery_update` is released if the future is dropped.
struct RetireOnDrop<'a, Id: MeshIdentity> {
    mesh: &'a Mesh<Id>,
    protocol: ProtocolName,
    stop: Option<oneshot::Sender<()>>,
    serving: Option<JoinHandle<Result<(), MeshCloseError>>>,
}

impl<'a, Id: MeshIdentity> RetireOnDrop<'a, Id> {
    const fn new(
        mesh: &'a Mesh<Id>,
        protocol: ProtocolName,
        stop: Option<oneshot::Sender<()>>,
        serving: Option<JoinHandle<Result<(), MeshCloseError>>>,
    ) -> Self {
        Self {
            mesh,
            protocol,
            stop,
            serving,
        }
    }

    async fn stop_and_await(&mut self) -> Result<(), MeshCloseError> {
        if let Some(stop) = self.stop.take() {
            let _already_ended: Result<(), ()> = stop.send(());
        }
        let Some(serving) = self.serving.as_mut() else {
            return Ok(());
        };
        let joined = serving.await;
        // Disarm only after the join completes so cancellation mid-await triggers `Drop`.
        self.serving = None;
        match joined {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(error),
            Err(error) => Err(MeshCloseError::Serving(error)),
        }
    }

    fn into_entry(mut self) -> Option<OutboxEntry> {
        let stop = self.stop.take()?;
        let serving = self.serving.take()?;
        Some(OutboxEntry { stop, serving })
    }
}

impl<Id: MeshIdentity> Drop for RetireOnDrop<'_, Id> {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _already_ended: Result<(), ()> = stop.send(());
        }
        if let Some(serving) = self.serving.take() {
            let mut exposures = self
                .mesh
                .outbox_exposures_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let OutboxExposures::Open { retiring, .. } = &mut *exposures {
                retiring.retain(|item| !item.serving.is_finished());
                retiring.push(RetiringOutbox {
                    protocol: self.protocol.clone(),
                    serving,
                });
            }
        }
    }
}

#[derive(Debug)]
struct RedirectOutboxUnsupported;

impl fmt::Display for RedirectOutboxUnsupported {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("cannot expose outbox routes on a redirect discovery advertisement")
    }
}

impl Error for RedirectOutboxUnsupported {}

#[derive(Debug)]
struct OutboxSequenceReserved;

impl fmt::Display for OutboxSequenceReserved {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(
            "discovery advertisement sequence u64::MAX is reserved for terminal withdrawal",
        )
    }
}

impl Error for OutboxSequenceReserved {}

struct OutboxAdvertisementSnapshot {
    drop_epoch: u64,
    protocols: Vec<AdvertisedProtocol>,
    forwarding: ForwardingSupport,
    version: AdvertisementVersion,
}

struct PreparedOutboxAdvertisement {
    prepared: super::peer_discovery::PreparedDiscovery,
    drop_epoch: u64,
}

/// Outcome of admitting one inbound outbox query on [`Mesh`].
#[derive(Debug)]
pub(crate) enum OutboxAdmission {
    Deliver {
        binding: RequestBinding,
        delivery: Box<InboundOutboxDelivery>,
    },
    Denied {
        binding: RequestBinding,
        denial: AuthorizationDenial,
    },
}

fn route_error_to_startup(error: OutboxRouteError) -> MeshStartupError {
    match error {
        OutboxRouteError::Key(cause) => MeshStartupError::Key(cause),
        OutboxRouteError::Name { field, cause } => MeshStartupError::Name { field, cause },
        invalid @ OutboxRouteError::InvalidFamily { .. } => {
            MeshStartupError::Declaration(Box::new(invalid))
        }
    }
}

impl<Id: MeshIdentity> Mesh<Id> {
    fn current_outbox_drop_epoch(&self) -> Result<u64, MeshStartupError> {
        let exposures = self
            .outbox_exposures_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match &*exposures {
            OutboxExposures::Open { drop_epoch, .. } => Ok(*drop_epoch),
            OutboxExposures::Closed => Err(MeshStartupError::Declaration(Box::new(
                DiscoveryWithdrawnError,
            ))),
        }
    }

    fn pop_retiring_for_protocol(
        &self,
        protocol: &ProtocolName,
    ) -> Result<Option<JoinHandle<Result<(), MeshCloseError>>>, MeshStartupError> {
        let mut exposures = self
            .outbox_exposures_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let OutboxExposures::Open { retiring, .. } = &mut *exposures else {
            return Err(MeshStartupError::Declaration(Box::new(
                DiscoveryWithdrawnError,
            )));
        };
        retiring.retain(|item| !item.serving.is_finished());
        let position = retiring.iter().position(|item| &item.protocol == protocol);
        Ok(position.map(|index| retiring.swap_remove(index).serving))
    }

    fn snapshot_outbox_advertisement(
        &self,
        added: Option<&ProtocolName>,
    ) -> Result<OutboxAdvertisementSnapshot, MeshStartupError> {
        let identity = self.identity_ref();
        let epoch = identity.discovery_epoch();
        let (published, forwarding, version) = {
            let slot = self
                .discovery_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match &*slot {
                DiscoveryPublication::Withdrawn => {
                    return Err(MeshStartupError::Declaration(Box::new(
                        DiscoveryWithdrawnError,
                    )));
                }
                DiscoveryPublication::Unpublished => (
                    Vec::new(),
                    ForwardingSupport::Disabled,
                    AdvertisementVersion { epoch, sequence: 0 },
                ),
                DiscoveryPublication::Published { advertisement, .. } => {
                    let AdvertisementRoute::Direct(direct) = advertisement.route() else {
                        return Err(MeshStartupError::Declaration(Box::new(
                            RedirectOutboxUnsupported,
                        )));
                    };
                    let prior = advertisement.version();
                    let next_version =
                        next_advertisement_version(prior, epoch).map_err(|refusal| {
                            if epoch == prior.epoch {
                                MeshStartupError::Declaration(Box::new(OutboxSequenceReserved))
                            } else {
                                MeshStartupError::AdvertisementDenied(refusal)
                            }
                        })?;
                    let base = direct
                        .protocols()
                        .iter()
                        .filter(|entry| !is_outbox_protocol(&entry.protocol))
                        .cloned()
                        .collect::<Vec<_>>();
                    (base, direct.forwarding(), next_version)
                }
            }
        };
        // A lapsed placement grant drops its actor protocol instead of failing the outbox change.
        let mut protocols =
            identity.advertisable_protocols(DiscoveryPublishPhase::Republish, published);

        let drop_epoch = {
            let exposures = self
                .outbox_exposures_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let OutboxExposures::Open {
                active, drop_epoch, ..
            } = &*exposures
            else {
                return Err(MeshStartupError::Declaration(Box::new(
                    DiscoveryWithdrawnError,
                )));
            };
            for existing in active.keys() {
                protocols.push(AdvertisedProtocol {
                    protocol: existing.clone(),
                    schema_version: OUTBOX_WIRE_SCHEMA_VERSION,
                });
            }
            if let Some(added) = added {
                protocols.push(AdvertisedProtocol {
                    protocol: added.clone(),
                    schema_version: OUTBOX_WIRE_SCHEMA_VERSION,
                });
            }
            *drop_epoch
        };

        Ok(OutboxAdvertisementSnapshot {
            drop_epoch,
            protocols,
            forwarding,
            version,
        })
    }

    async fn prepare_stable_outbox_advertisement(
        &self,
        added: Option<&ProtocolName>,
    ) -> Result<PreparedOutboxAdvertisement, MeshStartupError> {
        loop {
            let snapshot = self.snapshot_outbox_advertisement(added)?;
            let prepared = self
                .prepare_advertisement_with_version(
                    snapshot.protocols,
                    snapshot.forwarding,
                    snapshot.version,
                )
                .await?;
            if self.current_outbox_drop_epoch()? == snapshot.drop_epoch {
                return Ok(PreparedOutboxAdvertisement {
                    prepared,
                    drop_epoch: snapshot.drop_epoch,
                });
            }
        }
    }

    fn verify_outbox_open_and_unique(
        &self,
        protocol: &ProtocolName,
    ) -> Result<(), MeshStartupError> {
        {
            let slot = self
                .discovery_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if matches!(*slot, DiscoveryPublication::Withdrawn) {
                return Err(MeshStartupError::Declaration(Box::new(
                    DiscoveryWithdrawnError,
                )));
            }
        }
        let mut exposures = self
            .outbox_exposures_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let OutboxExposures::Open {
            active, retiring, ..
        } = &mut *exposures
        else {
            return Err(MeshStartupError::Declaration(Box::new(
                DiscoveryWithdrawnError,
            )));
        };
        retiring.retain(|item| !item.serving.is_finished());
        if active.contains_key(protocol) {
            return Err(MeshStartupError::Advertisement(
                AdvertisementError::DuplicateProtocol,
            ));
        }
        Ok(())
    }

    /// Expose an inbound outbox delivery route (`bombay/v1/<deployment>/<node>/outbox/<family>`)
    /// on this live mesh and advertise `outbox/<family>` in signed discovery (`DISC-02`, `DISC-03`).
    pub(crate) async fn expose_outbox<R: OutboxResponder>(
        self: &Arc<Self>,
        family: &str,
        responder: R,
    ) -> Result<OutboxExposure<Id>, MeshStartupError> {
        let outbox_protocol = outbox_protocol_name(family).map_err(route_error_to_startup)?;
        let route = outbox_key(
            self.identity_ref().deployment(),
            self.identity_ref().node_aid(),
            family,
        )
        .map_err(route_error_to_startup)?;
        let family_owned: Arc<str> = Arc::from(family);

        let guard = self.discovery_update_ref().lock().await;
        self.verify_outbox_open_and_unique(&outbox_protocol)?;

        // Drain any previously dropped exposure for the same family before declaring a new queryable.
        loop {
            let Some(prior_serving) = self.pop_retiring_for_protocol(&outbox_protocol)? else {
                break;
            };
            let mut retire_prior =
                RetireOnDrop::new(self, outbox_protocol.clone(), None, Some(prior_serving));
            let _prior_result = retire_prior.stop_and_await().await;
        }

        // Phase A (DISC-02): authorize and sign advertisement before declaring any Zenoh queryable.
        let mut prepared = self
            .prepare_stable_outbox_advertisement(Some(&outbox_protocol))
            .await?;

        // Phase B: declare bounded queryable and spawn serving task under cancel-safe guard.
        let Retaining { queryable, queue } =
            retaining(self.session_ref(), route, RouteCompleteness::Incomplete).await?;
        let (stop, stopped) = oneshot::channel();
        let serving = tokio::spawn(serve_outbox(
            Arc::downgrade(self),
            queryable,
            OutboxRouteState {
                protocol: outbox_protocol.clone(),
                family: family_owned,
                responder: Arc::new(responder),
            },
            queue,
            stopped,
        ));
        let mut rollback =
            RetireOnDrop::new(self, outbox_protocol.clone(), Some(stop), Some(serving));

        // Re-stabilize if a sibling OutboxExposure was synchronously dropped during Phase B.
        match self.current_outbox_drop_epoch() {
            Ok(epoch) if epoch == prepared.drop_epoch => {}
            Ok(_) => match self
                .prepare_stable_outbox_advertisement(Some(&outbox_protocol))
                .await
            {
                Ok(refreshed) => prepared = refreshed,
                Err(error) => {
                    let _rolled_back = rollback.stop_and_await().await;
                    return Err(error);
                }
            },
            Err(error) => {
                let _rolled_back = rollback.stop_and_await().await;
                return Err(error);
            }
        }

        // Phase C: publish updated signed discovery; roll back Phase B on failure.
        if let Err(error) = self
            .publish_discovery_locked(&guard, prepared.prepared)
            .await
        {
            let _rolled_back = rollback.stop_and_await().await;
            return Err(error);
        }

        let Some(entry) = rollback.into_entry() else {
            return Err(MeshStartupError::Declaration(Box::new(
                DiscoveryWithdrawnError,
            )));
        };
        let closed_entry = {
            let mut exposures = self
                .outbox_exposures_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match &mut *exposures {
                OutboxExposures::Open { active, .. } => {
                    active.insert(outbox_protocol.clone(), entry);
                    None
                }
                OutboxExposures::Closed => Some(entry),
            }
        };
        if let Some(entry) = closed_entry {
            let mut retire_closed =
                RetireOnDrop::new(self, outbox_protocol, Some(entry.stop), Some(entry.serving));
            let _drained = retire_closed.stop_and_await().await;
            return Err(MeshStartupError::Declaration(Box::new(
                DiscoveryWithdrawnError,
            )));
        }

        Ok(OutboxExposure {
            mesh: Arc::clone(self),
            protocol: Some(outbox_protocol),
        })
    }

    /// Atomically fence new outbox exposures and drain all active + retiring serving tasks
    /// under `Mesh::discovery_update` during `Mesh::close()`.
    pub(super) async fn close_outbox_exposures_locked(
        &self,
        _guard: &MutexGuard<'_, ()>,
    ) -> Result<(), MeshCloseError> {
        let previous = {
            let mut exposures = self
                .outbox_exposures_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            core::mem::replace(&mut *exposures, OutboxExposures::Closed)
        };
        let OutboxExposures::Open {
            active, retiring, ..
        } = previous
        else {
            return Ok(());
        };
        let mut handles = Vec::with_capacity(active.len().saturating_add(retiring.len()));
        for entry in active.into_values() {
            let _already_ended: Result<(), ()> = entry.stop.send(());
            handles.push(entry.serving);
        }
        for item in retiring {
            handles.push(item.serving);
        }
        let mut failure = None;
        for handle in handles {
            match handle.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => MeshCloseError::combine(&mut failure, error),
                Err(error) => MeshCloseError::combine(&mut failure, MeshCloseError::Serving(error)),
            }
        }
        failure.map_or(Ok(()), Err)
    }

    /// Verify and authorize one inbound outbox request before invoking the responder.
    pub(crate) async fn admit_outbox(
        &self,
        protected: &[u8],
        proof: &[u8],
        protocol: &ProtocolName,
        exposed_family: &str,
    ) -> Result<OutboxAdmission, InboundRefusal<Id::Error>> {
        if !self.assurance_matches() {
            return Err(InboundRefusal::Assurance);
        }
        json::check(protected, proof, self.limits_ref()).map_err(InboundRefusal::WireLimits)?;
        let DecodedTypedRequest {
            binding,
            arguments: wire_request,
        } = envelope::decode_request_as::<WireOutboxRequest>(protected)
            .map_err(InboundRefusal::Envelope)?;

        if !self.outbox_routes_here(&binding, protocol) {
            return Err(InboundRefusal::Misrouted);
        }
        let Some(ValidatedOutboxPayload {
            stamp,
            recipient,
            acknowledgement,
            payload,
        }) = wire_request.into_validated()
        else {
            return Err(InboundRefusal::Envelope(EnvelopeError::Binding));
        };
        if recipient.deployment() != self.identity_ref().deployment().as_str()
            || recipient.family() != exposed_family
        {
            return Err(InboundRefusal::Misrouted);
        }

        let claims = self
            .verify_inbound_proofs(&binding, protected, proof)
            .await?;
        let fresh = self
            .replay_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .inspect(&binding.caller, binding.sequence);
        fresh.map_err(InboundRefusal::Replay)?;
        if let Err(denial) = self.identity_ref().authorize_inbound(&claims, &binding) {
            return Ok(OutboxAdmission::Denied { binding, denial });
        }
        let reserved = self
            .replay_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .reserve(&binding.caller, binding.sequence);
        reserved.map_err(InboundRefusal::Replay)?;

        Ok(OutboxAdmission::Deliver {
            delivery: Box::new(InboundOutboxDelivery {
                caller: binding.caller.clone(),
                scope: binding.scope.clone(),
                stamp,
                recipient,
                acknowledgement,
                payload,
            }),
            binding,
        })
    }

    fn outbox_routes_here(&self, binding: &RequestBinding, protocol: &ProtocolName) -> bool {
        let identity = self.identity_ref();
        let scope = &binding.scope;
        &binding.deployment == identity.deployment()
            && &binding.target.node == identity.node_aid()
            && binding.target.runtime == *self.runtime_ref()
            && binding.target.generation == 0
            && binding.forwarding.is_none()
            && &scope.tenant == identity.tenant()
            && &scope.actor.controller == self.controller_ref()
            && scope.actor.name.as_str() == protocol.as_str()
            && &scope.protocol == protocol
            && scope.operation.name.as_str() == OUTBOX_DELIVER_OPERATION
            && scope.operation.permission == OperationPermission::Send
    }
}

struct OutboxRouteState<R> {
    protocol: ProtocolName,
    family: Arc<str>,
    responder: Arc<R>,
}

impl<R> Clone for OutboxRouteState<R> {
    fn clone(&self) -> Self {
        Self {
            protocol: self.protocol.clone(),
            family: Arc::clone(&self.family),
            responder: Arc::clone(&self.responder),
        }
    }
}

async fn serve_outbox<Id: MeshIdentity, R: OutboxResponder>(
    mesh: Weak<Mesh<Id>>,
    queryable: Queryable<()>,
    route: OutboxRouteState<R>,
    mut queue: mpsc::Receiver<Charged<Query>>,
    mut stopped: oneshot::Receiver<()>,
) -> Result<(), MeshCloseError> {
    let mut answering = JoinSet::new();
    loop {
        tokio::select! {
            _withdrawn = &mut stopped => break,
            received = queue.recv() => {
                let Some(retained) = received else { break };
                let Some(live_mesh) = mesh.upgrade() else { break };
                answering.spawn(answer_outbox(live_mesh, route.clone(), retained));
            }
            Some(_answered) = answering.join_next(), if !answering.is_empty() => {}
        }
    }
    let undeclare = queryable
        .undeclare()
        .await
        .map_err(MeshCloseError::Withdraw);
    queue.close();
    while let Ok(retained) = queue.try_recv() {
        if let Some(live_mesh) = mesh.upgrade() {
            answering.spawn(answer_outbox(live_mesh, route.clone(), retained));
        }
    }
    while answering.join_next().await.is_some() {}
    undeclare
}

async fn answer_outbox<Id: MeshIdentity, R: OutboxResponder>(
    mesh: Arc<Mesh<Id>>,
    route: OutboxRouteState<R>,
    retained: Charged<Query>,
) {
    let query = &retained.original;
    let (Some(payload), Some(proof)) = (query.payload(), query.attachment()) else {
        return;
    };
    let limits = mesh.limits_ref();
    if payload.len() > limits.input_bytes.get() || proof.len() > limits.proof_bytes.get() {
        return;
    }
    let (protected, proof) = (payload.to_bytes(), proof.to_bytes());
    let Ok(admission) = mesh
        .admit_outbox(&protected, &proof, &route.protocol, &route.family)
        .await
    else {
        return;
    };
    let sealed = match admission {
        OutboxAdmission::Denied { binding, denial } => {
            let Ok(sealed) = mesh
                .seal(
                    denial.protected_bytes().to_vec(),
                    ProofSubject::Denial(&binding),
                )
                .await
            else {
                return;
            };
            if json::check(&sealed.protected, &sealed.proof, limits).is_err() {
                return;
            }
            sealed
        }
        OutboxAdmission::Deliver { binding, delivery } => {
            let epoch = delivery.stamp().epoch();
            let revision = delivery.stamp().revision();
            let outcome = route.responder.deliver(*delivery).await;
            let reply_body = WireOutboxReply::new(epoch, revision, outcome);
            let Ok(reply_bytes) = envelope::encode_reply(&binding, &reply_body) else {
                return;
            };
            let Ok(sealed) = mesh.seal(reply_bytes, ProofSubject::Reply(&binding)).await else {
                return;
            };
            if json::check(&sealed.protected, &sealed.proof, limits).is_err() {
                return;
            }
            sealed
        }
    };
    drop(
        query
            .reply(query.key_expr().clone(), sealed.protected)
            .attachment(sealed.proof.into_vec())
            .await,
    );
}

#[cfg(test)]
mod tests;

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/remote_outbox_whitebox/mod.rs"]
mod whitebox_tests;
