//! Layer 3 Zenoh [`OutboxTransportPort`] adapter and inbound [`Mesh`] outbox responder
//! (`ADP-08`, `C-05`, `OUT-02`, `OUT-04`, `OUT-05`).
//!
//! Outbox routes live under the mechanically disjoint `bombay/v1/<deployment>/<node>/outbox/<family>`
//! key namespace and advertise protocol `outbox/<family>` with operation `deliver`
//! (`OperationPermission::Send`). Actor routes enforce single-segment protocol names without `/`,
//! preventing cross-protocol or gateway collisions by construction.

mod exposure;
mod wire;

use core::fmt;
use core::future::Future;
use core::num::NonZeroU64;
use core::time::Duration;
use std::error::Error;
use std::sync::Arc;

use tokio::time::{Instant, timeout_at};
use zenoh::qos::CongestionControl;
use zenoh::query::{ConsolidationMode, QueryTarget};

use super::envelope::{self, EnvelopeError};
use super::mesh::{
    DEFAULT_CALL_TIMEOUT, Mesh, MeshIdentity, RemoteCallError, RemoteRefusal, RemoteUncertainty,
    VerifiedReplyKind,
};
use super::{discovery, json};
use crate::ports::identity::{
    ActorHost, ActorName, CompatibilityRequirement, NodeAid, Operation, OperationName,
    OperationPermission, PrincipalAid, ProofSubject, ProtectionInput, ProtocolName, RequestBinding,
    RequestScope, VerificationFailure,
};
use crate::ports::outbox::{
    OutboxDispatch, OutboxTransportPort, OwnedOutboxRoute, OwnedStreamScope, PublicationAck,
    PublicationConfirmation, PublicationOutcome, PublicationRefusal,
};

#[cfg(test)]
use exposure::OutboxAdmission;
pub(crate) use exposure::OutboxExposures;
pub use exposure::{InboundOutboxDelivery, OutboxDeliveryOutcome, OutboxExposure, OutboxResponder};
pub(crate) use wire::is_outbox_protocol;
pub(super) use wire::{
    OUTBOX_DELIVER_OPERATION, WireOutboxReply, WireOutboxReplyOutcome, WireOutboxRequest,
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
        let grant_issuer = identity.grant_issuer(target_node, &protocol);
        let authority_revision = identity.authority_revision(target_node, &protocol);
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
            grant_issuer,
            authority_revision,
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

#[cfg(test)]
mod tests;

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/remote_outbox_whitebox/mod.rs"]
mod whitebox_tests;
