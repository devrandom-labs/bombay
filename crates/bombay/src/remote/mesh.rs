//! One node of the automatic mTLS mesh: its identity, session, calls and exposures.
//!
//! A call is addressed by the target node's AID and the actor's protocol on
//! `bombay/v1/<deployment>/<node>/<protocol>`. The identity provider protects
//! every request, reply, denial, discovery advertisement, and withdrawal; the
//! receiving node checks the verified route and scope, its replay window and
//! the provider's inbound authorization before any actor runs.
//!
//! Discovery advertisements are authenticated by the publishing node's identity
//! and cached in a bounded non-authoritative [`RouteCache`]: foreign nodes
//! cannot overwrite or withdraw another node's routes, and discovery never
//! substitutes for target admission or hosting authority.

use core::fmt;
use core::future::Future;
use core::num::{NonZeroU64, NonZeroUsize};
use core::time::Duration;
use std::collections::BTreeMap;
use std::error::Error;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::sync::{Mutex as AsyncMutex, Semaphore, mpsc, oneshot};
use tokio::task::{JoinError, JoinHandle, JoinSet};
use zenoh::query::{Query, Queryable, Reply};

#[cfg(all(test, not(bombay_layer_check)))]
use super::discovery;
use super::envelope::{self, DecodedRequest, EnvelopeError, ForwardedProofs};
use super::ingress::{Charged, try_retain_charged};
use super::key::{self, QueryKey};
use super::outbox::OutboxExposures;
use super::peer_discovery::{
    DEFAULT_DISCOVERY_TTL_MILLIS, DiscoveryPublication, PeerSubscriptions,
};
#[cfg(all(test, not(bombay_layer_check)))]
use super::query_execution::RemoteCaller;
use super::{Network, TransportSession, TransportStartupError, json};
use crate::domain::auth::{ReplayRefusal, ReplayWindow, RequestSequence, SequenceExhausted};
use crate::domain::wire::query::{
    AcceptedMilestone, CommittedFraming, ExpectedEpoch, MilestoneMode, OperationMutability,
    OwnedResponderAuthority, OwnershipEpoch, QueryCollectionError, QueryLimits, QueryRefusal,
    QueryWireDirective, ResponderGrantRefusal, ResponderIdentity, StreamTermination,
};
use crate::ports::identity::{
    AdvertisementError, AuthorityTime, AuthorizationDenial, AuthorizationRefusal, CallerSession,
    CompatibilityRefusal, DeploymentId, DeploymentMode, DiscoveryEpoch, EvidenceClaims,
    ForwardingProvenance, ForwardingRefusal, IdentityAssurance, IdentityNameError,
    IdentityStartupError, NodeAdvertisement, NodeAid, OperationPermission, PrincipalAid,
    ProofEvidence, ProofSubject, ProtectionInput, ProtocolName, RequestBinding, RouteCache,
    RouteCacheConfig, RuntimeSessionId, TenantId, VerificationContext, VerificationFailure,
    VerificationInput, check_assurance,
};

const KEY_PREFIX: &str = "bombay/v1";
/// Caller runtime sessions one node tracks for replay over its lifetime.
///
/// Only an authorized caller's admitted request claims a session.
const REPLAY_SESSIONS: NonZeroUsize = NonZeroUsize::new(4_096).unwrap();
/// Queries one exposed actor, or runtime discovery, retains, queued or being answered.
pub(super) const IN_FLIGHT: usize = 64;
/// Wire bounds of a mesh node unless its identity chooses others: the
/// standard JSON profile with 16 KiB for a proof, room for CESR signatures
/// and a KERI delegation chain.
pub const DEFAULT_MESH_WIRE_LIMITS: json::Limits = json::Limits {
    proof_bytes: NonZeroUsize::new(16_384).unwrap(),
    ..json::Limits::standard()
};
/// How long a remote call waits for its reply unless its reference says otherwise.
pub const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(5);

/// What an application's identity supplies to its mesh node.
///
/// The provider owns keys and proof formats. Requests are signed by the
/// calling principal; replies and denials by the target node. `verify` must
/// check the exact protected bytes and proof, and return claims whose binding
/// is the one those bytes declare (see
/// [`request_binding`](crate::remote::request_binding)).
///
/// `verify` must also check that the proof's signer is the one its purpose
/// names: `binding.caller.principal` for a request,
/// `binding.forwarding.last_hop().gateway` for a forwarding attestation
/// (`ProofPurpose::Forward`), `binding.target.node` for a reply or denial,
/// `advertisement.node()` for a discovery advertisement
/// (`ProofPurpose::NodeAdvertisement`), and `withdrawal.node` for a discovery
/// withdrawal (`ProofPurpose::AdvertisementWithdrawal`). For discovery proofs,
/// `verify` must bind the exact protected bytes, enforce deployment/key and
/// hosting authority, and return matching [`ProofEvidence::NodeAdvertisement`]
/// or [`ProofEvidence::AdvertisementWithdrawal`] claims. The claims carry no
/// signer for the mesh to check, so a provider that accepts any deployment
/// member's signature lets that member forge replies, denials, gateway
/// attestations, or peer advertisements/withdrawals.
///
/// The protected buffer passed to `protect`/`verify` for
/// [`ProofPurpose::Forward`](crate::ports::identity::ProofPurpose::Forward) is bounded by
/// `26 + wire_limits().input_bytes + wire_limits().proof_bytes`; providers
/// must not reject `Forward` inputs solely because they exceed `input_bytes`.
///
/// `verify` must also enforce freshness, epoch, and expiry directly for
/// `Forward`, `Reply`, `Denial`, `NodeAdvertisement`, and
/// `AdvertisementWithdrawal` proofs (returning
/// [`VerificationFailure::Stale`]), because [`authorize_inbound`](Self::authorize_inbound)
/// receives only the original caller's `Request` claims.
///
/// The provider never selects its own deployment mode: `App::identity` runs
/// it in [`DeploymentMode::Production`], which refuses simulated proofs, and
/// only `App::test_identity` allows them.
pub trait MeshIdentity: Send + Sync + 'static {
    /// The provider's original protection or verification failure.
    type Error: Error + Send + Sync + 'static;

    /// This node's cryptographic identifier; peers address it by this AID.
    fn node_aid(&self) -> &NodeAid;

    /// The principal this node's outgoing calls act as: by default the node itself.
    fn principal(&self) -> PrincipalAid {
        PrincipalAid::from(self.node_aid().clone())
    }

    /// Issuer of this caller's delegation for calls to `target`. Defaults to [`Self::principal`].
    fn grant_issuer(&self, _target: &NodeAid) -> PrincipalAid {
        self.principal()
    }

    /// Current authority revision of [`Self::grant_issuer`] for calls to `target`. Defaults to `0`.
    fn authority_revision(&self, _target: &NodeAid) -> u64 {
        0
    }

    /// The deployment every peer of this node belongs to.
    fn deployment(&self) -> &DeploymentId;

    /// The tenant this node's outgoing calls are scoped to.
    fn tenant(&self) -> &TenantId;

    /// The mTLS endpoints and deployment root this node connects with.
    fn network(&self) -> &Network;

    /// The assurance of this provider's proofs.
    fn assurance(&self) -> IdentityAssurance;

    /// Wire size and JSON depth bounds enforced before decoding requests or replies.
    fn wire_limits(&self) -> json::Limits {
        DEFAULT_MESH_WIRE_LIMITS
    }

    /// Authenticate the exact protected bytes for the bound [`ProtectionInput::subject`].
    fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, Self::Error>> + Send + 'a;

    /// Verify the exact protected bytes and proof in the supplied context.
    fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<Self::Error>>> + Send + 'a;

    /// Decide whether a verified caller may run the bound operation here.
    ///
    /// The mesh has already checked the request's route and scope against
    /// this node and its replay window; the provider decides the caller's
    /// authority, including any expiry, epoch or delegation in `claims`. A
    /// denial is protected and returned to the caller, who observes it as
    /// proven non-execution, and claims no replay-window session. The
    /// default admits every verified caller.
    ///
    /// # Errors
    /// Returns the denial the caller receives.
    fn authorize_inbound(
        &self,
        _claims: &EvidenceClaims,
        _request: &RequestBinding,
    ) -> Result<(), AuthorizationDenial> {
        Ok(())
    }

    /// Decide whether this gateway node may relay a verified forwarded request.
    ///
    /// Gateway routing checks `request.deployment == self.deployment()` and
    /// delegates tenant, caller, and target filtering here. Returning `Err(_)`
    /// drops the request unanswered so the caller observes `Uncertain`, never
    /// a gateway-fabricated `Denied`.
    ///
    /// # Errors
    /// Returns the forwarding refusal that drops the relay.
    fn authorize_forwarding(
        &self,
        _claims: &EvidenceClaims,
        _request: &RequestBinding,
    ) -> Result<(), ForwardingRefusal> {
        Ok(())
    }

    /// Monotonic discovery epoch published in this node's advertisements and withdrawals.
    fn discovery_epoch(&self) -> DiscoveryEpoch {
        DiscoveryEpoch::Volatile
    }

    /// Hint TTL in milliseconds advertised by this node.
    fn discovery_ttl_millis(&self) -> NonZeroU64 {
        DEFAULT_DISCOVERY_TTL_MILLIS
    }

    /// Current authority clock reading used to check advertisement and proof expiry.
    fn authority_time(&self) -> AuthorityTime {
        AuthorityTime(0)
    }

    /// Expiry bound embedded in this node's advertisements and withdrawals.
    ///
    /// Default `AuthorityTime(u64::MAX)` is suitable only when `verify()`
    /// enforces revocation/expiry; production providers should return finite
    /// authority-clock bounds.
    fn advertisement_expires_at(&self) -> AuthorityTime {
        AuthorityTime(u64::MAX)
    }

    /// Bounded [`RouteCache`] configuration for peer route caching and redirect limits.
    fn route_cache_config(&self) -> RouteCacheConfig {
        RouteCacheConfig::standard()
    }

    /// Local startup hosting-authority check before signing or publishing a
    /// [`NodeAdvertisement`] (`DISC-02`).
    ///
    /// # Errors
    /// Returns the authorization refusal that blocks route declaration and startup.
    fn authorize_advertisement(
        &self,
        _advertisement: &NodeAdvertisement,
    ) -> Result<(), AuthorizationRefusal> {
        Ok(())
    }

    /// Explicit policy hook governing cross-AID `Redirect` hints (`DISC-06`,
    /// default-deny against confused deputy).
    ///
    /// Called before traversing, subscribing to, or pulling any redirect edge
    /// `(from, to)` and for `(addressed, to)`. Permitting a redirect authorizes
    /// [`super::RemoteCaller`] to re-target `send_key`, `target.node`,
    /// `scope.actor.controller`, `grant_issuer`, and `authority_revision` to the
    /// resolved `NodeAid` (the target node's own admission and hosting authority
    /// remain authoritative).
    ///
    /// # Errors
    /// Returns the authorization refusal that blocks redirect traversal pre-send.
    fn authorize_redirect(
        &self,
        _from: &NodeAid,
        _to: &NodeAid,
    ) -> Result<(), AuthorizationRefusal> {
        Err(AuthorizationRefusal::Hosting)
    }

    /// Caller-side bounds on concurrent queries, inspected replies, and fan-out responders (`QUERY-04`).
    fn query_limits(&self) -> QueryLimits {
        QueryLimits::standard()
    }

    /// Server-side actor-scoped hosting authority check during admission and before sealing
    /// `Committed` (`QUERY-06`).
    ///
    /// Returns the exact authorized `Option<OwnershipEpoch>` for `binding.scope.actor`.
    /// Default maps [`Self::discovery_epoch`] and validates `expected_epoch`.
    ///
    /// # Errors
    /// Returns [`ResponderGrantRefusal`] when this host is not authorized for the actor or
    /// its authoritative epoch fails `expected_epoch`.
    fn authorize_hosting(
        &self,
        _binding: &RequestBinding,
        expected_epoch: ExpectedEpoch,
    ) -> Result<Option<OwnershipEpoch>, ResponderGrantRefusal> {
        let hosting_epoch = match self.discovery_epoch() {
            DiscoveryEpoch::Volatile => None,
            DiscoveryEpoch::Fenced(value) => Some(OwnershipEpoch::new(value)),
        };
        match (expected_epoch, hosting_epoch) {
            (ExpectedEpoch::Any, current) => Ok(current),
            (ExpectedEpoch::Exact(_) | ExpectedEpoch::AtLeast(_), None) => {
                Err(ResponderGrantRefusal::MissingEpoch)
            }
            (expected, Some(current)) if expected.matches(current) => Ok(Some(current)),
            (expected, Some(offered)) => {
                Err(ResponderGrantRefusal::EpochMismatch { expected, offered })
            }
        }
    }

    /// Caller-side live hosting authority (`HostingGrant`, live controller `IssuerAuthority`,
    /// and authoritative `OwnershipEpoch`) for verifying replies to `request` (`QUERY-06`).
    ///
    /// Fail-closed default (`None`): in [`DeploymentMode::Production`], `None` is refused
    /// pre-send with [`ResponderGrantRefusal::UnauthorizedHost`].
    fn responder_authority(&self, _request: &RequestBinding) -> Option<OwnedResponderAuthority> {
        None
    }
}

/// Why a mesh node did not start.
#[derive(Debug, thiserror::Error)]
pub enum MeshStartupError {
    /// The provider's assurance is not allowed by the deployment mode.
    #[error("the identity does not satisfy the deployment")]
    Identity(#[source] IdentityStartupError),
    /// The mTLS session did not open.
    #[error("the mesh session did not open")]
    Transport(#[source] TransportStartupError),
    /// The deployment or protocol cannot form a route key.
    #[error("the mesh route key was refused")]
    Key(#[source] key::Error),
    /// A name the mesh derives is not a valid identity name.
    #[error("mesh name `{field}` is invalid: {cause:?}")]
    Name {
        /// What the name identifies.
        field: &'static str,
        /// The name validator's refusal.
        cause: IdentityNameError,
    },
    /// The session refused a route declaration.
    #[error("the mesh session refused a route declaration")]
    Declaration(#[source] Box<dyn Error + Send + Sync>),
    /// This node's discovery advertisement violated construction bounds or invariants.
    #[error("the node discovery advertisement was invalid")]
    Advertisement(#[source] AdvertisementError),
    /// Local hosting authority refused this node's discovery advertisement before startup.
    #[error("hosting authority refused the node discovery advertisement: {0:?}")]
    AdvertisementDenied(AuthorizationRefusal),
    /// The identity provider failed to protect this node's discovery advertisement.
    #[error("the identity provider did not protect the node discovery advertisement")]
    AdvertisementProtection(#[source] Box<dyn Error + Send + Sync>),
    /// The signed discovery advertisement exceeded configured wire limits.
    #[error("the node discovery advertisement exceeds the wire limits")]
    AdvertisementWireLimits(#[source] json::Error),
}

/// Why a mesh node did not withdraw and close cleanly.
#[derive(Debug)]
pub enum MeshCloseError {
    /// The session refused to withdraw an exposed route.
    Withdraw(Box<dyn Error + Send + Sync>),
    /// An exposed route's serving task did not join.
    Serving(JoinError),
    /// The session did not close.
    Close(Box<dyn Error + Send + Sync>),
    /// Two or more withdrawal, serving, or session-close failures occurred during teardown.
    Multiple {
        /// First failure observed in teardown order.
        first: Box<Self>,
        /// Remaining coexisting failures observed in teardown order (always non-empty when returned by Bombay).
        rest: Vec<Self>,
    },
}

impl fmt::Display for MeshCloseError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Withdraw(_) => formatter.write_str("an exposed route could not be withdrawn"),
            Self::Serving(_) => formatter.write_str("an exposed route's serving task did not join"),
            Self::Close(_) => formatter.write_str("the mesh session did not close"),
            Self::Multiple { first, rest } => write!(
                formatter,
                "multiple mesh teardown failures occurred ({} failures; first: {first})",
                rest.len().saturating_add(1),
            ),
        }
    }
}

impl Error for MeshCloseError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Withdraw(cause) | Self::Close(cause) => Some(cause.as_ref()),
            Self::Serving(cause) => Some(cause),
            Self::Multiple { first, .. } => Some(first.as_ref()),
        }
    }
}

impl MeshCloseError {
    /// Combine coexisting teardown errors in order, flattening nested `Multiple` variants
    /// so `first` and every element of `rest` are leaf failures and `rest` is non-empty.
    pub(crate) fn combine(acc: &mut Option<Self>, next: Self) {
        let Some(existing) = acc.take() else {
            *acc = Some(next);
            return;
        };
        let (first, mut rest) = match existing {
            Self::Multiple { first, rest } => (first, rest),
            leaf => (Box::new(leaf), Vec::new()),
        };
        Self::push_flat(next, &mut rest);
        *acc = Some(Self::Multiple { first, rest });
    }

    fn push_flat(error: Self, out: &mut Vec<Self>) {
        match error {
            Self::Multiple { first, rest } => {
                Self::push_flat(*first, out);
                for item in rest {
                    Self::push_flat(item, out);
                }
            }
            leaf => out.push(leaf),
        }
    }
}

/// Why a remote call produced no value.
///
/// `Protection`, `Refused` and `Denied` prove the remote method never ran.
/// `Uncertain` means the request may have run: a timeout, a lost link or an
/// unverifiable reply never proves non-execution.
#[derive(Debug, thiserror::Error)]
pub enum RemoteCallError<ProviderError: Error + 'static> {
    /// The provider did not protect the request; it was never sent.
    #[error("the identity provider did not protect the request; it was never sent")]
    Protection(#[source] ProviderError),
    /// The request was refused before it was sent.
    #[error("the request was refused before it was sent")]
    Refused(#[source] RemoteRefusal),
    /// The target node authenticated a denial; the method never ran.
    #[error("the target node denied the request: {0}")]
    Denied(AuthorizationDenial),
    /// The request was sent and its outcome is unknown.
    #[error("the request was sent and its outcome is unknown")]
    Uncertain(#[source] RemoteUncertainty<ProviderError>),
}

/// Why a remote call was refused before its request was sent.
#[derive(Debug, thiserror::Error)]
pub enum RemoteRefusal {
    /// The provider's assurance changed since the node started.
    #[error("the identity provider's assurance changed")]
    Assurance,
    /// No node with the target AID answered on this deployment.
    #[error("no node with the target AID answered")]
    Unreachable,
    /// The session refused to send a query.
    #[error("the mesh session refused the query")]
    Transport(#[source] Box<dyn Error + Send + Sync>),
    /// This node's caller session used its last request sequence.
    #[error("the caller session exhausted its request sequences: {0:?}")]
    Sequence(SequenceExhausted),
    /// The arguments could not be encoded.
    #[error("the call arguments could not be encoded")]
    Encode(#[source] serde_json::Error),
    /// The call envelope was refused before encoding.
    #[error("the call envelope was refused")]
    Envelope(#[source] EnvelopeError),
    /// The protected request exceeds the wire limits.
    #[error("the protected request exceeds the wire limits")]
    WireLimits(#[source] json::Error),
    /// The route key was refused.
    #[error("the route key was refused")]
    Key(#[source] key::Error),
    /// A name in the request is not a valid identity name.
    #[error("request name `{field}` is invalid: {cause:?}")]
    Name {
        /// What the name identifies.
        field: &'static str,
        /// The name validator's refusal.
        cause: IdentityNameError,
    },
    /// Forwarding provenance failed pre-send validation.
    #[error("the forwarded route was refused")]
    Forwarding(#[source] ForwardingRefusal),
    /// The peer's authenticated discovery advertisement is incompatible with this call.
    #[error("the target node's discovery advertisement is incompatible")]
    Incompatible(#[source] CompatibilityRefusal),
    /// Discovery redirect resolution encountered a cycle.
    #[error("discovery redirect resolution encountered a loop")]
    RedirectLoop,
    /// Discovery redirect resolution exceeded the configured hop bound.
    #[error("discovery redirect resolution exceeded the hop limit")]
    RedirectLimitExceeded,
    /// Local redirect policy denied traversing a cross-AID redirect hint.
    #[error("local policy denied the discovery redirect: {0:?}")]
    RedirectDenied(AuthorizationRefusal),
    /// The query configuration or operation kind was refused pre-send (`QUERY-01`, `QUERY-04`).
    #[error("the distributed query was refused before sending")]
    Query(#[source] QueryRefusal),
    /// The local node reached its configured concurrent outbound query limit (`QUERY-04`).
    #[error("the node reached its concurrent outbound query limit")]
    QueryCapacity,
    /// Local responder hosting authority refused the target host or epoch pre-send (`QUERY-06`).
    #[error("responder hosting authority refused the call before sending")]
    ResponderGrant(#[source] ResponderGrantRefusal),
}

/// What is known about a sent request whose outcome is unknown.
#[derive(Debug, thiserror::Error)]
pub enum RemoteUncertainty<ProviderError: Error + 'static> {
    /// No reply arrived before the deadline or the link closed.
    #[error("no reply arrived")]
    NoReply,
    /// The transport reported a failed reply.
    #[error("the transport reported a failed reply")]
    Transport,
    /// The reply carried no proof.
    #[error("the reply carried no proof")]
    MissingProof,
    /// The reply exceeds the wire limits.
    #[error("the reply exceeds the wire limits")]
    WireLimits(#[source] json::Error),
    /// The provider did not verify the reply.
    #[error("the reply did not verify: {0:?}")]
    Unverified(VerificationFailure<ProviderError>),
    /// The verified claims do not describe a reply to this request.
    #[error("the verified reply does not belong to this request")]
    Claims,
    /// The verified reply is not a well-formed reply envelope.
    #[error("the verified reply is malformed")]
    Envelope(#[source] EnvelopeError),
    /// The verified reply's responder failed grant, evidence-freshness, or epoch checks (`QUERY-06`).
    #[error("the verified reply responder was not authorized")]
    ResponderGrant(#[source] ResponderGrantRefusal),
    /// A single-target command received an authenticated `Accepted` milestone, then ended before `Committed` (`QUERY-03`, `QUERY-05`).
    #[error("the command was accepted but ended before completion")]
    IncompleteStream {
        /// The verified `Accepted` milestone observed before stream termination.
        accepted: AcceptedMilestone,
        /// Whether the reply stream closed or the caller deadline expired.
        termination: StreamTermination,
    },
    /// The reply stream violated query protocol or duplicate-responder bounds (`QUERY-02..04`).
    #[error("the query reply stream violated protocol bounds")]
    QueryProtocol(#[source] QueryCollectionError),
}

/// One verified, admitted call for an exposed actor.
#[derive(Debug)]
pub struct InboundCall {
    method: Box<str>,
    arguments: Value,
    caller: CallerSession,
    forwarding: Option<ForwardingProvenance>,
}

impl InboundCall {
    /// The called method's name.
    #[must_use]
    pub fn method(&self) -> &str {
        &self.method
    }

    /// The verified original caller session (never substituted with a gateway).
    #[must_use]
    pub const fn caller(&self) -> &CallerSession {
        &self.caller
    }

    /// Validated forwarding provenance when this call arrived through a gateway.
    #[must_use]
    pub const fn forwarding(&self) -> Option<&ForwardingProvenance> {
        self.forwarding.as_ref()
    }

    /// Decode the call's arguments as the method's argument tuple.
    ///
    /// # Errors
    /// Returns the decoding failure.
    pub fn arguments<Arguments: DeserializeOwned>(&self) -> Result<Arguments, serde_json::Error> {
        Arguments::deserialize(&self.arguments)
    }
}

/// One exposed method's output, encoded for its reply.
#[derive(Debug)]
pub struct CallOutput {
    value: Value,
}

impl CallOutput {
    /// Encode one method's output for its reply.
    ///
    /// # Errors
    /// Returns the encoding failure.
    pub fn encode(output: &impl Serialize) -> Result<Self, serde_json::Error> {
        serde_json::to_value(output).map(|value| Self { value })
    }
}

/// The local actor one exposed route calls.
pub(crate) trait Responder: Send + Sync + 'static {
    type Error: Error + Send + Sync + 'static;

    fn required_permission(&self, method: &str) -> Option<OperationPermission>;

    fn mutability(&self, method: &str) -> Option<OperationMutability> {
        self.required_permission(method)
            .map(|_permission| OperationMutability::Mutating)
    }

    fn respond(
        &self,
        call: InboundCall,
    ) -> impl Future<Output = Result<CallOutput, Self::Error>> + Send + '_;
}

/// Why an inbound query was dropped unanswered.
#[derive(Debug)]
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "a dropped query keeps its exact cause for whitebox inspection; the peer learns nothing"
    )
)]
pub(crate) enum InboundRefusal<ProviderError> {
    Assurance,
    WireLimits(json::Error),
    Envelope(EnvelopeError),
    Misrouted,
    QueryKindMismatch(QueryRefusal),
    HostingEpoch(ResponderGrantRefusal),
    Forwarding(ForwardingRefusal),
    Unverified(VerificationFailure<ProviderError>),
    Claims,
    Replay(ReplayRefusal),
}

/// What an admitted request may do.
#[derive(Debug)]
pub(crate) enum Admission {
    Call {
        binding: RequestBinding,
        directive: QueryWireDirective,
        hosting_epoch: Option<OwnershipEpoch>,
        call: InboundCall,
    },
    Denied {
        binding: RequestBinding,
        denial: AuthorizationDenial,
    },
}

pub(super) struct Sealed {
    pub(super) protected: Vec<u8>,
    pub(super) proof: Box<[u8]>,
}

/// Whether a declared Zenoh queryable advertises itself as complete for `QueryTarget::AllComplete` (`QUERY-02`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RouteCompleteness {
    Complete,
    Incomplete,
}

/// One running mesh node.
pub(crate) struct Mesh<Id: MeshIdentity> {
    identity: Id,
    mode: DeploymentMode,
    pub(crate) session: TransportSession,
    runtime: RuntimeSessionId,
    assurance: IdentityAssurance,
    caller: CallerSession,
    // The controller every actor exposed on this node is scoped to.
    controller: PrincipalAid,
    // One sequence per receiving runtime, so traffic to one peer never ages
    // this caller's requests in another peer's replay window.
    sequences: Mutex<BTreeMap<RuntimeSessionId, RequestSequence>>,
    replay: Mutex<ReplayWindow>,
    limits: json::Limits,
    outbound_queries: Arc<Semaphore>,
    started_at: Instant,
    route_cache: Mutex<RouteCache>,
    peer_subscriptions: Mutex<PeerSubscriptions>,
    // Answers peers that pull this node's signed advertisement; published post-activation and withdrawn at close.
    pub(crate) discovery: Mutex<DiscoveryPublication>,
    // Serializes discovery publication, dynamic outbox exposure/withdrawal, and shutdown withdrawal.
    discovery_update: AsyncMutex<()>,
    // Active and retiring dynamic inbound outbox exposures owned by this live mesh.
    outbox_exposures: Mutex<OutboxExposures>,
}

/// A declared route and the bounded queue of the queries it retains.
pub(crate) struct Retaining {
    pub(crate) queryable: Queryable<()>,
    pub(super) queue: mpsc::Receiver<Charged<Query>>,
}

async fn declare_retained_queryable(
    session: &TransportSession,
    route: QueryKey,
    completeness: RouteCompleteness,
    ingress: mpsc::Sender<Charged<Query>>,
    capacity: Arc<Semaphore>,
) -> Result<Queryable<()>, MeshStartupError> {
    session
        .native()
        .declare_queryable(String::from(route))
        .complete(matches!(completeness, RouteCompleteness::Complete))
        .callback(move |query| {
            // shortcut: a query beyond the in-flight bound is dropped
            // unanswered and its caller observes uncertainty.
            drop(try_retain_charged(&ingress, &capacity, query));
        })
        .await
        .map_err(MeshStartupError::Declaration)
}

/// Declare `route`, retaining at most [`IN_FLIGHT`] queries without
/// blocking the transport's receive path.
pub(crate) async fn retaining(
    session: &TransportSession,
    route: QueryKey,
    completeness: RouteCompleteness,
) -> Result<Retaining, MeshStartupError> {
    let capacity = Arc::new(Semaphore::new(IN_FLIGHT));
    let (ingress, queue) = mpsc::channel(IN_FLIGHT);
    let queryable =
        declare_retained_queryable(session, route, completeness, ingress, capacity).await?;
    Ok(Retaining { queryable, queue })
}

pub(super) fn node_key(deployment: &DeploymentId, node: &NodeAid) -> Result<QueryKey, key::Error> {
    QueryKey::try_from(format!(
        "{KEY_PREFIX}/{}/{}",
        deployment.as_str(),
        node.to_qb64()
    ))
}

pub(crate) fn actor_key(
    deployment: &DeploymentId,
    node: &NodeAid,
    protocol: &str,
) -> Result<QueryKey, key::Error> {
    let key = QueryKey::try_from(format!(
        "{KEY_PREFIX}/{}/{}/{protocol}",
        deployment.as_str(),
        node.to_qb64()
    ))?;
    if protocol.contains('/') {
        return Err(key::Error::ReservedCharacter);
    }
    Ok(key)
}

/// Runtime-scoped complete actor route for [`QueryTarget::AllComplete`] fan-out reads (`QUERY-02`).
///
/// Scoping the `.complete(true)` queryable by concrete [`RuntimeSessionId`] ensures two hosts
/// sharing a `NodeAid` during failover or collision never collide under Zenoh's `BestMatching`
/// single-complete-queryable selection (and avoids `bombay-zenoh 1.11.0` broker `Noop` stale-route
/// retention on undeclare), while keeping `QueryTarget::AllComplete` routed exclusively to live
/// `.complete(true)` actors.
pub(crate) fn actor_complete_key(
    deployment: &DeploymentId,
    node: &NodeAid,
    protocol: &str,
    runtime: &RuntimeSessionId,
) -> Result<QueryKey, key::Error> {
    let key = QueryKey::try_from(format!(
        "{KEY_PREFIX}/{}/{}/{protocol}/{}",
        deployment.as_str(),
        node.to_qb64(),
        runtime.as_str()
    ))?;
    if protocol.contains('/') {
        return Err(key::Error::ReservedCharacter);
    }
    Ok(key)
}

/// Declare `route` (`.complete(false)`) and `complete_route` (`.complete(true)`) sharing one
/// bounded [`IN_FLIGHT`] admission queue and semaphore.
async fn retaining_actor_routes(
    session: &TransportSession,
    route: QueryKey,
    complete_route: QueryKey,
) -> Result<RetainingPair, MeshStartupError> {
    let capacity = Arc::new(Semaphore::new(IN_FLIGHT));
    let (ingress, queue) = mpsc::channel(IN_FLIGHT);
    let queryable = declare_retained_queryable(
        session,
        route,
        RouteCompleteness::Incomplete,
        ingress.clone(),
        Arc::clone(&capacity),
    )
    .await?;
    let complete_queryable = match declare_retained_queryable(
        session,
        complete_route,
        RouteCompleteness::Complete,
        ingress,
        capacity,
    )
    .await
    {
        Ok(complete_queryable) => complete_queryable,
        Err(error) => {
            drop(queryable.undeclare().await);
            return Err(error);
        }
    };
    Ok(RetainingPair {
        queryable,
        complete_queryable,
        queue,
    })
}

struct RetainingPair {
    queryable: Queryable<()>,
    complete_queryable: Queryable<()>,
    queue: mpsc::Receiver<Charged<Query>>,
}

impl<Id: MeshIdentity> Mesh<Id> {
    /// Check the identity against the independently selected `mode` and open
    /// the mTLS session without publishing discovery yet (`DISC-02`).
    pub(crate) async fn open(identity: Id, mode: DeploymentMode) -> Result<Self, MeshStartupError> {
        let assurance = identity.assurance();
        check_assurance(mode, assurance).map_err(MeshStartupError::Identity)?;
        let _validated_node_key =
            node_key(identity.deployment(), identity.node_aid()).map_err(MeshStartupError::Key)?;
        let session = TransportSession::open(identity.network())
            .await
            .map_err(MeshStartupError::Transport)?;
        let runtime = match RuntimeSessionId::try_from(Box::<str>::from(session.runtime().as_str()))
        {
            Ok(runtime) => runtime,
            Err(cause) => {
                let _closed = session.close().await;
                return Err(MeshStartupError::Name {
                    field: "runtime",
                    cause,
                });
            }
        };
        let route_cache = RouteCache::new(
            identity.deployment().clone(),
            identity.tenant().clone(),
            identity.route_cache_config(),
        );
        let outbound_queries = Arc::new(Semaphore::new(
            identity.query_limits().max_concurrent_queries.get(),
        ));
        Ok(Self {
            caller: CallerSession {
                principal: identity.principal(),
                runtime: runtime.clone(),
            },
            controller: PrincipalAid::from(identity.node_aid().clone()),
            limits: identity.wire_limits(),
            outbound_queries,
            started_at: Instant::now(),
            route_cache: Mutex::new(route_cache),
            peer_subscriptions: Mutex::new(PeerSubscriptions::open()),
            discovery: Mutex::new(DiscoveryPublication::Unpublished),
            discovery_update: AsyncMutex::new(()),
            outbox_exposures: Mutex::new(OutboxExposures::open()),
            identity,
            mode,
            session,
            runtime,
            assurance,
            sequences: Mutex::default(),
            replay: Mutex::new(ReplayWindow::new(REPLAY_SESSIONS)),
        })
    }

    pub(crate) const fn identity(&self) -> &Id {
        &self.identity
    }

    #[cfg(feature = "durable")]
    pub(crate) const fn runtime(&self) -> &RuntimeSessionId {
        &self.runtime
    }

    pub(super) const fn mode(&self) -> DeploymentMode {
        self.mode
    }

    pub(super) const fn outbound_queries_ref(&self) -> &Arc<Semaphore> {
        &self.outbound_queries
    }

    pub(super) const fn caller_ref(&self) -> &CallerSession {
        &self.caller
    }

    pub(super) const fn identity_ref(&self) -> &Id {
        &self.identity
    }

    pub(super) const fn session_ref(&self) -> &TransportSession {
        &self.session
    }

    pub(super) const fn runtime_ref(&self) -> &RuntimeSessionId {
        &self.runtime
    }

    pub(super) const fn limits_ref(&self) -> &json::Limits {
        &self.limits
    }

    pub(super) const fn started_at_ref(&self) -> &Instant {
        &self.started_at
    }

    pub(super) const fn route_cache_ref(&self) -> &Mutex<RouteCache> {
        &self.route_cache
    }

    pub(super) const fn peer_subscriptions_ref(&self) -> &Mutex<PeerSubscriptions> {
        &self.peer_subscriptions
    }

    pub(super) const fn discovery_ref(&self) -> &Mutex<DiscoveryPublication> {
        &self.discovery
    }

    pub(super) const fn discovery_update_ref(&self) -> &AsyncMutex<()> {
        &self.discovery_update
    }

    pub(super) const fn outbox_exposures_ref(&self) -> &Mutex<OutboxExposures> {
        &self.outbox_exposures
    }

    pub(super) const fn controller_ref(&self) -> &PrincipalAid {
        &self.controller
    }

    pub(super) const fn replay_ref(&self) -> &Mutex<ReplayWindow> {
        &self.replay
    }

    pub(super) fn assurance_matches(&self) -> bool {
        self.identity.assurance() == self.assurance
    }

    /// Withdraw discovery (idempotently), drain all exposed outbox routes, close all peer
    /// subscriptions, and close the session.
    pub(crate) async fn close(&self) -> Result<(), MeshCloseError> {
        let mut failure = None;
        {
            let guard = self.discovery_update_ref().lock().await;
            if let Err(error) = self.withdraw_discovery_locked(&guard).await {
                MeshCloseError::combine(&mut failure, error);
            }
            if let Err(error) = self.close_outbox_exposures_locked(&guard).await {
                MeshCloseError::combine(&mut failure, error);
            }
        }
        if let Err(error) = self.close_peer_subscriptions().await {
            MeshCloseError::combine(&mut failure, error);
        }
        if let Err(error) = self.session.close().await {
            MeshCloseError::combine(&mut failure, MeshCloseError::Close(error));
        }
        failure.map_or(Ok(()), Err)
    }

    /// Route verified calls for `protocol` on this node to `responder`.
    pub(crate) async fn expose<R: Responder>(
        self: &Arc<Self>,
        protocol: &'static str,
        responder: R,
    ) -> Result<Exposure, MeshStartupError> {
        let name = ProtocolName::try_from(Box::from(protocol)).map_err(|cause| {
            MeshStartupError::Name {
                field: "protocol",
                cause,
            }
        })?;
        let route = actor_key(
            self.identity.deployment(),
            self.identity.node_aid(),
            protocol,
        )
        .map_err(MeshStartupError::Key)?;
        let complete_route = actor_complete_key(
            self.identity.deployment(),
            self.identity.node_aid(),
            protocol,
            &self.runtime,
        )
        .map_err(MeshStartupError::Key)?;
        let RetainingPair {
            queryable,
            complete_queryable,
            queue,
        } = retaining_actor_routes(&self.session, route, complete_route).await?;
        let (stop, stopped) = oneshot::channel();
        let serving = tokio::spawn(serve(
            Arc::clone(self),
            Route {
                protocol: name,
                responder: Arc::new(responder),
            },
            queue,
            stopped,
        ));
        Ok(Exposure {
            queryable,
            complete_queryable: Some(complete_queryable),
            stop,
            serving,
        })
    }

    /// Check one inbound request in full before any actor runs (defaults mutability to `Mutating`).
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "retained for whitebox admission callers testing default mutability"
        )
    )]
    pub(crate) async fn admit(
        &self,
        protected: &[u8],
        proof: &[u8],
        protocol: &ProtocolName,
        required_permission: impl FnOnce(&str) -> Option<OperationPermission>,
    ) -> Result<Admission, InboundRefusal<Id::Error>> {
        self.admit_with_mutability(protected, proof, protocol, required_permission, |_method| {
            Some(OperationMutability::Mutating)
        })
        .await
    }

    /// Check one inbound request across all 10 admission steps including query mutability
    /// (`QUERY-01`) and actor-scoped hosting authority (`QUERY-06`).
    pub(crate) async fn admit_with_mutability(
        &self,
        protected: &[u8],
        proof: &[u8],
        protocol: &ProtocolName,
        required_permission: impl FnOnce(&str) -> Option<OperationPermission>,
        required_mutability: impl FnOnce(&str) -> Option<OperationMutability>,
    ) -> Result<Admission, InboundRefusal<Id::Error>> {
        if !self.assurance_matches() {
            return Err(InboundRefusal::Assurance);
        }
        json::check(protected, proof, &self.limits).map_err(InboundRefusal::WireLimits)?;
        let DecodedRequest {
            binding,
            directive,
            arguments,
        } = envelope::decode_request(protected).map_err(InboundRefusal::Envelope)?;
        let expected_permission = required_permission(binding.scope.operation.name.as_str());
        if !self.routes_here(&binding, protocol, expected_permission) {
            return Err(InboundRefusal::Misrouted);
        }
        let expected_mutability = required_mutability(binding.scope.operation.name.as_str())
            .unwrap_or(OperationMutability::Mutating);
        directive
            .kind()
            .check_operation(expected_mutability, binding.scope.operation.permission)
            .map_err(InboundRefusal::QueryKindMismatch)?;
        let claims = self
            .verify_inbound_proofs(&binding, protected, proof)
            .await?;
        let hosting_epoch = self
            .identity
            .authorize_hosting(&binding, directive.expected_epoch())
            .map_err(InboundRefusal::HostingEpoch)?;
        let fresh = self
            .replay
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .inspect(&binding.caller, binding.sequence);
        fresh.map_err(InboundRefusal::Replay)?;
        // A denied caller claims no replay session, so no unauthorized peer
        // can exhaust the window; its replayed request is only denied again.
        if let Err(denial) = self.identity.authorize_inbound(&claims, &binding) {
            return Ok(Admission::Denied { binding, denial });
        }
        // Reserving re-checks under the lock: of two identical concurrent
        // requests, exactly one is admitted.
        let reserved = self
            .replay
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .reserve(&binding.caller, binding.sequence);
        reserved.map_err(InboundRefusal::Replay)?;
        Ok(Admission::Call {
            call: InboundCall {
                method: binding.scope.operation.name.as_str().into(),
                arguments,
                caller: binding.caller.clone(),
                forwarding: binding.forwarding.clone(),
            },
            binding,
            directive,
            hosting_epoch,
        })
    }

    pub(super) async fn verify_inbound_proofs(
        &self,
        binding: &RequestBinding,
        protected: &[u8],
        attachment: &[u8],
    ) -> Result<Arc<EvidenceClaims>, InboundRefusal<Id::Error>> {
        let origin_proof = match &binding.forwarding {
            None => attachment,
            Some(provenance) => {
                let _gateway_hop = provenance
                    .validate_two_hop_target(binding)
                    .map_err(InboundRefusal::Forwarding)?;
                let ForwardedProofs { origin, gateway } =
                    envelope::decode_forwarded_proofs(attachment)
                        .map_err(InboundRefusal::Envelope)?;
                self.verify_gateway_attestation(binding, protected, origin, gateway)
                    .await?;
                origin
            }
        };
        let claims = self
            .identity
            .verify(VerificationInput {
                protected,
                proof: origin_proof,
                context: VerificationContext::InboundRequest {
                    deployment: &binding.deployment,
                },
            })
            .await
            .map_err(InboundRefusal::Unverified)?;
        if !matches!(&claims.proof, ProofEvidence::Request { binding: claimed, .. } if claimed == binding)
        {
            return Err(InboundRefusal::Claims);
        }
        Ok(claims)
    }

    /// Whether `binding` is a request to this node and runtime for `protocol`,
    /// scoped to this node's actor of that name, this tenant, and the declared
    /// operation permission.
    fn routes_here(
        &self,
        binding: &RequestBinding,
        protocol: &ProtocolName,
        required_permission: Option<OperationPermission>,
    ) -> bool {
        let scope = &binding.scope;
        &binding.deployment == self.identity.deployment()
            && &binding.target.node == self.identity.node_aid()
            && binding.target.runtime == self.runtime
            && binding.target.generation == 0
            && &scope.tenant == self.identity.tenant()
            && scope.actor.controller == self.controller
            && scope.actor.name.as_str() == protocol.as_str()
            && &scope.protocol == protocol
            && required_permission == Some(scope.operation.permission)
    }

    /// Verify one reply or denial sample against `binding` without decoding the reply payload.
    pub(super) async fn verify_reply_sample(
        &self,
        binding: &RequestBinding,
        reply: &Reply,
    ) -> Result<VerifiedReply, RemoteUncertainty<Id::Error>> {
        let sample = reply
            .result()
            .map_err(|_failed| RemoteUncertainty::Transport)?;
        let proof = sample.attachment().ok_or(RemoteUncertainty::MissingProof)?;
        if sample.payload().len() > self.limits.input_bytes.get() {
            return Err(RemoteUncertainty::WireLimits(json::Error::InputBytes));
        }
        if proof.len() > self.limits.proof_bytes.get() {
            return Err(RemoteUncertainty::WireLimits(json::Error::ProofBytes));
        }
        let (protected, proof) = (sample.payload().to_bytes(), proof.to_bytes());
        json::check(&protected, &proof, &self.limits).map_err(RemoteUncertainty::WireLimits)?;
        let denial = AuthorizationDenial::Forbidden;
        let expected_subject = if *protected == *denial.protected_bytes() {
            ProofSubject::Denial(binding)
        } else {
            ProofSubject::Reply(binding)
        };
        let claims = self
            .identity
            .verify(VerificationInput {
                protected: &protected,
                proof: &proof,
                context: VerificationContext::Expected(expected_subject),
            })
            .await
            .map_err(RemoteUncertainty::Unverified)?;
        let kind = match (&claims.proof, expected_subject) {
            (ProofEvidence::Denial(claimed), ProofSubject::Denial(_)) if claimed == binding => {
                VerifiedReplyKind::Denial(denial)
            }
            (ProofEvidence::Reply(claimed), ProofSubject::Reply(_)) if claimed == binding => {
                VerifiedReplyKind::Reply
            }
            _ => return Err(RemoteUncertainty::Claims),
        };
        Ok(VerifiedReply {
            kind,
            claims,
            protected: protected.into_owned(),
            proof: proof.into_owned().into_boxed_slice(),
        })
    }

    /// The next request sequence this node's caller session sends to `host`.
    pub(super) fn issue(&self, host: &RuntimeSessionId) -> Result<u64, SequenceExhausted> {
        let mut sequences = self
            .sequences
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(sequence) = sequences.get_mut(host) {
            return sequence.issue();
        }
        let mut sequence = RequestSequence::default();
        let issued = sequence.issue();
        sequences.insert(host.clone(), sequence);
        issued
    }

    pub(super) async fn seal(
        &self,
        protected: Vec<u8>,
        subject: ProofSubject<'_>,
    ) -> Result<Sealed, Id::Error> {
        let proof = self
            .identity
            .protect(ProtectionInput {
                protected: &protected,
                subject,
            })
            .await?;
        Ok(Sealed { protected, proof })
    }
}

impl<Id: MeshIdentity> fmt::Debug for Mesh<Id> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Mesh")
            .field("node", self.identity.node_aid())
            .field("runtime", &self.runtime)
            .finish_non_exhaustive()
    }
}

struct Route<R> {
    protocol: ProtocolName,
    responder: Arc<R>,
}

impl<R> Clone for Route<R> {
    fn clone(&self) -> Self {
        Self {
            protocol: self.protocol.clone(),
            responder: Arc::clone(&self.responder),
        }
    }
}

/// Classification of a verified target reply sample.
pub(super) enum VerifiedReplyKind {
    Reply,
    Denial(AuthorizationDenial),
}

/// Verified reply or denial wire bytes and verified evidence claims bound to a single request.
pub(super) struct VerifiedReply {
    pub(super) kind: VerifiedReplyKind,
    pub(super) claims: Arc<EvidenceClaims>,
    pub(super) protected: Vec<u8>,
    pub(super) proof: Box<[u8]>,
}

/// One exposed actor's route on the mesh.
pub(crate) struct Exposure {
    queryable: Queryable<()>,
    complete_queryable: Option<Queryable<()>>,
    stop: oneshot::Sender<()>,
    serving: JoinHandle<()>,
}

impl Exposure {
    pub(crate) const fn new(
        queryable: Queryable<()>,
        stop: oneshot::Sender<()>,
        serving: JoinHandle<()>,
    ) -> Self {
        Self {
            queryable,
            complete_queryable: None,
            stop,
            serving,
        }
    }

    /// Stop admitting queries, then answer every query already retained.
    pub(crate) async fn withdraw(self) -> Result<(), MeshCloseError> {
        let mut failure = None;
        if let Some(complete_queryable) = self.complete_queryable
            && let Err(error) = complete_queryable.undeclare().await
        {
            MeshCloseError::combine(&mut failure, MeshCloseError::Withdraw(error));
        }
        if let Err(error) = self.queryable.undeclare().await {
            MeshCloseError::combine(&mut failure, MeshCloseError::Withdraw(error));
        }
        // The serving task may already have ended; it then needs no signal.
        let _already_ended: Result<(), ()> = self.stop.send(());
        if let Err(error) = self.serving.await {
            MeshCloseError::combine(&mut failure, MeshCloseError::Serving(error));
        }
        failure.map_or(Ok(()), Err)
    }
}

async fn serve<Id: MeshIdentity, R: Responder>(
    mesh: Arc<Mesh<Id>>,
    route: Route<R>,
    mut queue: mpsc::Receiver<Charged<Query>>,
    mut stopped: oneshot::Receiver<()>,
) {
    let mut answering = JoinSet::new();
    loop {
        tokio::select! {
            _withdrawn = &mut stopped => break,
            received = queue.recv() => {
                let Some(retained) = received else { break };
                answering.spawn(answer(Arc::clone(&mesh), route.clone(), retained));
            }
            // An unwound answer leaves only its own caller uncertain.
            Some(_answered) = answering.join_next(), if !answering.is_empty() => {}
        }
    }
    queue.close();
    while let Ok(retained) = queue.try_recv() {
        answering.spawn(answer(Arc::clone(&mesh), route.clone(), retained));
    }
    while answering.join_next().await.is_some() {}
}

async fn send_accepted_milestone<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    query: &Query,
    binding: &RequestBinding,
    responder: &ResponderIdentity,
) -> Option<()> {
    let accepted = envelope::encode_accepted_reply(binding, responder).ok()?;
    if accepted.len() > mesh.limits.input_bytes.get() {
        return None;
    }
    let sealed = mesh
        .seal(accepted, ProofSubject::Reply(binding))
        .await
        .ok()?;
    json::check(&sealed.protected, &sealed.proof, &mesh.limits).ok()?;
    drop(
        query
            .reply(query.key_expr().clone(), sealed.protected)
            .attachment(sealed.proof.into_vec())
            .await,
    );
    Some(())
}

async fn seal_committed_reply<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    binding: &RequestBinding,
    directive: QueryWireDirective,
    hosting_epoch: Option<OwnershipEpoch>,
    responder: &ResponderIdentity,
    output: &CallOutput,
) -> Option<Sealed> {
    let post_expected = hosting_epoch.map_or(directive.expected_epoch(), ExpectedEpoch::Exact);
    if !matches!(
        mesh.identity.authorize_hosting(binding, post_expected),
        Ok(current) if current == hosting_epoch
    ) {
        return None;
    }
    let framing = if matches!(
        directive,
        QueryWireDirective::Command {
            milestones: MilestoneMode::FinalOnly,
            ..
        }
    ) && hosting_epoch.is_none()
    {
        CommittedFraming::Legacy
    } else {
        CommittedFraming::Explicit
    };
    let reply =
        envelope::encode_committed_reply(binding, responder, framing, &output.value).ok()?;
    // Outbound `CommittedReply` intentionally skips local `input_bytes`/`json::check` drops so
    // the caller's ingress `verify_reply_sample` surfaces exact `Uncertain(WireLimits(InputBytes |
    // ProofBytes))` instead of opaque `NoReply` (preserving pre-#476
    // `remote_edge_cases::wire_limits_exact_and_plus_one_request_reply_and_proof`).
    mesh.seal(reply, ProofSubject::Reply(binding)).await.ok()
}

async fn answer<Id: MeshIdentity, R: Responder>(
    mesh: Arc<Mesh<Id>>,
    route: Route<R>,
    retained: Charged<Query>,
) {
    // `retained` disposes the query before releasing its in-flight charge.
    let query = &retained.original;
    let (Some(payload), Some(proof)) = (query.payload(), query.attachment()) else {
        return;
    };
    if payload.len() > mesh.limits.input_bytes.get() || proof.len() > mesh.limits.proof_bytes.get()
    {
        return;
    }
    let (protected, proof) = (payload.to_bytes(), proof.to_bytes());
    // A refused request is dropped unanswered: its caller cannot tell it from a lost one.
    let Ok(admission) = mesh
        .admit_with_mutability(
            &protected,
            &proof,
            &route.protocol,
            |method| route.responder.required_permission(method),
            |method| route.responder.mutability(method),
        )
        .await
    else {
        return;
    };
    let sealed = match admission {
        Admission::Denied { binding, denial } => {
            let Ok(sealed) = mesh
                .seal(
                    denial.protected_bytes().to_vec(),
                    ProofSubject::Denial(&binding),
                )
                .await
            else {
                return;
            };
            if json::check(&sealed.protected, &sealed.proof, &mesh.limits).is_err() {
                return;
            }
            sealed
        }
        Admission::Call {
            binding,
            directive,
            hosting_epoch,
            call,
        } => {
            let responder = ResponderIdentity {
                host: binding.target.clone(),
                epoch: hosting_epoch,
            };
            if matches!(
                directive,
                QueryWireDirective::Command {
                    milestones: MilestoneMode::AcceptedAndCommitted,
                    ..
                }
            ) && send_accepted_milestone(&mesh, query, &binding, &responder)
                .await
                .is_none()
            {
                return;
            }
            let Ok(output) = route.responder.respond(call).await else {
                return;
            };
            let Some(sealed) = seal_committed_reply(
                &mesh,
                &binding,
                directive,
                hosting_epoch,
                &responder,
                &output,
            )
            .await
            else {
                return;
            };
            sealed
        }
    };
    // A reply the transport drops leaves the caller uncertain, as its loss in flight would.
    drop(
        query
            .reply(query.key_expr().clone(), sealed.protected)
            .attachment(sealed.proof.into_vec())
            .await,
    );
}

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/remote_mesh_whitebox/mod.rs"]
mod tests;
