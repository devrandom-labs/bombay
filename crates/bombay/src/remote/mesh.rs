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
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::task::{JoinError, JoinHandle, JoinSet};
use zenoh::qos::CongestionControl;
use zenoh::query::{ConsolidationMode, Query, QueryTarget, Queryable, Reply};

use super::envelope::{self, DecodedRequest, EnvelopeError, ForwardedProofs};
use super::forwarding::gateway_forward_key;
use super::ingress::{Charged, try_retain_charged};
use super::key::{self, QueryKey};
use super::peer_discovery::{
    DEFAULT_DISCOVERY_TTL_MILLIS, DiscoveryPublication, PeerSubscriptions,
};
use super::{Network, TransportSession, TransportStartupError, discovery, json};
use crate::domain::auth::{ReplayRefusal, ReplayWindow, RequestSequence, SequenceExhausted};
use crate::ports::identity::{
    ActorHost, ActorName, AdvertisementError, AuthorityTime, AuthorizationDenial,
    AuthorizationRefusal, CallerSession, CompatibilityRefusal, CompatibilityRequirement,
    DeploymentId, DeploymentMode, DiscoveryEpoch, EvidenceClaims, ForwardingLimits,
    ForwardingProvenance, ForwardingRefusal, IdentityAssurance, IdentityNameError,
    IdentityStartupError, NodeAdvertisement, NodeAid, Operation, OperationName,
    OperationPermission, PrincipalAid, ProofEvidence, ProofSubject, ProtectionInput, ProtocolName,
    RequestBinding, RequestScope, RouteCache, RouteCacheConfig, RuntimeSessionId, ScopedActorId,
    TenantId, VerificationContext, VerificationFailure, VerificationInput, check_assurance,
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
    /// [`RemoteCaller`] to re-target `send_key`, `target.node`,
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
        call: InboundCall,
    },
    Denied {
        binding: RequestBinding,
        denial: AuthorizationDenial,
    },
}

struct Sealed {
    protected: Vec<u8>,
    proof: Box<[u8]>,
}

/// One running mesh node.
pub(crate) struct Mesh<Id: MeshIdentity> {
    identity: Id,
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
    started_at: Instant,
    route_cache: Mutex<RouteCache>,
    peer_subscriptions: Mutex<PeerSubscriptions>,
    // Answers peers that pull this node's signed advertisement; published post-activation and withdrawn at close.
    pub(crate) discovery: Mutex<DiscoveryPublication>,
}

/// A declared route and the bounded queue of the queries it retains.
pub(crate) struct Retaining {
    pub(crate) queryable: Queryable<()>,
    pub(super) queue: mpsc::Receiver<Charged<Query>>,
}

/// Declare `route`, retaining at most [`IN_FLIGHT`] queries without
/// blocking the transport's receive path.
pub(crate) async fn retaining(
    session: &TransportSession,
    route: QueryKey,
) -> Result<Retaining, MeshStartupError> {
    let capacity = Arc::new(Semaphore::new(IN_FLIGHT));
    let (ingress, queue) = mpsc::channel(IN_FLIGHT);
    let queryable = session
        .native()
        .declare_queryable(String::from(route))
        .callback(move |query| {
            // shortcut: a query beyond the in-flight bound is dropped
            // unanswered and its caller observes uncertainty.
            drop(try_retain_charged(&ingress, &capacity, query));
        })
        .await
        .map_err(MeshStartupError::Declaration)?;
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
    QueryKey::try_from(format!(
        "{KEY_PREFIX}/{}/{}/{protocol}",
        deployment.as_str(),
        node.to_qb64()
    ))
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
        Ok(Self {
            caller: CallerSession {
                principal: identity.principal(),
                runtime: runtime.clone(),
            },
            controller: PrincipalAid::from(identity.node_aid().clone()),
            limits: identity.wire_limits(),
            started_at: Instant::now(),
            route_cache: Mutex::new(route_cache),
            peer_subscriptions: Mutex::new(PeerSubscriptions::open()),
            discovery: Mutex::new(DiscoveryPublication::Unpublished),
            identity,
            session,
            runtime,
            assurance,
            sequences: Mutex::default(),
            replay: Mutex::new(ReplayWindow::new(REPLAY_SESSIONS)),
        })
    }

    #[cfg(feature = "durable")]
    pub(crate) const fn identity(&self) -> &Id {
        &self.identity
    }

    #[cfg(feature = "durable")]
    pub(crate) const fn runtime(&self) -> &RuntimeSessionId {
        &self.runtime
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

    pub(super) fn assurance_matches(&self) -> bool {
        self.identity.assurance() == self.assurance
    }

    /// Withdraw discovery (idempotently), close all peer subscriptions, and close the session.
    pub(crate) async fn close(&self) -> Result<(), MeshCloseError> {
        let mut failure = None;
        if let Err(error) = self.withdraw_discovery().await {
            MeshCloseError::combine(&mut failure, error);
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
        let Retaining { queryable, queue } = retaining(&self.session, route).await?;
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
            stop,
            serving,
        })
    }

    /// Check one inbound request in full before any actor runs.
    pub(crate) async fn admit(
        &self,
        protected: &[u8],
        proof: &[u8],
        protocol: &ProtocolName,
        required_permission: impl FnOnce(&str) -> Option<OperationPermission>,
    ) -> Result<Admission, InboundRefusal<Id::Error>> {
        if self.identity.assurance() != self.assurance {
            return Err(InboundRefusal::Assurance);
        }
        json::check(protected, proof, &self.limits).map_err(InboundRefusal::WireLimits)?;
        let DecodedRequest { binding, arguments } =
            envelope::decode_request(protected).map_err(InboundRefusal::Envelope)?;
        let expected_permission = required_permission(binding.scope.operation.name.as_str());
        if !self.routes_here(&binding, protocol, expected_permission) {
            return Err(InboundRefusal::Misrouted);
        }
        let claims = self
            .verify_inbound_proofs(&binding, protected, proof)
            .await?;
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
        })
    }

    async fn verify_inbound_proofs(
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
            protected: protected.into_owned(),
            proof: proof.into_owned().into_boxed_slice(),
        })
    }

    /// The next request sequence this node's caller session sends to `host`.
    fn issue(&self, host: &RuntimeSessionId) -> Result<u64, SequenceExhausted> {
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

    async fn seal(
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

/// Verified reply or denial wire bytes bound to a single request.
pub(super) struct VerifiedReply {
    pub(super) kind: VerifiedReplyKind,
    pub(super) protected: Vec<u8>,
    pub(super) proof: Box<[u8]>,
}

/// One exposed actor's route on the mesh.
pub(crate) struct Exposure {
    queryable: Queryable<()>,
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
            stop,
            serving,
        }
    }

    /// Stop admitting queries, then answer every query already retained.
    pub(crate) async fn withdraw(self) -> Result<(), MeshCloseError> {
        let withdrawn = self.queryable.undeclare().await;
        // The serving task may already have ended; it then needs no signal.
        let _already_ended: Result<(), ()> = self.stop.send(());
        let served = self.serving.await;
        let mut failure = None;
        if let Err(error) = withdrawn {
            MeshCloseError::combine(&mut failure, MeshCloseError::Withdraw(error));
        }
        if let Err(error) = served {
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
        .admit(&protected, &proof, &route.protocol, |method| {
            route.responder.required_permission(method)
        })
        .await
    else {
        return;
    };
    let sealed = match admission {
        Admission::Denied { binding, denial } => {
            mesh.seal(
                denial.protected_bytes().to_vec(),
                ProofSubject::Denial(&binding),
            )
            .await
        }
        Admission::Call { binding, call } => {
            let Ok(output) = route.responder.respond(call).await else {
                return;
            };
            let Ok(reply) = envelope::encode_reply(&binding, &output.value) else {
                return;
            };
            mesh.seal(reply, ProofSubject::Reply(&binding)).await
        }
    };
    let Ok(Sealed { protected, proof }) = sealed else {
        return;
    };
    // A reply the transport drops leaves the caller uncertain, as its loss in flight would.
    drop(
        query
            .reply(query.key_expr().clone(), protected)
            .attachment(proof.into_vec())
            .await,
    );
}

/// Whether a [`RemoteCaller`] reaches its target directly or through a two-hop gateway.
#[derive(Clone)]
enum CallRoute {
    Direct,
    Forwarded { gateway: NodeAid },
}

#[derive(Debug)]
struct ResolvedRoute {
    target_node: NodeAid,
    host_runtime: RuntimeSessionId,
    forwarding: Option<ForwardingProvenance>,
    send_key: QueryKey,
}

/// Typed calls from this node to one actor protocol on one peer node.
pub struct RemoteCaller<Id: MeshIdentity> {
    mesh: Arc<Mesh<Id>>,
    target: NodeAid,
    protocol: &'static str,
    schema_version: NonZeroU64,
    timeout: Duration,
    route: CallRoute,
}

impl<Id: MeshIdentity> RemoteCaller<Id> {
    pub(crate) fn new(mesh: Arc<Mesh<Id>>, target: NodeAid, protocol: &'static str) -> Self {
        Self {
            mesh,
            target,
            protocol,
            schema_version: discovery::DEFAULT_RPC_WIRE_VERSION,
            timeout: DEFAULT_CALL_TIMEOUT,
            route: CallRoute::Direct,
        }
    }

    pub(crate) const fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Set the protocol wire schema version required from the target node's
    /// discovery advertisement (`DISC-03`).
    #[must_use]
    pub const fn with_schema_version(mut self, schema_version: NonZeroU64) -> Self {
        self.schema_version = schema_version;
        self
    }

    /// Route calls through the authenticated forwarding gateway `gateway` (`C -> G -> T`).
    #[must_use]
    pub fn via(self, gateway: NodeAid) -> Self {
        Self {
            mesh: self.mesh,
            target: self.target,
            protocol: self.protocol,
            schema_version: self.schema_version,
            timeout: self.timeout,
            route: CallRoute::Forwarded { gateway },
        }
    }

    /// Call `method` on the target actor with `OperationPermission::Send` and wait for its verified reply.
    ///
    /// # Errors
    /// Returns [`RemoteCallError`]; only its `Uncertain` variant leaves
    /// execution unknown.
    pub async fn call<Arguments, Output>(
        &self,
        method: &'static str,
        arguments: Arguments,
    ) -> Result<Output, RemoteCallError<Id::Error>>
    where
        Arguments: Serialize + Send,
        Output: DeserializeOwned,
    {
        self.call_with_permission(method, OperationPermission::Send, arguments)
            .await
    }

    /// Call `method` on the target actor with the declared [`OperationPermission`]
    /// and wait for its verified reply.
    ///
    /// # Errors
    /// Returns [`RemoteCallError`]; only its `Uncertain` variant leaves
    /// execution unknown.
    pub async fn call_with_permission<Arguments, Output>(
        &self,
        method: &'static str,
        permission: OperationPermission,
        arguments: Arguments,
    ) -> Result<Output, RemoteCallError<Id::Error>>
    where
        Arguments: Serialize + Send,
        Output: DeserializeOwned,
    {
        if self.mesh.identity.assurance() != self.mesh.assurance {
            return Err(RemoteCallError::Refused(RemoteRefusal::Assurance));
        }
        let ResolvedRoute {
            target_node,
            host_runtime,
            forwarding,
            send_key,
        } = self.resolve_route().await?;
        let binding = self.binding(method, permission, target_node, host_runtime, forwarding)?;
        let protected = envelope::encode_request(&binding, &arguments)
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Encode(cause)))?;
        if protected.len() > self.mesh.limits.input_bytes.get() {
            return Err(RemoteCallError::Refused(RemoteRefusal::WireLimits(
                json::Error::InputBytes,
            )));
        }
        let proof = self
            .mesh
            .identity
            .protect(ProtectionInput {
                protected: &protected,
                subject: ProofSubject::Request(&binding),
            })
            .await
            .map_err(RemoteCallError::Protection)?;
        json::check(&protected, &proof, &self.mesh.limits)
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::WireLimits(cause)))?;
        let replies = self
            .mesh
            .session
            .native()
            .get(String::from(send_key))
            .payload(protected)
            .attachment(proof.into_vec())
            .target(QueryTarget::BestMatching)
            .consolidation(ConsolidationMode::None)
            .congestion_control(CongestionControl::Drop)
            .timeout(self.timeout)
            .await
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Transport(cause)))?;
        // An unverifiable answer, perhaps from a peer answering for the
        // target, must not eclipse the target's own verified one.
        let mut first_uncertainty = None;
        while let Ok(reply) = replies.recv_async().await {
            match self.settle(&binding, &reply).await {
                Ok(output) => return Ok(output),
                Err(Settled::Denied(denial)) => return Err(RemoteCallError::Denied(denial)),
                Err(Settled::Uncertain(cause)) => {
                    first_uncertainty.get_or_insert(cause);
                }
            }
        }
        self.mesh.invalidate_route(
            &binding.target.node,
            &binding.target.runtime,
            binding.forwarding.as_ref(),
        );
        Err(RemoteCallError::Uncertain(
            first_uncertainty.unwrap_or(RemoteUncertainty::NoReply),
        ))
    }

    async fn resolve_route(&self) -> Result<ResolvedRoute, RemoteCallError<Id::Error>> {
        let protocol = ProtocolName::try_from(Box::from(self.protocol)).map_err(|cause| {
            RemoteCallError::Refused(RemoteRefusal::Name {
                field: "protocol",
                cause,
            })
        })?;
        let requirement = CompatibilityRequirement {
            deployment: self.mesh.identity.deployment(),
            tenant: self.mesh.identity.tenant(),
            wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
            protocol: &protocol,
            schema_version: self.schema_version,
        };
        match &self.route {
            CallRoute::Direct => {
                let resolved = self
                    .mesh
                    .resolve_direct_target(&self.target, &requirement, self.timeout)
                    .await?;
                let send_key = actor_key(
                    self.mesh.identity.deployment(),
                    &resolved.node,
                    self.protocol,
                )
                .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Key(cause)))?;
                Ok(ResolvedRoute {
                    target_node: resolved.node,
                    host_runtime: resolved.runtime,
                    forwarding: None,
                    send_key,
                })
            }
            CallRoute::Forwarded { gateway } => {
                self.check_gateway_distinct(gateway)?;
                let discovered = self
                    .mesh
                    .resolve_forwarded_target(gateway, &self.target, &requirement, self.timeout)
                    .await?;
                let send_key = gateway_forward_key(self.mesh.identity.deployment(), gateway)
                    .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Key(cause)))?;
                Ok(ResolvedRoute {
                    target_node: self.target.clone(),
                    host_runtime: discovered.target_runtime,
                    forwarding: Some(ForwardingProvenance::single_hop(
                        gateway.clone(),
                        discovered.gateway_runtime,
                    )),
                    send_key,
                })
            }
        }
    }

    fn check_gateway_distinct(&self, gateway: &NodeAid) -> Result<(), RemoteCallError<Id::Error>> {
        if gateway == self.mesh.identity.node_aid()
            || gateway.as_ref() == self.mesh.caller.principal.as_ref()
        {
            return Err(RemoteCallError::Refused(RemoteRefusal::Forwarding(
                ForwardingRefusal::CallerAsGateway,
            )));
        }
        if gateway == &self.target {
            return Err(RemoteCallError::Refused(RemoteRefusal::Forwarding(
                ForwardingRefusal::TargetAsGateway,
            )));
        }
        Ok(())
    }

    fn binding(
        &self,
        method: &'static str,
        permission: OperationPermission,
        target_node: NodeAid,
        host_runtime: RuntimeSessionId,
        forwarding: Option<ForwardingProvenance>,
    ) -> Result<RequestBinding, RemoteCallError<Id::Error>> {
        let named = |field, cause| RemoteCallError::Refused(RemoteRefusal::Name { field, cause });
        let operation =
            OperationName::try_from(Box::from(method)).map_err(|cause| named("method", cause))?;
        let actor =
            ActorName::try_from(Box::from(self.protocol)).map_err(|cause| named("actor", cause))?;
        let protocol = ProtocolName::try_from(Box::from(self.protocol))
            .map_err(|cause| named("protocol", cause))?;
        let identity = &self.mesh.identity;
        let grant_issuer = identity.grant_issuer(&target_node);
        let authority_revision = identity.authority_revision(&target_node);
        let mut binding = RequestBinding {
            caller: self.mesh.caller.clone(),
            deployment: identity.deployment().clone(),
            scope: RequestScope {
                tenant: identity.tenant().clone(),
                actor: ScopedActorId {
                    controller: PrincipalAid::from(target_node.clone()),
                    name: actor,
                },
                protocol,
                operation: Operation {
                    name: operation,
                    permission,
                },
            },
            target: ActorHost {
                node: target_node,
                runtime: host_runtime,
                generation: 0,
            },
            sequence: 0,
            grant_issuer,
            authority_revision,
            forwarding,
        };
        if let Some(ref provenance) = binding.forwarding
            && let Err(cause) =
                provenance.validate_for_request(&binding, ForwardingLimits::two_hop())
        {
            self.mesh.invalidate_route(
                &binding.target.node,
                &binding.target.runtime,
                binding.forwarding.as_ref(),
            );
            return Err(RemoteCallError::Refused(RemoteRefusal::Forwarding(cause)));
        }
        binding.sequence = self
            .mesh
            .issue(&binding.target.runtime)
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Sequence(cause)))?;
        Ok(binding)
    }

    async fn settle<Output: DeserializeOwned>(
        &self,
        binding: &RequestBinding,
        reply: &Reply,
    ) -> Result<Output, Settled<Id::Error>> {
        let verified = self
            .mesh
            .verify_reply_sample(binding, reply)
            .await
            .map_err(Settled::Uncertain)?;
        match verified.kind {
            VerifiedReplyKind::Denial(denial) => Err(Settled::Denied(denial)),
            VerifiedReplyKind::Reply => envelope::decode_reply(&verified.protected, binding)
                .map_err(|cause| Settled::Uncertain(RemoteUncertainty::Envelope(cause))),
        }
    }
}

/// How a sent call ended without a value.
enum Settled<ProviderError: Error + 'static> {
    Denied(AuthorizationDenial),
    Uncertain(RemoteUncertainty<ProviderError>),
}

impl<ProviderError: Error + 'static> From<RemoteUncertainty<ProviderError>>
    for Settled<ProviderError>
{
    fn from(cause: RemoteUncertainty<ProviderError>) -> Self {
        Self::Uncertain(cause)
    }
}

impl<Id: MeshIdentity> Clone for RemoteCaller<Id> {
    fn clone(&self) -> Self {
        Self {
            mesh: Arc::clone(&self.mesh),
            target: self.target.clone(),
            protocol: self.protocol,
            schema_version: self.schema_version,
            timeout: self.timeout,
            route: self.route.clone(),
        }
    }
}

impl<Id: MeshIdentity> fmt::Debug for RemoteCaller<Id> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = formatter.debug_struct("RemoteCaller");
        debug
            .field("target", &self.target)
            .field("protocol", &self.protocol)
            .field("schema_version", &self.schema_version)
            .field("timeout", &self.timeout);
        if let CallRoute::Forwarded { gateway } = &self.route {
            debug.field("gateway", gateway);
        }
        debug.finish_non_exhaustive()
    }
}

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/remote_mesh_whitebox/mod.rs"]
mod tests;
