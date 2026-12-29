//! Identity provider contract, verified inbound call context, and wire limits (`B3`, `B12`).

use core::future::Future;
use core::num::{NonZeroU64, NonZeroUsize};
use core::time::Duration;
use std::error::Error;
use std::sync::Arc;

use bytes::Bytes;
use serde::Serialize;
use serde::de::{DeserializeOwned, Error as DeError};
use serde_json::Value;

use super::super::Network;
use super::super::binary_envelope::{BinaryWireError, decode_cbor_value, encode_cbor_value};
use super::super::envelope::InboundPayload;
use super::super::peer_discovery::DEFAULT_DISCOVERY_TTL_MILLIS;
use super::super::placement::{DiscoveryPublishPhase, PlacedSessionEnd};
use super::super::tls::{sign_simulated, verify_claimed, verify_simulated};
use crate::domain::auth::{AidSignature, AidSignatureRefusal, TransportBindingProof};
use crate::domain::wire::json;
use crate::domain::wire::query::{
    ExpectedEpoch, OperationMutability, OwnedResponderAuthority, OwnershipEpoch, QueryLimits,
    ResponderGrantRefusal,
};
use crate::ports::identity::{
    AdvertisedProtocol, AuthorityTime, AuthorizationDenial, AuthorizationRefusal, CallContext,
    CallerSession, DeploymentId, DiscoveryEpoch, EvidenceClaims, ForwardingProvenance,
    ForwardingRefusal, IdentityAssurance, NodeAdvertisement, NodeAid, OperationPermission,
    PrincipalAid, ProtectionInput, ProtocolName, RequestBinding, RouteCacheConfig,
    RuntimeSessionId, TenantId, VerificationFailure, VerificationInput,
};
use crate::ports::topic::{TopicAuthorityRequest, TopicName, TopicPublicationBinding};

/// Wire size and JSON depth bounds enforced before decoding requests or replies (`B12`).
pub type MeshWireLimits = json::Limits;

/// Wire bounds of a mesh node unless its identity chooses others: the
/// standard JSON profile with 16 KiB for a proof, room for CESR signatures
/// and a KERI delegation chain.
pub const DEFAULT_MESH_WIRE_LIMITS: MeshWireLimits = MeshWireLimits {
    proof_bytes: NonZeroUsize::new(16_384).unwrap(),
    ..MeshWireLimits::standard()
};

/// High-assurance wire bounds supporting binary/zero-copy payloads and `<= 128 KiB`
/// post-quantum multisig proofs (`B12`).
pub const HIGH_ASSURANCE_MESH_WIRE_LIMITS: MeshWireLimits = MeshWireLimits::high_assurance();

/// How long a remote call waits for its reply unless its reference says otherwise.
pub const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(5);

/// What an application's identity supplies to its mesh node.
///
/// The provider owns keys and proof formats. Requests are signed by the
/// calling principal; replies and denials by the target node. `verify` must
/// check the exact protected bytes and proof, and return claims whose binding
/// is the one those bytes declare (see
/// [`request_binding`](crate::remote::request_binding)).
pub trait MeshIdentity: Send + Sync + 'static {
    /// The provider's original protection or verification failure.
    type Error: Error + Send + Sync + 'static;

    /// This node's cryptographic identifier; peers address it by this AID.
    fn node_aid(&self) -> &NodeAid;

    /// The principal this node's outgoing calls act as: by default the node itself.
    fn principal(&self) -> PrincipalAid {
        PrincipalAid::from(self.node_aid().clone())
    }

    /// Issuer of this caller's delegation for calls to `target` on `protocol`.
    /// Defaults to [`Self::principal`].
    fn grant_issuer(&self, _target: &NodeAid, _protocol: &ProtocolName) -> PrincipalAid {
        self.principal()
    }

    /// Current authority revision of [`Self::grant_issuer`] for calls to `target` on
    /// `protocol`. Defaults to `0`.
    fn authority_revision(&self, _target: &NodeAid, _protocol: &ProtocolName) -> u64 {
        0
    }

    /// The deployment every peer of this node belongs to.
    fn deployment(&self) -> &DeploymentId;

    /// The tenant this node's outgoing calls are scoped to.
    fn tenant(&self) -> &TenantId;

    /// The addresses, admission policy and transport bounds this node connects with.
    fn network(&self) -> &Network;

    /// The assurance of this provider's proofs.
    fn assurance(&self) -> IdentityAssurance;

    /// Wire size and JSON depth bounds enforced before decoding requests or replies.
    fn wire_limits(&self) -> MeshWireLimits {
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

    /// Sign the exact bytes that bind an ephemeral TLS key to [`Self::node_aid`], within the
    /// TLS handshake.
    ///
    /// The hook is synchronous because a handshake cannot wait, so it must not block on I/O.
    /// A provider whose [`Self::protect`] signs elsewhere needs a local signing key here.
    ///
    /// The default proves nothing about who made the binding. With
    /// [`IdentityAssurance::SimulatedTestOnly`], which a production mesh refuses to start
    /// with, it returns a public digest that anyone can compute. With
    /// [`IdentityAssurance::Cryptographic`] it refuses, and the mesh does not start.
    ///
    /// # Errors
    /// Returns the refusal that stops this node from opening or renewing its links.
    fn sign_transport_binding(&self, message: &[u8]) -> Result<Bytes, AidSignatureRefusal> {
        match self.assurance() {
            IdentityAssurance::SimulatedTestOnly => Ok(sign_simulated(message)),
            IdentityAssurance::Cryptographic => Err(AidSignatureRefusal::NoSigner),
        }
    }

    /// Decide whether the node that `proof` names signed it.
    ///
    /// Bombay checks everything else a proof states: its key, lifetime, deployment, scope
    /// and admission, and that its node is not revoked.
    ///
    /// The default accepts the simulated digest of [`Self::sign_transport_binding`] only when
    /// this provider is itself simulated. Any other provider gets
    /// [`Self::verify_aid_signature`], so a simulated peer cannot link with it.
    ///
    /// # Errors
    /// Returns the refusal that ends the handshake.
    fn verify_transport_binding(
        &self,
        proof: &TransportBindingProof,
    ) -> Result<(), AidSignatureRefusal> {
        let message = proof
            .signed_bytes()
            .map_err(|cause| AidSignatureRefusal::Unencodable(Box::new(cause)))?;
        match self.assurance() {
            IdentityAssurance::SimulatedTestOnly => verify_simulated(&message, &proof.signature),
            IdentityAssurance::Cryptographic => self.verify_aid_signature(AidSignature {
                signer: &PrincipalAid::from(proof.node_aid.clone()),
                key_events: proof.key_events.as_ref(),
                message: &message,
                signature: &proof.signature,
            }),
        }
    }

    /// Decide whether the holder of an identifier made a signature, without I/O.
    ///
    /// Every admission grant is checked here, whatever this provider's assurance is.
    ///
    /// The default proves an Ed25519 signature by a non-transferable basic identifier
    /// (`B...`), which is its own permanent public key. For any other identifier it replays
    /// `key_events`, verifying every event, and then requires `signature` to be the qualified
    /// Base64 indexed signatures (`A...`, concatenated) that satisfy the identifier's current
    /// threshold. Without key events it refuses such an identifier with
    /// [`AidSignatureRefusal::KeyStateUnresolved`], and it refuses a delegated one with
    /// [`AidSignatureRefusal::KeyEvents`], because the delegator's approval is not in its log.
    ///
    /// The default remembers nothing, so it cannot tell a log from one that leaves out the
    /// latest rotations: whoever holds a key that was rotated away can present the older log.
    /// Where such a key may have leaked, override this and also compare the log with the
    /// latest key state this provider has seen or its watchers report.
    ///
    /// # Errors
    /// Returns why the signature is not accepted.
    fn verify_aid_signature(&self, claimed: AidSignature<'_>) -> Result<(), AidSignatureRefusal> {
        verify_claimed(claimed)
    }

    /// This node's complete key event log with its controller signatures and any witness
    /// receipts, which peers replay to learn the current keys of an identifier that can
    /// rotate them. The binding holds at most 64 KiB in all.
    fn key_events(&self) -> Option<Bytes> {
        None
    }

    /// This node's encoded [`MeshAdmissionGrant`](crate::remote::MeshAdmissionGrant), for a
    /// mesh that admits by [`MeshAdmission::AcdcIssuedBy`](crate::remote::MeshAdmission::AcdcIssuedBy).
    fn admission_grant(&self) -> Option<Bytes> {
        None
    }

    /// Decide whether `router` may relay the routes of other nodes, where
    /// [`MeshAdmission::SameDeployment`](crate::remote::MeshAdmission::SameDeployment) applies.
    /// A router asks this about itself when it starts.
    ///
    /// The default allows it for a simulated provider only. A cryptographic provider names
    /// its routers here, or admits them by a grant with
    /// [`BindingScope::ClusterRouter`](crate::remote::BindingScope::ClusterRouter).
    ///
    /// # Errors
    /// Returns the refusal that ends the handshake.
    fn authorize_router(&self, _router: &NodeAid) -> Result<(), AuthorizationRefusal> {
        match self.assurance() {
            IdentityAssurance::SimulatedTestOnly => Ok(()),
            IdentityAssurance::Cryptographic => Err(AuthorizationRefusal::Hosting),
        }
    }

    /// Decide whether a verified caller may run the bound operation here.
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
    fn advertisement_expires_at(&self) -> AuthorityTime {
        AuthorityTime(u64::MAX)
    }

    /// Bounded [`RouteCache`](crate::ports::identity::RouteCache) configuration for peer route caching and redirect limits.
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

    /// Caller-side live hosting authority for verifying replies to `request` (`QUERY-06`).
    fn responder_authority(&self, _request: &RequestBinding) -> Option<OwnedResponderAuthority> {
        None
    }

    /// Single local topic authorization hook (`TOPIC-02`).
    ///
    /// # Errors
    /// Returns the authorization refusal blocking or revoking the topic handle.
    fn authorize_topic(
        &self,
        _request: &TopicAuthorityRequest,
    ) -> Result<(), AuthorizationRefusal> {
        Ok(())
    }

    /// Per-topic subscriber ACL evaluated with the subscriber's verified
    /// [`CallerSession`] on subscriber open/recheck and on publisher/router
    /// topic admission and replay queries (`B6`).
    ///
    /// The default permits nobody, so an identity has to name who may read a topic.
    ///
    /// # Errors
    /// Returns [`AuthorizationDenial`] when `subscriber` is not authorized to
    /// subscribe to or replay `topic`.
    fn authorize_topic_subscribe(
        &self,
        _subscriber: &CallerSession,
        _topic: &TopicName,
    ) -> Result<(), AuthorizationDenial> {
        Err(AuthorizationDenial::Forbidden)
    }

    /// Inbound remote-publisher authorization evaluated after cryptographic
    /// verification of one [`TopicPublicationBinding`] (`TOPIC-02`).
    ///
    /// A live publication is evaluated under the claims of its own proof.
    /// Publications a publisher replays carry no proof of their own: the
    /// session metadata of the signed replay reply is evaluated once, under
    /// that reply's claims, for every publication the reply carries.
    ///
    /// # Errors
    /// Returns the denial causing the subscriber to drop the publication without
    /// advancing provenance or delivering it.
    fn authorize_inbound_publication(
        &self,
        _claims: &EvidenceClaims,
        _binding: &TopicPublicationBinding,
    ) -> Result<(), AuthorizationDenial> {
        Ok(())
    }

    /// Issuer of this node's delegation for topic `topic`. Defaults to [`Self::principal`].
    fn topic_grant_issuer(&self, _topic: &TopicName) -> PrincipalAid {
        self.principal()
    }

    /// Current authority revision of [`Self::topic_grant_issuer`] for `topic`. Defaults to `0`.
    fn topic_authority_revision(&self, _topic: &TopicName) -> u64 {
        0
    }

    /// Expiry bound embedded in this node's topic publications.
    fn topic_publication_expires_at(&self, _topic: &TopicName) -> AuthorityTime {
        self.advertisement_expires_at()
    }

    /// Epoch stamped on this node's topic publications.
    fn topic_publication_epoch(&self) -> DiscoveryEpoch {
        self.discovery_epoch()
    }

    /// Bind this node's placement session once the mesh knows its real [`RuntimeSessionId`].
    fn prepare_placed_session<'a>(
        &'a self,
        _runtime: &'a RuntimeSessionId,
        _protocols: &'a [AdvertisedProtocol],
    ) -> impl Future<Output = Result<(), AuthorizationRefusal>> + Send + 'a {
        core::future::ready(Ok(()))
    }

    /// Give up the placement session [`Self::prepare_placed_session`] bound after a later
    /// startup stage failed.
    fn abandon_placed_session(&self) -> impl Future<Output = ()> + Send + '_ {
        core::future::ready(())
    }

    /// End the placement session bound by [`Self::prepare_placed_session`].
    fn end_placed_session(&self, _end: PlacedSessionEnd) {}

    /// Narrow the declared exposed protocols to those this node may advertise now.
    fn advertisable_protocols(
        &self,
        _phase: DiscoveryPublishPhase,
        declared: Vec<AdvertisedProtocol>,
    ) -> Vec<AdvertisedProtocol> {
        declared
    }
}

/// One verified, admitted call for an exposed actor.
#[derive(Debug)]
pub struct InboundCall {
    pub(crate) method: Box<str>,
    pub(crate) arguments: InboundPayload,
    pub(crate) caller: CallerSession,
    pub(crate) forwarding: Option<ForwardingProvenance>,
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

    /// Project the verified [`CallContext`] for a dispatched method requiring `permission` (`B3`).
    #[must_use]
    pub fn call_context(&self, permission: OperationPermission) -> CallContext {
        CallContext::new(self.caller.clone(), self.forwarding.clone(), permission)
    }

    /// Decode the call's JSON arguments as the method's argument tuple.
    ///
    /// # Errors
    /// Returns the JSON decoding failure (or rejects binary frames sent to a JSON actor).
    pub fn arguments<Arguments: DeserializeOwned>(&self) -> Result<Arguments, serde_json::Error> {
        match &self.arguments {
            InboundPayload::Json(value) => Arguments::deserialize(value),
            InboundPayload::Binary(_) => Err(serde_json::Error::custom(
                "expected JSON wire frame, received binary wire frame",
            )),
        }
    }

    /// Decode the call's binary CBOR/`Bytes` arguments as the method's argument tuple (`B12`).
    ///
    /// # Errors
    /// Returns [`BinaryWireError`] when the frame is not binary or decoding fails.
    pub fn binary_arguments<Arguments: DeserializeOwned>(
        &self,
    ) -> Result<Arguments, BinaryWireError> {
        match &self.arguments {
            InboundPayload::Binary(bytes) => decode_cbor_value(bytes),
            InboundPayload::Json(_) => Err(BinaryWireError::ExpectedBinaryFrame),
        }
    }
}

#[derive(Debug)]
pub(crate) enum EncodedOutput {
    Json(Value),
    Binary(Bytes),
}

/// One exposed method's output, encoded for its reply.
#[derive(Debug)]
pub struct CallOutput {
    encoded: EncodedOutput,
}

impl CallOutput {
    /// Encode one method's output as JSON for its reply.
    ///
    /// # Errors
    /// Returns the encoding failure.
    pub fn encode(output: &impl Serialize) -> Result<Self, serde_json::Error> {
        serde_json::to_value(output).map(|value| Self {
            encoded: EncodedOutput::Json(value),
        })
    }

    /// Encode one method's output as compact binary CBOR/raw-`Bytes` for its reply (`B12`).
    ///
    /// # Errors
    /// Returns [`BinaryWireError`] when binary encoding fails.
    pub fn encode_binary(output: &impl Serialize) -> Result<Self, BinaryWireError> {
        encode_cbor_value(output).map(|bytes| Self {
            encoded: EncodedOutput::Binary(bytes),
        })
    }

    pub(crate) const fn encoded_ref(&self) -> &EncodedOutput {
        &self.encoded
    }
}

/// What a responder's failure proves about the call it did not answer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ResponderFailure {
    /// The local actor shed the call under load before any method ran.
    Overloaded,
    /// Nothing is proven: the caller stays uncertain.
    Unproven,
}

/// The local actor one exposed route calls.
pub(crate) trait Responder: Send + Sync + 'static {
    type Error: Error + Send + Sync + 'static;

    /// Classify a failed [`Self::respond`]. Only a failure that proves the
    /// method never ran may be [`ResponderFailure::Overloaded`]: the route
    /// then answers its caller with an authenticated overload reply.
    fn failure(&self, _error: &Self::Error) -> ResponderFailure {
        ResponderFailure::Unproven
    }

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
