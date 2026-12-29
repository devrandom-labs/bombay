//! Pure identity, grants, verification cache, replay, discovery, and topic
//! decisions.
//!
//! [`BoundedTopicIngress`] and [`TopicProvenanceTracker`] live in `topic`
//! alongside [`RouteCache`] so they compile with zero `serde`, `tokio`, or
//! `zenoh` dependencies in `bombay-domain-auth` and `bombay-runtime` under
//! `sans-IO` Clippy rules and `domain-mutants` coverage.

mod cache;
mod discovery;
mod forwarding;
mod grant;
mod identity;
mod replay;
mod revocation;
#[cfg(feature = "remote")]
mod tls_binding;
mod topic;

pub use cache::{
    CacheContext, CacheLimits, CacheRecord, CachedVerification, VerificationCache, VerificationKey,
};
pub use discovery::{
    AdvertisedProtocol, AdvertisementEndpoint, AdvertisementError, AdvertisementLimits,
    AdvertisementRoute, AdvertisementRouteInput, AdvertisementVersion, AdvertisementWithdrawal,
    CompatibilityRefusal, CompatibilityRequirement, ConcreteSegmentError, DirectRoute,
    DiscoveryEpoch, ForwardingSupport, MAX_ADVERTISEMENT_ENDPOINT_BYTES,
    MAX_RETIRED_RUNTIMES_PER_NODE, NodeAdvertisement, NodeAdvertisementInput, RouteCache,
    RouteCacheConfig, RouteRejectReason, RouteResolution, RouteTime, RouteUpdate,
    RouteUpdateOutcome, WithdrawalOutcome, WithdrawalUpdate, check_compatibility,
    check_gateway_compatibility, validate_concrete_segments,
};
pub use forwarding::{ForwardingHop, ForwardingLimits, ForwardingProvenance, ForwardingRefusal};
pub use grant::{
    DelegationChain, DelegationDepth, DelegationGrant, DelegationLimits, DelegationRoot,
    GrantAuthority, GrantParent, GrantRefusal, HostingGrant, IssuerAuthority,
};
#[allow(
    unused_imports,
    reason = "the receiving Identity is wired in #505 step 2"
)]
pub(crate) use identity::EvidenceIssuer;
pub use identity::{
    ActorHost, ActorName, AuthorityTime, AuthorizationDenial, AuthorizationRefusal, CallerSession,
    DeploymentId, EvidenceClaims, EvidenceOriginError, GrantId, HostedActor, IdentifierError,
    IdentityAssurance, IdentityNameError, InvalidEvidence, NodeAid, Operation, OperationName,
    OperationPermission, PrincipalAid, ProofEvidence, ProofPurpose, ProofSubject, ProtocolName,
    RequestBinding, RequestScope, RuntimeSessionId, ScopedActorId, TenantId, VerificationContext,
    VerificationEpoch, VerificationFailure, VerificationInput, VerifiedEvidence,
};
pub use replay::{
    PrincipalEviction, ReplayRefusal, ReplayWindow, RequestSequence, SequenceExhausted,
};
pub use revocation::{
    AuthorityFloor, AuthorityRevision, RevocationFloorState, RevocationFloors, RevocationView,
};
#[cfg(feature = "remote")]
pub use tls_binding::{
    AidSignature, AidSignatureRefusal, BOMBAY_TLS_BINDING_OID, BindingScope, LinkExpectation,
    LinkObservation, MAX_CLOCK_LEAD_MILLIS, MAX_TRANSPORT_BINDING_BYTES, MeshAdmissionGrant,
    TransportBindingCodecError, TransportBindingProof, TransportBindingRefusal, tls_spki_digest,
};
pub use topic::{
    BoundedTopicIngress, MAX_TOPIC_NAME_BYTES, PublisherKey, RecycledIngressItem,
    SubscriberOverflowNotice, SubscriberOverflowPolicy, TopicAuthorityRequest,
    TopicCheckpointRevisionState, TopicContract, TopicIngressPush, TopicIngressState, TopicName,
    TopicOperation, TopicProvenanceConfig, TopicProvenanceTracker, TopicPublicationBinding,
    TopicPublisherId, TopicSequenceProvenance,
};

/// Whether two requests protect the same bytes.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PayloadMatch {
    IdenticalBytes,
    ConflictingBytes,
}

/// Compare the complete original and candidate payloads for one request identity.
#[must_use = "handle the replay decision"]
pub fn compare_protected_bytes(original: &[u8], candidate: &[u8]) -> PayloadMatch {
    if original == candidate {
        PayloadMatch::IdenticalBytes
    } else {
        PayloadMatch::ConflictingBytes
    }
}
