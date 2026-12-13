//! Pure identity, grants, verification cache, and replay decisions.

mod cache;
mod forwarding;
mod grant;
mod identity;
mod replay;

pub use cache::{
    CacheContext, CacheLimits, CacheRecord, CachedVerification, VerificationCache, VerificationKey,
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
    OperationPermission, PrincipalAid, ProofBinding, ProofEvidence, ProofPurpose, ProtocolName,
    RequestBinding, RequestScope, RuntimeSessionId, ScopedActorId, TenantId, VerificationContext,
    VerificationEpoch, VerificationFailure, VerificationInput, VerifiedEvidence,
};
pub use replay::{ReplayRefusal, ReplayWindow, RequestSequence, SequenceExhausted};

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
