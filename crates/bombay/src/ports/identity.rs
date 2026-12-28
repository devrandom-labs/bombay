//! Proof verification and live authorization for one identity deployment.
//!
//! Providers verify the exact protected bytes and the signer appropriate to the
//! proof purpose. Bombay issues the local receipt and checks authorization
//! against a fresh loan of authority before each protected operation.

//! Applications obtain receipts from Identity after provider verification.
//!
//! ```compile_fail
//! fn counterfeit(
//!     claims: std::sync::Arc<bombay::ports::identity::EvidenceClaims>,
//!     issuer: std::sync::Arc<bombay::ports::identity::IdentityAssurance>,
//! ) -> bombay::ports::identity::VerifiedEvidence {
//!     bombay::ports::identity::VerifiedEvidence { claims, issuer }
//! }
//! ```
//!
//! ```compile_fail
//! fn decode(bytes: &[u8])
//!     -> Result<bombay::ports::identity::VerifiedEvidence, serde_json::Error>
//! {
//!     serde_json::from_slice(bytes)
//! }
//! ```

pub use crate::domain::auth::{
    ActorHost, ActorName, AdvertisedProtocol, AdvertisementEndpoint, AdvertisementError,
    AdvertisementLimits, AdvertisementRoute, AdvertisementRouteInput, AdvertisementVersion,
    AdvertisementWithdrawal, AuthorityFloor, AuthorityRevision, AuthorityTime, AuthorizationDenial,
    AuthorizationRefusal, CacheContext, CacheLimits, CacheRecord, CachedVerification,
    CallerSession, CompatibilityRefusal, CompatibilityRequirement, ConcreteSegmentError,
    DelegationChain, DelegationDepth, DelegationGrant, DelegationLimits, DelegationRoot,
    DeploymentId, DirectRoute, DiscoveryEpoch, EvidenceClaims, EvidenceOriginError, ForwardingHop,
    ForwardingLimits, ForwardingProvenance, ForwardingRefusal, ForwardingSupport, GrantAuthority,
    GrantId, GrantParent, GrantRefusal, HostedActor, HostingGrant, IdentifierError,
    IdentityAssurance, IdentityNameError, InvalidEvidence, IssuerAuthority, NodeAdvertisement,
    NodeAdvertisementInput, NodeAid, OperationName, PrincipalAid, ProofEvidence, ProofPurpose,
    ProofSubject, ProtocolName, ReplayRefusal, RequestBinding, RequestScope, RevocationFloorState,
    RouteCache, RouteCacheConfig, RouteRejectReason, RouteResolution, RouteTime, RouteUpdate,
    RouteUpdateOutcome, RuntimeSessionId, ScopedActorId, SequenceExhausted,
    SubscriberOverflowNotice, SubscriberOverflowPolicy, TenantId, TopicAuthorityRequest,
    TopicCheckpointRevisionState, TopicContract, TopicIngressPush, TopicIngressState, TopicName,
    TopicOperation, TopicProvenanceConfig, TopicProvenanceTracker, TopicPublicationBinding,
    TopicPublisherId, TopicSequenceProvenance, VerificationCache, VerificationContext,
    VerificationEpoch, VerificationFailure, VerificationInput, VerificationKey, VerifiedEvidence,
    WithdrawalOutcome, WithdrawalUpdate, check_compatibility, check_gateway_compatibility,
};
use std::collections::BTreeMap;
use std::error::Error;
use std::future::Future;
use std::sync::Arc;

impl AuthorizationDenial {
    /// Exact bytes a host protects and a caller verifies for this denial.
    #[must_use]
    pub const fn protected_bytes(self) -> &'static [u8] {
        match self {
            Self::Forbidden => br#"{"bombay_denial":{"version":1,"code":"forbidden"}}"#,
        }
    }
}

/// An exact operation name and the local permission it requires.
pub type Operation = crate::domain::auth::Operation;

/// The native permission required by a selected operation.
pub type OperationPermission = crate::domain::auth::OperationPermission;

/// Verified caller session, optional forwarding provenance, and operation
/// permission injected into `#[bombay::actor(remote)]` methods (`B3`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CallContext {
    caller: CallerSession,
    forwarding: Option<ForwardingProvenance>,
    permission: OperationPermission,
}

impl CallContext {
    /// Construct a verified call context from its authenticated parts.
    #[must_use]
    pub const fn new(
        caller: CallerSession,
        forwarding: Option<ForwardingProvenance>,
        permission: OperationPermission,
    ) -> Self {
        Self {
            caller,
            forwarding,
            permission,
        }
    }

    /// Verified original caller session (never substituted with a gateway).
    #[must_use]
    pub const fn caller(&self) -> &CallerSession {
        &self.caller
    }

    /// The verified original caller. Calls of one principal share it across that
    /// principal's runtime sessions.
    #[must_use]
    pub const fn caller_id(&self) -> &PrincipalAid {
        &self.caller.principal
    }

    /// Validated forwarding provenance when this call traversed a gateway (`C -> G -> T`).
    #[must_use]
    pub const fn forwarding(&self) -> Option<&ForwardingProvenance> {
        self.forwarding.as_ref()
    }

    /// Authorized operation permission of the invoked method.
    #[must_use]
    pub const fn permission(&self) -> OperationPermission {
        self.permission
    }
}

/// The receiving Identity's checks before it issues a receipt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IssuanceRefusal {
    /// The provider's assurance changed.
    Assurance,
    /// The claims did not match the local deployment or expected request.
    Binding,
    /// The claims did not describe the expected proof purpose.
    Purpose,
}

impl IssuanceRefusal {
    pub(crate) fn verification<Cause>(self) -> VerificationFailure<Cause> {
        VerificationFailure::Invalid(match self {
            Self::Assurance => InvalidEvidence::Assurance,
            Self::Binding => InvalidEvidence::Binding,
            Self::Purpose => InvalidEvidence::Purpose,
        })
    }
}

/// Independently selected assurance policy for a deployment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeploymentMode {
    /// Only a cryptographic verifier can start and issue receipts.
    Production,
    /// Allow a finite simulator alongside cryptographic providers.
    ExplicitTest,
}

/// A failure before protected endpoint startup.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum IdentityStartupError {
    /// The configured proof assurance is disallowed or changed.
    #[error("identity proof assurance does not match the deployment")]
    Assurance,
    /// The identity belongs to another deployment.
    #[error("identity belongs to a different deployment")]
    Deployment,
    /// The bound native identity or endpoint differs from its configuration.
    #[error("identity endpoint does not match the native runtime")]
    Runtime,
    /// Typed and legacy endpoints require their respective Node modes.
    #[error("identity endpoint does not match the Node deployment mode")]
    EndpointMode,
}

/// Proof verification and protection owned by a downstream identity provider.
///
/// Request proofs authenticate the caller runtime and its signed delegation.
/// Reply and denial proofs authenticate the expected host runtime for the exact
/// original request and purpose. Check both original byte slices, and keep
/// definitive invalidity, stale verification and unavailability distinct.
pub trait IdentityPort {
    /// The provider's original verification or protection cause.
    type Error: Error + 'static;

    /// Assurance this provider uses for protection and verification.
    fn assurance(&self) -> IdentityAssurance;

    /// Verify the exact bytes and proof, with the independent local context.
    fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<Self::Error>>> + 'a;

    /// Authenticate the exact protected bytes, purpose, and request binding.
    fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, Self::Error>> + 'a;

    /// Decide whether a verified subscriber session may subscribe to or replay `topic` (`B6`).
    ///
    /// # Errors
    /// Returns [`AuthorizationDenial`] when `subscriber` is not permitted to read `topic`.
    fn authorize_topic_subscribe(
        &self,
        _subscriber: &CallerSession,
        _topic: &TopicName,
    ) -> Result<(), AuthorizationDenial> {
        Ok(())
    }
}

/// The original bytes and complete purpose-typed subject a provider must protect.
#[derive(Clone, Copy)]
pub struct ProtectionInput<'a> {
    /// The exact bytes to protect.
    pub protected: &'a [u8],
    /// The purpose-typed subject this proof authenticates.
    pub subject: ProofSubject<'a>,
}

/// Authority's current recognition of a caller runtime session.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CallerAuthority {
    /// The deployment recognizes the session as live.
    Current,
    /// The deployment has retired the session.
    Retired,
    /// The deployment has no record of the session.
    Unknown,
}

/// One current, internally consistent view from the deployment authority.
///
/// The clock is monotonic in this deployment. Expiry is exclusive, including
/// when a grant and the current tick are equal. The local delegation is used
/// for outgoing requests and the delivery of replies to those requests.
pub struct AuthoritySnapshot {
    /// The current provider verification epoch.
    pub epoch: VerificationEpoch,
    /// The current time on the deployment's monotonic clock.
    pub now: AuthorityTime,
    /// The authority's view of the requested caller session.
    pub caller: CallerAuthority,
    /// The live grant for the actor's host and mailbox generation.
    pub hosting: HostingGrant,
    /// The trusted root for the current delegation chain.
    pub root: DelegationRoot,
    /// Current issuer revisions and grant revocations.
    pub issuers: BTreeMap<PrincipalAid, IssuerAuthority>,
    /// The current local caller chain, when one is available.
    pub local_delegation: Option<DelegationChain>,
}

/// Loan the current authority through one nonwaiting protected operation.
///
/// Revocation and rotation must serialize with this loan. Supply the view
/// even when the caller's delegation has been revoked, so the host can
/// separately prove its ability to publish a correlated denial. Drop the
/// guard before any capacity wait or asynchronous proof operation. The guard
/// lends its view through `AsRef`.
pub trait AuthorizationPolicy {
    type Error: Error + 'static;
    type Guard<'a>: AsRef<AuthoritySnapshot>
    where
        Self: 'a;

    /// Acquire current authority for the specified request.
    ///
    /// # Errors
    /// Returns the typed refusal when the view cannot be acquired.
    fn current<'a>(
        &'a self,
        request: &RequestBinding,
    ) -> Result<Self::Guard<'a>, AuthorizationRefusal<Self::Error>>;
}
