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
    ActorHost, ActorName, AuthorityTime, AuthorizationDenial, AuthorizationRefusal, CacheContext,
    CacheLimits, CacheRecord, CachedVerification, CallerSession, DelegationChain, DelegationDepth,
    DelegationGrant, DelegationLimits, DelegationRoot, DeploymentId, EvidenceClaims,
    EvidenceOriginError, GrantId, GrantParent, GrantRefusal, HostedActor, HostingGrant,
    IdentifierError, IdentityAssurance, IdentityNameError, InvalidEvidence, IssuerAuthority,
    NodeAid, OperationName, PrincipalAid, ProofBinding, ProofEvidence, ProofPurpose, ProtocolName,
    ReplayRefusal, RequestBinding, RequestScope, RuntimeSessionId, ScopedActorId,
    SequenceExhausted, TenantId, VerificationCache, VerificationContext, VerificationEpoch,
    VerificationFailure, VerificationInput, VerificationKey, VerifiedEvidence,
};
use crate::domain::auth::{EvidenceIssuer, GrantAuthority};
use std::any::Any;
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::ops::Deref;
#[cfg(feature = "remote")]
use std::panic::{AssertUnwindSafe, catch_unwind};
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

/// What prevented native verification from yielding a receipt.
#[must_use]
pub enum IdentityVerificationFailure<Cause> {
    /// The verifier returned its original typed failure.
    Provider(VerificationFailure<Cause>),
    /// The verifier returned these claims before receipt issuance failed.
    Unissued {
        /// The exact provider claims remain available for local custody.
        claims: Arc<EvidenceClaims>,
        /// The receipt issuance outcome, independent of provider disposal.
        issuance: EvidenceIssuance,
    },
}

/// Why the receiving Identity could not issue an authorizable receipt.
pub enum EvidenceIssuance {
    /// The receiving Identity refused the claims' context or assurance.
    Refused(IssuanceRefusal),
    /// Receipt issuance unwound with this exact cause.
    Panicked(Box<dyn Any + Send>),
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
    fn verification<Cause>(self) -> VerificationFailure<Cause> {
        VerificationFailure::Invalid(match self {
            Self::Assurance => InvalidEvidence::Assurance,
            Self::Binding => InvalidEvidence::Binding,
            Self::Purpose => InvalidEvidence::Purpose,
        })
    }
}

impl<Cause> fmt::Debug for IdentityVerificationFailure<Cause> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Provider(cause) => formatter.debug_tuple("Provider").field(cause).finish(),
            Self::Unissued { issuance, .. } => formatter
                .debug_struct("Unissued")
                .field("issuance", issuance)
                .finish_non_exhaustive(),
        }
    }
}

impl fmt::Debug for EvidenceIssuance {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused(cause) => formatter.debug_tuple("Refused").field(cause).finish(),
            Self::Panicked(_) => formatter.debug_struct("Panicked").finish_non_exhaustive(),
        }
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
}

/// The original bytes and complete context a provider must protect.
#[derive(Clone, Copy)]
pub struct ProtectionInput<'a> {
    /// The exact bytes to protect.
    pub protected: &'a [u8],
    /// The proof's purpose and the complete request it belongs to.
    pub binding: ProofBinding<'a>,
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
/// guard before any capacity wait or asynchronous proof operation.
pub trait AuthorizationPolicy {
    type Error: Error + 'static;
    type Guard<'a>: Deref<Target = AuthoritySnapshot>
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

/// One provider and its local mint for receipts in this deployment.
///
/// A receipt authorized here must have originated from this exact Identity.
/// Sharing the provider or its cache does not share receipt provenance.
pub struct Identity<Provider, Policy> {
    provider: Provider,
    issuer: EvidenceIssuer,
    policy: Policy,
    deployment: DeploymentId,
    assurance: IdentityAssurance,
}

impl<Provider: IdentityPort, Policy: AuthorizationPolicy> Identity<Provider, Policy> {
    /// Configure one receipt issuer and check the selected assurance.
    ///
    /// # Errors
    /// Production refuses a simulated provider before it can be used.
    pub fn new(
        mode: DeploymentMode,
        deployment: DeploymentId,
        provider: Provider,
        policy: Policy,
    ) -> Result<Self, IdentityStartupError> {
        let assurance = provider.assurance();
        check_assurance(mode, assurance)?;
        Ok(Self {
            provider,
            issuer: EvidenceIssuer::new(assurance),
            policy,
            deployment,
            assurance,
        })
    }

    /// Recheck provider assurance against the independently configured Node.
    ///
    /// # Errors
    /// Refuses a different deployment or assurance disallowed by either mode.
    pub fn startup(
        &self,
        mode: DeploymentMode,
        deployment: &DeploymentId,
    ) -> Result<(), IdentityStartupError> {
        if deployment != &self.deployment {
            return Err(IdentityStartupError::Deployment);
        }
        if !self.has_assurance() {
            return Err(IdentityStartupError::Assurance);
        }
        check_assurance(mode, self.assurance)
    }

    /// Verify exact originals and issue a receipt owned by this Identity.
    ///
    /// # Errors
    /// Preserves provider failure and refuses a foreign context, purpose,
    /// binding or assurance before issuing a receipt.
    pub async fn verify(
        &self,
        input: VerificationInput<'_>,
    ) -> Result<VerifiedEvidence, VerificationFailure<Provider::Error>> {
        let claims = self.verification(input).await?;
        self.check_claims(&claims, input.context)
            .map_err(IssuanceRefusal::verification)?;
        Ok(self.issuer.issue(claims))
    }

    pub(crate) fn verification<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<Provider::Error>>> + 'a
    {
        self.provider.verify(input)
    }

    #[cfg(feature = "remote")]
    pub(crate) fn record_verification(
        &self,
        observed: Result<Arc<EvidenceClaims>, VerificationFailure<Provider::Error>>,
        context: VerificationContext<'_>,
    ) -> Result<VerifiedEvidence, IdentityVerificationFailure<Provider::Error>> {
        let claims = observed.map_err(IdentityVerificationFailure::Provider)?;
        let issuance = match catch_unwind(AssertUnwindSafe(|| self.check_claims(&claims, context)))
        {
            Ok(Ok(())) => return Ok(self.issuer.issue(claims)),
            Ok(Err(cause)) => EvidenceIssuance::Refused(cause),
            Err(cause) => EvidenceIssuance::Panicked(cause),
        };
        Err(IdentityVerificationFailure::Unissued { claims, issuance })
    }

    fn check_claims(
        &self,
        claims: &EvidenceClaims,
        context: VerificationContext<'_>,
    ) -> Result<(), IssuanceRefusal> {
        if !self.has_assurance() {
            return Err(IssuanceRefusal::Assurance);
        }
        let (deployment, purpose) = match context {
            VerificationContext::InboundRequest { deployment } => {
                (deployment, ProofPurpose::Request)
            }
            VerificationContext::Expected(expected) => {
                if &claims.binding != expected.request {
                    return Err(IssuanceRefusal::Binding);
                }
                (&expected.request.deployment, expected.purpose)
            }
        };
        if deployment != &self.deployment || &claims.binding.deployment != deployment {
            return Err(IssuanceRefusal::Binding);
        }
        match (&claims.proof, purpose) {
            (ProofEvidence::Request(_), ProofPurpose::Request)
            | (ProofEvidence::Reply, ProofPurpose::Reply)
            | (ProofEvidence::Denial, ProofPurpose::Denial) => Ok(()),
            _ => Err(IssuanceRefusal::Purpose),
        }
    }

    /// Ask the configured provider to authenticate the supplied originals.
    ///
    /// # Errors
    /// Returns the original protection error.
    pub async fn protect(&self, input: ProtectionInput<'_>) -> Result<Box<[u8]>, Provider::Error> {
        self.protection(input).await
    }

    pub(crate) fn protection<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, Provider::Error>> + 'a {
        self.provider.protect(input)
    }

    /// Authorize a verified request or reply for one nonwaiting operation.
    ///
    /// Request permission uses the proof's full delegation. Reply permission
    /// uses the caller's independently configured current delegation.
    ///
    /// # Errors
    /// Returns the exact receipt, authority, or delegation refusal.
    pub fn authorize<'a>(
        &'a self,
        evidence: &VerifiedEvidence,
        expected: ProofBinding<'_>,
    ) -> Result<Policy::Guard<'a>, AuthorizationRefusal<Policy::Error>> {
        self.check_receipt(evidence, expected)?;
        let delegation = match evidence.proof() {
            ProofEvidence::Request(delegation) => Some(delegation),
            ProofEvidence::Reply => None,
            ProofEvidence::Denial => return Err(AuthorizationRefusal::Purpose),
        };
        let guard = self.current_host(expected.request)?;
        check_freshness(evidence, &guard)?;
        authorize_delegation(
            expected.request,
            &guard,
            delegation.or(guard.local_delegation.as_ref()),
        )?;
        Ok(guard)
    }

    /// Check current caller, host and delegation authority before outgoing entry.
    ///
    /// # Errors
    /// Returns the specific binding, current authority or delegation refusal.
    pub fn authorize_outgoing(
        &self,
        expected: &RequestBinding,
    ) -> Result<Policy::Guard<'_>, AuthorizationRefusal<Policy::Error>> {
        if expected.deployment != self.deployment {
            return Err(AuthorizationRefusal::Binding);
        }
        if !self.has_assurance() {
            return Err(AuthorizationRefusal::Assurance);
        }
        let guard = self.current_host(expected)?;
        authorize_delegation(expected, &guard, guard.local_delegation.as_ref())?;
        Ok(guard)
    }

    #[cfg(any(feature = "remote", feature = "conformance"))]
    pub(crate) fn authorize_denial_publication<'a>(
        &'a self,
        evidence: &VerifiedEvidence,
        expected: &RequestBinding,
    ) -> Result<Policy::Guard<'a>, AuthorizationRefusal<Policy::Error>> {
        self.authorize_host(
            evidence,
            ProofBinding {
                purpose: ProofPurpose::Request,
                request: expected,
            },
        )
    }

    #[cfg(any(feature = "remote", feature = "conformance"))]
    pub(crate) fn authorize_received_denial<'a>(
        &'a self,
        evidence: &VerifiedEvidence,
        expected: &RequestBinding,
    ) -> Result<Policy::Guard<'a>, AuthorizationRefusal<Policy::Error>> {
        self.authorize_host(
            evidence,
            ProofBinding {
                purpose: ProofPurpose::Denial,
                request: expected,
            },
        )
    }

    #[cfg(any(feature = "remote", feature = "conformance"))]
    fn authorize_host<'a>(
        &'a self,
        evidence: &VerifiedEvidence,
        expected: ProofBinding<'_>,
    ) -> Result<Policy::Guard<'a>, AuthorizationRefusal<Policy::Error>> {
        self.check_receipt(evidence, expected)?;
        let guard = self.current_host(expected.request)?;
        check_freshness(evidence, &guard)?;
        Ok(guard)
    }

    fn has_assurance(&self) -> bool {
        self.provider.assurance() == self.assurance
    }

    fn check_receipt(
        &self,
        evidence: &VerifiedEvidence,
        expected: ProofBinding<'_>,
    ) -> Result<(), AuthorizationRefusal<Policy::Error>> {
        self.issuer
            .recognize(evidence)
            .map_err(AuthorizationRefusal::Origin)?;
        if evidence.binding() != expected.request {
            return Err(AuthorizationRefusal::Binding);
        }
        if evidence.purpose() != expected.purpose {
            return Err(AuthorizationRefusal::Purpose);
        }
        if !self.has_assurance() || evidence.assurance() != self.assurance {
            return Err(AuthorizationRefusal::Assurance);
        }
        Ok(())
    }

    fn current_host(
        &self,
        request: &RequestBinding,
    ) -> Result<Policy::Guard<'_>, AuthorizationRefusal<Policy::Error>> {
        let guard = self.policy.current(request)?;
        let controller = guard
            .issuers
            .get(&request.scope.actor.controller)
            .ok_or(AuthorizationRefusal::Hosting)?;
        guard
            .hosting
            .authorize(request, controller, guard.now)
            .map_err(widen_refusal)?;
        Ok(guard)
    }
}

fn check_assurance(
    mode: DeploymentMode,
    assurance: IdentityAssurance,
) -> Result<(), IdentityStartupError> {
    match (mode, assurance) {
        (DeploymentMode::Production, IdentityAssurance::SimulatedTestOnly) => {
            Err(IdentityStartupError::Assurance)
        }
        (DeploymentMode::Production | DeploymentMode::ExplicitTest, _) => Ok(()),
    }
}

fn check_freshness<Cause>(
    evidence: &VerifiedEvidence,
    snapshot: &AuthoritySnapshot,
) -> Result<(), AuthorizationRefusal<Cause>> {
    if evidence.epoch() != snapshot.epoch {
        return Err(AuthorizationRefusal::Stale);
    }
    if snapshot.now >= evidence.expires_at() {
        return Err(AuthorizationRefusal::Expired);
    }
    Ok(())
}

fn authorize_delegation<Cause>(
    request: &RequestBinding,
    snapshot: &AuthoritySnapshot,
    delegation: Option<&DelegationChain>,
) -> Result<(), AuthorizationRefusal<Cause>> {
    if snapshot.caller != CallerAuthority::Current {
        return Err(AuthorizationRefusal::Session);
    }
    delegation
        .ok_or(AuthorizationRefusal::Delegation(GrantRefusal::Empty))?
        .authorize(
            request,
            GrantAuthority {
                root: &snapshot.root,
                issuers: &snapshot.issuers,
                now: snapshot.now,
            },
        )
        .map_err(AuthorizationRefusal::Delegation)
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "widen the original refusal directly through Result::map_err"
)]
pub(crate) fn widen_refusal<Cause>(
    refusal: AuthorizationRefusal<Infallible>,
) -> AuthorizationRefusal<Cause> {
    match refusal {
        AuthorizationRefusal::Binding => AuthorizationRefusal::Binding,
        AuthorizationRefusal::Origin(cause) => AuthorizationRefusal::Origin(cause),
        AuthorizationRefusal::Purpose => AuthorizationRefusal::Purpose,
        AuthorizationRefusal::Assurance => AuthorizationRefusal::Assurance,
        AuthorizationRefusal::Session => AuthorizationRefusal::Session,
        AuthorizationRefusal::Hosting => AuthorizationRefusal::Hosting,
        AuthorizationRefusal::Expired => AuthorizationRefusal::Expired,
        AuthorizationRefusal::Stale => AuthorizationRefusal::Stale,
        AuthorizationRefusal::Unavailable(None) => AuthorizationRefusal::Unavailable(None),
        AuthorizationRefusal::Unavailable(Some(cause)) => match cause {},
        AuthorizationRefusal::Delegation(cause) => AuthorizationRefusal::Delegation(cause),
        AuthorizationRefusal::Replay(cause) => AuthorizationRefusal::Replay(cause),
    }
}
