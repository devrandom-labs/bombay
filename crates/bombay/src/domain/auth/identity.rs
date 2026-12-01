use core::convert::Infallible;
use core::fmt;
use std::sync::Arc;

use super::{DelegationChain, GrantRefusal, ReplayRefusal};

/// Why an opaque identity name could not be constructed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IdentityNameError {
    Empty,
    TooLong,
    ControlCharacter,
}

fn validate_name(name: &str) -> Result<(), IdentityNameError> {
    if name.is_empty() {
        return Err(IdentityNameError::Empty);
    }
    if name.len() > 256 {
        return Err(IdentityNameError::TooLong);
    }
    if name.chars().any(char::is_control) {
        return Err(IdentityNameError::ControlCharacter);
    }
    Ok(())
}

macro_rules! names {
    ($(#[$doc:meta] $name:ident $(, $order:ident)*;)+) => {
        $(
            #[$doc]
            #[derive(Clone, Debug, Eq, PartialEq $(, $order)*)]
            pub struct $name(Box<str>);

            impl TryFrom<Box<str>> for $name {
                type Error = IdentityNameError;

                fn try_from(name: Box<str>) -> Result<Self, Self::Error> {
                    validate_name(&name)?;
                    Ok(Self(name))
                }
            }

            impl $name {
                /// Borrow the exact input, without canonicalizing it.
                #[must_use]
                pub fn as_str(&self) -> &str {
                    &self.0
                }
            }
        )+
    };
}

names! {
    /// A provider-canonical principal identifier.
    PrincipalAid, Ord, PartialOrd;
    /// A provider-canonical hosting node identifier.
    NodeAid;
    /// A provider-canonical identifier for one fresh runtime session.
    RuntimeSessionId, Ord, PartialOrd;
    /// An identity deployment selected by trusted configuration.
    DeploymentId;
    /// A tenant within the selected deployment.
    TenantId, Ord, PartialOrd;
    /// An actor name within its controller's namespace.
    ActorName, Ord, PartialOrd;
    /// A protocol name within a request scope.
    ProtocolName, Ord, PartialOrd;
    /// An exact action name within a protocol.
    OperationName, Ord, PartialOrd;
    /// The signed identifier of a delegation grant.
    GrantId, Ord, PartialOrd;
}

/// An actor identified by its name and controller.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct ScopedActorId {
    pub controller: PrincipalAid,
    pub name: ActorName,
}

/// The authenticated sender and its runtime session.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct CallerSession {
    pub principal: PrincipalAid,
    pub runtime: RuntimeSessionId,
}

/// The actor and its currently assigned host.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HostedActor {
    pub actor: ScopedActorId,
    pub placement: ActorHost,
}

/// The exact node, runtime, and native mailbox generation of an actor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ActorHost {
    pub node: NodeAid,
    pub runtime: RuntimeSessionId,
    pub generation: u64,
}

/// The signer role and purpose that a provider verifies for a message.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProofPurpose {
    Request,
    Reply,
    Denial,
}

/// The native authority required by a selected operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum OperationPermission {
    Send,
    Stop,
    Administer,
}

/// The provider's assurance for the checked evidence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IdentityAssurance {
    Cryptographic,
    SimulatedTestOnly,
}

/// An exact protocol operation and its native permission.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct Operation {
    pub name: OperationName,
    pub permission: OperationPermission,
}

/// One complete permission. Its fields cannot be combined across grants.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct RequestScope {
    pub tenant: TenantId,
    pub actor: ScopedActorId,
    pub protocol: ProtocolName,
    pub operation: Operation,
}

/// The complete context shared by a request and its correlated replies.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RequestBinding {
    pub caller: CallerSession,
    pub deployment: DeploymentId,
    pub scope: RequestScope,
    pub target: ActorHost,
    pub sequence: u64,
    pub grant_issuer: PrincipalAid,
    pub authority_revision: u64,
}

/// The request and the purpose expected by a verifier.
#[derive(Clone, Copy, Debug)]
pub struct ProofBinding<'a> {
    pub purpose: ProofPurpose,
    pub request: &'a RequestBinding,
}

/// The selected provider's verification epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VerificationEpoch(pub u64);

/// Monotonic ticks from one authority. Expiry is exclusive.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct AuthorityTime(pub u64);

/// Why evidence failed verification. Debug output redacts the provider cause.
pub enum InvalidEvidence<Cause> {
    Proof(Option<Cause>),
    Binding,
    Purpose,
    Assurance,
}

/// A definitive failure, stale evidence, or temporary provider unavailability.
/// Debug output redacts the provider cause.
#[must_use]
pub enum VerificationFailure<Cause = Infallible> {
    Invalid(InvalidEvidence<Cause>),
    Stale(Option<Cause>),
    Unavailable(Option<Cause>),
}

impl<Cause> fmt::Debug for InvalidEvidence<Cause> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Proof(cause) => formatter
                .debug_tuple("Proof")
                .field(&cause.as_ref().map(|_| "<redacted>"))
                .finish(),
            Self::Binding => formatter.write_str("Binding"),
            Self::Purpose => formatter.write_str("Purpose"),
            Self::Assurance => formatter.write_str("Assurance"),
        }
    }
}

impl<Cause> fmt::Debug for VerificationFailure<Cause> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(cause) => formatter.debug_tuple("Invalid").field(cause).finish(),
            Self::Stale(cause) => formatter
                .debug_tuple("Stale")
                .field(&cause.as_ref().map(|_| "<redacted>"))
                .finish(),
            Self::Unavailable(cause) => formatter
                .debug_tuple("Unavailable")
                .field(&cause.as_ref().map(|_| "<redacted>"))
                .finish(),
        }
    }
}

/// Provider claims specific to the verified purpose. Only requests delegate authority.
#[derive(Debug)]
pub enum ProofEvidence {
    Request(DelegationChain),
    Reply,
    Denial,
}

/// Claims from a provider after it checks the exact protected bytes and proof.
#[derive(Debug)]
pub struct EvidenceClaims {
    pub binding: RequestBinding,
    pub epoch: VerificationEpoch,
    pub expires_at: AuthorityTime,
    pub proof: ProofEvidence,
}

/// The receipt's mint. Each receiving Identity has a distinct allocation.
#[allow(dead_code, reason = "the receiving Identity is wired in #505 step 2")]
pub(crate) struct EvidenceIssuer(Arc<IdentityAssurance>);

/// Evidence stamped by the receiving Identity after checking provider claims.
/// The receipt has no wire representation and retains its originating Identity.
#[derive(Clone)]
pub struct VerifiedEvidence {
    claims: Arc<EvidenceClaims>,
    issuer: Arc<IdentityAssurance>,
}

/// The evidence originated at another Identity.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EvidenceOriginError {
    ForeignIssuer,
}

#[allow(dead_code, reason = "the receiving Identity is wired in #505 step 2")]
impl EvidenceIssuer {
    pub(crate) fn new(assurance: IdentityAssurance) -> Self {
        Self(Arc::new(assurance))
    }

    pub(crate) fn issue(&self, claims: Arc<EvidenceClaims>) -> VerifiedEvidence {
        VerifiedEvidence {
            claims,
            issuer: Arc::clone(&self.0),
        }
    }

    pub(crate) fn recognize(&self, evidence: &VerifiedEvidence) -> Result<(), EvidenceOriginError> {
        if Arc::ptr_eq(&self.0, &evidence.issuer) {
            Ok(())
        } else {
            Err(EvidenceOriginError::ForeignIssuer)
        }
    }
}

impl VerifiedEvidence {
    /// Borrow the complete verified request context.
    #[must_use]
    pub fn binding(&self) -> &RequestBinding {
        &self.claims.binding
    }

    /// Borrow the verified purpose and any request delegation.
    #[must_use]
    pub fn proof(&self) -> &ProofEvidence {
        &self.claims.proof
    }

    /// Read the signer role that the provider checked.
    #[must_use]
    pub fn purpose(&self) -> ProofPurpose {
        match self.proof() {
            ProofEvidence::Request(_) => ProofPurpose::Request,
            ProofEvidence::Reply => ProofPurpose::Reply,
            ProofEvidence::Denial => ProofPurpose::Denial,
        }
    }

    /// Read the originating Identity's configured assurance.
    #[must_use]
    pub fn assurance(&self) -> IdentityAssurance {
        *self.issuer
    }

    /// Read the verification epoch carried by these claims.
    #[must_use]
    pub fn epoch(&self) -> VerificationEpoch {
        self.claims.epoch
    }

    /// Read the first tick at which the evidence is expired.
    #[must_use]
    pub fn expires_at(&self) -> AuthorityTime {
        self.claims.expires_at
    }
}

impl fmt::Debug for VerifiedEvidence {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("VerifiedEvidence")
            .finish_non_exhaustive()
    }
}

/// The bounded denial a host can authenticate to its caller.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AuthorizationDenial {
    Forbidden,
}

impl fmt::Display for AuthorizationDenial {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Forbidden => formatter.write_str("forbidden"),
        }
    }
}

/// The local authorization refusal. Debug output redacts the policy cause.
#[must_use]
#[derive(Eq, PartialEq)]
pub enum AuthorizationRefusal<Cause = Infallible> {
    Binding,
    Origin(EvidenceOriginError),
    Purpose,
    Assurance,
    Session,
    Hosting,
    Expired,
    Stale,
    Unavailable(Option<Cause>),
    Delegation(GrantRefusal),
    Replay(ReplayRefusal),
}

impl<Cause> fmt::Debug for AuthorizationRefusal<Cause> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Binding => formatter.write_str("Binding"),
            Self::Origin(cause) => formatter.debug_tuple("Origin").field(cause).finish(),
            Self::Purpose => formatter.write_str("Purpose"),
            Self::Assurance => formatter.write_str("Assurance"),
            Self::Session => formatter.write_str("Session"),
            Self::Hosting => formatter.write_str("Hosting"),
            Self::Expired => formatter.write_str("Expired"),
            Self::Stale => formatter.write_str("Stale"),
            Self::Unavailable(cause) => formatter
                .debug_tuple("Unavailable")
                .field(&cause.as_ref().map(|_| "<redacted>"))
                .finish(),
            Self::Delegation(cause) => formatter.debug_tuple("Delegation").field(cause).finish(),
            Self::Replay(cause) => formatter.debug_tuple("Replay").field(cause).finish(),
        }
    }
}

/// A deployment selected for an inbound request or a locally expected reply or denial.
#[derive(Clone, Copy, Debug)]
pub enum VerificationContext<'a> {
    InboundRequest { deployment: &'a DeploymentId },
    Expected(ProofBinding<'a>),
}

/// The exact original buffers and context supplied to a verifier.
#[derive(Clone, Copy, Debug)]
pub struct VerificationInput<'a> {
    pub protected: &'a [u8],
    pub proof: &'a [u8],
    pub context: VerificationContext<'a>,
}

#[cfg(test)]
mod tests;
