//! Provider and authority conformance without opening a network or starting actors.
//!
//! Supply independently authenticated test transcripts and a controllable
//! authority. The suite owns the expected decisions and deliberately changes
//! the input and authority. Use fresh test keys and a fresh fixture per run.

mod fake;
mod independent_provider;
mod storage;
mod suite;

pub use fake::FakeIdentityFixture;
pub use suite::run_identity_conformance;

use crate::ports::identity::{
    AuthorityTime, AuthorizationPolicy, AuthorizationRefusal, CallerSession, IdentityPort,
    PrincipalAid, RequestBinding, VerificationEpoch, VerificationFailure,
};
use std::error::Error;
use std::fmt;

/// The endpoint selected by the conformance suite.
///
/// The caller protects requests and verifies replies or denials. The host
/// verifies requests and protects replies or denials.
pub type IdentityRole = role::IdentityRole;

mod role {
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum IdentityRole {
        Caller,
        Host,
    }
}

/// Independent downstream implementations for one endpoint.
pub struct IdentityEndpoint<Provider, Policy> {
    pub provider: Provider,
    pub policy: Policy,
}

/// The original protected bytes and complete binding for one request and reply.
pub struct IdentityTranscript {
    pub binding: RequestBinding,
    pub request: Box<[u8]>,
    pub reply: Box<[u8]>,
}

/// Select an otherwise valid, authentic transcript for a particular grant decision.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GrantScenario {
    /// The current delegation permits the selected operation.
    Permitted,
    /// The selected Send operation is outside the signed delegation.
    OperationExcluded,
    /// The selected operation is Stop and the delegation supplies only Send.
    SendCannotStop,
    /// The selected operation is Administer and the delegation supplies only Send.
    SendCannotAdminister,
    /// The selected delegation has a depth refused by the current root.
    WrongDepth,
    /// A permitted caller with a separate runtime session from Permitted.
    FreshSession,
}

/// An independently controlled authority update.
pub enum AuthorityChange {
    /// Revoke an active issuer in the supplied transcript.
    Revoke(PrincipalAid),
    /// Make the supplied issuer revision current.
    Rotate { issuer: PrincipalAid, revision: u64 },
    /// Advance the verification epoch without changing issuer revisions.
    AdvanceEpoch(VerificationEpoch),
    /// Advance monotonically to this authority time, in the proof's expiry units.
    Advance(AuthorityTime),
    /// Retire this caller runtime permanently.
    Retire(CallerSession),
    /// Temporarily refuse to lend a current authority view.
    Unavailable,
    /// Restore access and original issuer revisions; keep time, epochs and retirement.
    Restore,
}

/// A verification service condition for an otherwise valid transcript.
pub enum VerificationChange {
    /// Verification cannot establish current evidence.
    Stale,
    /// Verification is temporarily unavailable.
    Unavailable,
    /// Restore normal verification without changing authority.
    Restore,
}

/// Supply controllable downstream ports and signed operation scenarios.
///
/// Both roles must share a test deployment and recognize the corresponding
/// key for the other role. Start with the `Permitted` and `FreshSession` caller
/// runtimes current. The excluded-operation and wrong-depth transcripts must
/// authenticate successfully before authorization refuses them. The permitted
/// request uses a grant issuer other than the hosting controller and an
/// advanceable verification epoch. All transcripts use one test deployment.
/// The Denial signer must be able to protect the canonical frame returned by
/// [`AuthorizationDenial::protected_bytes`](crate::ports::identity::AuthorizationDenial::protected_bytes).
/// Use test-only keys and data. A conformance run deliberately retires a session and advances
/// time and epoch, so create a fresh fixture for another run.
pub trait IdentityFixture {
    type Provider: IdentityPort;
    type Policy: AuthorizationPolicy;
    type Error: Error + 'static;

    /// Get a controlled transcript. The fixture retains its signing knowledge.
    ///
    /// # Errors
    /// Returns a fixture error if this controlled transcript cannot be prepared.
    fn transcript(&self, scenario: GrantScenario) -> Result<IdentityTranscript, Self::Error>;

    /// Open a distinct endpoint instance over the same fixture and its keys.
    ///
    /// # Errors
    /// Returns the provider or authority setup error for this role.
    fn open(
        &self,
        role: IdentityRole,
    ) -> Result<IdentityEndpoint<Self::Provider, Self::Policy>, Self::Error>;

    /// Apply an authority change after any outstanding authority loans are dropped.
    ///
    /// # Errors
    /// Returns a fixture error if the authority change cannot be applied.
    fn authority(&self, change: AuthorityChange) -> Result<(), Self::Error>;

    /// Change the provider's verification condition for subsequently acquired evidence.
    ///
    /// # Errors
    /// Returns a fixture error if the verification change cannot be applied.
    fn verification(&self, change: VerificationChange) -> Result<(), Self::Error>;
}

/// A failing conformance case and its original typed cause.
#[derive(Debug)]
pub struct IdentityConformanceError<SetupError, ProofError, PolicyError> {
    pub case: &'static str,
    pub failure: IdentityConformanceFailure<SetupError, ProofError, PolicyError>,
}

/// The stage at which the observed behavior disagreed with the fixture contract.
#[derive(Debug)]
pub enum IdentityConformanceFailure<SetupError, ProofError, PolicyError> {
    Setup(SetupError),
    Protection(ProofError),
    Verification(VerificationFailure<ProofError>),
    Authorization(AuthorizationRefusal<PolicyError>),
    UnexpectedDecision {
        expected: &'static str,
        observed: &'static str,
    },
}

impl<SetupError, ProofError, PolicyError> fmt::Display
    for IdentityConformanceError<SetupError, ProofError, PolicyError>
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "identity conformance case {} failed", self.case)
    }
}

impl<SetupError, ProofError, PolicyError> Error
    for IdentityConformanceError<SetupError, ProofError, PolicyError>
where
    SetupError: Error,
    ProofError: Error,
    PolicyError: Error,
{
}
