use core::cmp::Ordering;
use core::convert::Infallible;
use core::fmt;
use core::hash::{Hash, Hasher};
use core::str::FromStr;
use std::sync::Arc;

use cesr::core::matter::builder::MatterBuilder;
use cesr::core::matter::code::{CesrCode, MatterCode};
use cesr::core::matter::error::{MatterBuildError, ValidationError};
use cesr::core::matter::matter::Matter;
use keri_events::{BasicPrefix, Identifier, Said};

use super::{
    AdvertisementWithdrawal, DelegationChain, ForwardingProvenance, ForwardingRefusal,
    GrantRefusal, NodeAdvertisement, ReplayRefusal, TopicName, TopicPublicationBinding,
};

const MAX_IDENTITY_BYTES: usize = 256;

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
    if name.len() > MAX_IDENTITY_BYTES {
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
    /// A provider-canonical identifier for one fresh runtime session.
    RuntimeSessionId, Ord, PartialOrd;
    /// An identity deployment selected by trusted configuration.
    DeploymentId, Ord, PartialOrd;
    /// A tenant within the selected deployment.
    TenantId, Ord, PartialOrd;
    /// An actor name within its controller's namespace.
    ActorName, Ord, PartialOrd;
    /// A protocol name within a request scope.
    ProtocolName, Ord, PartialOrd;
    /// An exact action name within a protocol.
    OperationName, Ord, PartialOrd;
}

/// Why text could not be parsed as one canonical KERI identifier.
#[derive(Debug, Eq, PartialEq)]
pub enum IdentifierError {
    /// The input exceeds Bombay's identifier byte limit.
    TooLong,
    /// A complete frame must occupy the entire input.
    Length {
        /// Size declared by the CESR code, in bytes.
        expected: usize,
        /// Size of the entire input, in bytes.
        actual: usize,
    },
    /// CESR rejected the encoding, code or material.
    Cesr(MatterBuildError),
}

impl fmt::Display for IdentifierError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLong => formatter.write_str("identifier exceeds its byte limit"),
            Self::Length { expected, actual } => {
                write!(
                    formatter,
                    "identifier frame needs {expected} bytes, got {actual}"
                )
            }
            Self::Cesr(_) => formatter.write_str("identifier contains invalid CESR material"),
        }
    }
}

impl std::error::Error for IdentifierError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Cesr(error) => Some(error),
            Self::TooLong | Self::Length { .. } => None,
        }
    }
}

fn parse_matter(text: &str) -> Result<Matter<'_, MatterCode>, IdentifierError> {
    let bytes = text.as_bytes();
    if bytes.len() > MAX_IDENTITY_BYTES {
        return Err(IdentifierError::TooLong);
    }
    let expected = MatterCode::frame_size(bytes).map_err(IdentifierError::Cesr)?;
    if bytes.len() != expected {
        return Err(IdentifierError::Length {
            expected,
            actual: bytes.len(),
        });
    }

    MatterBuilder::new()
        .from_qualified_base64(bytes)
        .map_err(IdentifierError::Cesr)
}

fn validate_material(
    code: &impl CesrCode,
    raw_size: usize,
    soft_size: usize,
) -> Result<(), ValidationError> {
    let expected = code.raw_size()?;
    // A padded stream may decode successfully with fewer bytes than the code requires.
    if raw_size != expected {
        return Err(ValidationError::IncorrectRawSize {
            code: code.as_str().into(),
            expected,
            found: raw_size,
        });
    }

    let sizage = code.get_sizage();
    let expected = sizage.ss().saturating_sub(sizage.xs());
    if soft_size != expected {
        return Err(ValidationError::IncorrectSoftLength {
            code: code.as_str().into(),
            expected,
            found: soft_size,
        });
    }
    Ok(())
}

fn cesr_validation(error: ValidationError) -> IdentifierError {
    IdentifierError::Cesr(error.into())
}

fn parse_identifier(text: &str) -> Result<Identifier<'static>, IdentifierError> {
    let matter = parse_matter(text)?;
    if matter.code().is_prefix_non_digestive() {
        let basic = matter.narrow().map_err(cesr_validation)?;
        Ok(Identifier::Basic(BasicPrefix::from_matter(
            basic.into_static(),
        )))
    } else {
        let digest = matter.narrow().map_err(cesr_validation)?;
        Ok(Identifier::SelfAddressing(Said::from_matter(
            digest.into_static(),
        )))
    }
}

fn validate_identifier(identifier: &Identifier<'_>) -> Result<(), ValidationError> {
    match identifier {
        Identifier::Basic(basic) => {
            validate_material(basic.code(), basic.raw().len(), basic.soft().len())
        }
        Identifier::SelfAddressing(digest) => {
            validate_material(digest.code(), digest.raw().len(), digest.soft().len())
        }
    }
}

fn identifier_qb64(identifier: &Identifier<'_>) -> String {
    match identifier {
        Identifier::Basic(basic) => basic.to_qb64(),
        Identifier::SelfAddressing(digest) => digest.to_qb64(),
    }
}

fn matter_order<'a, Code: CesrCode>(
    matter: &'a Matter<'_, Code>,
) -> (&'static str, &'a [u8], &'a str) {
    (matter.code().as_str(), matter.raw(), matter.soft())
}

fn identifier_order<'a>(identifier: &'a Identifier<'_>) -> (&'static str, &'a [u8], &'a str) {
    match identifier {
        Identifier::Basic(basic) => matter_order(basic.as_matter()),
        Identifier::SelfAddressing(digest) => matter_order(digest.as_matter()),
    }
}

/// A principal identified by a canonical KERI identifier.
///
/// Accepts a basic key prefix or a self-addressing identifier. Text must be
/// exactly one qualified Base64 CESR frame of at most 256 bytes. The identity
/// provider establishes key authority. Ordering uses CESR code, raw bytes and
/// soft field.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PrincipalAid(Identifier<'static>);

impl TryFrom<Identifier<'static>> for PrincipalAid {
    type Error = ValidationError;

    fn try_from(identifier: Identifier<'static>) -> Result<Self, Self::Error> {
        validate_identifier(&identifier)?;
        Ok(Self(identifier))
    }
}

impl AsRef<Identifier<'static>> for PrincipalAid {
    fn as_ref(&self) -> &Identifier<'static> {
        &self.0
    }
}

impl FromStr for PrincipalAid {
    type Err = IdentifierError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Self::try_from(parse_identifier(text)?).map_err(cesr_validation)
    }
}

impl TryFrom<&str> for PrincipalAid {
    type Error = IdentifierError;

    fn try_from(text: &str) -> Result<Self, Self::Error> {
        text.parse()
    }
}

impl fmt::Display for PrincipalAid {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.to_qb64())
    }
}

impl PrincipalAid {
    /// Encode the identifier as canonical CESR qualified Base64.
    #[must_use]
    pub fn to_qb64(&self) -> String {
        identifier_qb64(&self.0)
    }
}

/// Hashes what the ordering compares, so equal principals hash alike.
impl Hash for PrincipalAid {
    fn hash<State: Hasher>(&self, state: &mut State) {
        identifier_order(&self.0).hash(state);
    }
}

impl Ord for PrincipalAid {
    fn cmp(&self, other: &Self) -> Ordering {
        identifier_order(&self.0).cmp(&identifier_order(&other.0))
    }
}

impl PartialOrd for PrincipalAid {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// A hosting node identified by a canonical KERI identifier.
///
/// Accepts a basic key prefix or a self-addressing identifier. Text must be
/// exactly one qualified Base64 CESR frame of at most 256 bytes. The identity
/// provider establishes key authority. Ordering uses CESR code, raw bytes and
/// soft field.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NodeAid(Identifier<'static>);

impl TryFrom<Identifier<'static>> for NodeAid {
    type Error = ValidationError;

    fn try_from(identifier: Identifier<'static>) -> Result<Self, Self::Error> {
        validate_identifier(&identifier)?;
        Ok(Self(identifier))
    }
}

impl AsRef<Identifier<'static>> for NodeAid {
    fn as_ref(&self) -> &Identifier<'static> {
        &self.0
    }
}

impl FromStr for NodeAid {
    type Err = IdentifierError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Self::try_from(parse_identifier(text)?).map_err(cesr_validation)
    }
}

impl TryFrom<&str> for NodeAid {
    type Error = IdentifierError;

    fn try_from(text: &str) -> Result<Self, Self::Error> {
        text.parse()
    }
}

impl fmt::Display for NodeAid {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.to_qb64())
    }
}

impl NodeAid {
    /// Encode the identifier as canonical CESR qualified Base64.
    #[must_use]
    pub fn to_qb64(&self) -> String {
        identifier_qb64(&self.0)
    }
}

impl Ord for NodeAid {
    fn cmp(&self, other: &Self) -> Ordering {
        identifier_order(&self.0).cmp(&identifier_order(&other.0))
    }
}

impl PartialOrd for NodeAid {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// A node principal acts as the principal its identifier names.
impl From<NodeAid> for PrincipalAid {
    fn from(node: NodeAid) -> Self {
        Self(node.0)
    }
}

impl Default for TenantId {
    /// The single tenant of a deployment that does not partition tenants.
    fn default() -> Self {
        Self(Box::from("default"))
    }
}

/// The self-addressing identifier of a delegation grant.
///
/// Accepts a digest. Text must be exactly one qualified Base64 CESR frame of
/// at most 256 bytes. Ordering uses CESR code, raw bytes and soft field.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GrantId(Said<'static>);

impl TryFrom<Said<'static>> for GrantId {
    type Error = ValidationError;

    fn try_from(digest: Said<'static>) -> Result<Self, Self::Error> {
        validate_material(digest.code(), digest.raw().len(), digest.soft().len())?;
        Ok(Self(digest))
    }
}

impl AsRef<Said<'static>> for GrantId {
    fn as_ref(&self) -> &Said<'static> {
        &self.0
    }
}

impl FromStr for GrantId {
    type Err = IdentifierError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let digest = parse_matter(text)?.narrow().map_err(cesr_validation)?;
        Self::try_from(Said::from_matter(digest.into_static())).map_err(cesr_validation)
    }
}

impl GrantId {
    /// Encode the grant identifier as canonical CESR qualified Base64.
    #[must_use]
    pub fn to_qb64(&self) -> String {
        self.0.to_qb64()
    }
}

impl Ord for GrantId {
    fn cmp(&self, other: &Self) -> Ordering {
        matter_order(self.0.as_matter()).cmp(&matter_order(other.0.as_matter()))
    }
}

impl PartialOrd for GrantId {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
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
    /// Gateway hop attestation over the original request bytes and proof.
    Forward,
    Reply,
    Denial,
    /// Node-signed discovery advertisement (`DISC-01`, `DISC-07`).
    NodeAdvertisement,
    /// Node-signed discovery withdrawal (`DISC-02`, `DISC-07`).
    AdvertisementWithdrawal,
    /// Node-signed topic publication envelope (`TOPIC-02`, `TOPIC-04`).
    TopicPublication,
}

/// The native authority required by a selected operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum OperationPermission {
    Send,
    Stop,
    Administer,
    /// Authorize publishing verified messages to a distributed topic (`TOPIC-02`).
    Publish,
    /// Authorize subscribing to a distributed topic (`TOPIC-02`).
    Subscribe,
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
    pub forwarding: Option<ForwardingProvenance>,
}

/// The purpose-typed subject protected or expected by a verifier.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProofSubject<'a> {
    Request(&'a RequestBinding),
    Forward(&'a RequestBinding),
    Reply(&'a RequestBinding),
    Denial(&'a RequestBinding),
    NodeAdvertisement(&'a NodeAdvertisement),
    AdvertisementWithdrawal(&'a AdvertisementWithdrawal),
    TopicPublication(&'a TopicPublicationBinding),
}

impl<'a> ProofSubject<'a> {
    /// Read the signer role and purpose carried by this subject.
    #[must_use]
    pub const fn purpose(self) -> ProofPurpose {
        match self {
            Self::Request(_) => ProofPurpose::Request,
            Self::Forward(_) => ProofPurpose::Forward,
            Self::Reply(_) => ProofPurpose::Reply,
            Self::Denial(_) => ProofPurpose::Denial,
            Self::NodeAdvertisement(_) => ProofPurpose::NodeAdvertisement,
            Self::AdvertisementWithdrawal(_) => ProofPurpose::AdvertisementWithdrawal,
            Self::TopicPublication(_) => ProofPurpose::TopicPublication,
        }
    }

    /// Borrow the deployment named by this subject.
    #[must_use]
    pub fn deployment(self) -> &'a DeploymentId {
        match self {
            Self::Request(binding)
            | Self::Forward(binding)
            | Self::Reply(binding)
            | Self::Denial(binding) => &binding.deployment,
            Self::NodeAdvertisement(advertisement) => advertisement.deployment(),
            Self::AdvertisementWithdrawal(withdrawal) => &withdrawal.deployment,
            Self::TopicPublication(binding) => &binding.deployment,
        }
    }

    /// Borrow the request binding when this subject is a call, forward, reply, or denial.
    #[must_use]
    pub const fn request(self) -> Option<&'a RequestBinding> {
        match self {
            Self::Request(binding)
            | Self::Forward(binding)
            | Self::Reply(binding)
            | Self::Denial(binding) => Some(binding),
            Self::NodeAdvertisement(_)
            | Self::AdvertisementWithdrawal(_)
            | Self::TopicPublication(_) => None,
        }
    }

    /// Borrow the advertisement when this subject is a discovery advertisement.
    #[must_use]
    pub const fn advertisement(self) -> Option<&'a NodeAdvertisement> {
        match self {
            Self::NodeAdvertisement(advertisement) => Some(advertisement),
            Self::Request(_)
            | Self::Forward(_)
            | Self::Reply(_)
            | Self::Denial(_)
            | Self::AdvertisementWithdrawal(_)
            | Self::TopicPublication(_) => None,
        }
    }

    /// Borrow the withdrawal when this subject is a discovery withdrawal.
    #[must_use]
    pub const fn withdrawal(self) -> Option<&'a AdvertisementWithdrawal> {
        match self {
            Self::AdvertisementWithdrawal(withdrawal) => Some(withdrawal),
            Self::Request(_)
            | Self::Forward(_)
            | Self::Reply(_)
            | Self::Denial(_)
            | Self::NodeAdvertisement(_)
            | Self::TopicPublication(_) => None,
        }
    }

    /// Borrow the topic publication binding when this subject is a topic publication.
    #[must_use]
    pub const fn topic_publication(self) -> Option<&'a TopicPublicationBinding> {
        match self {
            Self::TopicPublication(binding) => Some(binding),
            Self::Request(_)
            | Self::Forward(_)
            | Self::Reply(_)
            | Self::Denial(_)
            | Self::NodeAdvertisement(_)
            | Self::AdvertisementWithdrawal(_) => None,
        }
    }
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

impl<Cause> InvalidEvidence<Cause> {
    fn map_cause<Mapped>(self, map: impl FnOnce(Cause) -> Mapped) -> InvalidEvidence<Mapped> {
        match self {
            Self::Proof(cause) => InvalidEvidence::Proof(cause.map(map)),
            Self::Binding => InvalidEvidence::Binding,
            Self::Purpose => InvalidEvidence::Purpose,
            Self::Assurance => InvalidEvidence::Assurance,
        }
    }
}

impl<Cause> VerificationFailure<Cause> {
    /// The same verdict with its provider cause converted by `map`.
    pub fn map_cause<Mapped>(
        self,
        map: impl FnOnce(Cause) -> Mapped,
    ) -> VerificationFailure<Mapped> {
        match self {
            Self::Invalid(evidence) => VerificationFailure::Invalid(evidence.map_cause(map)),
            Self::Stale(cause) => VerificationFailure::Stale(cause.map(map)),
            Self::Unavailable(cause) => VerificationFailure::Unavailable(cause.map(map)),
        }
    }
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
#[derive(Debug, Eq, PartialEq)]
pub enum ProofEvidence {
    Request {
        binding: RequestBinding,
        delegation: DelegationChain,
    },
    /// Gateway hop attestation carries no delegation chain and cannot authorize execution.
    Forward(RequestBinding),
    Reply(RequestBinding),
    Denial(RequestBinding),
    NodeAdvertisement(NodeAdvertisement),
    AdvertisementWithdrawal(AdvertisementWithdrawal),
    TopicPublication(TopicPublicationBinding),
}

/// Claims from a provider after it checks the exact protected bytes and proof.
#[derive(Debug, Eq, PartialEq)]
pub struct EvidenceClaims {
    pub epoch: VerificationEpoch,
    pub expires_at: AuthorityTime,
    pub proof: ProofEvidence,
}

impl EvidenceClaims {
    /// Read the signer role that the provider checked.
    #[must_use]
    pub const fn purpose(&self) -> ProofPurpose {
        match &self.proof {
            ProofEvidence::Request { .. } => ProofPurpose::Request,
            ProofEvidence::Forward(_) => ProofPurpose::Forward,
            ProofEvidence::Reply(_) => ProofPurpose::Reply,
            ProofEvidence::Denial(_) => ProofPurpose::Denial,
            ProofEvidence::NodeAdvertisement(_) => ProofPurpose::NodeAdvertisement,
            ProofEvidence::AdvertisementWithdrawal(_) => ProofPurpose::AdvertisementWithdrawal,
            ProofEvidence::TopicPublication(_) => ProofPurpose::TopicPublication,
        }
    }

    /// Borrow the deployment named by these claims.
    #[must_use]
    pub fn deployment(&self) -> &DeploymentId {
        self.subject().deployment()
    }

    /// Borrow the purpose-typed subject verified by the provider.
    #[must_use]
    pub fn subject(&self) -> ProofSubject<'_> {
        match &self.proof {
            ProofEvidence::Request { binding, .. } => ProofSubject::Request(binding),
            ProofEvidence::Forward(binding) => ProofSubject::Forward(binding),
            ProofEvidence::Reply(binding) => ProofSubject::Reply(binding),
            ProofEvidence::Denial(binding) => ProofSubject::Denial(binding),
            ProofEvidence::NodeAdvertisement(advertisement) => {
                ProofSubject::NodeAdvertisement(advertisement)
            }
            ProofEvidence::AdvertisementWithdrawal(withdrawal) => {
                ProofSubject::AdvertisementWithdrawal(withdrawal)
            }
            ProofEvidence::TopicPublication(binding) => ProofSubject::TopicPublication(binding),
        }
    }

    /// Borrow the verified request binding when these claims describe a request,
    /// forward, reply, or denial.
    #[must_use]
    pub fn request_binding(&self) -> Option<&RequestBinding> {
        self.subject().request()
    }

    /// Borrow the verified advertisement when these claims describe a node advertisement.
    #[must_use]
    pub fn advertisement(&self) -> Option<&NodeAdvertisement> {
        self.subject().advertisement()
    }

    /// Borrow the verified withdrawal when these claims describe an advertisement withdrawal.
    #[must_use]
    pub fn withdrawal(&self) -> Option<&AdvertisementWithdrawal> {
        self.subject().withdrawal()
    }

    /// Borrow the verified topic publication binding when these claims describe one.
    #[must_use]
    pub fn topic_publication(&self) -> Option<&TopicPublicationBinding> {
        self.subject().topic_publication()
    }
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
    /// Borrow the verified purpose-typed subject.
    #[must_use]
    pub fn subject(&self) -> ProofSubject<'_> {
        self.claims.subject()
    }

    /// Borrow the verified request binding when this receipt describes a call,
    /// forward, reply, or denial.
    #[must_use]
    pub fn request_binding(&self) -> Option<&RequestBinding> {
        self.claims.request_binding()
    }

    /// Borrow the verified node advertisement when this receipt describes one.
    #[must_use]
    pub fn advertisement(&self) -> Option<&NodeAdvertisement> {
        self.claims.advertisement()
    }

    /// Borrow the verified advertisement withdrawal when this receipt describes one.
    #[must_use]
    pub fn withdrawal(&self) -> Option<&AdvertisementWithdrawal> {
        self.claims.withdrawal()
    }

    /// Borrow the verified topic publication binding when this receipt describes one.
    #[must_use]
    pub fn topic_publication(&self) -> Option<&TopicPublicationBinding> {
        self.claims.topic_publication()
    }

    /// Borrow the verified purpose and any request delegation.
    #[must_use]
    pub fn proof(&self) -> &ProofEvidence {
        &self.claims.proof
    }

    /// Read the signer role that the provider checked.
    #[must_use]
    pub fn purpose(&self) -> ProofPurpose {
        self.claims.purpose()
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
#[derive(Clone, Copy, Eq, PartialEq)]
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
    Forwarding(ForwardingRefusal),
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
            Self::Forwarding(cause) => formatter.debug_tuple("Forwarding").field(cause).finish(),
        }
    }
}

/// A deployment selected for an inbound request or discovery message, or a
/// locally expected proof subject.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VerificationContext<'a> {
    InboundRequest {
        deployment: &'a DeploymentId,
    },
    InboundAdvertisement {
        deployment: &'a DeploymentId,
        expected_node: Option<&'a NodeAid>,
    },
    InboundWithdrawal {
        deployment: &'a DeploymentId,
        expected_node: Option<&'a NodeAid>,
    },
    InboundTopicPublication {
        deployment: &'a DeploymentId,
        tenant: &'a TenantId,
        topic: &'a TopicName,
    },
    Expected(ProofSubject<'a>),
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
