use super::declaration::{IdentityCommands, Reception};
use super::inputs::{CanonicalTime, ExportEndpoint, ExportInputs, Selection};
use super::{Export, ExportLimits, ExportRequest, RefusalRetention, json};
use crate::address::MailAddr;
use crate::domain::auth::ReplayWindow;
use crate::ports::identity::{
    ActorHost, AuthorizationDenial, AuthorizationPolicy, AuthorizationRefusal, DeploymentId,
    EvidenceClaims, EvidenceIssuance, GrantRefusal, Identity, IdentityPort,
    IdentityVerificationFailure, ProofBinding, ProofPurpose, ProtectionInput, ProtocolName,
    RequestBinding, ScopedActorId, TenantId, VerificationContext, VerificationFailure,
    VerificationInput, VerifiedEvidence, widen_refusal,
};
use crate::remote::identity::IdentityPreflight;
use behavior::Protocol;
use core::future::Future;
use std::error::Error;
use std::sync::{Arc, Mutex, PoisonError};

/// The independently configured local target and bounds for an identity export.
///
/// Node preflight supplies the actual runtime and mailbox generation. The
/// decoded request and its verification receipt must both match this route.
pub struct IdentityExportConfig {
    /// The native query key.
    pub key: String,
    /// The export's concurrent request and retention bounds.
    pub limits: ExportLimits,
    /// Bounds applied to received JSON and proof bytes.
    pub json: json::Limits,
    /// The actor that the export is configured to serve.
    pub actor: ScopedActorId,
    /// The tenant allowed on this route.
    pub tenant: TenantId,
    /// The application protocol used by this route.
    pub protocol: ProtocolName,
}

/// A protected durable export's configured labels differed from its fixed target.
#[cfg(feature = "durable")]
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum DurableExportMismatch {
    #[error("the configured actor differs from the durable target")]
    Actor,
    #[error("the configured tenant differs from the durable target")]
    Tenant,
    #[error("the configured protocol differs from the durable target")]
    Protocol,
}

#[cfg(feature = "durable")]
impl IdentityExportConfig {
    /// Derive the export's labels from an installed durable target.
    #[must_use]
    pub fn for_target<Definition: crate::entity::EntityDefinition>(
        target: &crate::entity::durable::DurableTarget<Definition>,
        key: String,
        limits: ExportLimits,
        json: json::Limits,
    ) -> Self {
        Self::durable(target.scope(), target.protocol(), key, limits, json)
    }

    /// Derive the labels for a route declared before native family installation.
    #[must_use]
    pub fn for_descriptor<Port: crate::entity::durable::DurablePort>(
        target: &crate::entity::durable::DurableDescriptor<Port>,
        key: String,
        limits: ExportLimits,
        json: json::Limits,
    ) -> Self {
        Self::durable(target.scope(), target.protocol(), key, limits, json)
    }

    fn durable(
        scope: &crate::domain::placement::PlacementScope,
        protocol: &ProtocolName,
        key: String,
        limits: ExportLimits,
        json: json::Limits,
    ) -> Self {
        Self {
            key,
            limits,
            json,
            actor: scope.actor.clone(),
            tenant: scope.tenant.clone(),
            protocol: protocol.clone(),
        }
    }
}

/// Decode one bounded request and project its claimed binding.
///
/// Decode and projection are separate from proof verification and authorization.
/// The adapter compares the claims with the selected native operation and the
/// configured target before it invokes any native command constructor.
pub trait ExportProtocol {
    type Input;
    type DecodeError: Error + 'static;

    /// Decode the exact already-verified protected bytes.
    ///
    /// # Errors
    /// Returns the protocol's own decoding refusal.
    fn decode(&self, protected: &[u8]) -> Result<Self::Input, Self::DecodeError>;

    /// Borrow the decoded input to obtain its complete claimed request binding.
    ///
    /// # Errors
    /// Returns the typed refusal if the decoded input cannot claim a binding.
    fn binding(&self, input: &Self::Input) -> Result<RequestBinding, AuthorizationRefusal>;
}

/// The configured inputs that survive consuming handoff of an identity export.
pub struct IdentityExportInputs<Provider, Policy, Codec> {
    config: IdentityExportConfig,
    codec: Codec,
    identity: Identity<Provider, Policy>,
    route: Option<ExportRoute>,
    #[cfg(feature = "durable")]
    durable_deployment: Option<DeploymentId>,
}

struct ExportRoute {
    deployment: DeploymentId,
    target: ActorHost,
    replay: Arc<Mutex<ReplayWindow>>,
}

/// An export whose requests and publications use the receiving Identity.
pub type IdentityExport<Target, Provider, Policy, Codec, Declarations, Native, EncodingError> =
    Export<
        IdentityExportInputs<Provider, Policy, Codec>,
        Declarations,
        ExportRequest<
            Target,
            VerifiedEvidence,
            <Codec as ExportProtocol>::Input,
            Native,
            IdentityVerificationFailure<<Provider as IdentityPort>::Error>,
            <Codec as ExportProtocol>::DecodeError,
            EncodingError,
            <Provider as IdentityPort>::Error,
            AuthorizationRefusal<<Policy as AuthorizationPolicy>::Error>,
            AuthorizationRefusal<<Policy as AuthorizationPolicy>::Error>,
        >,
    >;

#[allow(
    private_bounds,
    reason = "typed declarations keep their native interpreter contracts private"
)]
impl<Target, Provider, Policy, Codec, Declarations, Native, EncodingError>
    IdentityExport<Target, Provider, Policy, Codec, Declarations, Native, EncodingError>
where
    Target: Protocol<Addr = MailAddr>,
    Provider: IdentityPort,
    Policy: AuthorizationPolicy,
    Codec: ExportProtocol,
    Declarations: IdentityCommands<Codec::Input, Target, Native = Native, EncodingError = EncodingError>
        + Reception<Native>,
{
    /// Create a cold export for a Node configured with identity authorization.
    ///
    /// Each declaration supplies its own operation. Preflight binds the actor
    /// to an exact native mailbox and validates identity deployment and assurance
    /// before any Zenoh declaration opens. A replay reservation follows command
    /// construction and remains charged across cancellation or unwinding at
    /// native entry.
    pub fn with_identity(
        config: IdentityExportConfig,
        declarations: Declarations,
        codec: Codec,
        identity: Identity<Provider, Policy>,
    ) -> Self {
        Self::cold(
            IdentityExportInputs {
                config,
                codec,
                identity,
                route: None,
                #[cfg(feature = "durable")]
                durable_deployment: None,
            },
            declarations,
        )
    }

    /// Declare a protected export for a fixed durable descriptor. Bind that
    /// descriptor through the installed family before forwarding requests.
    ///
    /// # Errors
    /// Returns the configured label that differs from the descriptor.
    #[cfg(feature = "durable")]
    pub fn with_durable_target<Port: crate::entity::durable::DurablePort>(
        config: IdentityExportConfig,
        target: &crate::entity::durable::DurableDescriptor<Port>,
        declarations: Declarations,
        codec: Codec,
        identity: Identity<Provider, Policy>,
    ) -> Result<Self, DurableExportMismatch> {
        let scope = target.scope();
        if config.actor != scope.actor {
            return Err(DurableExportMismatch::Actor);
        }
        if config.tenant != scope.tenant {
            return Err(DurableExportMismatch::Tenant);
        }
        if &config.protocol != target.protocol() {
            return Err(DurableExportMismatch::Protocol);
        }
        Ok(Self::cold(
            IdentityExportInputs {
                config,
                codec,
                identity,
                route: None,
                durable_deployment: Some(scope.deployment.clone()),
            },
            declarations,
        ))
    }
}

impl<Provider, Policy, Codec> IdentityExportInputs<Provider, Policy, Codec> {
    fn route(&self) -> &ExportRoute {
        self.route
            .as_ref()
            .expect("serving follows successful identity preflight")
    }

    fn verification_context(&self) -> VerificationContext<'_> {
        VerificationContext::InboundRequest {
            deployment: &self.route().deployment,
        }
    }

    fn matches_route(&self, binding: &RequestBinding) -> bool {
        let route = self.route();
        binding.deployment == route.deployment
            && binding.target == route.target
            && binding.scope.actor == self.config.actor
            && binding.scope.tenant == self.config.tenant
            && binding.scope.protocol == self.config.protocol
    }
}

impl<Target, Declarations, Provider, Policy, Codec, Native, EncodingError>
    ExportInputs<Target, Declarations> for IdentityExportInputs<Provider, Policy, Codec>
where
    Target: Protocol<Addr = MailAddr>,
    Provider: IdentityPort,
    Policy: AuthorizationPolicy,
    Codec: ExportProtocol,
    Declarations:
        IdentityCommands<Codec::Input, Target, Native = Native, EncodingError = EncodingError>,
{
    type Verification = Result<Arc<EvidenceClaims>, VerificationFailure<Provider::Error>>;
    type Receipt = VerifiedEvidence;
    type Input = Codec::Input;
    type Native = Native;
    type VerificationError = IdentityVerificationFailure<Provider::Error>;
    type DecodingError = Codec::DecodeError;
    type EncodingError = EncodingError;
    type ProtectionError = Provider::Error;
    type RequestError = AuthorizationRefusal<Policy::Error>;
    type ReplyError = AuthorizationRefusal<Policy::Error>;
    type RequestGuard<'a>
        = Policy::Guard<'a>
    where
        Self: 'a;
    type ReplyGuard<'a>
        = Policy::Guard<'a>
    where
        Self: 'a;

    const CANONICAL: CanonicalTime = CanonicalTime::Admission;

    fn key(&self) -> &str {
        &self.config.key
    }

    fn limits(&self) -> &ExportLimits {
        &self.config.limits
    }

    fn json_limits(&self) -> &json::Limits {
        &self.config.json
    }

    fn preflight(
        &mut self,
        preflight: &mut IdentityPreflight<'_>,
        address: MailAddr,
    ) -> Result<(), ()> {
        let node = preflight.authenticated(&self.identity)?;
        #[cfg(feature = "durable")]
        if let Some(deployment) = &self.durable_deployment
            && deployment != node.deployment()
        {
            return preflight.refuse(crate::ports::identity::IdentityStartupError::Deployment);
        }
        self.route = Some(ExportRoute {
            deployment: node.deployment().clone(),
            target: ActorHost {
                node: node.host().clone(),
                runtime: node.runtime().clone(),
                generation: address.0,
            },
            replay: node.replay(),
        });
        Ok(())
    }

    fn verify<'a>(
        &'a self,
        protected: &'a [u8],
        proof: &'a [u8],
    ) -> impl Future<Output = Self::Verification> + 'a {
        self.identity.verification(VerificationInput {
            protected,
            proof,
            context: self.verification_context(),
        })
    }

    fn issue(
        &self,
        observed: Self::Verification,
    ) -> Result<VerifiedEvidence, Self::VerificationError> {
        self.identity
            .record_verification(observed, self.verification_context())
    }

    fn verification_retention(refusal: &Self::VerificationError) -> RefusalRetention {
        match refusal {
            IdentityVerificationFailure::Unissued {
                issuance: EvidenceIssuance::Panicked(_),
                ..
            } => RefusalRetention::Retain,
            _ => RefusalRetention::Discharge,
        }
    }

    fn decode(&self, protected: &[u8]) -> Result<Codec::Input, Codec::DecodeError> {
        self.codec.decode(protected)
    }

    fn select(
        &self,
        declarations: &Declarations,
        input: Codec::Input,
        receipt: &VerifiedEvidence,
    ) -> Selection<Self::Native, Codec::Input, Self::RequestError> {
        let claimed = match self.codec.binding(&input) {
            Ok(claimed) => claimed,
            Err(cause) => {
                return Selection::RefusedInput {
                    input,
                    cause: widen_refusal(cause),
                };
            }
        };
        if &claimed != receipt.binding() || !self.matches_route(&claimed) {
            return Selection::RefusedInput {
                input,
                cause: AuthorizationRefusal::Binding,
            };
        }
        match declarations.select_identity(input) {
            Ok(selected) if *selected.operation == claimed.scope.operation => {
                Selection::Selected(selected.native)
            }
            Ok(selected) => Selection::RefusedOperation {
                native: selected.native,
                cause: AuthorizationRefusal::Binding,
            },
            Err(input) => Selection::Unmatched(input),
        }
    }

    fn same_request(&self, original: &VerifiedEvidence, receipt: &VerifiedEvidence) -> bool {
        let original = original.binding();
        let receipt = receipt.binding();
        original.caller == receipt.caller && original.sequence == receipt.sequence
    }

    fn authorize_before_decode(
        &self,
        _: &VerifiedEvidence,
        _: &ExportEndpoint<'_>,
    ) -> Result<Option<Self::RequestGuard<'_>>, Self::RequestError> {
        Ok(None)
    }

    fn authorize_request(
        &self,
        receipt: &VerifiedEvidence,
        original: &VerifiedEvidence,
        _: &ExportEndpoint<'_>,
    ) -> Result<Self::RequestGuard<'_>, Self::RequestError> {
        self.identity.authorize(
            receipt,
            ProofBinding {
                purpose: ProofPurpose::Request,
                request: original.binding(),
            },
        )
    }

    fn authorize_reply(
        &self,
        receipt: &VerifiedEvidence,
        original: &VerifiedEvidence,
        endpoint: &ExportEndpoint<'_>,
    ) -> Result<Self::ReplyGuard<'_>, Self::ReplyError> {
        <Self as ExportInputs<Target, Declarations>>::authorize_request(
            self, receipt, original, endpoint,
        )
    }

    fn protect<'a>(
        &'a self,
        protected: &'a [u8],
        receipt: &'a VerifiedEvidence,
        purpose: ProofPurpose,
    ) -> impl Future<Output = Result<Box<[u8]>, Provider::Error>> + 'a {
        self.identity.protection(ProtectionInput {
            protected,
            binding: ProofBinding {
                purpose,
                request: receipt.binding(),
            },
        })
    }

    fn inspect_replay(&self, receipt: &VerifiedEvidence) -> Result<(), Self::RequestError> {
        let request = receipt.binding();
        self.route()
            .replay
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .inspect(&request.caller, request.sequence)
            .map_err(AuthorizationRefusal::Replay)
    }

    fn reserve_replay(&self, receipt: &VerifiedEvidence) -> Result<(), Self::RequestError> {
        let request = receipt.binding();
        self.route()
            .replay
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .reserve(&request.caller, request.sequence)
            .map_err(AuthorizationRefusal::Replay)
    }

    fn denial(&self, cause: &Self::RequestError) -> Option<AuthorizationDenial> {
        match cause {
            AuthorizationRefusal::Delegation(
                GrantRefusal::Revoked
                | GrantRefusal::Stale
                | GrantRefusal::Expired
                | GrantRefusal::WrongOperation,
            ) => Some(AuthorizationDenial::Forbidden),
            _ => None,
        }
    }

    fn authorize_denial(
        &self,
        receipt: &VerifiedEvidence,
    ) -> Option<Result<Self::ReplyGuard<'_>, Self::ReplyError>> {
        Some(
            self.identity
                .authorize_denial_publication(receipt, receipt.binding()),
        )
    }
}
