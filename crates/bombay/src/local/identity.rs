//! Local identity receipt minting and authorization engine (`bombay::identity::Identity`).
//!
//! Runtime execution logic lives here in Layer 2b so `src/ports/identity.rs`
//! remains a thin contract module holding only traits and domain value types.

use std::convert::Infallible;
use std::future::Future;
use std::sync::Arc;

use crate::domain::auth::{
    AuthorityTime, AuthorizationDenial, AuthorizationRefusal, CallerSession, DelegationChain,
    DeploymentId, EvidenceClaims, EvidenceIssuer, ForwardingLimits, GrantAuthority, GrantRefusal,
    IdentityAssurance, ProofEvidence, ProofSubject, RequestBinding, TopicName, VerificationContext,
    VerificationFailure, VerificationInput, VerifiedEvidence,
};
use crate::ports::identity::{
    AuthoritySnapshot, AuthorizationPolicy, CallerAuthority, DeploymentMode, IdentityPort,
    IdentityStartupError, IssuanceRefusal, ProtectionInput,
};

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

    pub(crate) fn check_claims(
        &self,
        claims: &EvidenceClaims,
        context: VerificationContext<'_>,
    ) -> Result<(), IssuanceRefusal> {
        if !self.has_assurance() {
            return Err(IssuanceRefusal::Assurance);
        }
        match context {
            VerificationContext::InboundRequest { deployment } => {
                if deployment != &self.deployment || claims.deployment() != deployment {
                    return Err(IssuanceRefusal::Binding);
                }
                if !matches!(claims.proof, ProofEvidence::Request { .. }) {
                    return Err(IssuanceRefusal::Purpose);
                }
                Ok(())
            }
            VerificationContext::InboundAdvertisement {
                deployment,
                expected_node,
            } => {
                if deployment != &self.deployment || claims.deployment() != deployment {
                    return Err(IssuanceRefusal::Binding);
                }
                let ProofEvidence::NodeAdvertisement(advertisement) = &claims.proof else {
                    return Err(IssuanceRefusal::Purpose);
                };
                if expected_node.is_some_and(|node| advertisement.node() != node) {
                    return Err(IssuanceRefusal::Binding);
                }
                Ok(())
            }
            VerificationContext::InboundWithdrawal {
                deployment,
                expected_node,
            } => {
                if deployment != &self.deployment || claims.deployment() != deployment {
                    return Err(IssuanceRefusal::Binding);
                }
                let ProofEvidence::AdvertisementWithdrawal(withdrawal) = &claims.proof else {
                    return Err(IssuanceRefusal::Purpose);
                };
                if expected_node.is_some_and(|node| &withdrawal.node != node) {
                    return Err(IssuanceRefusal::Binding);
                }
                Ok(())
            }
            VerificationContext::InboundTopicPublication {
                deployment,
                tenant,
                topic,
            } => {
                if deployment != &self.deployment || claims.deployment() != deployment {
                    return Err(IssuanceRefusal::Binding);
                }
                let ProofEvidence::TopicPublication(binding) = &claims.proof else {
                    return Err(IssuanceRefusal::Purpose);
                };
                if &binding.tenant != tenant || &binding.topic != topic {
                    return Err(IssuanceRefusal::Binding);
                }
                Ok(())
            }
            VerificationContext::Expected(subject) => {
                if subject.deployment() != &self.deployment
                    || claims.deployment() != &self.deployment
                {
                    return Err(IssuanceRefusal::Binding);
                }
                if claims.purpose() != subject.purpose() {
                    return Err(IssuanceRefusal::Purpose);
                }
                if claims.subject() != subject {
                    return Err(IssuanceRefusal::Binding);
                }
                if let ProofSubject::Forward(request) = subject
                    && request.forwarding.is_none()
                {
                    return Err(IssuanceRefusal::Binding);
                }
                Ok(())
            }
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
        expected: ProofSubject<'_>,
    ) -> Result<Policy::Guard<'a>, AuthorizationRefusal<Policy::Error>> {
        self.check_receipt(evidence, expected)?;
        let (request, delegation) = match (evidence.proof(), expected) {
            (ProofEvidence::Request { delegation, .. }, ProofSubject::Request(request)) => {
                (request, Some(delegation))
            }
            (ProofEvidence::Reply(_), ProofSubject::Reply(request)) => (request, None),
            _ => return Err(AuthorizationRefusal::Purpose),
        };
        let guard = self.current_host(request)?;
        check_freshness(evidence, guard.as_ref())?;
        let authority = guard.as_ref();
        authorize_delegation(
            request,
            authority,
            delegation.or(authority.local_delegation.as_ref()),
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
        let authority = guard.as_ref();
        authorize_delegation(expected, authority, authority.local_delegation.as_ref())?;
        Ok(guard)
    }

    /// Check whether a verified subscriber session is permitted to subscribe to
    /// or replay `topic` under the configured [`IdentityPort`] (`B6`).
    ///
    /// # Errors
    /// Returns [`AuthorizationDenial::Forbidden`] if provider assurance drifted
    /// or the underlying [`IdentityPort::authorize_topic_subscribe`] denies access.
    pub fn authorize_topic_subscribe(
        &self,
        subscriber: &CallerSession,
        topic: &TopicName,
    ) -> Result<(), AuthorizationDenial> {
        if !self.has_assurance() {
            return Err(AuthorizationDenial::Forbidden);
        }
        self.provider.authorize_topic_subscribe(subscriber, topic)
    }

    #[cfg(test)]
    pub(crate) fn authorize_denial_publication<'a>(
        &'a self,
        evidence: &VerifiedEvidence,
        expected: &RequestBinding,
    ) -> Result<Policy::Guard<'a>, AuthorizationRefusal<Policy::Error>> {
        self.authorize_host(evidence, ProofSubject::Request(expected))
    }

    #[cfg(test)]
    pub(crate) fn authorize_received_denial<'a>(
        &'a self,
        evidence: &VerifiedEvidence,
        expected: &RequestBinding,
    ) -> Result<Policy::Guard<'a>, AuthorizationRefusal<Policy::Error>> {
        self.authorize_host(evidence, ProofSubject::Denial(expected))
    }

    #[cfg(test)]
    fn authorize_host<'a>(
        &'a self,
        evidence: &VerifiedEvidence,
        expected: ProofSubject<'_>,
    ) -> Result<Policy::Guard<'a>, AuthorizationRefusal<Policy::Error>> {
        self.check_receipt(evidence, expected)?;
        let Some(request) = expected.request() else {
            return Err(AuthorizationRefusal::Purpose);
        };
        let guard = self.current_host(request)?;
        check_freshness(evidence, guard.as_ref())?;
        Ok(guard)
    }

    fn has_assurance(&self) -> bool {
        self.provider.assurance() == self.assurance
    }

    fn check_receipt(
        &self,
        evidence: &VerifiedEvidence,
        expected: ProofSubject<'_>,
    ) -> Result<(), AuthorizationRefusal<Policy::Error>> {
        self.issuer
            .recognize(evidence)
            .map_err(AuthorizationRefusal::Origin)?;
        if evidence.purpose() != expected.purpose() {
            return Err(AuthorizationRefusal::Purpose);
        }
        if evidence.subject() != expected {
            return Err(AuthorizationRefusal::Binding);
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
        check_forwarding(request)?;
        let guard = self.policy.current(request)?;
        let authority = guard.as_ref();
        let controller = authority
            .issuers
            .get(&request.scope.actor.controller)
            .ok_or(AuthorizationRefusal::Hosting)?;
        authority
            .hosting
            .authorize(request, controller, authority.now)
            .map_err(widen_refusal)?;
        Ok(guard)
    }
}

pub(crate) fn check_assurance(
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

fn check_forwarding<Cause>(request: &RequestBinding) -> Result<(), AuthorizationRefusal<Cause>> {
    if let Some(provenance) = &request.forwarding {
        provenance
            .validate_for_request(request, ForwardingLimits::two_hop())
            .map_err(AuthorizationRefusal::Forwarding)?;
    }
    Ok(())
}

fn check_freshness<Cause>(
    evidence: &VerifiedEvidence,
    snapshot: &AuthoritySnapshot,
) -> Result<(), AuthorizationRefusal<Cause>> {
    if evidence.epoch() != snapshot.epoch {
        return Err(AuthorizationRefusal::Stale);
    }
    let now: AuthorityTime = snapshot.now;
    if now >= evidence.expires_at() {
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
        AuthorizationRefusal::Forwarding(cause) => AuthorizationRefusal::Forwarding(cause),
    }
}

#[cfg(test)]
#[path = "../../tests/local_whitebox/identity_conformance/mod.rs"]
mod identity_conformance;

#[cfg(test)]
#[path = "../../tests/local_whitebox/identity_receipts.rs"]
mod identity_receipts;
