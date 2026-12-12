//! A simulated mesh identity for tests and examples; production refuses it.

use core::fmt::Write as _;
use core::future::{Future, ready};
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;

use sha2::{Digest, Sha256};

use crate::ports::identity::{
    AuthorityTime, AuthorizationDenial, DelegationChain, DelegationGrant, DelegationLimits,
    DeploymentId, EvidenceClaims, GrantId, GrantParent, GrantRefusal, IdentifierError,
    IdentityAssurance, InvalidEvidence, NodeAid, PrincipalAid, ProofEvidence, ProofPurpose,
    ProtectionInput, RequestBinding, TenantId, VerificationContext, VerificationEpoch,
    VerificationFailure, VerificationInput,
};
use crate::remote::{EnvelopeError, MeshIdentity, Network, request_binding};

/// The grant every simulated request delegation names.
const SIMULATED_GRANT: &str = "EHJvb3QtZ3JhbnQAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
/// The issuer of a node's delegation to itself, which cannot issue its own grant.
const SIMULATED_ROOT: &str = "EHJvb3QtYXV0aG9yaXR5AAAAAAAAAAAAAAAAAAAAAAAA";

/// A mesh identity whose proofs are keyed SHA-256 digests of one shared secret.
///
/// Its assurance is [`IdentityAssurance::SimulatedTestOnly`]: any holder of
/// the secret can forge any node's proof, so an application started with
/// [`App::identity`](crate::App::identity) refuses it; tests and examples
/// start it with [`App::test_identity`](crate::App::test_identity). Nodes with
/// different secrets reject each other's requests, replies and denials; nodes
/// with the same secret verify each other whatever toolchain built them.
#[derive(Debug)]
pub struct SimulatedMeshIdentity {
    node: NodeAid,
    deployment: DeploymentId,
    tenant: TenantId,
    network: Network,
    secret: u64,
    denied: BTreeSet<Box<str>>,
}

/// Why a simulated proof was not issued or did not verify.
#[derive(Debug, thiserror::Error)]
pub enum SimulatedProofError {
    /// The protected bytes are not a call envelope.
    #[error("the protected bytes are not a call envelope")]
    Envelope(#[source] EnvelopeError),
    /// The proof was not made with this secret for these bytes and signer.
    #[error("the proof does not match the protected bytes and signer")]
    Mismatch,
    /// The simulated grant identifier did not parse.
    #[error("the simulated grant identifier did not parse")]
    Grant(#[source] IdentifierError),
    /// The simulated delegation was refused.
    #[error("the simulated delegation was refused: {0:?}")]
    Delegation(GrantRefusal),
    /// The simulated root issuer did not parse.
    #[error("the simulated root issuer did not parse")]
    Root(#[source] IdentifierError),
}

impl SimulatedMeshIdentity {
    /// A node of `deployment`, proving with `secret`.
    #[must_use]
    pub fn new(node: NodeAid, deployment: DeploymentId, network: Network, secret: u64) -> Self {
        Self {
            node,
            deployment,
            tenant: TenantId::default(),
            network,
            secret,
            denied: BTreeSet::new(),
        }
    }

    /// Deny every verified inbound call of `method` with an authenticated denial.
    #[must_use]
    pub fn deny(mut self, method: &str) -> Self {
        self.denied.insert(method.into());
        self
    }

    fn proof(
        &self,
        purpose: ProofPurpose,
        binding: &RequestBinding,
        protected: &[u8],
    ) -> Box<[u8]> {
        let signer = match purpose {
            ProofPurpose::Request => binding.caller.principal.to_qb64(),
            ProofPurpose::Reply | ProofPurpose::Denial => binding.target.node.to_qb64(),
        };
        // A qb64 signer never contains NUL, so its terminator keeps every
        // field boundary unambiguous.
        let digest = Sha256::new()
            .chain_update(self.secret.to_be_bytes())
            .chain_update(signer.as_bytes())
            .chain_update([0])
            .chain_update([purpose as u8])
            .chain_update(protected)
            .finalize();
        digest
            .iter()
            .fold(String::with_capacity(64), |mut hex, byte| {
                // Writing into a `String` cannot fail.
                let _written = write!(hex, "{byte:02x}");
                hex
            })
            .into_bytes()
            .into_boxed_slice()
    }

    fn check(
        &self,
        input: VerificationInput<'_>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>> {
        let invalid = |cause| VerificationFailure::Invalid(InvalidEvidence::Proof(Some(cause)));
        let (purpose, binding) = match input.context {
            VerificationContext::InboundRequest { .. } => (
                ProofPurpose::Request,
                request_binding(input.protected)
                    .map_err(|cause| invalid(SimulatedProofError::Envelope(cause)))?,
            ),
            VerificationContext::Expected(expected) => (expected.purpose, expected.request.clone()),
        };
        if *self.proof(purpose, &binding, input.protected) != *input.proof {
            return Err(invalid(SimulatedProofError::Mismatch));
        }
        let proof = match purpose {
            ProofPurpose::Request => ProofEvidence::Request(delegation(&binding).map_err(invalid)?),
            ProofPurpose::Reply => ProofEvidence::Reply,
            ProofPurpose::Denial => ProofEvidence::Denial,
        };
        Ok(Arc::new(EvidenceClaims {
            binding,
            epoch: VerificationEpoch(0),
            expires_at: AuthorityTime(u64::MAX),
            proof,
        }))
    }
}

/// The one-link delegation from the target's controller to the caller; a
/// node calling its own actor is delegated by a simulated root.
fn delegation(binding: &RequestBinding) -> Result<DelegationChain, SimulatedProofError> {
    let controller = &binding.scope.actor.controller;
    let issuer = if *controller == binding.caller.principal {
        SIMULATED_ROOT
            .parse::<PrincipalAid>()
            .map_err(SimulatedProofError::Root)?
    } else {
        controller.clone()
    };
    let grant = DelegationGrant {
        id: SIMULATED_GRANT
            .parse::<GrantId>()
            .map_err(SimulatedProofError::Grant)?,
        deployment: binding.deployment.clone(),
        parent: GrantParent::Root,
        issuer,
        subject: binding.caller.principal.clone(),
        issuer_revision: binding.authority_revision,
        expires_at: AuthorityTime(u64::MAX),
        scopes: BTreeSet::from([binding.scope.clone()]),
    };
    DelegationChain::new(
        vec![grant],
        DelegationLimits {
            depth: NonZeroUsize::MIN,
            scopes_per_grant: NonZeroUsize::MIN,
        },
    )
    .map_err(SimulatedProofError::Delegation)
}

impl MeshIdentity for SimulatedMeshIdentity {
    type Error = SimulatedProofError;

    fn node_aid(&self) -> &NodeAid {
        &self.node
    }

    fn deployment(&self) -> &DeploymentId {
        &self.deployment
    }

    fn tenant(&self) -> &TenantId {
        &self.tenant
    }

    fn network(&self) -> &Network {
        &self.network
    }

    fn assurance(&self) -> IdentityAssurance {
        IdentityAssurance::SimulatedTestOnly
    }

    fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, SimulatedProofError>> + Send + 'a {
        ready(Ok(self.proof(
            input.binding.purpose,
            input.binding.request,
            input.protected,
        )))
    }

    fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>>>
    + Send
    + 'a {
        ready(self.check(input))
    }

    fn authorize_inbound(
        &self,
        _claims: &EvidenceClaims,
        request: &RequestBinding,
    ) -> Result<(), AuthorizationDenial> {
        if self.denied.contains(request.scope.operation.name.as_str()) {
            Err(AuthorizationDenial::Forbidden)
        } else {
            Ok(())
        }
    }
}
