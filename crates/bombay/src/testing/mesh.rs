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
    /// A forwarding proof requires forwarding provenance in the request binding.
    #[error("a forwarding proof requires forwarding provenance")]
    MissingForwarding,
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
    ) -> Result<Box<[u8]>, SimulatedProofError> {
        let signer = match purpose {
            ProofPurpose::Request => binding.caller.principal.to_qb64(),
            ProofPurpose::Forward => binding
                .forwarding
                .as_ref()
                .ok_or(SimulatedProofError::MissingForwarding)?
                .last_hop()
                .gateway
                .to_qb64(),
            ProofPurpose::Reply | ProofPurpose::Denial => binding.target.node.to_qb64(),
        };
        let mut hasher = Sha256::new();
        hasher.update(self.secret.to_be_bytes());
        hasher.update([purpose as u8]);
        update_slice(&mut hasher, signer.as_bytes());
        update_slice(&mut hasher, binding.deployment.as_str().as_bytes());
        update_slice(&mut hasher, binding.caller.principal.to_qb64().as_bytes());
        update_slice(&mut hasher, binding.caller.runtime.as_str().as_bytes());
        update_slice(&mut hasher, binding.scope.tenant.as_str().as_bytes());
        update_slice(
            &mut hasher,
            binding.scope.actor.controller.to_qb64().as_bytes(),
        );
        update_slice(&mut hasher, binding.scope.actor.name.as_str().as_bytes());
        update_slice(&mut hasher, binding.scope.protocol.as_str().as_bytes());
        update_slice(
            &mut hasher,
            binding.scope.operation.name.as_str().as_bytes(),
        );
        update_slice(&mut hasher, binding.target.node.to_qb64().as_bytes());
        update_slice(&mut hasher, binding.target.runtime.as_str().as_bytes());
        update_slice(&mut hasher, binding.grant_issuer.to_qb64().as_bytes());
        hasher.update([binding.scope.operation.permission as u8]);
        hasher.update(binding.target.generation.to_be_bytes());
        hasher.update(binding.sequence.to_be_bytes());
        hasher.update(binding.authority_revision.to_be_bytes());
        match &binding.forwarding {
            None => hasher.update(0_u64.to_be_bytes()),
            Some(provenance) => {
                let hops = provenance.hops();
                let count = u64::try_from(hops.len()).unwrap_or(u64::MAX);
                hasher.update(count.to_be_bytes());
                for hop in hops {
                    update_slice(&mut hasher, hop.gateway.to_qb64().as_bytes());
                    update_slice(&mut hasher, hop.runtime.as_str().as_bytes());
                }
            }
        }
        update_slice(&mut hasher, protected);
        let digest = hasher.finalize();
        Ok(digest
            .iter()
            .fold(String::with_capacity(64), |mut hex, byte| {
                // Writing into a `String` cannot fail.
                let _written = write!(hex, "{byte:02x}");
                hex
            })
            .into_bytes()
            .into_boxed_slice())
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
        let expected = self
            .proof(purpose, &binding, input.protected)
            .map_err(invalid)?;
        if *expected != *input.proof {
            return Err(invalid(SimulatedProofError::Mismatch));
        }
        let proof = match purpose {
            ProofPurpose::Request => ProofEvidence::Request(delegation(&binding).map_err(invalid)?),
            ProofPurpose::Forward => ProofEvidence::Forward,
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

fn update_slice(hasher: &mut Sha256, bytes: &[u8]) {
    let length = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    hasher.update(length.to_be_bytes());
    hasher.update(bytes);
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
        ready(self.proof(
            input.binding.purpose,
            input.binding.request,
            input.protected,
        ))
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ports::identity::{
        ActorHost, ActorName, CallerSession, ForwardingProvenance, Operation, OperationName,
        OperationPermission, ProofBinding, ProtocolName, RequestScope, RuntimeSessionId,
        ScopedActorId,
    };
    use crate::remote::CredentialSource;

    const CALLER_AID: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const HOST_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const GATEWAY_AID: &str = "EGdhdGV3YXktMQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const OTHER_GATEWAY_AID: &str = "EGdhdGV3YXktMgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    fn sample_identity() -> SimulatedMeshIdentity {
        let network = Network::peer(None, None, CredentialSource::Base64(Box::from("")));
        SimulatedMeshIdentity::new(
            HOST_AID.parse().expect("valid host AID"),
            DeploymentId::try_from(Box::from("mesh-test")).expect("valid deployment"),
            network,
            0x5eed,
        )
    }

    fn sample_binding(sequence: u64, forwarding: Option<ForwardingProvenance>) -> RequestBinding {
        let host: NodeAid = HOST_AID.parse().expect("valid host AID");
        RequestBinding {
            caller: CallerSession {
                principal: CALLER_AID.parse().expect("valid caller AID"),
                runtime: RuntimeSessionId::try_from(Box::from("caller-rt"))
                    .expect("valid caller runtime"),
            },
            deployment: DeploymentId::try_from(Box::from("mesh-test")).expect("valid deployment"),
            scope: RequestScope {
                tenant: TenantId::default(),
                actor: ScopedActorId {
                    controller: PrincipalAid::from(host.clone()),
                    name: ActorName::try_from(Box::from("Counter")).expect("valid actor"),
                },
                protocol: ProtocolName::try_from(Box::from("Counter")).expect("valid protocol"),
                operation: Operation {
                    name: OperationName::try_from(Box::from("stop")).expect("valid operation"),
                    permission: OperationPermission::Stop,
                },
            },
            target: ActorHost {
                node: host,
                runtime: RuntimeSessionId::try_from(Box::from("host-rt"))
                    .expect("valid host runtime"),
                generation: 0,
            },
            sequence,
            grant_issuer: CALLER_AID.parse().expect("valid issuer AID"),
            authority_revision: 1,
            forwarding,
        }
    }

    #[test]
    fn denial_proofs_bind_sequence_and_forwarding_provenance_injectively() {
        let identity = sample_identity();
        let bytes = AuthorizationDenial::Forbidden.protected_bytes();
        let seq_zero = sample_binding(0, None);
        let seq_one = sample_binding(1, None);
        let forwarded_one = sample_binding(
            0,
            Some(ForwardingProvenance::single_hop(
                GATEWAY_AID.parse().expect("valid gateway AID"),
                RuntimeSessionId::try_from(Box::from("gw-1")).expect("valid gateway runtime"),
            )),
        );
        let forwarded_two = sample_binding(
            0,
            Some(ForwardingProvenance::single_hop(
                OTHER_GATEWAY_AID.parse().expect("valid gateway AID"),
                RuntimeSessionId::try_from(Box::from("gw-2")).expect("valid gateway runtime"),
            )),
        );

        let p0 = identity
            .proof(ProofPurpose::Denial, &seq_zero, bytes)
            .expect("denial proof for seq 0");
        let p1 = identity
            .proof(ProofPurpose::Denial, &seq_one, bytes)
            .expect("denial proof for seq 1");
        let pf1 = identity
            .proof(ProofPurpose::Denial, &forwarded_one, bytes)
            .expect("denial proof for gw 1");
        let pf2 = identity
            .proof(ProofPurpose::Denial, &forwarded_two, bytes)
            .expect("denial proof for gw 2");

        assert_ne!(p0, p1);
        assert_ne!(p0, pf1);
        assert_ne!(pf1, pf2);

        // Replaying seq=0 denial proof onto seq=1 fails verification.
        let replayed = identity.check(VerificationInput {
            protected: bytes,
            proof: &p0,
            context: VerificationContext::Expected(ProofBinding {
                purpose: ProofPurpose::Denial,
                request: &seq_one,
            }),
        });
        assert!(matches!(
            replayed,
            Err(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
                SimulatedProofError::Mismatch
            ))))
        ));
    }

    #[test]
    fn forward_proof_requires_provenance_and_verifies_as_forward_evidence() {
        let identity = sample_identity();
        let direct = sample_binding(0, None);
        let missing = identity.proof(ProofPurpose::Forward, &direct, b"attestation");
        assert!(matches!(
            missing,
            Err(SimulatedProofError::MissingForwarding)
        ));
        let missing_check = identity.check(VerificationInput {
            protected: b"attestation",
            proof: b"any",
            context: VerificationContext::Expected(ProofBinding {
                purpose: ProofPurpose::Forward,
                request: &direct,
            }),
        });
        assert!(matches!(
            missing_check,
            Err(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
                SimulatedProofError::MissingForwarding
            ))))
        ));

        let forwarded = sample_binding(
            0,
            Some(ForwardingProvenance::single_hop(
                GATEWAY_AID.parse().expect("valid gateway AID"),
                RuntimeSessionId::try_from(Box::from("gw-1")).expect("valid gateway runtime"),
            )),
        );
        let proof = identity
            .proof(ProofPurpose::Forward, &forwarded, b"attestation")
            .expect("forward proof succeeds with provenance");
        let claims = identity
            .check(VerificationInput {
                protected: b"attestation",
                proof: &proof,
                context: VerificationContext::Expected(ProofBinding {
                    purpose: ProofPurpose::Forward,
                    request: &forwarded,
                }),
            })
            .expect("forward proof verifies");
        assert!(matches!(claims.proof, ProofEvidence::Forward));
        assert_eq!(claims.binding, forwarded);
    }
}
