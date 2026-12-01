use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;

use super::super::{
    DelegationChain, DelegationGrant, DelegationLimits, EvidenceIssuer, GrantId, GrantParent,
};
use super::{
    ActorHost, ActorName, AuthorityTime, AuthorizationDenial, AuthorizationRefusal, CallerSession,
    DeploymentId, EvidenceClaims, EvidenceOriginError, IdentityAssurance, IdentityNameError,
    InvalidEvidence, NodeAid, Operation, OperationName, OperationPermission, PrincipalAid,
    ProofEvidence, ProofPurpose, ProtocolName, RequestBinding, RequestScope, RuntimeSessionId,
    ScopedActorId, TenantId, VerificationEpoch, VerificationFailure,
};

fn binding() -> RequestBinding {
    RequestBinding {
        caller: CallerSession {
            principal: PrincipalAid::try_from(Box::from("caller")).unwrap(),
            runtime: RuntimeSessionId::try_from(Box::from("caller-runtime")).unwrap(),
        },
        deployment: DeploymentId::try_from(Box::from("private-deployment")).unwrap(),
        scope: RequestScope {
            tenant: TenantId::try_from(Box::from("private-tenant")).unwrap(),
            actor: ScopedActorId {
                controller: PrincipalAid::try_from(Box::from("controller")).unwrap(),
                name: ActorName::try_from(Box::from("private-actor")).unwrap(),
            },
            protocol: ProtocolName::try_from(Box::from("counter")).unwrap(),
            operation: Operation {
                name: OperationName::try_from(Box::from("read")).unwrap(),
                permission: OperationPermission::Send,
            },
        },
        target: ActorHost {
            node: NodeAid::try_from(Box::from("host")).unwrap(),
            runtime: RuntimeSessionId::try_from(Box::from("host-runtime")).unwrap(),
            generation: 9,
        },
        sequence: 52,
        grant_issuer: PrincipalAid::try_from(Box::from("controller")).unwrap(),
        authority_revision: 12,
    }
}

#[test]
fn names_preserve_bytes_and_apply_the_bound_to_utf8_bytes() {
    let bound = "é".repeat(128);
    let exact = PrincipalAid::try_from(bound.clone().into_boxed_str()).unwrap();
    assert_eq!(exact.as_str(), bound);
    assert_eq!(
        PrincipalAid::try_from(Box::from("")),
        Err(IdentityNameError::Empty)
    );
    assert_eq!(
        PrincipalAid::try_from((bound + "x").into_boxed_str()),
        Err(IdentityNameError::TooLong)
    );
    assert_eq!(
        NodeAid::try_from(Box::from("ab\u{0085}cd")),
        Err(IdentityNameError::ControlCharacter)
    );
}

#[test]
fn opaque_names_compare_by_the_original_text() {
    let original = PrincipalAid::try_from(Box::from("é")).unwrap();
    let same = PrincipalAid::try_from(Box::from("é")).unwrap();
    let different = PrincipalAid::try_from(Box::from("e\u{0301}")).unwrap();
    assert_eq!(original, same);
    assert_ne!(original, different);
}

#[test]
fn evidence_retains_purpose_exact_claims_and_its_receiving_identity() {
    let binding = binding();
    let grant = DelegationGrant {
        id: GrantId::try_from(Box::from("root-grant")).unwrap(),
        deployment: binding.deployment.clone(),
        parent: GrantParent::Root,
        issuer: binding.grant_issuer.clone(),
        subject: binding.caller.principal.clone(),
        issuer_revision: binding.authority_revision,
        expires_at: AuthorityTime(9),
        scopes: BTreeSet::from([binding.scope.clone()]),
    };
    let limits = DelegationLimits {
        depth: NonZeroUsize::MIN,
        scopes_per_grant: NonZeroUsize::MIN,
    };
    let chain = DelegationChain::new(vec![grant], limits).unwrap();
    let issuer = EvidenceIssuer::new(IdentityAssurance::Cryptographic);
    let foreign = EvidenceIssuer::new(IdentityAssurance::Cryptographic);
    let test_issuer = EvidenceIssuer::new(IdentityAssurance::SimulatedTestOnly);
    for (proof, purpose) in [
        (ProofEvidence::Request(chain), ProofPurpose::Request),
        (ProofEvidence::Reply, ProofPurpose::Reply),
        (ProofEvidence::Denial, ProofPurpose::Denial),
    ] {
        let claims = Arc::new(EvidenceClaims {
            binding: binding.clone(),
            epoch: VerificationEpoch(7),
            expires_at: AuthorityTime(9),
            proof,
        });
        let receipt = issuer.issue(Arc::clone(&claims));
        assert_eq!(issuer.recognize(&receipt), Ok(()));
        assert_eq!(
            foreign.recognize(&receipt),
            Err(EvidenceOriginError::ForeignIssuer)
        );
        assert_eq!(receipt.assurance(), IdentityAssurance::Cryptographic);
        assert_eq!(
            test_issuer.issue(Arc::clone(&claims)).assurance(),
            IdentityAssurance::SimulatedTestOnly
        );
        assert_eq!(receipt.purpose(), purpose);
        assert!(std::ptr::eq(receipt.binding(), &raw const claims.binding));
        assert!(std::ptr::eq(receipt.proof(), &raw const claims.proof));
        assert_eq!(receipt.epoch(), VerificationEpoch(7));
        assert_eq!(receipt.expires_at(), AuthorityTime(9));
        assert_eq!(format!("{receipt:?}"), "VerifiedEvidence { .. }");
    }
}

#[test]
fn public_denial_formats_only_the_bounded_code() {
    assert_eq!(AuthorizationDenial::Forbidden.to_string(), "forbidden");
    assert_eq!(format!("{:?}", AuthorizationDenial::Forbidden), "Forbidden");
}

#[test]
fn verification_diagnostics_redact_provider_causes_and_keep_the_originals() {
    let private = "private-provider-marker";
    for (failure, expected) in [
        (
            VerificationFailure::Invalid(InvalidEvidence::Proof(Some(private.to_owned()))),
            r#"Invalid(Proof(Some("<redacted>")))"#,
        ),
        (
            VerificationFailure::Stale(Some(private.to_owned())),
            r#"Stale(Some("<redacted>"))"#,
        ),
        (
            VerificationFailure::Unavailable(Some(private.to_owned())),
            r#"Unavailable(Some("<redacted>"))"#,
        ),
    ] {
        assert_eq!(format!("{failure:?}"), expected);
        let cause = match failure {
            VerificationFailure::Invalid(InvalidEvidence::Proof(cause))
            | VerificationFailure::Stale(cause)
            | VerificationFailure::Unavailable(cause) => cause,
            VerificationFailure::Invalid(unexpected) => {
                panic!("unexpected verification failure {unexpected:?}")
            }
        };
        assert_eq!(cause.as_deref(), Some(private));
    }
}

#[test]
fn authorization_diagnostics_redact_policy_causes_and_keep_the_original() {
    let private = "private-policy-marker".to_owned();
    let refusal = AuthorizationRefusal::Unavailable(Some(private));
    assert_eq!(format!("{refusal:?}"), r#"Unavailable(Some("<redacted>"))"#);
    let AuthorizationRefusal::Unavailable(Some(cause)) = refusal else {
        panic!("expected the original typed policy cause");
    };
    assert_eq!(cause, "private-policy-marker");
}
