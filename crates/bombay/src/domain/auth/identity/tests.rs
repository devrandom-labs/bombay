use core::cmp::Ordering;
use std::error::Error;

use cesr::core::matter::MatterPart;
use cesr::core::matter::builder::MatterBuilder;
use cesr::core::matter::code::{CesrCode, DigestCode, SeedCode, VerKeyCode};
use cesr::core::matter::error::{MatterBuildError, ParsingError, ValidationError};
use cesr::core::matter::matter::Matter;
use keri_events::{BasicPrefix, Identifier, Said};

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::Arc;

use super::super::{
    AdvertisedProtocol, AdvertisementEndpoint, AdvertisementLimits, AdvertisementRouteInput,
    AdvertisementVersion, AdvertisementWithdrawal, DelegationChain, DelegationGrant,
    DelegationLimits, DiscoveryEpoch, EvidenceIssuer, ForwardingRefusal, ForwardingSupport,
    GrantId, GrantParent, NodeAdvertisement, NodeAdvertisementInput, TopicContract, TopicName,
    TopicPublicationBinding, TopicPublisherId,
};
use super::{
    ActorHost, ActorName, AuthorityTime, AuthorizationDenial, AuthorizationRefusal, CallerSession,
    DeploymentId, EvidenceClaims, EvidenceOriginError, IdentifierError, IdentityAssurance,
    IdentityNameError, InvalidEvidence, NodeAid, Operation, OperationName, OperationPermission,
    PrincipalAid, ProofEvidence, ProofPurpose, ProofSubject, ProtocolName, RequestBinding,
    RequestScope, RuntimeSessionId, ScopedActorId, TenantId, VerificationEpoch,
    VerificationFailure, validate_material,
};

fn binding() -> RequestBinding {
    RequestBinding {
        caller: CallerSession {
            principal: "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                .parse::<PrincipalAid>()
                .unwrap(),
            runtime: RuntimeSessionId::try_from(Box::from("caller-runtime")).unwrap(),
        },
        deployment: DeploymentId::try_from(Box::from("private-deployment")).unwrap(),
        scope: RequestScope {
            tenant: TenantId::try_from(Box::from("private-tenant")).unwrap(),
            actor: ScopedActorId {
                controller: "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                    .parse::<PrincipalAid>()
                    .unwrap(),
                name: ActorName::try_from(Box::from("private-actor")).unwrap(),
            },
            protocol: ProtocolName::try_from(Box::from("counter")).unwrap(),
            operation: Operation {
                name: OperationName::try_from(Box::from("read")).unwrap(),
                permission: OperationPermission::Send,
            },
        },
        target: ActorHost {
            node: "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                .parse::<NodeAid>()
                .unwrap(),
            runtime: RuntimeSessionId::try_from(Box::from("host-runtime")).unwrap(),
            generation: 9,
        },
        sequence: 52,
        grant_issuer: "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse::<PrincipalAid>()
            .unwrap(),
        authority_revision: 12,
        forwarding: None,
    }
}

#[test]
fn names_preserve_bytes_and_apply_the_bound_to_utf8_bytes() {
    let bound = "é".repeat(128);
    let exact = ActorName::try_from(bound.clone().into_boxed_str()).unwrap();
    assert_eq!(exact.as_str(), bound);
    assert_eq!(
        ActorName::try_from(Box::from("")),
        Err(IdentityNameError::Empty)
    );
    assert_eq!(
        ActorName::try_from((bound + "x").into_boxed_str()),
        Err(IdentityNameError::TooLong)
    );
    assert_eq!(
        TenantId::try_from(Box::from("ab\u{0085}cd")),
        Err(IdentityNameError::ControlCharacter)
    );
}

#[test]
fn opaque_names_compare_by_the_original_text() {
    let original = ActorName::try_from(Box::from("é")).unwrap();
    let same = ActorName::try_from(Box::from("é")).unwrap();
    let different = ActorName::try_from(Box::from("e\u{0301}")).unwrap();
    assert_eq!(original, same);
    assert_ne!(original, different);
}

#[test]
fn evidence_retains_purpose_exact_claims_and_its_receiving_identity() {
    let binding = binding();
    let grant = DelegationGrant {
        id: "EHJvb3QtZ3JhbnQAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse::<GrantId>()
            .unwrap(),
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
        (
            ProofEvidence::Request {
                binding: binding.clone(),
                delegation: chain,
            },
            ProofPurpose::Request,
        ),
        (
            ProofEvidence::Forward(binding.clone()),
            ProofPurpose::Forward,
        ),
        (ProofEvidence::Reply(binding.clone()), ProofPurpose::Reply),
        (ProofEvidence::Denial(binding.clone()), ProofPurpose::Denial),
    ] {
        let claims = Arc::new(EvidenceClaims {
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
        assert_eq!(receipt.request_binding(), Some(&binding));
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
    assert_eq!(
        format!(
            "{:?}",
            AuthorizationRefusal::<String>::Forwarding(ForwardingRefusal::PolicyDenied)
        ),
        "Forwarding(PolicyDenied)"
    );
}

fn material<Code: CesrCode>(code: Code, raw: Vec<u8>) -> Matter<'static, Code> {
    MatterBuilder::new()
        .with_code(code)
        .with_raw(raw)
        .unwrap()
        .build()
        .unwrap()
}

#[test]
fn identifiers_round_trip_owned_keri_values_and_canonical_text() {
    let basic = material(VerKeyCode::Ed25519, vec![1; 32]);
    let digest = material(DigestCode::Blake3_512, vec![2; 64]);
    let grant = GrantId::try_from(Said::from_matter(digest.clone())).unwrap();
    assert_eq!(grant.to_qb64(), digest.to_qb64());
    assert_eq!(grant.to_qb64().parse::<GrantId>(), Ok(grant.clone()));
    assert_eq!(grant.as_ref().as_matter(), &digest);
    assert_eq!(
        basic.to_qb64().parse::<GrantId>(),
        Err(IdentifierError::Cesr(
            ValidationError::UnknownMatterCode("D".into()).into()
        ))
    );

    for (value, text) in [
        (
            Identifier::Basic(BasicPrefix::from_matter(basic.clone())),
            basic.to_qb64(),
        ),
        (
            Identifier::SelfAddressing(Said::from_matter(digest.clone())),
            digest.to_qb64(),
        ),
    ] {
        let principal = PrincipalAid::try_from(value.clone()).unwrap();
        let node = NodeAid::try_from(value.clone()).unwrap();
        assert_eq!(principal.as_ref(), &value);
        assert_eq!(node.as_ref(), &value);
        assert_eq!(principal.to_qb64(), text);
        assert_eq!(node.to_qb64(), text);
        assert_eq!(text.parse::<PrincipalAid>(), Ok(principal));
        assert_eq!(text.parse::<NodeAid>(), Ok(node));
    }
}

#[test]
fn identifier_text_requires_exactly_one_bounded_frame() {
    let text = material(VerKeyCode::Ed25519, vec![0; 32]).to_qb64();
    let expected = text.len();
    for input in [
        format!("{text}suffix"),
        text[..expected - 1].to_owned(),
        format!("{text}{}", "A".repeat(256 - expected)),
    ] {
        assert_eq!(
            input.parse::<PrincipalAid>(),
            Err(IdentifierError::Length {
                expected,
                actual: input.len()
            })
        );
    }

    assert_eq!(
        format!("{text}{}", "A".repeat(257 - expected)).parse::<NodeAid>(),
        Err(IdentifierError::TooLong)
    );
}

#[test]
fn identifier_text_preserves_cesr_refusals() {
    let wrong_code = material(SeedCode::Ed25519Seed, vec![0; 32]).to_qb64();
    let damaged = format!("D!{}", "A".repeat(42));
    let noncanonical = format!("DQ{}", "A".repeat(42));
    let damaged_cause = MatterBuilder::new()
        .from_qualified_base64(damaged.as_bytes())
        .unwrap_err();
    for (input, expected) in [
        ("", ParsingError::EmptyStream.into()),
        (
            &wrong_code,
            ValidationError::UnknownMatterCode("A".into()).into(),
        ),
        (&damaged, damaged_cause),
        (
            &noncanonical,
            ValidationError::NonCanonicalEncoding(MatterPart::PadBits).into(),
        ),
    ] {
        let error = input.parse::<PrincipalAid>().unwrap_err();
        assert_eq!(error, IdentifierError::Cesr(expected));
        let IdentifierError::Cesr(cause) = &error else {
            panic!("expected the original CESR error, got {error:?}");
        };
        assert_eq!(
            error
                .source()
                .and_then(|source| source.downcast_ref::<MatterBuildError>()),
            Some(cause)
        );
        assert_eq!(
            error.to_string(),
            "identifier contains invalid CESR material"
        );
    }
}

#[test]
fn identifier_length_errors_format_only_the_lengths() {
    let over_limit = IdentifierError::TooLong;
    assert_eq!(over_limit.to_string(), "identifier exceeds its byte limit");
    assert!(over_limit.source().is_none());
    let frame = IdentifierError::Length {
        expected: 44,
        actual: 45,
    };
    assert_eq!(frame.to_string(), "identifier frame needs 44 bytes, got 45");
    assert!(frame.source().is_none());
}

#[test]
fn identifier_sizes_reject_an_unexpected_soft_field() {
    assert_eq!(
        validate_material(&VerKeyCode::Ed25519, 32, 1),
        Err(ValidationError::IncorrectSoftLength {
            code: "D".into(),
            expected: 0,
            found: 1,
        })
    );
}

#[test]
fn both_construction_paths_reject_shortened_cesr_material() {
    let padded_key = format!("D{}=", "A".repeat(42));
    let padded_digest = format!("E{}=", "A".repeat(42));
    let key = MatterBuilder::new()
        .from_qualified_base64(padded_key.as_bytes())
        .unwrap()
        .narrow::<VerKeyCode>()
        .unwrap();
    let digest = MatterBuilder::new()
        .from_qualified_base64(padded_digest.as_bytes())
        .unwrap()
        .narrow::<DigestCode>()
        .unwrap();
    let basic = Identifier::Basic(BasicPrefix::from_matter(key.into_static()));
    let said = Said::from_matter(digest.into_static());
    let key_error = || ValidationError::IncorrectRawSize {
        code: "D".into(),
        expected: 32,
        found: 31,
    };
    let digest_error = || ValidationError::IncorrectRawSize {
        code: "E".into(),
        expected: 32,
        found: 31,
    };

    assert_eq!(PrincipalAid::try_from(basic.clone()), Err(key_error()));
    assert_eq!(NodeAid::try_from(basic), Err(key_error()));
    assert_eq!(GrantId::try_from(said.clone()), Err(digest_error()));
    assert_eq!(
        NodeAid::try_from(Identifier::SelfAddressing(said)),
        Err(digest_error())
    );
    assert_eq!(
        padded_key.parse::<PrincipalAid>(),
        Err(IdentifierError::Cesr(key_error().into()))
    );
    assert_eq!(
        padded_key.parse::<NodeAid>(),
        Err(IdentifierError::Cesr(key_error().into()))
    );
    assert_eq!(
        padded_digest.parse::<GrantId>(),
        Err(IdentifierError::Cesr(digest_error().into()))
    );
}

fn assert_distinct_keys<Key: core::fmt::Debug + Ord>(first: Key, second: Key) {
    assert_ne!(first, second);
    let order = first.cmp(&second);
    assert_ne!(order, Ordering::Equal);
    assert_eq!(first.cmp(&first), Ordering::Equal);
    assert_eq!(first.partial_cmp(&second), Some(order));
    assert_eq!(second.partial_cmp(&first), Some(order.reverse()));
    let map = BTreeMap::from([(first, 1), (second, 2)]);
    assert_eq!(map.len(), 2);
}

#[test]
fn principal_order_distinguishes_cesr_codes_and_payloads() {
    let basic = |code, octet| {
        PrincipalAid::try_from(Identifier::Basic(BasicPrefix::from_matter(material(
            code,
            vec![octet; 32],
        ))))
        .unwrap()
    };
    let digest = |code| {
        PrincipalAid::try_from(Identifier::SelfAddressing(Said::from_matter(material(
            code,
            vec![1; 32],
        ))))
        .unwrap()
    };

    assert_distinct_keys(
        basic(VerKeyCode::Ed25519, 1),
        basic(VerKeyCode::Ed25519N, 1),
    );
    assert_distinct_keys(
        basic(VerKeyCode::Ed25519, 1),
        digest(DigestCode::Blake3_256),
    );
    assert_distinct_keys(digest(DigestCode::Blake3_256), digest(DigestCode::SHA2_256));
    assert_distinct_keys(basic(VerKeyCode::Ed25519, 1), basic(VerKeyCode::Ed25519, 2));
}

#[test]
fn node_order_distinguishes_cesr_codes_and_payloads() {
    let basic = |code, octet| {
        NodeAid::try_from(Identifier::Basic(BasicPrefix::from_matter(material(
            code,
            vec![octet; 32],
        ))))
        .unwrap()
    };
    let digest = |code| {
        NodeAid::try_from(Identifier::SelfAddressing(Said::from_matter(material(
            code,
            vec![1; 32],
        ))))
        .unwrap()
    };

    assert_distinct_keys(
        basic(VerKeyCode::Ed25519, 1),
        basic(VerKeyCode::Ed25519N, 1),
    );
    assert_distinct_keys(
        basic(VerKeyCode::Ed25519, 1),
        digest(DigestCode::Blake3_256),
    );
    assert_distinct_keys(digest(DigestCode::Blake3_256), digest(DigestCode::SHA2_256));
    assert_distinct_keys(basic(VerKeyCode::Ed25519, 1), basic(VerKeyCode::Ed25519, 2));
}

#[test]
fn grant_order_distinguishes_cesr_codes_and_payloads() {
    let grant = |code, octet| {
        GrantId::try_from(Said::from_matter(material(code, vec![octet; 32]))).unwrap()
    };
    assert_distinct_keys(
        grant(DigestCode::Blake3_256, 1),
        grant(DigestCode::SHA2_256, 1),
    );
    assert_distinct_keys(
        grant(DigestCode::Blake3_256, 1),
        grant(DigestCode::Blake3_256, 2),
    );
}

#[test]
fn principal_and_node_aids_implement_display_try_from_and_reject_zenoh_delimiters() {
    let basic = material(VerKeyCode::Ed25519, vec![7; 32]).to_qb64();
    let digest = material(DigestCode::Blake3_256, vec![9; 32]).to_qb64();
    for text in [&basic, &digest] {
        let principal = PrincipalAid::try_from(text.as_str()).unwrap();
        let node = NodeAid::try_from(text.as_str()).unwrap();
        assert_eq!(principal.to_string(), *text);
        assert_eq!(node.to_string(), *text);
        assert_eq!(principal, text.parse::<PrincipalAid>().unwrap());
        assert_eq!(node, text.parse::<NodeAid>().unwrap());
        assert!(!text.contains(['/', '*', '$', '?', '#', '@', ' ', '\t', '\n', '\0']));
    }

    let valid_prefix = &basic[..basic.len() - 1];
    for forbidden in ['/', '*', '$', '?', '#', '@', ' ', '\t', '\n', '\r', '\0'] {
        let injected_tail = format!("{valid_prefix}{forbidden}");
        let injected_mid = format!("{}A{forbidden}{}", &basic[..10], &basic[12..]);
        let suffixed = format!("{basic}{forbidden}tail");
        for bad in [&injected_tail, &injected_mid, &suffixed] {
            assert!(
                PrincipalAid::try_from(bad.as_str()).is_err(),
                "principal accepted forbidden char {forbidden:?} in {bad:?}"
            );
            assert!(
                NodeAid::try_from(bad.as_str()).is_err(),
                "node accepted forbidden char {forbidden:?} in {bad:?}"
            );
            assert!(bad.parse::<PrincipalAid>().is_err());
            assert!(bad.parse::<NodeAid>().is_err());
        }
    }
}

#[test]
fn discovery_advertisement_claims_and_receipt_preserve_purpose_and_subject() {
    let deployment = DeploymentId::try_from(Box::from("disc-deployment")).unwrap();
    let tenant = TenantId::try_from(Box::from("disc-tenant")).unwrap();
    let node: NodeAid = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse()
        .unwrap();
    let runtime = RuntimeSessionId::try_from(Box::from("host-rt-1")).unwrap();
    let advertisement = NodeAdvertisement::new(
        NodeAdvertisementInput {
            deployment: deployment.clone(),
            tenant,
            node,
            runtime,
            version: AdvertisementVersion {
                epoch: DiscoveryEpoch::Volatile,
                sequence: 0,
            },
            wire_version: core::num::NonZeroU64::MIN,
            route: AdvertisementRouteInput::Direct {
                endpoints: vec![
                    AdvertisementEndpoint::try_from("bombay/v1/disc-deployment/node").unwrap(),
                ],
                protocols: vec![AdvertisedProtocol {
                    protocol: ProtocolName::try_from(Box::from("Counter")).unwrap(),
                    schema_version: core::num::NonZeroU64::MIN,
                }],
                forwarding: ForwardingSupport::Disabled,
            },
            ttl_millis: core::num::NonZeroU64::new(30_000).unwrap(),
            expires_at: AuthorityTime(500),
        },
        AdvertisementLimits::standard(),
    )
    .unwrap();

    let issuer = EvidenceIssuer::new(IdentityAssurance::Cryptographic);
    let claims = Arc::new(EvidenceClaims {
        epoch: VerificationEpoch(3),
        expires_at: AuthorityTime(500),
        proof: ProofEvidence::NodeAdvertisement(advertisement.clone()),
    });
    assert_eq!(claims.purpose(), ProofPurpose::NodeAdvertisement);
    assert_eq!(claims.deployment(), &deployment);
    assert_eq!(
        claims.subject(),
        ProofSubject::NodeAdvertisement(&advertisement)
    );
    assert_eq!(claims.request_binding(), None);
    assert_eq!(claims.advertisement(), Some(&advertisement));
    assert_eq!(claims.withdrawal(), None);

    let receipt = issuer.issue(claims);
    assert_eq!(receipt.purpose(), ProofPurpose::NodeAdvertisement);
    assert_eq!(receipt.request_binding(), None);
    assert_eq!(receipt.advertisement(), Some(&advertisement));
    assert_eq!(receipt.withdrawal(), None);
    assert_eq!(
        receipt.subject(),
        ProofSubject::NodeAdvertisement(&advertisement)
    );
}

#[test]
fn discovery_withdrawal_claims_and_receipt_preserve_purpose_and_subject() {
    let deployment = DeploymentId::try_from(Box::from("disc-deployment")).unwrap();
    let withdrawal = AdvertisementWithdrawal {
        deployment: deployment.clone(),
        tenant: TenantId::try_from(Box::from("disc-tenant")).unwrap(),
        node: "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .unwrap(),
        runtime: RuntimeSessionId::try_from(Box::from("host-rt-1")).unwrap(),
        version: AdvertisementVersion {
            epoch: DiscoveryEpoch::Volatile,
            sequence: 1,
        },
        expires_at: AuthorityTime(500),
    };

    let issuer = EvidenceIssuer::new(IdentityAssurance::Cryptographic);
    let claims = Arc::new(EvidenceClaims {
        epoch: VerificationEpoch(3),
        expires_at: AuthorityTime(500),
        proof: ProofEvidence::AdvertisementWithdrawal(withdrawal.clone()),
    });
    assert_eq!(claims.purpose(), ProofPurpose::AdvertisementWithdrawal);
    assert_eq!(claims.deployment(), &deployment);
    assert_eq!(
        claims.subject(),
        ProofSubject::AdvertisementWithdrawal(&withdrawal)
    );
    assert_eq!(claims.request_binding(), None);
    assert_eq!(claims.advertisement(), None);
    assert_eq!(claims.withdrawal(), Some(&withdrawal));

    let receipt = issuer.issue(claims);
    assert_eq!(receipt.purpose(), ProofPurpose::AdvertisementWithdrawal);
    assert_eq!(receipt.request_binding(), None);
    assert_eq!(receipt.advertisement(), None);
    assert_eq!(receipt.withdrawal(), Some(&withdrawal));
    assert_eq!(
        receipt.subject(),
        ProofSubject::AdvertisementWithdrawal(&withdrawal)
    );
}

#[test]
fn topic_publication_claims_and_receipt_preserve_purpose_and_subject() {
    let deployment = DeploymentId::try_from(Box::from("topic-deployment")).unwrap();
    let node: NodeAid = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse()
        .unwrap();
    let binding = TopicPublicationBinding {
        deployment: deployment.clone(),
        tenant: TenantId::try_from(Box::from("topic-tenant")).unwrap(),
        topic: TopicName::try_from("events/orders").unwrap(),
        contract: TopicContract::ReplayableHistory,
        schema_version: core::num::NonZeroU64::MIN,
        publisher: TopicPublisherId {
            principal: PrincipalAid::from(node.clone()),
            node: node.clone(),
            runtime: RuntimeSessionId::try_from(Box::from("pub-rt-1")).unwrap(),
            actor: ScopedActorId {
                controller: PrincipalAid::from(node.clone()),
                name: ActorName::try_from(Box::from("OrderPub")).unwrap(),
            },
        },
        epoch: DiscoveryEpoch::Volatile,
        sequence: 7,
        grant_issuer: PrincipalAid::from(node),
        authority_revision: 1,
        expires_at: AuthorityTime(500),
    };

    let issuer = EvidenceIssuer::new(IdentityAssurance::Cryptographic);
    let claims = Arc::new(EvidenceClaims {
        epoch: VerificationEpoch(4),
        expires_at: AuthorityTime(500),
        proof: ProofEvidence::TopicPublication(binding.clone()),
    });
    assert_eq!(claims.purpose(), ProofPurpose::TopicPublication);
    assert_eq!(claims.deployment(), &deployment);
    assert_eq!(claims.subject(), ProofSubject::TopicPublication(&binding));
    assert_eq!(claims.request_binding(), None);
    assert_eq!(claims.advertisement(), None);
    assert_eq!(claims.withdrawal(), None);
    assert_eq!(claims.topic_publication(), Some(&binding));

    let receipt = issuer.issue(claims);
    assert_eq!(receipt.purpose(), ProofPurpose::TopicPublication);
    assert_eq!(receipt.request_binding(), None);
    assert_eq!(receipt.advertisement(), None);
    assert_eq!(receipt.withdrawal(), None);
    assert_eq!(receipt.topic_publication(), Some(&binding));
    assert_eq!(receipt.subject(), ProofSubject::TopicPublication(&binding));
}
