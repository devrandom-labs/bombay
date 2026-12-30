//! What a transport binding must state before the link it belongs to is accepted.

use core::num::NonZeroUsize;

use bombay_domain_auth::{
    AuthorityFloor, AuthorityRevision, BindingScope, DeploymentId, LinkExpectation,
    LinkObservation, MAX_CLOCK_LEAD_MILLIS, MAX_TRANSPORT_BINDING_BYTES, MeshAdmissionGrant,
    NodeAid, PrincipalAid, RevocationFloors, RevocationView, RuntimeSessionId,
    TransportBindingCodecError, TransportBindingProof, TransportBindingRefusal, tls_spki_digest,
};
use bytes::Bytes;

const NODE: &str = "EBfdlu8R27Fbx-ehrqwImnK-8Cm79sqbAQ4MmvEAYqao";
const OTHER: &str = "EKYLUMmNPZeEs77Zvclf0bSN5IN-mLfLpx2ySb-HDlk4";
const ISSUER: &str = "EA4SFtMfn4ZoWCKJQVJMeIWWmvGHJoz1Lwe0gHyHOJ8G";
const SPKI: &[u8] = b"the DER of a subject public key";
const NOW: u64 = 1_000_000;

fn node(aid: &str) -> NodeAid {
    aid.parse().expect("a KERI identifier")
}

fn issuer() -> PrincipalAid {
    ISSUER.parse().expect("a KERI identifier")
}

fn deployment(name: &str) -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from(name)).expect("a deployment name")
}

fn proof(scope: BindingScope) -> TransportBindingProof {
    TransportBindingProof {
        node_aid: node(NODE),
        deployment: deployment("orders"),
        runtime_id: RuntimeSessionId::try_from(Box::<str>::from("runtime-1"))
            .expect("a runtime name"),
        tls_spki_blake3: tls_spki_digest(SPKI),
        issued_at_ms: NOW,
        expires_at_ms: NOW + 1,
        scope,
        key_events: Some(Bytes::from_static(b"key events")),
        admission_grant: Some(Bytes::from_static(b"grant")),
        signature: Bytes::from_static(b"signature"),
    }
}

fn grant() -> MeshAdmissionGrant {
    MeshAdmissionGrant {
        issuer: issuer(),
        holder: node(NODE),
        deployment: deployment("orders"),
        scope: BindingScope::ClusterMember,
        expires_at_ms: NOW + 1,
        key_events: None,
        signature: Bytes::from_static(b"issuer signature"),
    }
}

fn observed(revocations: &RevocationView) -> LinkObservation<'_> {
    LinkObservation {
        spki_der: SPKI,
        now_ms: NOW,
        revocations,
    }
}

fn check(proof: &TransportBindingProof, now_ms: u64) -> Result<(), TransportBindingRefusal> {
    let revocations = RevocationView::default();
    proof.check(
        LinkExpectation::Cluster {
            deployment: &deployment("orders"),
        },
        LinkObservation {
            now_ms,
            ..observed(&revocations)
        },
    )
}

#[test]
fn a_proof_survives_its_encoding() {
    let original = proof(BindingScope::ClusterRouter);
    let decoded = TransportBindingProof::decode(&original.encode().unwrap()).unwrap();
    assert_eq!(decoded, original);
    let grant = grant();
    assert_eq!(
        MeshAdmissionGrant::decode(&grant.encode().unwrap()).unwrap(),
        grant
    );
}

/// The signature covers every other field, so no stated value can change unnoticed.
#[test]
fn every_field_but_the_signature_is_signed() {
    let original = proof(BindingScope::ClusterMember);
    let signed = original.signed_bytes().unwrap();
    let altered = [
        TransportBindingProof {
            node_aid: node(OTHER),
            ..original.clone()
        },
        TransportBindingProof {
            deployment: deployment("billing"),
            ..original.clone()
        },
        TransportBindingProof {
            runtime_id: RuntimeSessionId::try_from(Box::<str>::from("runtime-2")).unwrap(),
            ..original.clone()
        },
        TransportBindingProof {
            tls_spki_blake3: tls_spki_digest(b"another key"),
            ..original.clone()
        },
        TransportBindingProof {
            issued_at_ms: NOW - 1,
            ..original.clone()
        },
        TransportBindingProof {
            expires_at_ms: NOW + 2,
            ..original.clone()
        },
        TransportBindingProof {
            scope: BindingScope::ClusterRouter,
            ..original.clone()
        },
        TransportBindingProof {
            key_events: None,
            ..original.clone()
        },
        TransportBindingProof {
            admission_grant: None,
            ..original.clone()
        },
    ];
    for changed in altered {
        assert_ne!(changed.signed_bytes().unwrap(), signed, "{changed:?}");
    }
    let resigned = TransportBindingProof {
        signature: Bytes::from_static(b"another signature"),
        ..original
    };
    assert_eq!(resigned.signed_bytes().unwrap(), signed);
}

#[test]
fn a_proof_for_another_tls_key_is_refused() {
    let revocations = RevocationView::default();
    let mut tampered = SPKI.to_vec();
    tampered[0] ^= 1;
    let refusal = proof(BindingScope::ClusterMember).check(
        LinkExpectation::Cluster {
            deployment: &deployment("orders"),
        },
        LinkObservation {
            spki_der: &tampered,
            ..observed(&revocations)
        },
    );
    assert!(matches!(refusal, Err(TransportBindingRefusal::KeyMismatch)));
}

#[test]
fn a_pinned_link_accepts_one_node_in_any_deployment() {
    let revocations = RevocationView::default();
    let proof = TransportBindingProof {
        deployment: deployment("billing"),
        ..proof(BindingScope::ClusterMember)
    };
    proof
        .check(
            LinkExpectation::Pinned { node: &node(NODE) },
            observed(&revocations),
        )
        .unwrap();
    let refusal = proof.check(
        LinkExpectation::Pinned { node: &node(OTHER) },
        observed(&revocations),
    );
    assert!(matches!(
        refusal,
        Err(TransportBindingRefusal::UnexpectedNode { found }) if found == node(NODE)
    ));
}

#[test]
fn a_proof_holds_from_its_issue_until_just_before_its_expiry() {
    let member = proof(BindingScope::ClusterMember);
    check(&member, NOW).unwrap();
    for expired in [NOW + 1, u64::MAX] {
        assert!(matches!(
            check(&member, expired),
            Err(TransportBindingRefusal::Expired)
        ));
    }
    check(&member, NOW - MAX_CLOCK_LEAD_MILLIS).unwrap();
    for early in [NOW - MAX_CLOCK_LEAD_MILLIS - 1, 0] {
        assert!(matches!(
            check(&member, early),
            Err(TransportBindingRefusal::NotYetValid)
        ));
    }
    let endless = TransportBindingProof {
        expires_at_ms: u64::MAX,
        ..member
    };
    check(&endless, u64::MAX - 1).unwrap();
}

/// `padding` bytes of signature give a proof of a chosen encoded size.
fn padded(padding: usize) -> TransportBindingProof {
    TransportBindingProof {
        signature: Bytes::from(vec![7; padding]),
        ..proof(BindingScope::ClusterMember)
    }
}

#[test]
fn at_most_64_kib_are_encoded_or_decoded() {
    let sample = 60_000;
    let overhead = padded(sample).encode().unwrap().len() - sample;
    let largest = padded(MAX_TRANSPORT_BINDING_BYTES - overhead);
    let encoded = largest.encode().unwrap();
    assert_eq!(encoded.len(), 65_536);
    assert_eq!(TransportBindingProof::decode(&encoded).unwrap(), largest);

    let refusal = padded(MAX_TRANSPORT_BINDING_BYTES - overhead + 1).encode();
    assert!(matches!(
        refusal,
        Err(TransportBindingCodecError::TooLarge { actual: 65_537 })
    ));
    // These bytes are no CBOR at all: only a check made before decoding reports the size.
    let garbage = vec![0xff; MAX_TRANSPORT_BINDING_BYTES + 1];
    assert!(matches!(
        TransportBindingProof::decode(&garbage),
        Err(TransportBindingCodecError::TooLarge { actual: 65_537 })
    ));
    assert!(matches!(
        MeshAdmissionGrant::decode(&garbage),
        Err(TransportBindingCodecError::TooLarge { actual: 65_537 })
    ));
    for malformed in [&garbage[..MAX_TRANSPORT_BINDING_BYTES], &[]] {
        assert!(matches!(
            TransportBindingProof::decode(malformed),
            Err(TransportBindingCodecError::Malformed(_))
        ));
    }
}

#[test]
fn only_the_canonical_encoding_is_read() {
    let mut encoded = proof(BindingScope::ClusterMember).encode().unwrap();
    encoded.push(0);
    assert!(matches!(
        TransportBindingProof::decode(&encoded),
        Err(TransportBindingCodecError::NotCanonical)
    ));
}

#[test]
fn a_cluster_link_needs_its_own_deployment_and_a_cluster_scope() {
    let revocations = RevocationView::default();
    let orders = deployment("orders");
    let cluster = LinkExpectation::Cluster {
        deployment: &orders,
    };
    let open = LinkExpectation::ClusterOrFederated {
        deployment: &orders,
    };
    for scope in [BindingScope::ClusterMember, BindingScope::ClusterRouter] {
        let foreign = TransportBindingProof {
            deployment: deployment("billing"),
            ..proof(scope)
        };
        for expected in [cluster, open] {
            proof(scope)
                .check(expected, observed(&revocations))
                .unwrap();
            assert!(matches!(
                foreign.check(expected, observed(&revocations)),
                Err(TransportBindingRefusal::Deployment { found }) if found == deployment("billing")
            ));
        }
    }
    let federated = TransportBindingProof {
        deployment: deployment("billing"),
        ..proof(BindingScope::FederatedPointToPoint)
    };
    federated.check(open, observed(&revocations)).unwrap();
    assert!(matches!(
        federated.check(cluster, observed(&revocations)),
        Err(TransportBindingRefusal::Scope {
            found: BindingScope::FederatedPointToPoint
        })
    ));
}

/// A finite floor asks for a newer revision, which a link does not state.
#[test]
fn only_a_permanent_revocation_refuses_a_link() {
    let mut floors = RevocationFloors::new(NonZeroUsize::new(4).unwrap());
    let revoked = PrincipalAid::from(node(NODE));
    let member = proof(BindingScope::ClusterMember);
    let expected = deployment("orders");
    let expected = LinkExpectation::Cluster {
        deployment: &expected,
    };
    let _raised = floors.raise(
        revoked.clone(),
        AuthorityFloor::AtLeast(AuthorityRevision::new(u64::MAX)),
    );
    member.check(expected, observed(&floors.view())).unwrap();
    let _raised = floors.raise(revoked, AuthorityFloor::Revoked);
    assert!(matches!(
        member.check(expected, observed(&floors.view())),
        Err(TransportBindingRefusal::Revoked { node: found }) if found == node(NODE)
    ));
}

fn admitted_with(
    grant: &MeshAdmissionGrant,
    scope: BindingScope,
    now_ms: u64,
) -> Result<MeshAdmissionGrant, TransportBindingRefusal> {
    TransportBindingProof {
        admission_grant: Some(grant.encode().expect("a small grant").into()),
        ..proof(scope)
    }
    .admission(&issuer(), now_ms)
}

#[test]
fn a_grant_admits_its_holder_until_it_expires() {
    let member = grant();
    assert_eq!(
        admitted_with(&member, BindingScope::ClusterMember, NOW).unwrap(),
        member
    );
    assert!(matches!(
        admitted_with(&member, BindingScope::ClusterMember, NOW + 1),
        Err(TransportBindingRefusal::AdmissionExpired)
    ));
    let without = TransportBindingProof {
        admission_grant: None,
        ..proof(BindingScope::ClusterMember)
    };
    assert!(matches!(
        without.admission(&issuer(), NOW),
        Err(TransportBindingRefusal::MissingAdmission)
    ));
}

#[test]
fn a_grant_covers_one_issuer_holder_deployment_and_scope() {
    let foreign_issuer = MeshAdmissionGrant {
        issuer: OTHER.parse().unwrap(),
        ..grant()
    };
    assert!(matches!(
        admitted_with(&foreign_issuer, BindingScope::ClusterMember, NOW),
        Err(TransportBindingRefusal::AdmissionIssuer { found }) if found == OTHER.parse().unwrap()
    ));
    for foreign in [
        MeshAdmissionGrant {
            holder: node(OTHER),
            ..grant()
        },
        MeshAdmissionGrant {
            deployment: deployment("billing"),
            ..grant()
        },
        MeshAdmissionGrant {
            scope: BindingScope::FederatedPointToPoint,
            ..grant()
        },
    ] {
        assert!(matches!(
            admitted_with(&foreign, BindingScope::ClusterMember, NOW),
            Err(TransportBindingRefusal::AdmissionBinding)
        ));
    }
    assert!(matches!(
        admitted_with(&grant(), BindingScope::ClusterRouter, NOW),
        Err(TransportBindingRefusal::AdmissionBinding)
    ));
    let router = MeshAdmissionGrant {
        scope: BindingScope::ClusterRouter,
        ..grant()
    };
    for covered in [BindingScope::ClusterRouter, BindingScope::ClusterMember] {
        admitted_with(&router, covered, NOW).unwrap();
    }
}

#[test]
fn scope_labels_and_grant_signed_bytes_distinguish_protected_fields() {
    assert_eq!(BindingScope::ClusterMember.to_string(), "cluster member");
    assert_eq!(BindingScope::ClusterRouter.to_string(), "cluster router");
    assert_eq!(BindingScope::FederatedPointToPoint.to_string(), "federated");

    let base = grant();
    let base_signed = base.signed_bytes().unwrap();
    assert!(base_signed.len() > 16);
    let re_signed = MeshAdmissionGrant {
        signature: Bytes::from_static(b"different-signature"),
        ..base.clone()
    };
    assert_eq!(re_signed.signed_bytes().unwrap(), base_signed);
    let altered = MeshAdmissionGrant {
        expires_at_ms: base.expires_at_ms + 1,
        ..base
    };
    assert_ne!(altered.signed_bytes().unwrap(), base_signed);
}
