use super::*;
use crate::ports::identity::{
    ActorHost, ActorName, CallerSession, ForwardingProvenance, Operation, OperationName,
    OperationPermission, ProofSubject, ProtocolName, RequestScope, RuntimeSessionId, ScopedActorId,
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
            runtime: RuntimeSessionId::try_from(Box::from("host-rt")).expect("valid host runtime"),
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
        .proof_subject(ProofSubject::Denial(&seq_zero), bytes)
        .expect("denial proof for seq 0");
    let p1 = identity
        .proof_subject(ProofSubject::Denial(&seq_one), bytes)
        .expect("denial proof for seq 1");
    let pf1 = identity
        .proof_subject(ProofSubject::Denial(&forwarded_one), bytes)
        .expect("denial proof for gw 1");
    let pf2 = identity
        .proof_subject(ProofSubject::Denial(&forwarded_two), bytes)
        .expect("denial proof for gw 2");

    assert_ne!(p0, p1);
    assert_ne!(p0, pf1);
    assert_ne!(pf1, pf2);

    // Replaying seq=0 denial proof onto seq=1 fails verification.
    let replayed = identity.check(VerificationInput {
        protected: bytes,
        proof: &p0,
        context: VerificationContext::Expected(ProofSubject::Denial(&seq_one)),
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
    let missing = identity.proof_subject(ProofSubject::Forward(&direct), b"attestation");
    assert!(matches!(
        missing,
        Err(SimulatedProofError::MissingForwarding)
    ));
    let missing_check = identity.check(VerificationInput {
        protected: b"attestation",
        proof: b"any",
        context: VerificationContext::Expected(ProofSubject::Forward(&direct)),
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
        .proof_subject(ProofSubject::Forward(&forwarded), b"attestation")
        .expect("forward proof succeeds with provenance");
    let claims = identity
        .check(VerificationInput {
            protected: b"attestation",
            proof: &proof,
            context: VerificationContext::Expected(ProofSubject::Forward(&forwarded)),
        })
        .expect("forward proof verifies");
    assert_eq!(claims.proof, ProofEvidence::Forward(forwarded));
}

#[test]
fn discovery_advertisement_proofs_reject_same_secret_foreign_spoofing() {
    let host = sample_identity();
    let foreign_aid: NodeAid = GATEWAY_AID.parse().expect("valid gateway AID");
    let foreign = SimulatedMeshIdentity::new(
        foreign_aid,
        DeploymentId::try_from(Box::from("mesh-test")).expect("valid deployment"),
        Network::peer(None, None, CredentialSource::Base64(Box::from(""))),
        0x5eed,
    );
    let advertisement = crate::ports::identity::NodeAdvertisement::new(
        crate::ports::identity::NodeAdvertisementInput {
            deployment: host.deployment.clone(),
            tenant: host.tenant.clone(),
            node: host.node.clone(),
            runtime: RuntimeSessionId::try_from(Box::from("host-rt")).expect("valid runtime"),
            version: crate::ports::identity::AdvertisementVersion {
                epoch: crate::ports::identity::DiscoveryEpoch::Volatile,
                sequence: 0,
            },
            wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
            route: crate::ports::identity::AdvertisementRouteInput::Direct {
                endpoints: vec![
                    crate::ports::identity::AdvertisementEndpoint::try_from(
                        "bombay/v1/mesh-test/host",
                    )
                    .expect("valid endpoint"),
                ],
                protocols: vec![],
                forwarding: crate::ports::identity::ForwardingSupport::Enabled,
            },
            ttl_millis: core::num::NonZeroU64::new(30_000).expect("positive ttl"),
            expires_at: AuthorityTime(500),
        },
        AdvertisementLimits::standard(),
    )
    .expect("valid advertisement");
    let encoded_adv = discovery::encode_advertisement(&advertisement).expect("encode adv");

    let authentic_proof = host
        .proof_subject(
            ProofSubject::NodeAdvertisement(&advertisement),
            &encoded_adv,
        )
        .expect("host signs own advertisement");
    let verified = host
        .check(VerificationInput {
            protected: &encoded_adv,
            proof: &authentic_proof,
            context: VerificationContext::InboundAdvertisement {
                deployment: &host.deployment,
                expected_node: Some(&host.node),
            },
        })
        .expect("authentic advertisement verifies");
    assert_eq!(verified.advertisement(), Some(&advertisement));
    assert_eq!(verified.expires_at, AuthorityTime(500));

    let spoofed_proof = foreign
        .proof_subject(
            ProofSubject::NodeAdvertisement(&advertisement),
            &encoded_adv,
        )
        .expect("foreign signs with its own node AID");
    assert!(matches!(
        host.check(VerificationInput {
            protected: &encoded_adv,
            proof: &spoofed_proof,
            context: VerificationContext::InboundAdvertisement {
                deployment: &host.deployment,
                expected_node: Some(&host.node),
            },
        }),
        Err(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
            SimulatedProofError::Mismatch
        ))))
    ));
    assert!(matches!(
        host.check(VerificationInput {
            protected: &encoded_adv,
            proof: &authentic_proof,
            context: VerificationContext::InboundAdvertisement {
                deployment: &host.deployment,
                expected_node: Some(&foreign.node),
            },
        }),
        Err(VerificationFailure::Invalid(InvalidEvidence::Binding))
    ));
}

#[test]
fn discovery_withdrawal_proofs_reject_same_secret_foreign_spoofing() {
    let host = sample_identity();
    let foreign_aid: NodeAid = GATEWAY_AID.parse().expect("valid gateway AID");
    let foreign = SimulatedMeshIdentity::new(
        foreign_aid,
        DeploymentId::try_from(Box::from("mesh-test")).expect("valid deployment"),
        Network::peer(None, None, CredentialSource::Base64(Box::from(""))),
        0x5eed,
    );
    let withdrawal = AdvertisementWithdrawal {
        deployment: host.deployment.clone(),
        tenant: host.tenant.clone(),
        node: host.node.clone(),
        runtime: RuntimeSessionId::try_from(Box::from("host-rt")).expect("valid runtime"),
        version: crate::ports::identity::AdvertisementVersion {
            epoch: crate::ports::identity::DiscoveryEpoch::Volatile,
            sequence: 1,
        },
        expires_at: AuthorityTime(500),
    };
    let encoded_wd = discovery::encode_withdrawal(&withdrawal).expect("encode withdrawal");
    let authentic_wd = host
        .proof_subject(
            ProofSubject::AdvertisementWithdrawal(&withdrawal),
            &encoded_wd,
        )
        .expect("host signs own withdrawal");
    let verified_wd = host
        .check(VerificationInput {
            protected: &encoded_wd,
            proof: &authentic_wd,
            context: VerificationContext::InboundWithdrawal {
                deployment: &host.deployment,
                expected_node: Some(&host.node),
            },
        })
        .expect("authentic withdrawal verifies");
    assert_eq!(verified_wd.withdrawal(), Some(&withdrawal));

    let spoofed_wd = foreign
        .proof_subject(
            ProofSubject::AdvertisementWithdrawal(&withdrawal),
            &encoded_wd,
        )
        .expect("foreign signs withdrawal with its own AID");
    assert!(matches!(
        host.check(VerificationInput {
            protected: &encoded_wd,
            proof: &spoofed_wd,
            context: VerificationContext::InboundWithdrawal {
                deployment: &host.deployment,
                expected_node: Some(&host.node),
            },
        }),
        Err(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
            SimulatedProofError::Mismatch
        ))))
    ));
}

fn base_adv_input(host: &SimulatedMeshIdentity) -> crate::ports::identity::NodeAdvertisementInput {
    crate::ports::identity::NodeAdvertisementInput {
        deployment: host.deployment.clone(),
        tenant: host.tenant.clone(),
        node: host.node.clone(),
        runtime: RuntimeSessionId::try_from(Box::from("host-rt")).expect("valid runtime"),
        version: crate::ports::identity::AdvertisementVersion {
            epoch: DiscoveryEpoch::Volatile,
            sequence: 0,
        },
        wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
        route: crate::ports::identity::AdvertisementRouteInput::Direct {
            endpoints: vec![
                crate::ports::identity::AdvertisementEndpoint::try_from("bombay/v1/mesh-test/host")
                    .expect("valid endpoint"),
            ],
            protocols: vec![],
            forwarding: ForwardingSupport::Disabled,
        },
        ttl_millis: core::num::NonZeroU64::new(30_000).expect("nonzero"),
        expires_at: AuthorityTime(500),
    }
}

fn build_adv(
    input: crate::ports::identity::NodeAdvertisementInput,
) -> crate::ports::identity::NodeAdvertisement {
    crate::ports::identity::NodeAdvertisement::new(input, AdvertisementLimits::standard())
        .expect("valid advertisement")
}

#[test]
fn expected_advertisement_proof_binds_all_fields_injectively() {
    let host = sample_identity();
    let original = build_adv(base_adv_input(&host));
    let protected = discovery::encode_advertisement(&original).expect("encode adv");
    let proof = host
        .proof_subject(ProofSubject::NodeAdvertisement(&original), &protected)
        .expect("sign original");

    let exact = host
        .check(VerificationInput {
            protected: &protected,
            proof: &proof,
            context: VerificationContext::Expected(ProofSubject::NodeAdvertisement(&original)),
        })
        .expect("exact expected advertisement verifies");
    assert_eq!(exact.advertisement(), Some(&original));

    let substituted_advs = [
        build_adv(crate::ports::identity::NodeAdvertisementInput {
            version: crate::ports::identity::AdvertisementVersion {
                epoch: DiscoveryEpoch::Fenced(core::num::NonZeroU64::MIN),
                sequence: 0,
            },
            ..base_adv_input(&host)
        }),
        build_adv(crate::ports::identity::NodeAdvertisementInput {
            version: crate::ports::identity::AdvertisementVersion {
                epoch: DiscoveryEpoch::Volatile,
                sequence: 1,
            },
            ..base_adv_input(&host)
        }),
        build_adv(crate::ports::identity::NodeAdvertisementInput {
            wire_version: core::num::NonZeroU64::new(2).expect("nonzero"),
            ..base_adv_input(&host)
        }),
        build_adv(crate::ports::identity::NodeAdvertisementInput {
            route: crate::ports::identity::AdvertisementRouteInput::Direct {
                endpoints: vec![
                    crate::ports::identity::AdvertisementEndpoint::try_from(
                        "bombay/v1/mesh-test/other",
                    )
                    .expect("valid endpoint"),
                ],
                protocols: vec![],
                forwarding: ForwardingSupport::Disabled,
            },
            ..base_adv_input(&host)
        }),
        build_adv(crate::ports::identity::NodeAdvertisementInput {
            route: crate::ports::identity::AdvertisementRouteInput::Direct {
                endpoints: vec![
                    crate::ports::identity::AdvertisementEndpoint::try_from(
                        "bombay/v1/mesh-test/host",
                    )
                    .expect("valid endpoint"),
                ],
                protocols: vec![],
                forwarding: ForwardingSupport::Enabled,
            },
            ..base_adv_input(&host)
        }),
        build_adv(crate::ports::identity::NodeAdvertisementInput {
            route: crate::ports::identity::AdvertisementRouteInput::Redirect {
                target: GATEWAY_AID.parse().expect("valid gateway AID"),
            },
            ..base_adv_input(&host)
        }),
        build_adv(crate::ports::identity::NodeAdvertisementInput {
            ttl_millis: core::num::NonZeroU64::new(60_000).expect("nonzero"),
            ..base_adv_input(&host)
        }),
        build_adv(crate::ports::identity::NodeAdvertisementInput {
            expires_at: AuthorityTime(u64::MAX),
            ..base_adv_input(&host)
        }),
    ];
    for altered in &substituted_advs {
        assert!(matches!(
            host.check(VerificationInput {
                protected: &protected,
                proof: &proof,
                context: VerificationContext::Expected(ProofSubject::NodeAdvertisement(altered)),
            }),
            Err(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
                SimulatedProofError::Mismatch
            ))))
        ));
    }
}

#[test]
fn expected_withdrawal_proof_binds_version_and_expiry_injectively() {
    let host = sample_identity();
    let wd = AdvertisementWithdrawal {
        deployment: host.deployment.clone(),
        tenant: host.tenant.clone(),
        node: host.node.clone(),
        runtime: RuntimeSessionId::try_from(Box::from("host-rt")).expect("valid runtime"),
        version: crate::ports::identity::AdvertisementVersion {
            epoch: DiscoveryEpoch::Volatile,
            sequence: 1,
        },
        expires_at: AuthorityTime(500),
    };
    let wd_bytes = discovery::encode_withdrawal(&wd).expect("encode wd");
    let wd_proof = host
        .proof_subject(ProofSubject::AdvertisementWithdrawal(&wd), &wd_bytes)
        .expect("sign wd");
    let exact = host
        .check(VerificationInput {
            protected: &wd_bytes,
            proof: &wd_proof,
            context: VerificationContext::Expected(ProofSubject::AdvertisementWithdrawal(&wd)),
        })
        .expect("exact expected withdrawal verifies");
    assert_eq!(exact.withdrawal(), Some(&wd));

    for altered_wd in [
        AdvertisementWithdrawal {
            version: crate::ports::identity::AdvertisementVersion {
                epoch: DiscoveryEpoch::Fenced(core::num::NonZeroU64::MIN),
                sequence: 1,
            },
            ..wd.clone()
        },
        AdvertisementWithdrawal {
            version: crate::ports::identity::AdvertisementVersion {
                epoch: DiscoveryEpoch::Volatile,
                sequence: 2,
            },
            ..wd.clone()
        },
        AdvertisementWithdrawal {
            expires_at: AuthorityTime(u64::MAX),
            ..wd
        },
    ] {
        assert!(matches!(
            host.check(VerificationInput {
                protected: &wd_bytes,
                proof: &wd_proof,
                context: VerificationContext::Expected(ProofSubject::AdvertisementWithdrawal(
                    &altered_wd
                )),
            }),
            Err(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
                SimulatedProofError::Mismatch
            ))))
        ));
    }
}

#[test]
fn expired_advertisement_and_withdrawal_fail_verification_as_stale() {
    let host = sample_identity()
        .with_authority_time(AuthorityTime(100))
        .with_advertisement_expires_at(AuthorityTime(100));
    let fresh_verifier = sample_identity().with_authority_time(AuthorityTime(99));
    let adv = NodeAdvertisement::new(
        crate::ports::identity::NodeAdvertisementInput {
            deployment: host.deployment.clone(),
            tenant: host.tenant.clone(),
            node: host.node.clone(),
            runtime: RuntimeSessionId::try_from(Box::from("host-rt")).expect("valid runtime"),
            version: crate::ports::identity::AdvertisementVersion {
                epoch: DiscoveryEpoch::Volatile,
                sequence: 0,
            },
            wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
            route: crate::ports::identity::AdvertisementRouteInput::Redirect {
                target: GATEWAY_AID.parse().expect("valid target"),
            },
            ttl_millis: core::num::NonZeroU64::new(30_000).expect("positive ttl"),
            expires_at: host.advertisement_expires_at(),
        },
        AdvertisementLimits::standard(),
    )
    .expect("valid adv");
    let adv_bytes = discovery::encode_advertisement(&adv).expect("encode adv");
    let adv_proof = host
        .proof_subject(ProofSubject::NodeAdvertisement(&adv), &adv_bytes)
        .expect("sign adv");

    assert!(
        fresh_verifier
            .check(VerificationInput {
                protected: &adv_bytes,
                proof: &adv_proof,
                context: VerificationContext::InboundAdvertisement {
                    deployment: &host.deployment,
                    expected_node: Some(&host.node),
                },
            })
            .is_ok(),
        "fresh advertisement before authority_time == expires_at must verify"
    );
    assert!(matches!(
        host.check(VerificationInput {
            protected: &adv_bytes,
            proof: &adv_proof,
            context: VerificationContext::InboundAdvertisement {
                deployment: &host.deployment,
                expected_node: Some(&host.node),
            },
        }),
        Err(VerificationFailure::Stale(None))
    ));

    let wd = AdvertisementWithdrawal {
        deployment: host.deployment.clone(),
        tenant: host.tenant.clone(),
        node: host.node.clone(),
        runtime: RuntimeSessionId::try_from(Box::from("host-rt")).expect("valid runtime"),
        version: crate::ports::identity::AdvertisementVersion {
            epoch: DiscoveryEpoch::Volatile,
            sequence: 1,
        },
        expires_at: AuthorityTime(100),
    };
    let wd_bytes = discovery::encode_withdrawal(&wd).expect("encode wd");
    let wd_proof = host
        .proof_subject(ProofSubject::AdvertisementWithdrawal(&wd), &wd_bytes)
        .expect("sign wd");
    assert!(
        fresh_verifier
            .check(VerificationInput {
                protected: &wd_bytes,
                proof: &wd_proof,
                context: VerificationContext::InboundWithdrawal {
                    deployment: &host.deployment,
                    expected_node: Some(&host.node),
                },
            })
            .is_ok(),
        "fresh withdrawal before authority_time == expires_at must verify"
    );
    assert!(matches!(
        host.check(VerificationInput {
            protected: &wd_bytes,
            proof: &wd_proof,
            context: VerificationContext::InboundWithdrawal {
                deployment: &host.deployment,
                expected_node: Some(&host.node),
            },
        }),
        Err(VerificationFailure::Stale(None))
    ));
}

fn sample_topic_binding(
    host: &SimulatedMeshIdentity,
    topic: &crate::ports::identity::TopicName,
) -> TopicPublicationBinding {
    let node_principal = PrincipalAid::from(host.node.clone());
    TopicPublicationBinding {
        deployment: host.deployment.clone(),
        tenant: host.tenant.clone(),
        topic: topic.clone(),
        contract: TopicContract::ReplayableHistory,
        schema_version: core::num::NonZeroU64::MIN,
        publisher: crate::ports::identity::TopicPublisherId {
            node: host.node.clone(),
            principal: node_principal.clone(),
            runtime: RuntimeSessionId::try_from(Box::from("host-rt")).expect("valid"),
            actor: ScopedActorId {
                controller: node_principal.clone(),
                name: ActorName::try_from(Box::from("Orders")).expect("valid"),
            },
        },
        epoch: DiscoveryEpoch::Volatile,
        sequence: 3,
        grant_issuer: node_principal,
        authority_revision: 1,
        expires_at: AuthorityTime(100),
    }
}

#[test]
fn topic_publication_proofs_enforce_signer_principal_scope_and_expiry() {
    let host = sample_identity()
        .with_authority_time(AuthorityTime(50))
        .with_advertisement_expires_at(AuthorityTime(100));
    let foreign = SimulatedMeshIdentity::new(
        GATEWAY_AID.parse().expect("valid foreign AID"),
        host.deployment.clone(),
        Network::peer(None, None, CredentialSource::Base64(Box::from(""))),
        0x5eed,
    )
    .with_authority_time(AuthorityTime(50));
    let topic_name = crate::ports::identity::TopicName::try_from("orders/v1").expect("valid");
    let other_topic = crate::ports::identity::TopicName::try_from("orders/v2").expect("valid");
    let binding = sample_topic_binding(&host, &topic_name);
    let bytes =
        topic::encode_topic_publication(&binding, &serde_json::json!({"n": 1})).expect("encode");
    let proof = host
        .proof_subject(ProofSubject::TopicPublication(&binding), &bytes)
        .expect("sign");
    let inbound = |topic| VerificationContext::InboundTopicPublication {
        deployment: &host.deployment,
        tenant: &host.tenant,
        topic,
    };

    let claims = foreign
        .check(VerificationInput {
            protected: &bytes,
            proof: &proof,
            context: inbound(&topic_name),
        })
        .expect("authentic topic publication verifies");
    assert_eq!(
        claims.proof,
        ProofEvidence::TopicPublication(binding.clone())
    );
    assert!(matches!(
        foreign.check(VerificationInput {
            protected: &bytes,
            proof: &proof,
            context: inbound(&other_topic),
        }),
        Err(VerificationFailure::Invalid(InvalidEvidence::Binding))
    ));

    let spoofed_proof = foreign
        .proof_subject(ProofSubject::TopicPublication(&binding), &bytes)
        .expect("foreign sign");
    assert!(matches!(
        host.check(VerificationInput {
            protected: &bytes,
            proof: &spoofed_proof,
            context: inbound(&topic_name),
        }),
        Err(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
            SimulatedProofError::Mismatch
        ))))
    ));

    let mut spoofed_principal = binding;
    spoofed_principal.publisher.principal = CALLER_AID.parse().expect("valid caller AID");
    let sp_bytes =
        topic::encode_topic_publication(&spoofed_principal, &serde_json::json!(1)).expect("encode");
    let sp_proof = host
        .proof_subject(
            ProofSubject::TopicPublication(&spoofed_principal),
            &sp_bytes,
        )
        .expect("sign");
    assert!(matches!(
        foreign.check(VerificationInput {
            protected: &sp_bytes,
            proof: &sp_proof,
            context: inbound(&topic_name),
        }),
        Err(VerificationFailure::Invalid(InvalidEvidence::Binding))
    ));

    let expired_verifier = foreign.with_authority_time(AuthorityTime(100));
    assert!(matches!(
        expired_verifier.check(VerificationInput {
            protected: &bytes,
            proof: &proof,
            context: inbound(&topic_name),
        }),
        Err(VerificationFailure::Stale(None))
    ));
}

#[test]
fn topic_publication_proofs_check_controller_deployment_tenant_and_expected() {
    let host = sample_identity().with_authority_time(AuthorityTime(99));
    let topic_name = crate::ports::identity::TopicName::try_from("orders/v1").expect("valid");
    let binding = sample_topic_binding(&host, &topic_name);
    let bytes = topic::encode_topic_publication(&binding, &serde_json::json!(1)).expect("enc");
    let proof = host
        .proof_subject(ProofSubject::TopicPublication(&binding), &bytes)
        .expect("sign");

    // authority_time == expires_at - 1 (99 < 100) and Expected context accept.
    assert!(
        host.check(VerificationInput {
            protected: &bytes,
            proof: &proof,
            context: VerificationContext::Expected(ProofSubject::TopicPublication(&binding)),
        })
        .is_ok()
    );

    // Tampered binding under Expected context fails proof check.
    let mut altered = binding.clone();
    altered.sequence = 99;
    assert!(matches!(
        host.check(VerificationInput {
            protected: &bytes,
            proof: &proof,
            context: VerificationContext::Expected(ProofSubject::TopicPublication(&altered)),
        }),
        Err(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
            SimulatedProofError::Mismatch
        ))))
    ));

    // Wrong deployment or wrong tenant rejected with Binding.
    let other_dep = DeploymentId::try_from(Box::from("other-dep")).expect("valid");
    let other_tenant = TenantId::try_from(Box::from("other-tenant")).expect("valid");
    for (dep, tenant) in [
        (&other_dep, &host.tenant),
        (&host.deployment, &other_tenant),
    ] {
        assert!(matches!(
            host.check(VerificationInput {
                protected: &bytes,
                proof: &proof,
                context: VerificationContext::InboundTopicPublication {
                    deployment: dep,
                    tenant,
                    topic: &topic_name,
                },
            }),
            Err(VerificationFailure::Invalid(InvalidEvidence::Binding))
        ));
    }

    // Spoofed actor.controller != publisher.node rejected with Binding.
    let mut spoofed_ctrl = binding;
    spoofed_ctrl.publisher.actor.controller = CALLER_AID.parse().expect("valid caller AID");
    let sc_bytes =
        topic::encode_topic_publication(&spoofed_ctrl, &serde_json::json!(1)).expect("enc");
    let sc_proof = host
        .proof_subject(ProofSubject::TopicPublication(&spoofed_ctrl), &sc_bytes)
        .expect("sign");
    assert!(matches!(
        host.check(VerificationInput {
            protected: &sc_bytes,
            proof: &sc_proof,
            context: VerificationContext::InboundTopicPublication {
                deployment: &host.deployment,
                tenant: &host.tenant,
                topic: &topic_name,
            },
        }),
        Err(VerificationFailure::Invalid(InvalidEvidence::Binding))
    ));
}
