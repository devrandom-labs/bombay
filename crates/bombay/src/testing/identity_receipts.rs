//! Receipt authorization against the simplest provider and policy that can be written.

use crate::local::identity::Identity;
#[cfg(feature = "conformance")]
use crate::ports::identity::AuthorizationDenial;
use crate::ports::identity::{
    ActorHost, ActorName, AdvertisedProtocol, AdvertisementEndpoint, AdvertisementLimits,
    AdvertisementRouteInput, AdvertisementVersion, AdvertisementWithdrawal, AuthoritySnapshot,
    AuthorityTime, AuthorizationPolicy, AuthorizationRefusal, CallerAuthority, CallerSession,
    DelegationChain, DelegationDepth, DelegationGrant, DelegationLimits, DelegationRoot,
    DeploymentId, DeploymentMode, DiscoveryEpoch, EvidenceClaims, EvidenceOriginError,
    ForwardingHop, ForwardingLimits, ForwardingProvenance, ForwardingRefusal, ForwardingSupport,
    GrantParent, HostedActor, HostingGrant, IdentityAssurance, IdentityPort, InvalidEvidence,
    IssuanceRefusal, IssuerAuthority, NodeAdvertisement, NodeAdvertisementInput, NodeAid,
    Operation, OperationName, OperationPermission, PrincipalAid, ProofEvidence, ProofSubject,
    ProtectionInput, ProtocolName, RequestBinding, RequestScope, RuntimeSessionId, ScopedActorId,
    TenantId, TopicName, VerificationContext, VerificationEpoch, VerificationFailure,
    VerificationInput,
};
use crate::ports::topic::{TopicContract, TopicPublicationBinding, TopicPublisherId};
use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::future::{Future, ready};
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;

const GATEWAY_AID: &str = "EGdhdGV3YXktMQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CALLER_AID: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CONTROLLER_AID: &str = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const HOST_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const GRANT_ID: &str = "EHJvb3QtZ3JhbnQAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn valid_binding(forwarding: Option<ForwardingProvenance>) -> RequestBinding {
    RequestBinding {
        caller: CallerSession {
            principal: CALLER_AID.parse().expect("valid caller AID"),
            runtime: RuntimeSessionId::try_from(Box::from("caller-rt"))
                .expect("valid caller runtime"),
        },
        deployment: DeploymentId::try_from(Box::from("test-deployment")).expect("valid deployment"),
        scope: RequestScope {
            tenant: TenantId::try_from(Box::from("test-tenant")).expect("valid tenant"),
            actor: ScopedActorId {
                controller: CONTROLLER_AID.parse().expect("valid controller AID"),
                name: ActorName::try_from(Box::from("counter")).expect("valid actor"),
            },
            protocol: ProtocolName::try_from(Box::from("counter-v1")).expect("valid protocol"),
            operation: Operation {
                name: OperationName::try_from(Box::from("Read")).expect("valid operation"),
                permission: OperationPermission::Send,
            },
        },
        target: ActorHost {
            node: HOST_AID.parse().expect("valid host AID"),
            runtime: RuntimeSessionId::try_from(Box::from("host-rt")).expect("valid host runtime"),
            generation: 1,
        },
        sequence: 1,
        grant_issuer: CONTROLLER_AID.parse().expect("valid issuer AID"),
        authority_revision: 1,
        forwarding,
    }
}

fn test_chain(binding: &RequestBinding) -> DelegationChain {
    let grant = DelegationGrant {
        id: GRANT_ID.parse().expect("valid grant ID"),
        deployment: binding.deployment.clone(),
        parent: GrantParent::Root,
        issuer: binding.scope.actor.controller.clone(),
        subject: binding.caller.principal.clone(),
        issuer_revision: 1,
        expires_at: AuthorityTime(100),
        scopes: BTreeSet::from([binding.scope.clone()]),
    };
    DelegationChain::new(
        vec![grant],
        DelegationLimits {
            depth: NonZeroUsize::MIN,
            scopes_per_grant: NonZeroUsize::MIN,
        },
    )
    .expect("valid single-link delegation")
}

struct StubProvider;

impl IdentityPort for StubProvider {
    type Error = Infallible;

    fn assurance(&self) -> IdentityAssurance {
        IdentityAssurance::SimulatedTestOnly
    }

    fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<Self::Error>>> + 'a
    {
        let claims = match input.context {
            VerificationContext::Expected(expected) => {
                let proof = match expected {
                    ProofSubject::Request(request) => ProofEvidence::Request {
                        delegation: test_chain(request),
                        binding: request.clone(),
                    },
                    ProofSubject::Forward(request) => ProofEvidence::Forward(request.clone()),
                    ProofSubject::Reply(request) => ProofEvidence::Reply(request.clone()),
                    ProofSubject::Denial(request) => ProofEvidence::Denial(request.clone()),
                    ProofSubject::NodeAdvertisement(advertisement) => {
                        ProofEvidence::NodeAdvertisement(advertisement.clone())
                    }
                    ProofSubject::AdvertisementWithdrawal(withdrawal) => {
                        ProofEvidence::AdvertisementWithdrawal(withdrawal.clone())
                    }
                    ProofSubject::TopicPublication(binding) => {
                        ProofEvidence::TopicPublication(binding.clone())
                    }
                };
                EvidenceClaims {
                    epoch: VerificationEpoch(1),
                    expires_at: AuthorityTime(100),
                    proof,
                }
            }
            VerificationContext::InboundRequest { .. } => {
                let binding = valid_binding(None);
                EvidenceClaims {
                    proof: ProofEvidence::Request {
                        delegation: test_chain(&binding),
                        binding,
                    },
                    epoch: VerificationEpoch(1),
                    expires_at: AuthorityTime(100),
                }
            }
            VerificationContext::InboundAdvertisement { .. }
            | VerificationContext::InboundWithdrawal { .. }
            | VerificationContext::InboundTopicPublication { .. } => {
                return ready(Err(VerificationFailure::Invalid(InvalidEvidence::Purpose)));
            }
        };
        ready(Ok(Arc::new(claims)))
    }

    fn protect<'a>(
        &'a self,
        _input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, Self::Error>> + 'a {
        ready(Ok(Box::from(&b"stub"[..])))
    }
}

struct StubGuard(AuthoritySnapshot);

impl AsRef<AuthoritySnapshot> for StubGuard {
    fn as_ref(&self) -> &AuthoritySnapshot {
        &self.0
    }
}

struct StubPolicy;

impl AuthorizationPolicy for StubPolicy {
    type Error = Infallible;
    type Guard<'a> = StubGuard;

    fn current<'a>(
        &'a self,
        request: &RequestBinding,
    ) -> Result<Self::Guard<'a>, AuthorizationRefusal<Self::Error>> {
        let controller = request.scope.actor.controller.clone();
        Ok(StubGuard(AuthoritySnapshot {
            epoch: VerificationEpoch(1),
            now: AuthorityTime(1),
            caller: CallerAuthority::Current,
            hosting: HostingGrant {
                deployment: request.deployment.clone(),
                target: HostedActor {
                    actor: request.scope.actor.clone(),
                    placement: request.target.clone(),
                },
                controller_revision: 1,
                expires_at: AuthorityTime(100),
            },
            root: DelegationRoot {
                deployment: request.deployment.clone(),
                issuer: controller.clone(),
                expires_at: AuthorityTime(100),
                depth: DelegationDepth::Exactly(NonZeroUsize::MIN),
                scopes: BTreeSet::from([request.scope.clone()]),
            },
            issuers: BTreeMap::from([(controller, IssuerAuthority::Active { revision: 1 })]),
            local_delegation: Some(test_chain(request)),
        }))
    }
}

fn test_identity(deployment: DeploymentId) -> Identity<StubProvider, StubPolicy> {
    Identity::new(
        DeploymentMode::ExplicitTest,
        deployment,
        StubProvider,
        StubPolicy,
    )
    .expect("explicit test identity starts")
}

#[test]
fn check_claims_accepts_forward_pair_and_rejects_cross_purpose() {
    let provenance = ForwardingProvenance::single_hop(
        GATEWAY_AID.parse().expect("valid gateway AID"),
        RuntimeSessionId::try_from(Box::from("gw-rt")).expect("valid gateway runtime"),
    );
    let binding = valid_binding(Some(provenance));
    let identity = test_identity(binding.deployment.clone());

    let forward_claims = EvidenceClaims {
        epoch: VerificationEpoch(1),
        expires_at: AuthorityTime(100),
        proof: ProofEvidence::Forward(binding.clone()),
    };
    assert_eq!(
        identity.check_claims(
            &forward_claims,
            VerificationContext::Expected(ProofSubject::Forward(&binding)),
        ),
        Ok(())
    );
    assert_eq!(
        identity.check_claims(
            &forward_claims,
            VerificationContext::Expected(ProofSubject::Request(&binding)),
        ),
        Err(IssuanceRefusal::Purpose)
    );
    assert_eq!(
        identity.check_claims(
            &forward_claims,
            VerificationContext::InboundRequest {
                deployment: &binding.deployment,
            },
        ),
        Err(IssuanceRefusal::Purpose)
    );
    let reply_claims = EvidenceClaims {
        epoch: VerificationEpoch(1),
        expires_at: AuthorityTime(100),
        proof: ProofEvidence::Reply(binding.clone()),
    };
    assert_eq!(
        identity.check_claims(
            &reply_claims,
            VerificationContext::Expected(ProofSubject::Forward(&binding)),
        ),
        Err(IssuanceRefusal::Purpose)
    );
    let direct = valid_binding(None);
    let direct_forward_claims = EvidenceClaims {
        epoch: VerificationEpoch(1),
        expires_at: AuthorityTime(100),
        proof: ProofEvidence::Forward(direct.clone()),
    };
    assert_eq!(
        identity.check_claims(
            &direct_forward_claims,
            VerificationContext::Expected(ProofSubject::Forward(&direct)),
        ),
        Err(IssuanceRefusal::Binding)
    );
}

#[tokio::test]
async fn authorize_admits_valid_forwarded_request_and_refuses_forward_evidence() {
    let good_provenance = ForwardingProvenance::single_hop(
        GATEWAY_AID.parse().expect("valid gateway AID"),
        RuntimeSessionId::try_from(Box::from("gw-rt")).expect("valid gateway runtime"),
    );
    let good = valid_binding(Some(good_provenance));
    let identity = test_identity(good.deployment.clone());

    assert!(identity.authorize_outgoing(&good).is_ok());
    let good_request_receipt = identity
        .verify(VerificationInput {
            protected: b"request",
            proof: b"proof",
            context: VerificationContext::Expected(ProofSubject::Request(&good)),
        })
        .await
        .expect("good forwarded request receipt issued");
    assert!(
        identity
            .authorize(&good_request_receipt, ProofSubject::Request(&good))
            .is_ok()
    );

    let forward_receipt = identity
        .verify(VerificationInput {
            protected: b"forward",
            proof: b"proof",
            context: VerificationContext::Expected(ProofSubject::Forward(&good)),
        })
        .await
        .expect("forward receipt issued");
    assert!(matches!(
        identity.authorize(&forward_receipt, ProofSubject::Forward(&good)),
        Err(AuthorizationRefusal::Purpose)
    ));
}

struct DiscoveryFixture {
    advertisement: NodeAdvertisement,
    withdrawal: AdvertisementWithdrawal,
}

fn sample_discovery_fixture() -> DiscoveryFixture {
    let deployment =
        DeploymentId::try_from(Box::from("test-deployment")).expect("valid deployment");
    let tenant = TenantId::try_from(Box::from("test-tenant")).expect("valid tenant");
    let host: NodeAid = HOST_AID.parse().expect("valid host AID");
    let runtime = RuntimeSessionId::try_from(Box::from("host-rt")).expect("valid runtime");
    let advertisement = NodeAdvertisement::new(
        NodeAdvertisementInput {
            deployment: deployment.clone(),
            tenant: tenant.clone(),
            node: host.clone(),
            runtime: runtime.clone(),
            version: AdvertisementVersion {
                epoch: DiscoveryEpoch::Volatile,
                sequence: 0,
            },
            wire_version: NonZeroU64::MIN,
            route: AdvertisementRouteInput::Direct {
                endpoints: vec![
                    AdvertisementEndpoint::try_from("bombay/v1/test-deployment/host")
                        .expect("valid endpoint"),
                ],
                protocols: vec![AdvertisedProtocol {
                    protocol: ProtocolName::try_from(Box::from("counter-v1"))
                        .expect("valid protocol"),
                    schema_version: NonZeroU64::MIN,
                }],
                forwarding: ForwardingSupport::Disabled,
            },
            ttl_millis: core::num::NonZeroU64::new(30_000).expect("positive ttl"),
            expires_at: AuthorityTime(100),
        },
        AdvertisementLimits::standard(),
    )
    .expect("valid advertisement");
    let withdrawal = AdvertisementWithdrawal {
        deployment,
        tenant,
        node: host,
        runtime,
        version: AdvertisementVersion {
            epoch: DiscoveryEpoch::Volatile,
            sequence: 1,
        },
        expires_at: AuthorityTime(100),
    };
    DiscoveryFixture {
        advertisement,
        withdrawal,
    }
}

#[test]
fn check_claims_enforces_inbound_advertisement_rules() {
    let fixture = sample_discovery_fixture();
    let deployment = fixture.advertisement.deployment().clone();
    let other_deployment =
        DeploymentId::try_from(Box::from("other-deployment")).expect("valid deployment");
    let host = fixture.advertisement.node().clone();
    let other_node: NodeAid = GATEWAY_AID.parse().expect("valid gateway AID");
    let identity = test_identity(deployment.clone());

    let adv_claims = EvidenceClaims {
        epoch: VerificationEpoch(1),
        expires_at: AuthorityTime(100),
        proof: ProofEvidence::NodeAdvertisement(fixture.advertisement),
    };
    assert_eq!(
        identity.check_claims(
            &adv_claims,
            VerificationContext::InboundAdvertisement {
                deployment: &deployment,
                expected_node: None,
            },
        ),
        Ok(())
    );
    assert_eq!(
        identity.check_claims(
            &adv_claims,
            VerificationContext::InboundAdvertisement {
                deployment: &deployment,
                expected_node: Some(&host),
            },
        ),
        Ok(())
    );
    assert_eq!(
        identity.check_claims(
            &adv_claims,
            VerificationContext::InboundAdvertisement {
                deployment: &deployment,
                expected_node: Some(&other_node),
            },
        ),
        Err(IssuanceRefusal::Binding)
    );
    assert_eq!(
        identity.check_claims(
            &adv_claims,
            VerificationContext::InboundAdvertisement {
                deployment: &other_deployment,
                expected_node: None,
            },
        ),
        Err(IssuanceRefusal::Binding)
    );
    assert_eq!(
        identity.check_claims(
            &adv_claims,
            VerificationContext::InboundWithdrawal {
                deployment: &deployment,
                expected_node: Some(&host),
            },
        ),
        Err(IssuanceRefusal::Purpose)
    );
}

#[test]
fn check_claims_enforces_inbound_withdrawal_and_expected_discovery_rules() {
    let fixture = sample_discovery_fixture();
    let deployment = fixture.advertisement.deployment().clone();
    let host = fixture.advertisement.node().clone();
    let other_node: NodeAid = GATEWAY_AID.parse().expect("valid gateway AID");
    let identity = test_identity(deployment.clone());

    let adv_claims = EvidenceClaims {
        epoch: VerificationEpoch(1),
        expires_at: AuthorityTime(100),
        proof: ProofEvidence::NodeAdvertisement(fixture.advertisement.clone()),
    };
    let wd_claims = EvidenceClaims {
        epoch: VerificationEpoch(1),
        expires_at: AuthorityTime(100),
        proof: ProofEvidence::AdvertisementWithdrawal(fixture.withdrawal.clone()),
    };
    assert_eq!(
        identity.check_claims(
            &wd_claims,
            VerificationContext::InboundWithdrawal {
                deployment: &deployment,
                expected_node: Some(&host),
            },
        ),
        Ok(())
    );
    assert_eq!(
        identity.check_claims(
            &wd_claims,
            VerificationContext::InboundWithdrawal {
                deployment: &deployment,
                expected_node: Some(&other_node),
            },
        ),
        Err(IssuanceRefusal::Binding)
    );
    assert_eq!(
        identity.check_claims(
            &wd_claims,
            VerificationContext::InboundAdvertisement {
                deployment: &deployment,
                expected_node: None,
            },
        ),
        Err(IssuanceRefusal::Purpose)
    );
    assert_eq!(
        identity.check_claims(
            &adv_claims,
            VerificationContext::Expected(ProofSubject::NodeAdvertisement(&fixture.advertisement,)),
        ),
        Ok(())
    );
    assert_eq!(
        identity.check_claims(
            &adv_claims,
            VerificationContext::Expected(ProofSubject::AdvertisementWithdrawal(
                &fixture.withdrawal,
            )),
        ),
        Err(IssuanceRefusal::Purpose)
    );
}

#[tokio::test]
async fn authorize_refuses_discovery_receipts_and_preserves_receipt_precedence() {
    let fixture = sample_discovery_fixture();
    let deployment = fixture.advertisement.deployment().clone();
    let identity = test_identity(deployment.clone());
    let foreign_identity = test_identity(deployment);

    let adv_receipt = identity
        .verify(VerificationInput {
            protected: b"adv",
            proof: b"proof",
            context: VerificationContext::Expected(ProofSubject::NodeAdvertisement(
                &fixture.advertisement,
            )),
        })
        .await
        .expect("advertisement receipt issued");
    assert_eq!(adv_receipt.advertisement(), Some(&fixture.advertisement));
    assert!(matches!(
        identity.authorize(
            &adv_receipt,
            ProofSubject::NodeAdvertisement(&fixture.advertisement),
        ),
        Err(AuthorizationRefusal::Purpose)
    ));
    let wd_receipt = identity
        .verify(VerificationInput {
            protected: b"wd",
            proof: b"proof",
            context: VerificationContext::Expected(ProofSubject::AdvertisementWithdrawal(
                &fixture.withdrawal,
            )),
        })
        .await
        .expect("withdrawal receipt issued");
    assert!(matches!(
        identity.authorize(
            &wd_receipt,
            ProofSubject::AdvertisementWithdrawal(&fixture.withdrawal),
        ),
        Err(AuthorizationRefusal::Purpose)
    ));

    let request = valid_binding(None);
    assert!(matches!(
        foreign_identity.authorize(&adv_receipt, ProofSubject::Request(&request)),
        Err(AuthorizationRefusal::Origin(
            EvidenceOriginError::ForeignIssuer
        ))
    ));
    assert!(matches!(
        identity.authorize(&adv_receipt, ProofSubject::Request(&request)),
        Err(AuthorizationRefusal::Purpose)
    ));
    let mut altered_wd = fixture.withdrawal.clone();
    altered_wd.version.sequence = 99;
    assert!(matches!(
        identity.authorize(
            &wd_receipt,
            ProofSubject::AdvertisementWithdrawal(&altered_wd),
        ),
        Err(AuthorizationRefusal::Binding)
    ));
}

#[tokio::test]
async fn authorize_refuses_invalid_forwarding_provenance() {
    let caller_gateway = valid_binding(Some(ForwardingProvenance::single_hop(
        CALLER_AID.parse().expect("valid caller node AID"),
        RuntimeSessionId::try_from(Box::from("gw-rt")).expect("valid gateway runtime"),
    )));
    let identity = test_identity(caller_gateway.deployment.clone());
    let target_gateway = valid_binding(Some(ForwardingProvenance::single_hop(
        HOST_AID.parse().expect("valid host node AID"),
        RuntimeSessionId::try_from(Box::from("gw-rt")).expect("valid gateway runtime"),
    )));
    let too_deep = valid_binding(Some(
        ForwardingProvenance::new(
            vec![
                ForwardingHop {
                    gateway: GATEWAY_AID.parse().expect("valid gateway AID"),
                    runtime: RuntimeSessionId::try_from(Box::from("gw-1"))
                        .expect("valid gateway runtime"),
                },
                ForwardingHop {
                    gateway: "EGdhdGV3YXktMgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                        .parse()
                        .expect("valid second gateway AID"),
                    runtime: RuntimeSessionId::try_from(Box::from("gw-2"))
                        .expect("valid second gateway runtime"),
                },
            ],
            ForwardingLimits {
                max_hops: NonZeroUsize::new(2).expect("nonzero two-hop test bound"),
            },
        )
        .expect("valid two-hop provenance for depth refusal test"),
    ));

    for (bad, expected) in [
        (caller_gateway, ForwardingRefusal::CallerAsGateway),
        (target_gateway, ForwardingRefusal::TargetAsGateway),
        (too_deep, ForwardingRefusal::TooDeep),
    ] {
        assert!(matches!(
            identity.authorize_outgoing(&bad),
            Err(AuthorizationRefusal::Forwarding(cause)) if cause == expected
        ));
        let request_receipt = identity
            .verify(VerificationInput {
                protected: b"request",
                proof: b"proof",
                context: VerificationContext::Expected(ProofSubject::Request(&bad)),
            })
            .await
            .expect("request receipt issued");
        assert!(matches!(
            identity.authorize(&request_receipt, ProofSubject::Request(&bad)),
            Err(AuthorizationRefusal::Forwarding(cause)) if cause == expected
        ));
        #[cfg(feature = "conformance")]
        {
            assert!(matches!(
                identity.authorize_denial_publication(&request_receipt, &bad),
                Err(AuthorizationRefusal::Forwarding(cause)) if cause == expected
            ));
            let denial_receipt = identity
                .verify(VerificationInput {
                    protected: AuthorizationDenial::Forbidden.protected_bytes(),
                    proof: b"proof",
                    context: VerificationContext::Expected(ProofSubject::Denial(&bad)),
                })
                .await
                .expect("denial receipt issued");
            assert!(matches!(
                identity.authorize_received_denial(&denial_receipt, &bad),
                Err(AuthorizationRefusal::Forwarding(cause)) if cause == expected
            ));
        }
    }
}

fn sample_topic_binding(
    deployment: &DeploymentId,
    tenant: &TenantId,
    topic: &TopicName,
) -> TopicPublicationBinding {
    let node: NodeAid = HOST_AID.parse().expect("valid node AID");
    TopicPublicationBinding {
        deployment: deployment.clone(),
        tenant: tenant.clone(),
        topic: topic.clone(),
        contract: TopicContract::Ephemeral,
        schema_version: NonZeroU64::MIN,
        publisher: TopicPublisherId {
            principal: PrincipalAid::from(node.clone()),
            node: node.clone(),
            runtime: RuntimeSessionId::try_from(Box::from("host-rt")).expect("valid"),
            actor: ScopedActorId {
                controller: PrincipalAid::from(node.clone()),
                name: ActorName::try_from(Box::from("pub")).expect("valid"),
            },
        },
        epoch: DiscoveryEpoch::Volatile,
        sequence: 1,
        grant_issuer: PrincipalAid::from(node),
        authority_revision: 1,
        expires_at: AuthorityTime(100),
    }
}

#[test]
fn check_claims_enforces_inbound_topic_publication_binding_and_purpose() {
    let deployment = DeploymentId::try_from(Box::from("test-deployment")).expect("valid");
    let other_deployment = DeploymentId::try_from(Box::from("other-deployment")).expect("ok");
    let tenant = TenantId::try_from(Box::from("test-tenant")).expect("valid");
    let other_tenant = TenantId::try_from(Box::from("other-tenant")).expect("valid");
    let topic = TopicName::try_from("orders/created").expect("valid");
    let other_topic = TopicName::try_from("orders/cancelled").expect("valid");
    let binding = sample_topic_binding(&deployment, &tenant, &topic);
    let identity = test_identity(deployment.clone());
    let claims = EvidenceClaims {
        epoch: VerificationEpoch(1),
        expires_at: AuthorityTime(100),
        proof: ProofEvidence::TopicPublication(binding.clone()),
    };

    assert_eq!(
        identity.check_claims(
            &claims,
            VerificationContext::InboundTopicPublication {
                deployment: &deployment,
                tenant: &tenant,
                topic: &topic,
            },
        ),
        Ok(())
    );
    assert_eq!(
        identity.check_claims(
            &claims,
            VerificationContext::Expected(ProofSubject::TopicPublication(&binding)),
        ),
        Ok(())
    );
    for (bad_dep, bad_tenant, bad_topic) in [
        (&other_deployment, &tenant, &topic),
        (&deployment, &other_tenant, &topic),
        (&deployment, &tenant, &other_topic),
    ] {
        assert_eq!(
            identity.check_claims(
                &claims,
                VerificationContext::InboundTopicPublication {
                    deployment: bad_dep,
                    tenant: bad_tenant,
                    topic: bad_topic,
                },
            ),
            Err(IssuanceRefusal::Binding)
        );
    }
    // Claims carrying a foreign deployment against this identity's own deployment context.
    let foreign_claims = EvidenceClaims {
        epoch: VerificationEpoch(1),
        expires_at: AuthorityTime(100),
        proof: ProofEvidence::TopicPublication(sample_topic_binding(
            &other_deployment,
            &tenant,
            &topic,
        )),
    };
    assert_eq!(
        identity.check_claims(
            &foreign_claims,
            VerificationContext::InboundTopicPublication {
                deployment: &deployment,
                tenant: &tenant,
                topic: &topic,
            },
        ),
        Err(IssuanceRefusal::Binding)
    );
    let req_claims = EvidenceClaims {
        epoch: VerificationEpoch(1),
        expires_at: AuthorityTime(100),
        proof: ProofEvidence::Reply(valid_binding(None)),
    };
    assert_eq!(
        identity.check_claims(
            &req_claims,
            VerificationContext::InboundTopicPublication {
                deployment: &deployment,
                tenant: &tenant,
                topic: &topic,
            },
        ),
        Err(IssuanceRefusal::Purpose)
    );
}
