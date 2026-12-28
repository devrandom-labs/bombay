use super::{
    AuthorityChange, FakeIdentityFixture, GrantScenario, IdentityConformanceError,
    IdentityConformanceFailure as Failure, IdentityFixture, IdentityRole, IdentityTranscript,
    VerificationChange, storage,
};
use crate::local::identity::Identity;
use crate::ports::identity::{
    AuthorizationDenial, AuthorizationPolicy, AuthorizationRefusal, DeploymentId, DeploymentMode,
    EvidenceOriginError, GrantAuthority, GrantRefusal, IdentifierError, IdentityAssurance,
    IdentityNameError, IdentityPort, IdentityStartupError, NodeAid, PrincipalAid, ProofEvidence,
    ProofSubject, ProtectionInput, RequestBinding, TopicName, VerificationContext,
    VerificationEpoch, VerificationFailure, VerificationInput, VerifiedEvidence,
};

type Endpoint<Fixture> =
    Identity<<Fixture as IdentityFixture>::Provider, <Fixture as IdentityFixture>::Policy>;
type Trial<Fixture, Value = ()> = Result<
    Value,
    IdentityConformanceError<
        <Fixture as IdentityFixture>::Error,
        <<Fixture as IdentityFixture>::Provider as IdentityPort>::Error,
        <<Fixture as IdentityFixture>::Policy as AuthorizationPolicy>::Error,
    >,
>;

#[derive(Clone, Copy)]
pub(super) struct Case(pub(super) &'static str);

impl Case {
    fn error<Setup, Proof, Policy>(
        self,
        failure: Failure<Setup, Proof, Policy>,
    ) -> IdentityConformanceError<Setup, Proof, Policy> {
        IdentityConformanceError {
            case: self.0,
            failure,
        }
    }

    pub(super) fn require<Setup, Proof, Policy>(
        self,
        satisfied: bool,
        expected: &'static str,
        observed: &'static str,
    ) -> Result<(), IdentityConformanceError<Setup, Proof, Policy>> {
        if satisfied {
            Ok(())
        } else {
            Err(self.error(Failure::UnexpectedDecision { expected, observed }))
        }
    }

    fn refused<Setup, Proof, Policy, Guard>(
        self,
        decision: Result<Guard, AuthorizationRefusal<Policy>>,
        matches: impl FnOnce(&AuthorizationRefusal<Policy>) -> bool,
    ) -> Result<(), IdentityConformanceError<Setup, Proof, Policy>> {
        match decision {
            Ok(_) => self.require(false, "authorization refusal", "authority loan"),
            Err(refusal) if matches(&refusal) => Ok(()),
            Err(refusal) => Err(self.error(Failure::Authorization(refusal))),
        }
    }

    fn verification<Setup, Proof, Policy, Receipt>(
        self,
        decision: Result<Receipt, VerificationFailure<Proof>>,
        matches: impl FnOnce(&VerificationFailure<Proof>) -> bool,
    ) -> Result<(), IdentityConformanceError<Setup, Proof, Policy>> {
        match decision {
            Ok(_) => self.require(false, "verification refusal", "verified evidence"),
            Err(refusal) if matches(&refusal) => Ok(()),
            Err(refusal) => Err(self.error(Failure::Verification(refusal))),
        }
    }
}

/// Check a downstream provider's exact-byte proofs and the authority decisions
/// Bombay makes from them. No actor or remote transport is opened.
///
/// The supplied fixture can authenticate messages under test-owned keys.
/// Supply a fresh fixture for every run. The suite moves time and the
/// verification epoch forward and permanently retires one caller runtime.
///
/// # Errors
/// Reports the named case and its typed setup, proof or authority failure.
pub async fn run_identity_conformance<Fixture: IdentityFixture>(
    fixture: &Fixture,
) -> Trial<Fixture> {
    let suite = Suite { fixture };
    let case = Case("AUTH-01");
    let transcript = suite.transcript(case, GrantScenario::Permitted)?;
    let binding = &transcript.binding;
    check_names(&binding.caller.principal, &binding.target.node)?;
    case.require(
        binding.grant_issuer != binding.scope.actor.controller,
        "an independent caller grant issuer and hosting controller",
        "the same issuer for both",
    )?;
    suite.startup(&binding.deployment)?;

    let host = suite.open(case, IdentityRole::Host, &binding.deployment)?;
    let caller = suite.open(case, IdentityRole::Caller, &binding.deployment)?;
    let request = suite.baseline_request(&transcript, &caller, &host).await?;
    let reply = suite
        .baseline_reply(&transcript, &caller, &host, &request)
        .await?;

    suite.refused_grants(&caller, &host).await?;
    let renewed = suite
        .authority(&transcript, &request, &reply, &caller, &host)
        .await?;

    let fresh = suite.transcript(Case("ID-11"), GrantScenario::FreshSession)?;
    storage::replay(&transcript, &fresh)?;
    suite.change(
        Case("ID-11"),
        AuthorityChange::Retire(binding.caller.clone()),
    )?;
    Case("ID-11").refused(
        host.authorize(&renewed, ProofSubject::Request(binding)),
        |refusal| matches!(refusal, AuthorizationRefusal::Session),
    )?;
    let fresh_request = suite.request(Case("ID-11"), &fresh, &caller, &host).await?;
    Suite::<Fixture>::authorize_request(
        Case("ID-11"),
        &host,
        &fresh_request.evidence,
        &fresh.binding,
    )?;

    let expiry = fresh_request.evidence.expires_at();
    suite.change(Case("ID-07"), AuthorityChange::Advance(expiry))?;
    Case("ID-07").refused(
        host.authorize(
            &fresh_request.evidence,
            ProofSubject::Request(&fresh.binding),
        ),
        |refusal| matches!(refusal, AuthorizationRefusal::Expired),
    )
}

struct Suite<'a, Fixture> {
    fixture: &'a Fixture,
}

struct VerifiedRequest {
    proof: Box<[u8]>,
    evidence: VerifiedEvidence,
}

impl<Fixture: IdentityFixture> Suite<'_, Fixture> {
    async fn baseline_request(
        &self,
        transcript: &IdentityTranscript,
        caller: &Endpoint<Fixture>,
        host: &Endpoint<Fixture>,
    ) -> Trial<Fixture, VerifiedEvidence> {
        let case = Case("AUTH-01");
        let binding = &transcript.binding;
        let request = self.request(case, transcript, caller, host).await?;
        let request_subject = ProofSubject::Request(binding);
        let loan = host
            .authorize(&request.evidence, request_subject)
            .map_err(|cause| case.error(Failure::Authorization(cause)))?;
        let ProofEvidence::Request {
            delegation: chain, ..
        } = request.evidence.proof()
        else {
            return Err(case.error(Failure::UnexpectedDecision {
                expected: "the verified request delegation",
                observed: "a different proof purpose",
            }));
        };
        let authority = loan.as_ref();
        let at_expiry = chain.authorize(
            binding,
            GrantAuthority {
                root: &authority.root,
                issuers: &authority.issuers,
                now: authority.root.expires_at,
            },
        );
        drop(loan);
        Case("ID-08").require(
            at_expiry == Err(GrantRefusal::Expired),
            "delegation expired at the root expiry",
            "a different delegation decision",
        )?;

        let other_host = self.open(Case("ID-05"), IdentityRole::Host, &binding.deployment)?;
        Case("ID-05").refused(
            other_host.authorize(&request.evidence, ProofSubject::Request(binding)),
            |refusal| {
                matches!(
                    refusal,
                    AuthorizationRefusal::Origin(EvidenceOriginError::ForeignIssuer)
                )
            },
        )?;
        self.verification(transcript, &request.proof, host).await?;
        let endpoint = self
            .fixture
            .open(IdentityRole::Host)
            .map_err(|cause| Case("ID-09").error(Failure::Setup(cause)))?;
        let claims = endpoint
            .provider
            .verify(inbound(transcript, &request.proof))
            .await
            .map_err(|cause| Case("ID-09").error(Failure::Verification(cause)))?;
        storage::cache(transcript, &request.proof, &claims)?;

        Ok(request.evidence)
    }

    async fn baseline_reply(
        &self,
        transcript: &IdentityTranscript,
        caller: &Endpoint<Fixture>,
        host: &Endpoint<Fixture>,
        request: &VerifiedEvidence,
    ) -> Trial<Fixture, VerifiedEvidence> {
        let binding = &transcript.binding;
        let expected_reply = ProofSubject::Reply(binding);
        let reply = self
            .protect(Case("ID-04"), host, &transcript.reply, expected_reply)
            .await?;
        let reply_input = |context| VerificationInput {
            protected: &transcript.reply,
            proof: &reply,
            context: VerificationContext::Expected(context),
        };
        let reply_receipt = caller
            .verify(reply_input(expected_reply))
            .await
            .map_err(|cause| Case("ID-04").error(Failure::Verification(cause)))?;
        let loan = caller
            .authorize(&reply_receipt, expected_reply)
            .map_err(|cause| Case("AUTH-01").error(Failure::Authorization(cause)))?;
        drop(loan);

        let caller_port = self
            .fixture
            .open(IdentityRole::Caller)
            .map_err(|cause| Case("ID-04").error(Failure::Setup(cause)))?
            .provider;
        check_bindings(transcript, caller, host, request, &reply, &caller_port).await?;
        let case = Case("ID-05");
        let expected = reply_input(expected_reply);
        let changed_reply = changed(expected.protected);
        let changed_proof = changed(expected.proof);
        for input in [
            VerificationInput {
                protected: &changed_reply,
                ..expected
            },
            VerificationInput {
                proof: &changed_proof,
                ..expected
            },
        ] {
            case.verification(caller.verify(input).await, is_invalid)?;
        }

        Ok(reply_receipt)
    }

    fn startup(&self, deployment: &DeploymentId) -> Trial<Fixture> {
        let case = Case("ID-12");
        let fake = FakeIdentityFixture::default();
        let endpoint = fake
            .open(IdentityRole::Host)
            .expect("a fresh finite fixture always opens");
        let simulated = Identity::new(
            DeploymentMode::Production,
            deployment.clone(),
            endpoint.provider,
            endpoint.policy,
        );
        case.require(
            matches!(simulated, Err(IdentityStartupError::Assurance)),
            "simulator refused in Production",
            "different simulator startup decision",
        )?;
        let endpoint = fake
            .open(IdentityRole::Host)
            .expect("a fresh finite fixture always opens");
        let explicit = Identity::new(
            DeploymentMode::ExplicitTest,
            deployment.clone(),
            endpoint.provider,
            endpoint.policy,
        );
        let Ok(explicit) = explicit else {
            return case.require(
                false,
                "simulator allowed in ExplicitTest",
                "startup refusal",
            );
        };
        case.require(
            explicit.startup(DeploymentMode::Production, deployment)
                == Err(IdentityStartupError::Assurance),
            "simulator refused in Production preflight",
            "different simulator preflight decision",
        )?;

        let endpoint = self
            .fixture
            .open(IdentityRole::Host)
            .map_err(|cause| case.error(Failure::Setup(cause)))?;
        if endpoint.provider.assurance() == IdentityAssurance::Cryptographic {
            let configured = Identity::new(
                DeploymentMode::Production,
                deployment.clone(),
                endpoint.provider,
                endpoint.policy,
            );
            case.require(
                configured.is_ok(),
                "cryptographic provider allowed in Production",
                "startup refusal",
            )?;
        }
        Ok(())
    }

    fn transcript(
        &self,
        case: Case,
        scenario: GrantScenario,
    ) -> Trial<Fixture, IdentityTranscript> {
        self.fixture
            .transcript(scenario)
            .map_err(|cause| case.error(Failure::Setup(cause)))
    }

    fn open(
        &self,
        case: Case,
        role: IdentityRole,
        deployment: &DeploymentId,
    ) -> Trial<Fixture, Endpoint<Fixture>> {
        let endpoint = self
            .fixture
            .open(role)
            .map_err(|cause| case.error(Failure::Setup(cause)))?;
        Identity::new(
            DeploymentMode::ExplicitTest,
            deployment.clone(),
            endpoint.provider,
            endpoint.policy,
        )
        .map_err(|cause| {
            case.error(Failure::UnexpectedDecision {
                expected: "startup in ExplicitTest",
                observed: match cause {
                    IdentityStartupError::Assurance => "assurance refusal",
                    IdentityStartupError::Deployment => "deployment refusal",
                    IdentityStartupError::Runtime => "runtime refusal",
                    IdentityStartupError::EndpointMode => "endpoint mode refusal",
                },
            })
        })
    }

    async fn protect(
        &self,
        case: Case,
        endpoint: &Endpoint<Fixture>,
        protected: &[u8],
        subject: ProofSubject<'_>,
    ) -> Trial<Fixture, Box<[u8]>> {
        endpoint
            .protect(ProtectionInput { protected, subject })
            .await
            .map_err(|cause| case.error(Failure::Protection(cause)))
    }

    async fn request(
        &self,
        case: Case,
        transcript: &IdentityTranscript,
        caller: &Endpoint<Fixture>,
        host: &Endpoint<Fixture>,
    ) -> Trial<Fixture, VerifiedRequest> {
        let subject = ProofSubject::Request(&transcript.binding);
        let proof = self
            .protect(case, caller, &transcript.request, subject)
            .await?;
        let evidence = host
            .verify(inbound(transcript, &proof))
            .await
            .map_err(|cause| case.error(Failure::Verification(cause)))?;
        case.require(
            evidence.request_binding() == Some(&transcript.binding),
            "exact request binding",
            "different verified binding",
        )?;
        Ok(VerifiedRequest { proof, evidence })
    }

    fn authorize_request(
        case: Case,
        host: &Endpoint<Fixture>,
        receipt: &VerifiedEvidence,
        binding: &RequestBinding,
    ) -> Trial<Fixture> {
        let loan = host
            .authorize(receipt, ProofSubject::Request(binding))
            .map_err(|cause| case.error(Failure::Authorization(cause)))?;
        drop(loan);
        Ok(())
    }

    async fn verification(
        &self,
        transcript: &IdentityTranscript,
        proof: &[u8],
        host: &Endpoint<Fixture>,
    ) -> Trial<Fixture> {
        let case = Case("ID-05");
        let valid = inbound(transcript, proof);
        let changed_bytes = changed(&transcript.request);
        let changed_proof = changed(proof);
        let topic = TopicName::try_from("conformance/topic").expect("valid conformance topic name");
        for input in [
            VerificationInput {
                protected: &changed_bytes,
                ..valid
            },
            VerificationInput {
                proof: &changed_proof,
                ..valid
            },
            VerificationInput {
                context: VerificationContext::Expected(ProofSubject::Forward(&transcript.binding)),
                ..valid
            },
            VerificationInput {
                context: VerificationContext::InboundAdvertisement {
                    deployment: &transcript.binding.deployment,
                    expected_node: None,
                },
                ..valid
            },
            VerificationInput {
                context: VerificationContext::InboundWithdrawal {
                    deployment: &transcript.binding.deployment,
                    expected_node: None,
                },
                ..valid
            },
            VerificationInput {
                context: VerificationContext::InboundTopicPublication {
                    deployment: &transcript.binding.deployment,
                    tenant: &transcript.binding.scope.tenant,
                    topic: &topic,
                },
                ..valid
            },
        ] {
            case.verification(host.verify(input).await, is_invalid)?;
        }

        let case = Case("ID-06");
        let endpoint = self
            .fixture
            .open(IdentityRole::Host)
            .map_err(|cause| case.error(Failure::Setup(cause)))?;
        for (fault, expected) in [
            (VerificationChange::Stale, VerificationKind::Stale),
            (
                VerificationChange::Unavailable,
                VerificationKind::Unavailable,
            ),
        ] {
            self.fixture
                .verification(fault)
                .map_err(|cause| case.error(Failure::Setup(cause)))?;
            let direct = endpoint.provider.verify(valid).await;
            let issued = host.verify(valid).await;
            self.fixture
                .verification(VerificationChange::Restore)
                .map_err(|cause| case.error(Failure::Setup(cause)))?;
            case.verification(direct, |failure| expected.matches(failure))?;
            case.verification(issued, |failure| expected.matches(failure))?;
            let _recovered = host
                .verify(valid)
                .await
                .map_err(|cause| case.error(Failure::Verification(cause)))?;
        }
        Ok(())
    }

    async fn refused_grants(
        &self,
        caller: &Endpoint<Fixture>,
        host: &Endpoint<Fixture>,
    ) -> Trial<Fixture> {
        for (case, scenario, expected) in [
            (
                Case("AUTH-02"),
                GrantScenario::OperationExcluded,
                GrantRefusal::WrongOperation,
            ),
            (
                Case("AUTH-03"),
                GrantScenario::SendCannotStop,
                GrantRefusal::WrongOperation,
            ),
            (
                Case("AUTH-03"),
                GrantScenario::SendCannotAdminister,
                GrantRefusal::WrongOperation,
            ),
            (
                Case("ID-08"),
                GrantScenario::WrongDepth,
                GrantRefusal::WrongDepth,
            ),
        ] {
            let transcript = self.transcript(case, scenario)?;
            let request = self.request(case, &transcript, caller, host).await?;
            case.refused(
                host.authorize(&request.evidence, ProofSubject::Request(&transcript.binding)),
                |refusal| matches!(refusal, AuthorizationRefusal::Delegation(cause) if *cause == expected),
            )?;
        }
        Ok(())
    }

    fn change(&self, case: Case, change: AuthorityChange) -> Trial<Fixture> {
        self.fixture
            .authority(change)
            .map_err(|cause| case.error(Failure::Setup(cause)))
    }

    async fn authority(
        &self,
        transcript: &IdentityTranscript,
        request: &VerifiedEvidence,
        reply: &VerifiedEvidence,
        caller: &Endpoint<Fixture>,
        host: &Endpoint<Fixture>,
    ) -> Trial<Fixture, VerifiedEvidence> {
        let binding = &transcript.binding;
        let request_binding = ProofSubject::Request(binding);
        let reply_binding = ProofSubject::Reply(binding);
        let case = Case("AUTH-08");
        let loan = caller
            .authorize_outgoing(binding)
            .map_err(|cause| case.error(Failure::Authorization(cause)))?;
        drop(loan);

        self.change(case, AuthorityChange::Revoke(binding.grant_issuer.clone()))?;
        let revoked = |refusal: &AuthorizationRefusal<_>| {
            matches!(
                refusal,
                AuthorizationRefusal::Delegation(GrantRefusal::Revoked)
            )
        };
        case.refused(host.authorize(request, request_binding), revoked)?;
        case.refused(caller.authorize(reply, reply_binding), revoked)?;
        case.refused(caller.authorize_outgoing(binding), revoked)?;
        self.denial(binding, caller, host, request).await?;
        self.change(case, AuthorityChange::Restore)?;
        Self::authorize_request(case, host, request, binding)?;

        let case = Case("AUTH-04");
        self.change(
            case,
            AuthorityChange::Rotate {
                issuer: binding.grant_issuer.clone(),
                revision: binding.authority_revision.wrapping_add(1),
            },
        )?;
        case.refused(host.authorize(request, request_binding), |refusal| {
            matches!(
                refusal,
                AuthorizationRefusal::Delegation(GrantRefusal::Stale)
            )
        })?;
        self.change(case, AuthorityChange::Restore)?;

        let case = Case("AUTH-05");
        self.change(case, AuthorityChange::Unavailable)?;
        case.refused(host.authorize(request, request_binding), |refusal| {
            matches!(refusal, AuthorizationRefusal::Unavailable(_))
        })?;
        self.change(case, AuthorityChange::Restore)?;
        Self::authorize_request(case, host, request, binding)?;

        let case = Case("AUTH-04");
        let Some(next) = request.epoch().0.checked_add(1) else {
            return Err(case.error(Failure::UnexpectedDecision {
                expected: "an advanceable test epoch",
                observed: "maximum epoch",
            }));
        };
        self.change(case, AuthorityChange::AdvanceEpoch(VerificationEpoch(next)))?;
        case.refused(host.authorize(request, request_binding), |refusal| {
            matches!(refusal, AuthorizationRefusal::Stale)
        })?;
        let renewed = self.request(case, transcript, caller, host).await?;
        Self::authorize_request(case, host, &renewed.evidence, binding)?;
        Ok(renewed.evidence)
    }

    async fn denial(
        &self,
        binding: &RequestBinding,
        caller: &Endpoint<Fixture>,
        host: &Endpoint<Fixture>,
        request: &VerifiedEvidence,
    ) -> Trial<Fixture> {
        let case = Case("AUTH-07");
        let loan = host
            .authorize_denial_publication(request, binding)
            .map_err(|cause| case.error(Failure::Authorization(cause)))?;
        drop(loan);
        let denial = AuthorizationDenial::Forbidden.to_string();
        case.require(
            denial == "forbidden",
            "the bounded forbidden code",
            "another code",
        )?;
        let context = ProofSubject::Denial(binding);
        let protected = AuthorizationDenial::Forbidden.protected_bytes();
        let proof = self.protect(case, host, protected, context).await?;
        let loan = host
            .authorize_denial_publication(request, binding)
            .map_err(|cause| case.error(Failure::Authorization(cause)))?;
        drop(loan);
        let input = VerificationInput {
            protected,
            proof: &proof,
            context: VerificationContext::Expected(context),
        };
        let receipt = caller
            .verify(input)
            .await
            .map_err(|cause| case.error(Failure::Verification(cause)))?;
        let loan = caller
            .authorize_received_denial(&receipt, binding)
            .map_err(|cause| case.error(Failure::Authorization(cause)))?;
        drop(loan);
        let different = RequestBinding {
            sequence: binding.sequence ^ 1,
            ..binding.clone()
        };
        case.refused(
            caller.authorize_received_denial(&receipt, &different),
            |refusal| matches!(refusal, AuthorizationRefusal::Binding),
        )?;
        let topic = TopicName::try_from("conformance/topic").expect("valid conformance topic name");
        for wrong_context in [
            VerificationContext::Expected(ProofSubject::Reply(binding)),
            VerificationContext::Expected(ProofSubject::Forward(binding)),
            VerificationContext::InboundAdvertisement {
                deployment: &binding.deployment,
                expected_node: None,
            },
            VerificationContext::InboundWithdrawal {
                deployment: &binding.deployment,
                expected_node: None,
            },
            VerificationContext::InboundTopicPublication {
                deployment: &binding.deployment,
                tenant: &binding.scope.tenant,
                topic: &topic,
            },
        ] {
            case.verification(
                caller
                    .verify(VerificationInput {
                        context: wrong_context,
                        ..input
                    })
                    .await,
                is_invalid,
            )?;
        }

        let changed_denial = changed(input.protected);
        case.verification(
            caller
                .verify(VerificationInput {
                    protected: &changed_denial,
                    ..input
                })
                .await,
            is_invalid,
        )?;

        self.change(
            case,
            AuthorityChange::Revoke(binding.scope.actor.controller.clone()),
        )?;
        let host_retired =
            |refusal: &AuthorizationRefusal<_>| matches!(refusal, AuthorizationRefusal::Hosting);
        case.refused(
            host.authorize_denial_publication(request, binding),
            host_retired,
        )?;
        case.refused(
            caller.authorize_received_denial(&receipt, binding),
            host_retired,
        )
    }
}

enum VerificationKind {
    Stale,
    Unavailable,
}

impl VerificationKind {
    fn matches<Cause>(&self, failure: &VerificationFailure<Cause>) -> bool {
        matches!(
            (self, failure),
            (Self::Stale, VerificationFailure::Stale(_))
                | (Self::Unavailable, VerificationFailure::Unavailable(_))
        )
    }
}

fn is_invalid<Cause>(failure: &VerificationFailure<Cause>) -> bool {
    matches!(failure, VerificationFailure::Invalid(_))
}

fn inbound<'a>(transcript: &'a IdentityTranscript, proof: &'a [u8]) -> VerificationInput<'a> {
    VerificationInput {
        protected: &transcript.request,
        proof,
        context: VerificationContext::InboundRequest {
            deployment: &transcript.binding.deployment,
        },
    }
}

fn changed(original: &[u8]) -> Vec<u8> {
    let mut bytes = original.to_vec();
    if let Some(first) = bytes.first_mut() {
        *first ^= 0x80;
    } else {
        bytes.push(0x80);
    }
    bytes
}

fn check_names<Setup, Proof, Policy>(
    principal: &PrincipalAid,
    node: &NodeAid,
) -> Result<(), IdentityConformanceError<Setup, Proof, Policy>> {
    let case = Case("ID-01");
    let same_principal = principal.to_qb64().parse::<PrincipalAid>();
    let same_node = node.to_qb64().parse::<NodeAid>();
    case.require(
        same_principal.as_ref() == Ok(principal) && same_node.as_ref() == Ok(node),
        "equal canonical names",
        "a different name",
    )?;
    let too_long = "a".repeat(257);
    let principal = too_long.parse::<PrincipalAid>();
    let node = too_long.parse::<NodeAid>();
    case.require(
        principal == Err(IdentifierError::TooLong) && node == Err(IdentifierError::TooLong),
        "bounded identifiers",
        "an unchecked identifier",
    )
}

fn alternate<Name: TryFrom<Box<str>, Error = IdentityNameError>>(original: &str) -> Name {
    let label = if original == "conformance-other" {
        "conformance-alternate"
    } else {
        "conformance-other"
    };
    Name::try_from(label.into()).expect("both substitute names are valid")
}

const OTHER_PRINCIPAL: &str = "DGNvbmZvcm1hbmNlLW90aGVyAAAAAAAAAAAAAAAAAAAA";
const ALTERNATE_PRINCIPAL: &str = "DGNvbmZvcm1hbmNlLWFsdGVybmF0ZQAAAAAAAAAAAAAA";

fn alternate_principal(original: &PrincipalAid) -> PrincipalAid {
    let other = OTHER_PRINCIPAL.parse().expect("valid substitute principal");
    if original == &other {
        ALTERNATE_PRINCIPAL
            .parse()
            .expect("valid substitute principal")
    } else {
        other
    }
}

#[test]
fn conformance_substitute_differs_even_for_either_fixture_principal() {
    let other = OTHER_PRINCIPAL.parse::<PrincipalAid>().unwrap();
    let alternate = ALTERNATE_PRINCIPAL.parse::<PrincipalAid>().unwrap();
    assert_ne!(other, alternate);
    assert_eq!(alternate_principal(&other), alternate);
    assert_eq!(alternate_principal(&alternate), other);
}

async fn check_bindings<Provider: IdentityPort, Policy: AuthorizationPolicy, Setup>(
    transcript: &IdentityTranscript,
    caller: &Identity<Provider, Policy>,
    host: &Identity<Provider, Policy>,
    request: &VerifiedEvidence,
    reply_proof: &[u8],
    caller_port: &Provider,
) -> Result<(), IdentityConformanceError<Setup, Provider::Error, Policy::Error>> {
    let original = &transcript.binding;
    let mut cases = Vec::new();
    let mut changed = original.clone();
    changed.scope.actor.controller = alternate_principal(&original.scope.actor.controller);
    cases.push((Case("ID-02"), changed));
    let mut changed = original.clone();
    changed.deployment = alternate(original.deployment.as_str());
    cases.push((Case("ID-02"), changed));
    let mut changed = original.clone();
    changed.target.runtime = alternate(original.target.runtime.as_str());
    cases.push((Case("ID-03"), changed));
    let mut changed = original.clone();
    changed.target.generation ^= 1;
    cases.push((Case("ID-03"), changed));
    let mut changed = original.clone();
    changed.caller.runtime = alternate(original.caller.runtime.as_str());
    cases.push((Case("ID-03"), changed));
    let mut changed = original.clone();
    changed.scope.tenant = alternate(original.scope.tenant.as_str());
    cases.push((Case("AUTH-02"), changed));
    let mut changed = original.clone();
    changed.scope.protocol = alternate(original.scope.protocol.as_str());
    cases.push((Case("AUTH-02"), changed));
    let mut changed = original.clone();
    changed.scope.operation.name = alternate(original.scope.operation.name.as_str());
    cases.push((Case("AUTH-02"), changed));
    let mut changed = original.clone();
    changed.caller.principal = alternate_principal(&original.caller.principal);
    cases.push((Case("AUTH-06"), changed));

    for (case, binding) in cases {
        case.refused(
            host.authorize(request, ProofSubject::Request(&binding)),
            |cause| matches!(cause, AuthorizationRefusal::Binding),
        )?;
        let input = VerificationInput {
            protected: &transcript.reply,
            proof: reply_proof,
            context: VerificationContext::Expected(ProofSubject::Reply(&binding)),
        };
        case.verification(caller_port.verify(input).await, is_invalid)?;
        case.verification(caller.verify(input).await, is_invalid)?;
    }

    let case = Case("ID-04");
    let topic = TopicName::try_from("conformance/topic").expect("valid conformance topic name");
    for wrong_context in [
        VerificationContext::Expected(ProofSubject::Denial(original)),
        VerificationContext::Expected(ProofSubject::Forward(original)),
        VerificationContext::InboundAdvertisement {
            deployment: &original.deployment,
            expected_node: None,
        },
        VerificationContext::InboundWithdrawal {
            deployment: &original.deployment,
            expected_node: None,
        },
        VerificationContext::InboundTopicPublication {
            deployment: &original.deployment,
            tenant: &original.scope.tenant,
            topic: &topic,
        },
    ] {
        let wrong_purpose = VerificationInput {
            protected: &transcript.reply,
            proof: reply_proof,
            context: wrong_context,
        };
        case.verification(caller_port.verify(wrong_purpose).await, is_invalid)?;
        case.verification(caller.verify(wrong_purpose).await, is_invalid)?;
    }
    Ok(())
}
