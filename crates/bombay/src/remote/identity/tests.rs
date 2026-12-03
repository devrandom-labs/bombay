use super::*;
use crate::ports::identity::{
    AuthoritySnapshot, AuthorizationRefusal, CallerSession, EvidenceClaims, IdentityAssurance,
    ProtectionInput, ReplayRefusal, RequestBinding, VerificationFailure, VerificationInput,
};
use std::convert::Infallible;
use std::future::{Future, ready};

struct Simulator;

impl IdentityPort for Simulator {
    type Error = Infallible;

    fn assurance(&self) -> IdentityAssurance {
        IdentityAssurance::SimulatedTestOnly
    }

    fn verify<'a>(
        &'a self,
        _: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<Self::Error>>> + 'a
    {
        ready(Err(VerificationFailure::Unavailable(None)))
    }

    fn protect<'a>(
        &'a self,
        _: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, Self::Error>> + 'a {
        ready(Ok(Box::default()))
    }
}

impl AuthorizationPolicy for Simulator {
    type Error = Infallible;
    type Guard<'a> = &'a AuthoritySnapshot;

    fn current<'a>(
        &'a self,
        _: &RequestBinding,
    ) -> Result<Self::Guard<'a>, AuthorizationRefusal<Self::Error>> {
        Err(AuthorizationRefusal::Unavailable(None))
    }
}

fn node(mode: DeploymentMode, runtime: &str) -> NodeIdentity {
    NodeIdentity::new(
        IdentityDeployment {
            mode,
            deployment: DeploymentId::try_from(Box::<str>::from("deployment"))
                .expect("the fixture deployment name is valid"),
            host: "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                .parse::<NodeAid>()
                .expect("the fixture host name is valid"),
            replay_sessions: NonZeroUsize::MIN,
        },
        RuntimeSessionId::try_from(Box::<str>::from(runtime))
            .expect("the fixture runtime name is valid"),
    )
}

#[test]
fn authenticated_preflight_enforces_the_nodes_assurance_and_endpoint_mode() {
    let production = node(DeploymentMode::Production, "production");
    let explicit = node(DeploymentMode::ExplicitTest, "test");
    let identity = Identity::new(
        DeploymentMode::ExplicitTest,
        explicit.deployment().clone(),
        Simulator,
        Simulator,
    )
    .unwrap();

    let mut startup = IdentityPreflight::new(Some(&production));
    let result = startup.authenticated(&identity);
    assert_eq!(
        startup.outcome(&result),
        Some(Err(IdentityStartupError::Assurance))
    );

    let mut startup = IdentityPreflight::new(Some(&explicit));
    let result = startup.authenticated(&identity);
    assert_eq!(startup.outcome(&result), Some(Ok(())));

    let mut startup = IdentityPreflight::new(Some(&explicit));
    let result = startup.legacy();
    assert_eq!(
        startup.outcome(&result),
        Some(Err(IdentityStartupError::EndpointMode))
    );

    let mut startup = IdentityPreflight::new(None);
    let result = startup.authenticated(&identity);
    assert_eq!(
        startup.outcome(&result),
        Some(Err(IdentityStartupError::EndpointMode))
    );
}

#[test]
fn repeated_principals_share_sequences_until_the_native_runtime_changes() {
    let first_node = node(DeploymentMode::ExplicitTest, "first");
    let second_node = node(DeploymentMode::ExplicitTest, "second");
    let principal = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse::<PrincipalAid>()
        .unwrap();
    let other = "DG90aGVyAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse::<PrincipalAid>()
        .unwrap();
    let first = first_node.sequence(&principal);
    let second = first_node.sequence(&principal);
    let independent = first_node.sequence(&other);
    let fresh = second_node.sequence(&principal);
    let first = first.lock().unwrap().issue();
    let second = second.lock().unwrap().issue();
    let independent = independent.lock().unwrap().issue();
    let fresh = fresh.lock().unwrap().issue();
    assert_eq!(
        (first, second, independent, fresh),
        (Ok(0), Ok(1), Ok(0), Ok(0))
    );
}

#[test]
fn repeated_exports_share_replay_until_the_native_runtime_changes() {
    let first = node(DeploymentMode::ExplicitTest, "first");
    let second = node(DeploymentMode::ExplicitTest, "second");
    let caller = CallerSession {
        principal: "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse::<PrincipalAid>()
            .unwrap(),
        runtime: RuntimeSessionId::try_from(Box::<str>::from("caller-runtime")).unwrap(),
    };
    let reservation = first.replay().lock().unwrap().reserve(&caller, 0);
    let duplicate = first.replay().lock().unwrap().inspect(&caller, 0);
    let fresh = second.replay().lock().unwrap().inspect(&caller, 0);
    assert_eq!(reservation, Ok(()));
    assert_eq!(duplicate, Err(ReplayRefusal::Replayed));
    assert_eq!(fresh, Ok(()));
}

#[test]
fn reserved_denial_member_requires_the_fixed_complete_frame() {
    let canonical = denial(FORBIDDEN);
    assert!(matches!(
        canonical,
        Ok(ReplyFrame::Denial(AuthorizationDenial::Forbidden))
    ));
    let ordinary = denial(br#"{"value":{"bombay_denial":"an application field"}}"#);
    assert!(matches!(ordinary, Ok(ReplyFrame::Message)));
    for bytes in [
        br#"{"bombay_denial":{"version":1,"code":"forbidden"},"value":12}"#.as_slice(),
        br#"{"bombay_denial":{"version":2,"code":"forbidden"}}"#,
        br#"{"bombay_denial":{},"bombay_denial":{"version":1,"code":"forbidden"}}"#,
        br#"{"bombay_\u0064enial":null}"#,
    ] {
        let result = denial(bytes);
        assert!(matches!(result, Ok(ReplyFrame::MalformedDenial)));
    }
}

#[cfg(feature = "conformance")]
mod issuance {
    use super::{
        Arc, DeploymentMode, EvidenceClaims, Future, Identity, IdentityAssurance, IdentityPort,
        ProtectionInput, VerificationFailure, VerificationInput,
    };
    use crate::ports::identity::{
        EvidenceIssuance, IdentityVerificationFailure, IssuanceRefusal, ProofBinding, ProofPurpose,
        VerificationContext,
    };
    use crate::testing::conformance::identity::{
        FakeIdentityFixture, GrantScenario, IdentityFixture, IdentityRole,
    };
    use std::cell::Cell;

    #[derive(Clone, Copy)]
    enum Assurance {
        Configured,
        Changed,
        Panicked,
    }

    struct Provider<'a, Actual> {
        actual: Actual,
        assurance: &'a Cell<Assurance>,
    }

    impl<Actual: IdentityPort> IdentityPort for Provider<'_, Actual> {
        type Error = Actual::Error;

        fn assurance(&self) -> IdentityAssurance {
            match self.assurance.get() {
                Assurance::Configured => self.actual.assurance(),
                Assurance::Changed => IdentityAssurance::Cryptographic,
                Assurance::Panicked => panic!("the fixture issuance panicked"),
            }
        }

        fn verify<'a>(
            &'a self,
            input: VerificationInput<'a>,
        ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<Self::Error>>> + 'a
        {
            self.actual.verify(input)
        }

        fn protect<'a>(
            &'a self,
            input: ProtectionInput<'a>,
        ) -> impl Future<Output = Result<Box<[u8]>, Self::Error>> + 'a {
            self.actual.protect(input)
        }
    }

    #[tokio::test]
    async fn successful_provider_claims_survive_issuance_refusal_and_unwind() {
        let fixture = FakeIdentityFixture::default();
        let transcript = fixture.transcript(GrantScenario::Permitted).unwrap();
        let caller = fixture.open(IdentityRole::Caller).unwrap();
        let host = fixture.open(IdentityRole::Host).unwrap();
        let assurance = Cell::new(Assurance::Configured);
        let identity = Identity::new(
            DeploymentMode::ExplicitTest,
            transcript.binding.deployment.clone(),
            Provider {
                actual: host.provider,
                assurance: &assurance,
            },
            host.policy,
        )
        .unwrap();
        let proof = caller
            .provider
            .protect(ProtectionInput {
                protected: &transcript.request,
                binding: ProofBinding {
                    purpose: ProofPurpose::Request,
                    request: &transcript.binding,
                },
            })
            .await
            .unwrap();
        let context = VerificationContext::InboundRequest {
            deployment: &transcript.binding.deployment,
        };
        for outcome in [Assurance::Changed, Assurance::Panicked] {
            assurance.set(Assurance::Configured);
            let acquired = identity
                .verification(VerificationInput {
                    protected: &transcript.request,
                    proof: &proof,
                    context,
                })
                .await
                .unwrap();
            let original = Arc::as_ptr(&acquired);
            assurance.set(outcome);
            let result = identity.record_verification(Ok(acquired), context);
            let Err(IdentityVerificationFailure::Unissued { claims, issuance }) = result else {
                panic!("the verified claim remains outside receipt authority");
            };
            assert_eq!(Arc::as_ptr(&claims), original);
            match (outcome, issuance) {
                (Assurance::Changed, EvidenceIssuance::Refused(IssuanceRefusal::Assurance)) => {}
                (Assurance::Panicked, EvidenceIssuance::Panicked(cause)) => {
                    assert_eq!(
                        cause.downcast_ref::<&'static str>(),
                        Some(&"the fixture issuance panicked")
                    );
                }
                _ => panic!("the exact issuance result is retained"),
            }
        }
    }
}
