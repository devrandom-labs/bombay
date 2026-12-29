//! The identity conformance suite run against the finite simulator and an independent
//! transcript provider.

use super::{
    AuthorityChange, FakeIdentityFixture, GrantScenario, IdentityConformanceFailure,
    IdentityEndpoint, IdentityFixture, IdentityRole, IdentityTranscript, VerificationChange,
    run_identity_conformance,
};
use crate::ports::identity::{
    AuthoritySnapshot, AuthorityTime, AuthorizationDenial, AuthorizationPolicy,
    AuthorizationRefusal, DelegationChain, DelegationGrant, DelegationLimits, EvidenceClaims,
    GrantId, GrantParent, GrantRefusal, IdentityAssurance, IdentityPort, InvalidEvidence,
    ProofEvidence, ProofPurpose, ProtectionInput, RequestBinding, VerificationContext,
    VerificationEpoch, VerificationFailure, VerificationInput,
};
use std::cell::RefCell;
use std::future::{Future, ready};
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::sync::Arc;

const EXPECTED_DENIAL: &[u8] = br#"{"bombay_denial":{"version":1,"code":"forbidden"}}"#;

#[test]
fn forbidden_protects_the_fixed_denial_frame() {
    let protected = AuthorizationDenial::Forbidden.protected_bytes();
    assert_eq!(protected, EXPECTED_DENIAL);
}

#[tokio::test]
async fn finite_simulator_passes_the_public_identity_suite() {
    let fixture = FakeIdentityFixture::default();
    let result = run_identity_conformance(&fixture).await;
    result.expect("finite simulator satisfies the identity contract");
}

#[tokio::test]
async fn independent_provider_passes_using_only_the_public_feature() {
    let fixture = TestFixture::new(RequestBytes::Exact);
    let result = run_identity_conformance(&fixture).await;
    result.expect("independent provider satisfies the identity contract");
}

#[tokio::test]
async fn conformance_reports_the_exact_case_when_a_provider_skips_the_bytes() {
    let fixture = TestFixture::new(RequestBytes::Unchecked);
    let result = run_identity_conformance(&fixture).await;
    let failure = result.expect_err("proof must authenticate the original bytes");
    assert_eq!(failure.case, "ID-05");
    assert!(matches!(
        failure.failure,
        IdentityConformanceFailure::UnexpectedDecision {
            expected: "verification refusal",
            observed: "verified evidence",
        }
    ));
}

type Policy = <FakeIdentityFixture as IdentityFixture>::Policy;
type SetupError = <FakeIdentityFixture as IdentityFixture>::Error;

struct TestFixture {
    authority: Rc<FakeIdentityFixture>,
    verification: Rc<RefCell<VerificationChange>>,
    request_bytes: RequestBytes,
}

#[derive(Clone, Copy)]
enum RequestBytes {
    Exact,
    Unchecked,
}

impl TestFixture {
    fn new(request_bytes: RequestBytes) -> Self {
        Self {
            authority: Rc::new(FakeIdentityFixture::default()),
            verification: Rc::new(RefCell::new(VerificationChange::Restore)),
            request_bytes,
        }
    }
}

impl IdentityFixture for TestFixture {
    type Provider = TranscriptProvider;
    type Policy = Policy;
    type Error = SetupError;

    fn transcript(&self, scenario: GrantScenario) -> Result<IdentityTranscript, Self::Error> {
        self.authority.transcript(scenario)
    }

    fn open(
        &self,
        role: IdentityRole,
    ) -> Result<IdentityEndpoint<Self::Provider, Self::Policy>, Self::Error> {
        let policy = self.authority.open(role)?.policy;
        Ok(IdentityEndpoint {
            policy,
            provider: TranscriptProvider {
                authority: Rc::clone(&self.authority),
                verification: Rc::clone(&self.verification),
                role,
                request_bytes: self.request_bytes,
            },
        })
    }

    fn authority(&self, change: AuthorityChange) -> Result<(), Self::Error> {
        self.authority.authority(change)
    }

    fn verification(&self, change: VerificationChange) -> Result<(), Self::Error> {
        *self.verification.borrow_mut() = change;
        Ok(())
    }
}

struct TranscriptProvider {
    authority: Rc<FakeIdentityFixture>,
    verification: Rc<RefCell<VerificationChange>>,
    role: IdentityRole,
    request_bytes: RequestBytes,
}

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error("unknown signed transcript")]
    Transcript,
    #[error("test authority unavailable: {0:?}")]
    Authority(AuthorizationRefusal<SetupError>),
    #[error("test transcript setup failed: {0}")]
    Setup(#[source] SetupError),
    #[error("test delegation rejected: {0:?}")]
    Delegation(GrantRefusal),
}

const CASES: [GrantScenario; 6] = [
    GrantScenario::Permitted,
    GrantScenario::OperationExcluded,
    GrantScenario::SendCannotStop,
    GrantScenario::SendCannotAdminister,
    GrantScenario::WrongDepth,
    GrantScenario::FreshSession,
];

fn purpose_kind(purpose: ProofPurpose) -> u8 {
    match purpose {
        ProofPurpose::Request => 0x1a,
        ProofPurpose::Forward => 0x4d,
        ProofPurpose::Reply => 0x2b,
        ProofPurpose::Denial => 0x3c,
        ProofPurpose::NodeAdvertisement => 0x5e,
        ProofPurpose::AdvertisementWithdrawal => 0x6f,
        ProofPurpose::TopicPublication => 0x70,
    }
}

fn expected_payload(purpose: ProofPurpose, transcript: &IdentityTranscript) -> Option<&[u8]> {
    match purpose {
        ProofPurpose::Request => Some(&transcript.request),
        ProofPurpose::Forward
        | ProofPurpose::NodeAdvertisement
        | ProofPurpose::AdvertisementWithdrawal
        | ProofPurpose::TopicPublication => None,
        ProofPurpose::Reply => Some(&transcript.reply),
        ProofPurpose::Denial => Some(EXPECTED_DENIAL),
    }
}

impl IdentityPort for TranscriptProvider {
    type Error = TestError;

    fn assurance(&self) -> IdentityAssurance {
        IdentityAssurance::SimulatedTestOnly
    }

    fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, Self::Error>> + 'a {
        ready(self.sign(input))
    }

    fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<Self::Error>>> + 'a
    {
        ready(self.check(input))
    }
}

impl TranscriptProvider {
    fn sign(&self, input: ProtectionInput<'_>) -> Result<Box<[u8]>, TestError> {
        let Some(request) = input.subject.request() else {
            return Err(TestError::Transcript);
        };
        let purpose = input.subject.purpose();
        if signer(purpose) != Some(self.role) {
            return Err(TestError::Transcript);
        }
        for (index, case) in (0_u8..).zip(CASES) {
            let transcript = self.authority.transcript(case).map_err(TestError::Setup)?;
            if &transcript.binding == request
                && expected_payload(purpose, &transcript) == Some(input.protected)
            {
                let policy = self
                    .authority
                    .open(self.role)
                    .map_err(TestError::Setup)?
                    .policy;
                let view = policy
                    .current(&transcript.binding)
                    .map_err(TestError::Authority)?;
                let mut proof = Vec::from([index, purpose_kind(purpose)]);
                proof.extend(view.as_ref().epoch.0.to_be_bytes());
                return Ok(proof.into_boxed_slice());
            }
        }
        Err(TestError::Transcript)
    }

    fn check(
        &self,
        input: VerificationInput<'_>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<TestError>> {
        match *self.verification.borrow() {
            VerificationChange::Stale => return Err(VerificationFailure::Stale(None)),
            VerificationChange::Unavailable => return Err(VerificationFailure::Unavailable(None)),
            VerificationChange::Restore => {}
        }
        let invalid = || VerificationFailure::Invalid(InvalidEvidence::Proof(None));
        let &[index, kind, ref epoch @ ..] = input.proof else {
            return Err(invalid());
        };
        let epoch = <[u8; 8]>::try_from(epoch).map_err(|_wrong_length| invalid())?;
        let epoch = VerificationEpoch(u64::from_be_bytes(epoch));
        let scenario = CASES.get(usize::from(index)).ok_or_else(invalid)?;
        let transcript = self
            .authority
            .transcript(*scenario)
            .map_err(|cause| VerificationFailure::Unavailable(Some(TestError::Setup(cause))))?;
        let purpose = match input.context {
            VerificationContext::InboundRequest { deployment }
                if deployment == &transcript.binding.deployment =>
            {
                ProofPurpose::Request
            }
            VerificationContext::Expected(expected)
                if expected.request() == Some(&transcript.binding) =>
            {
                expected.purpose()
            }
            _ => return Err(VerificationFailure::Invalid(InvalidEvidence::Binding)),
        };
        if signer(purpose).is_none()
            || signer(purpose) == Some(self.role)
            || kind != purpose_kind(purpose)
        {
            return Err(VerificationFailure::Invalid(InvalidEvidence::Purpose));
        }
        let bytes = match (self.request_bytes, purpose) {
            (RequestBytes::Unchecked, ProofPurpose::Request) => input.protected,
            _ => expected_payload(purpose, &transcript)
                .ok_or(VerificationFailure::Invalid(InvalidEvidence::Purpose))?,
        };
        if input.protected != bytes {
            return Err(invalid());
        }
        let policy = self
            .authority
            .open(self.role)
            .map_err(|cause| VerificationFailure::Unavailable(Some(TestError::Setup(cause))))?
            .policy;
        let guard = policy
            .current(&transcript.binding)
            .map_err(|cause| VerificationFailure::Unavailable(Some(TestError::Authority(cause))))?;
        let view = guard.as_ref();
        if epoch != view.epoch {
            return Err(VerificationFailure::Stale(None));
        }
        let proof = match purpose {
            ProofPurpose::Request => ProofEvidence::Request {
                delegation: delegation(&transcript.binding, view).map_err(|cause| {
                    VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
                        TestError::Delegation(cause),
                    )))
                })?,
                binding: transcript.binding,
            },
            ProofPurpose::Forward => ProofEvidence::Forward(transcript.binding),
            ProofPurpose::Reply => ProofEvidence::Reply(transcript.binding),
            ProofPurpose::Denial => ProofEvidence::Denial(transcript.binding),
            ProofPurpose::NodeAdvertisement
            | ProofPurpose::AdvertisementWithdrawal
            | ProofPurpose::TopicPublication => {
                return Err(VerificationFailure::Invalid(InvalidEvidence::Purpose));
            }
        };
        Ok(Arc::new(EvidenceClaims {
            epoch,
            expires_at: AuthorityTime(40),
            proof,
        }))
    }
}

fn signer(purpose: ProofPurpose) -> Option<IdentityRole> {
    match purpose {
        ProofPurpose::Request => Some(IdentityRole::Caller),
        ProofPurpose::Forward
        | ProofPurpose::NodeAdvertisement
        | ProofPurpose::AdvertisementWithdrawal
        | ProofPurpose::TopicPublication => None,
        ProofPurpose::Reply | ProofPurpose::Denial => Some(IdentityRole::Host),
    }
}

fn delegation(
    binding: &RequestBinding,
    view: &AuthoritySnapshot,
) -> Result<DelegationChain, GrantRefusal> {
    let id = "EGRvd25zdHJlYW0tcm9vdAAAAAAAAAAAAAAAAAAAAAAA"
        .parse::<GrantId>()
        .expect("valid grant ID");
    let direct = binding.grant_issuer == view.root.issuer;
    let first = DelegationGrant {
        id: id.clone(),
        deployment: binding.deployment.clone(),
        parent: GrantParent::Root,
        issuer: view.root.issuer.clone(),
        subject: if direct {
            binding.caller.principal.clone()
        } else {
            binding.grant_issuer.clone()
        },
        issuer_revision: view.hosting.controller_revision,
        expires_at: view.root.expires_at,
        scopes: view.root.scopes.clone(),
    };
    let mut grants = vec![first];
    if !direct {
        grants.push(DelegationGrant {
            id: "EGRvd25zdHJlYW0tbGVhZgAAAAAAAAAAAAAAAAAAAAAA"
                .parse::<GrantId>()
                .expect("valid grant ID"),
            deployment: binding.deployment.clone(),
            parent: GrantParent::Delegated(id),
            issuer: binding.grant_issuer.clone(),
            subject: binding.caller.principal.clone(),
            issuer_revision: binding.authority_revision,
            expires_at: view.root.expires_at,
            scopes: view.root.scopes.clone(),
        });
    }
    DelegationChain::new(
        grants,
        DelegationLimits {
            depth: NonZeroUsize::new(2).expect("valid delegation depth"),
            scopes_per_grant: NonZeroUsize::MIN,
        },
    )
}
