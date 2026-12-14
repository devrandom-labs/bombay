use super::{
    AuthorityChange, GrantScenario, IdentityEndpoint, IdentityFixture, IdentityRole,
    IdentityTranscript, VerificationChange,
};
use crate::ports::identity::{
    ActorHost, AuthoritySnapshot, AuthorityTime, AuthorizationPolicy, AuthorizationRefusal,
    CallerAuthority, CallerSession, DelegationChain, DelegationDepth, DelegationGrant,
    DelegationLimits, DelegationRoot, EvidenceClaims, GrantParent, GrantRefusal, HostedActor,
    HostingGrant, IdentityAssurance, IdentityNameError, IdentityPort, InvalidEvidence,
    IssuerAuthority, Operation, OperationPermission, PrincipalAid, ProofEvidence, ProofPurpose,
    ProofSubject, ProtectionInput, RequestBinding, RequestScope, ScopedActorId,
    VerificationContext, VerificationEpoch, VerificationFailure, VerificationInput,
};
use std::collections::{BTreeMap, BTreeSet};
use std::future::{Future, ready};
use std::num::NonZeroUsize;
use std::ops::Deref;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

const TWO: NonZeroUsize = NonZeroUsize::new(2).expect("valid fixture bound");
const MAX_PROTECTED_BYTES: usize = 4096;
const MAX_RECORDS: usize = 64;
const GRANT_EXPIRY: AuthorityTime = AuthorityTime(32);
const EVIDENCE_EXPIRY: AuthorityTime = AuthorityTime(40);
const HOSTING_EXPIRY: AuthorityTime = AuthorityTime(48);
const CONTROLLER_REVISION: u64 = 3;
const BROKER_REVISION: u64 = 5;

const SCENARIOS: [GrantScenario; 6] = [
    GrantScenario::Permitted,
    GrantScenario::OperationExcluded,
    GrantScenario::SendCannotStop,
    GrantScenario::SendCannotAdminister,
    GrantScenario::WrongDepth,
    GrantScenario::FreshSession,
];

/// A bounded proof simulator over the exact bytes recorded by a test fixture.
///
/// It never supplies cryptographic assurance. A recorded proof is only a
/// locator for the exact bytes and binding retained by the fixture.
pub struct FakeIdentityProvider {
    role: IdentityRole,
    state: Arc<Mutex<FixtureState>>,
}

/// A fresh finite simulator with two current caller sessions and a delegating broker.
///
/// Use its [`IdentityFixture`] implementation to get the ports and to control
/// verification and authority changes. The ports share the fixture's live state.
pub struct FakeIdentityFixture {
    state: Arc<Mutex<FixtureState>>,
}

pub struct FakeAuthority {
    state: Arc<Mutex<FixtureState>>,
}

pub struct FakeAuthorityGuard<'a> {
    _lease: MutexGuard<'a, FixtureState>,
    snapshot: AuthoritySnapshot,
}

#[derive(Debug, thiserror::Error)]
pub enum FakeIdentityError {
    #[error("the test fixture does not recognize the operation, role, or session")]
    Scenario,
    #[error("the test fixture retained proof limit was reached")]
    RecordLimit,
    #[error("the test fixture protected byte limit was exceeded")]
    ByteLimit,
    #[error("the test fixture could not construct its signed delegation: {0:?}")]
    Delegation(GrantRefusal),
    #[error("the test fixture clock or verification epoch moved backward")]
    Time,
    #[error("the test fixture state is poisoned")]
    Poisoned,
}

struct FixtureState {
    bindings: [RequestBinding; SCENARIOS.len()],
    records: Vec<ProofRecord>,
    now: AuthorityTime,
    epoch: VerificationEpoch,
    verification: VerificationChange,
    issuers: BTreeMap<PrincipalAid, IssuerAuthority>,
    callers: [CallerAuthority; 2],
    access: AuthorityAccess,
}

enum AuthorityAccess {
    Current,
    Unavailable,
}

struct ProofRecord {
    protected: Box<[u8]>,
    claims: Arc<EvidenceClaims>,
}

impl Default for FakeIdentityFixture {
    fn default() -> Self {
        let permitted = RequestBinding {
            caller: CallerSession {
                principal: "DGZpeHR1cmUtY2FsbGVyAAAAAAAAAAAAAAAAAAAAAAAA"
                    .parse()
                    .expect("valid fixture identifier"),
                runtime: name("fixture-caller-runtime"),
            },
            deployment: name("fixture-deployment"),
            scope: RequestScope {
                tenant: name("fixture-tenant"),
                actor: ScopedActorId {
                    controller: "DGZpeHR1cmUtY29udHJvbGxlcgAAAAAAAAAAAAAAAAAA"
                        .parse()
                        .expect("valid fixture identifier"),
                    name: name("fixture-counter"),
                },
                protocol: name("fixture-counter-v1"),
                operation: Operation {
                    name: name("Read"),
                    permission: OperationPermission::Send,
                },
            },
            target: ActorHost {
                node: "EGZpeHR1cmUtbm9kZQAAAAAAAAAAAAAAAAAAAAAAAAAA"
                    .parse()
                    .expect("valid fixture identifier"),
                runtime: name("fixture-host-runtime"),
                generation: 1,
            },
            sequence: 7,
            grant_issuer: "DGZpeHR1cmUtYnJva2VyAAAAAAAAAAAAAAAAAAAAAAAA"
                .parse()
                .expect("valid fixture identifier"),
            authority_revision: BROKER_REVISION,
            forwarding: None,
        };
        let issuers = active_issuers(&permitted);
        let bindings = SCENARIOS.map(|scenario| {
            let mut binding = permitted.clone();
            match scenario {
                GrantScenario::Permitted => {}
                GrantScenario::OperationExcluded => {
                    binding.scope.operation.name = name("Increment");
                }
                GrantScenario::SendCannotStop => {
                    binding.scope.operation.permission = OperationPermission::Stop;
                }
                GrantScenario::SendCannotAdminister => {
                    binding.scope.operation.permission = OperationPermission::Administer;
                }
                GrantScenario::WrongDepth => {
                    binding.grant_issuer = binding.scope.actor.controller.clone();
                    binding.authority_revision = CONTROLLER_REVISION;
                }
                GrantScenario::FreshSession => {
                    binding.caller.runtime = name("fixture-next-runtime");
                }
            }
            binding
        });
        Self {
            state: Arc::new(Mutex::new(FixtureState {
                bindings,
                records: Vec::new(),
                now: AuthorityTime(1),
                epoch: VerificationEpoch(1),
                verification: VerificationChange::Restore,
                issuers,
                callers: [CallerAuthority::Current; 2],
                access: AuthorityAccess::Current,
            })),
        }
    }
}

fn name<Name: TryFrom<Box<str>, Error = IdentityNameError>>(value: &str) -> Name {
    Name::try_from(value.into()).expect("fixture uses valid identity names")
}

fn active_issuers(binding: &RequestBinding) -> BTreeMap<PrincipalAid, IssuerAuthority> {
    BTreeMap::from([
        (
            binding.scope.actor.controller.clone(),
            IssuerAuthority::Active {
                revision: CONTROLLER_REVISION,
            },
        ),
        (
            binding.grant_issuer.clone(),
            IssuerAuthority::Active {
                revision: BROKER_REVISION,
            },
        ),
    ])
}

fn lock(state: &Mutex<FixtureState>) -> Result<MutexGuard<'_, FixtureState>, FakeIdentityError> {
    state.lock().map_err(|poisoned: PoisonError<_>| {
        drop(poisoned);
        FakeIdentityError::Poisoned
    })
}

impl IdentityFixture for FakeIdentityFixture {
    type Provider = FakeIdentityProvider;
    type Policy = FakeAuthority;
    type Error = FakeIdentityError;

    fn transcript(&self, scenario: GrantScenario) -> Result<IdentityTranscript, Self::Error> {
        let state = lock(&self.state)?;
        Ok(IdentityTranscript {
            binding: state.binding(scenario).clone(),
            request: Box::from(&b"fixture request"[..]),
            reply: Box::from(&b"fixture reply"[..]),
        })
    }

    fn open(
        &self,
        role: IdentityRole,
    ) -> Result<IdentityEndpoint<Self::Provider, Self::Policy>, Self::Error> {
        Ok(IdentityEndpoint {
            provider: FakeIdentityProvider {
                role,
                state: Arc::clone(&self.state),
            },
            policy: FakeAuthority {
                state: Arc::clone(&self.state),
            },
        })
    }

    fn authority(&self, change: AuthorityChange) -> Result<(), Self::Error> {
        lock(&self.state)?.apply(change)
    }

    fn verification(&self, change: VerificationChange) -> Result<(), Self::Error> {
        lock(&self.state)?.verification = change;
        Ok(())
    }
}

impl FixtureState {
    fn binding(&self, scenario: GrantScenario) -> &RequestBinding {
        let slot = match scenario {
            GrantScenario::Permitted => 0,
            GrantScenario::OperationExcluded => 1,
            GrantScenario::SendCannotStop => 2,
            GrantScenario::SendCannotAdminister => 3,
            GrantScenario::WrongDepth => 4,
            GrantScenario::FreshSession => 5,
        };
        &self.bindings[slot]
    }

    fn caller_slot(&self, caller: &CallerSession) -> Option<usize> {
        [GrantScenario::Permitted, GrantScenario::FreshSession]
            .into_iter()
            .position(|scenario| self.binding(scenario).caller == *caller)
    }

    fn apply(&mut self, change: AuthorityChange) -> Result<(), FakeIdentityError> {
        match change {
            AuthorityChange::Revoke(issuer) => {
                *self.issuer(&issuer)? = IssuerAuthority::Revoked;
            }
            AuthorityChange::Rotate { issuer, revision } => {
                *self.issuer(&issuer)? = IssuerAuthority::Active { revision };
            }
            AuthorityChange::AdvanceEpoch(epoch) if epoch.0 >= self.epoch.0 => self.epoch = epoch,
            AuthorityChange::Advance(now) if now >= self.now => self.now = now,
            AuthorityChange::AdvanceEpoch(_) | AuthorityChange::Advance(_) => {
                return Err(FakeIdentityError::Time);
            }
            AuthorityChange::Retire(caller) => {
                let slot = self
                    .caller_slot(&caller)
                    .ok_or(FakeIdentityError::Scenario)?;
                self.callers[slot] = CallerAuthority::Retired;
            }
            AuthorityChange::Unavailable => self.access = AuthorityAccess::Unavailable,
            AuthorityChange::Restore => {
                self.access = AuthorityAccess::Current;
                self.issuers = active_issuers(self.binding(GrantScenario::Permitted));
            }
        }
        Ok(())
    }

    fn issuer(
        &mut self,
        principal: &PrincipalAid,
    ) -> Result<&mut IssuerAuthority, FakeIdentityError> {
        self.issuers
            .get_mut(principal)
            .ok_or(FakeIdentityError::Scenario)
    }

    fn delegation(&self, binding: &RequestBinding) -> Result<DelegationChain, GrantRefusal> {
        let permitted = self.binding(GrantScenario::Permitted);
        let parent_id = "EGZpeHR1cmUtcGFyZW50AAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("valid fixture identifier");
        let scopes = BTreeSet::from([permitted.scope.clone()]);
        let grants = if *binding == *self.binding(GrantScenario::WrongDepth) {
            vec![DelegationGrant {
                id: parent_id,
                deployment: binding.deployment.clone(),
                parent: GrantParent::Root,
                issuer: permitted.scope.actor.controller.clone(),
                subject: binding.caller.principal.clone(),
                issuer_revision: CONTROLLER_REVISION,
                expires_at: GRANT_EXPIRY,
                scopes,
            }]
        } else {
            vec![
                DelegationGrant {
                    id: parent_id.clone(),
                    deployment: binding.deployment.clone(),
                    parent: GrantParent::Root,
                    issuer: permitted.scope.actor.controller.clone(),
                    subject: permitted.grant_issuer.clone(),
                    issuer_revision: CONTROLLER_REVISION,
                    expires_at: GRANT_EXPIRY,
                    scopes: scopes.clone(),
                },
                DelegationGrant {
                    id: "EGZpeHR1cmUtbGVhZgAAAAAAAAAAAAAAAAAAAAAAAAAA"
                        .parse()
                        .expect("valid fixture identifier"),
                    deployment: binding.deployment.clone(),
                    parent: GrantParent::Delegated(parent_id),
                    issuer: permitted.grant_issuer.clone(),
                    subject: binding.caller.principal.clone(),
                    issuer_revision: BROKER_REVISION,
                    expires_at: GRANT_EXPIRY,
                    scopes,
                },
            ]
        };
        DelegationChain::new(
            grants,
            DelegationLimits {
                depth: TWO,
                scopes_per_grant: NonZeroUsize::MIN,
            },
        )
    }
}

impl AuthorizationPolicy for FakeAuthority {
    type Error = FakeIdentityError;
    type Guard<'a> = FakeAuthorityGuard<'a>;

    fn current<'a>(
        &'a self,
        request: &RequestBinding,
    ) -> Result<Self::Guard<'a>, AuthorizationRefusal<Self::Error>> {
        let lease =
            lock(&self.state).map_err(|cause| AuthorizationRefusal::Unavailable(Some(cause)))?;
        if matches!(lease.access, AuthorityAccess::Unavailable) {
            return Err(AuthorizationRefusal::Unavailable(None));
        }
        let configured = lease.binding(GrantScenario::Permitted);
        let caller = lease.caller_slot(&request.caller);
        let current = caller.map_or(CallerAuthority::Unknown, |slot| lease.callers[slot]);
        let local_delegation = caller
            .map(|_| lease.delegation(request))
            .transpose()
            .map_err(AuthorizationRefusal::Delegation)?;
        let snapshot = AuthoritySnapshot {
            epoch: lease.epoch,
            now: lease.now,
            caller: current,
            hosting: HostingGrant {
                deployment: configured.deployment.clone(),
                target: HostedActor {
                    actor: configured.scope.actor.clone(),
                    placement: configured.target.clone(),
                },
                controller_revision: CONTROLLER_REVISION,
                expires_at: HOSTING_EXPIRY,
            },
            root: DelegationRoot {
                deployment: configured.deployment.clone(),
                issuer: configured.scope.actor.controller.clone(),
                expires_at: GRANT_EXPIRY,
                depth: DelegationDepth::Exactly(TWO),
                scopes: BTreeSet::from([configured.scope.clone()]),
            },
            issuers: lease.issuers.clone(),
            local_delegation,
        };
        Ok(FakeAuthorityGuard {
            _lease: lease,
            snapshot,
        })
    }
}

impl Deref for FakeAuthorityGuard<'_> {
    type Target = AuthoritySnapshot;

    fn deref(&self) -> &Self::Target {
        &self.snapshot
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

impl IdentityPort for FakeIdentityProvider {
    type Error = FakeIdentityError;

    fn assurance(&self) -> IdentityAssurance {
        IdentityAssurance::SimulatedTestOnly
    }

    fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, Self::Error>> + 'a {
        ready(self.issue_proof(input))
    }

    fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<Self::Error>>> + 'a
    {
        ready(self.check_proof(input))
    }
}

impl FakeIdentityProvider {
    fn issue_proof(&self, input: ProtectionInput<'_>) -> Result<Box<[u8]>, FakeIdentityError> {
        let mut state = lock(&self.state)?;
        let Some(binding) = input.subject.request() else {
            return Err(FakeIdentityError::Scenario);
        };
        let purpose = input.subject.purpose();
        if signer(purpose) != Some(self.role) || !state.bindings.contains(binding) {
            return Err(FakeIdentityError::Scenario);
        }
        if input.protected.len() > MAX_PROTECTED_BYTES {
            return Err(FakeIdentityError::ByteLimit);
        }
        if state.records.len() == MAX_RECORDS {
            return Err(FakeIdentityError::RecordLimit);
        }
        let locator = u8::try_from(state.records.len())
            .map_err(|_out_of_range| FakeIdentityError::RecordLimit)?;
        let proof = match input.subject {
            ProofSubject::Request(request) => ProofEvidence::Request {
                delegation: state
                    .delegation(request)
                    .map_err(FakeIdentityError::Delegation)?,
                binding: request.clone(),
            },
            ProofSubject::Forward(_)
            | ProofSubject::NodeAdvertisement(_)
            | ProofSubject::AdvertisementWithdrawal(_)
            | ProofSubject::TopicPublication(_) => return Err(FakeIdentityError::Scenario),
            ProofSubject::Reply(request) => ProofEvidence::Reply(request.clone()),
            ProofSubject::Denial(request) => ProofEvidence::Denial(request.clone()),
        };
        let claims = Arc::new(EvidenceClaims {
            proof,
            expires_at: EVIDENCE_EXPIRY,
            epoch: state.epoch,
        });
        state.records.push(ProofRecord {
            protected: input.protected.into(),
            claims,
        });
        Ok(Box::from([locator]))
    }

    fn check_proof(
        &self,
        input: VerificationInput<'_>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<FakeIdentityError>> {
        let state =
            lock(&self.state).map_err(|cause| VerificationFailure::Unavailable(Some(cause)))?;
        match state.verification {
            VerificationChange::Stale => return Err(VerificationFailure::Stale(None)),
            VerificationChange::Unavailable => return Err(VerificationFailure::Unavailable(None)),
            VerificationChange::Restore => {}
        }
        let invalid_proof = || VerificationFailure::Invalid(InvalidEvidence::Proof(None));
        let &[locator] = input.proof else {
            return Err(invalid_proof());
        };
        let record = state
            .records
            .get(usize::from(locator))
            .ok_or_else(invalid_proof)?;
        if record.protected.as_ref() != input.protected {
            return Err(invalid_proof());
        }
        let purpose = record.claims.purpose();
        match input.context {
            VerificationContext::Expected(expected) => {
                if expected.purpose() != purpose {
                    return Err(VerificationFailure::Invalid(InvalidEvidence::Purpose));
                }
                if record.claims.subject() != expected {
                    return Err(VerificationFailure::Invalid(InvalidEvidence::Binding));
                }
            }
            VerificationContext::InboundRequest { deployment } => {
                if deployment != record.claims.deployment() {
                    return Err(VerificationFailure::Invalid(InvalidEvidence::Binding));
                }
                if purpose != ProofPurpose::Request {
                    return Err(VerificationFailure::Invalid(InvalidEvidence::Purpose));
                }
            }
            VerificationContext::InboundAdvertisement { .. }
            | VerificationContext::InboundWithdrawal { .. }
            | VerificationContext::InboundTopicPublication { .. } => {
                return Err(VerificationFailure::Invalid(InvalidEvidence::Purpose));
            }
        }
        if signer(purpose).is_none() || signer(purpose) == Some(self.role) {
            return Err(VerificationFailure::Invalid(InvalidEvidence::Purpose));
        }
        if record.claims.epoch != state.epoch || state.now >= record.claims.expires_at {
            return Err(VerificationFailure::Stale(None));
        }
        Ok(Arc::clone(&record.claims))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ports::identity::{DeploymentMode, Identity};

    #[test]
    fn hosting_requires_the_controller_cesr_code_as_well_as_its_payload() {
        let fixture = FakeIdentityFixture::default();
        let request = fixture
            .transcript(GrantScenario::Permitted)
            .unwrap()
            .binding;
        let endpoint = fixture.open(IdentityRole::Caller).unwrap();
        let identity = Identity::new(
            DeploymentMode::ExplicitTest,
            request.deployment.clone(),
            endpoint.provider,
            endpoint.policy,
        )
        .unwrap();
        assert!(identity.authorize_outgoing(&request).is_ok());

        let controller = &request.scope.actor.controller;
        let alternate = "BGZpeHR1cmUtY29udHJvbGxlcgAAAAAAAAAAAAAAAAAA"
            .parse::<PrincipalAid>()
            .unwrap();
        assert_eq!(
            alternate.as_ref().as_prefixer().unwrap().raw(),
            controller.as_ref().as_prefixer().unwrap().raw()
        );
        {
            let mut state = lock(&fixture.state).unwrap();
            let revision = state.issuers.remove(controller).unwrap();
            state.issuers.insert(alternate, revision);
        }
        assert!(matches!(
            identity.authorize_outgoing(&request),
            Err(AuthorizationRefusal::Hosting)
        ));
    }

    #[tokio::test]
    async fn simulator_bounds_protected_bytes_and_retained_proof_pairs() {
        let fixture = FakeIdentityFixture::default();
        let transcript = fixture.transcript(GrantScenario::Permitted).unwrap();
        let caller = fixture.open(IdentityRole::Caller).unwrap().provider;
        let subject = ProofSubject::Request(&transcript.binding);

        let over_limit = vec![0; MAX_PROTECTED_BYTES + 1];
        let refused = caller
            .protect(ProtectionInput {
                protected: &over_limit,
                subject,
            })
            .await;
        assert!(matches!(refused, Err(FakeIdentityError::ByteLimit)));

        let at_limit = vec![0; MAX_PROTECTED_BYTES];
        let input = ProtectionInput {
            protected: &at_limit,
            subject,
        };
        for _ in 0..MAX_RECORDS {
            let proof = caller.protect(input).await;
            assert!(proof.is_ok());
        }
        let refused = caller.protect(input).await;
        assert!(matches!(refused, Err(FakeIdentityError::RecordLimit)));
    }
}
