use std::cell::{Cell, Ref, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::future::{Future, ready};
use std::num::NonZeroUsize;
use std::ops::Deref;
use std::rc::Rc;
use std::sync::Arc;

use crate::ports::identity::{
    ActorHost, AuthoritySnapshot, AuthorityTime, AuthorizationPolicy, AuthorizationRefusal,
    CallerAuthority, CallerSession, DelegationChain, DelegationDepth, DelegationGrant,
    DelegationLimits, DelegationRoot, DeploymentId, EvidenceClaims, GrantId, GrantParent,
    HostedActor, HostingGrant, IdentityAssurance, IdentityNameError, IdentityPort, InvalidEvidence,
    IssuerAuthority, Operation, OperationPermission, PrincipalAid, ProofEvidence, ProofPurpose,
    ProtectionInput, RequestBinding, RequestScope, ScopedActorId, VerificationContext,
    VerificationEpoch, VerificationFailure, VerificationInput,
};
use crate::ports::transport::Endpoint;

pub(super) const GRANT_EXPIRY: AuthorityTime = AuthorityTime(32);
const ROOT_EXPIRY: AuthorityTime = AuthorityTime(48);
const EVIDENCE_EXPIRY: AuthorityTime = AuthorityTime(64);
const HOSTING_EXPIRY: AuthorityTime = AuthorityTime(80);
const REVISION: u64 = 1;
const PROOF_LIMIT: usize = 128;
const BYTE_LIMIT: usize = 256;

pub(super) fn name<Name: TryFrom<Box<str>, Error = IdentityNameError>>(value: &str) -> Name {
    Name::try_from(value.into()).expect("valid fixture identity name")
}

pub(super) fn deployment() -> DeploymentId {
    name("simulated-counter")
}

pub(super) fn issuer() -> PrincipalAid {
    "DGNvdW50ZXItYnJva2VyAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse()
        .expect("valid fixture identifier")
}

pub(super) fn caller(endpoint: &Endpoint) -> CallerSession {
    CallerSession {
        principal: PrincipalAid::try_from(endpoint.node().as_ref().clone())
            .expect("valid node identifier"),
        runtime: endpoint.session().clone(),
    }
}

pub(super) fn binding(from: &Endpoint, target: ActorHost, sequence: u64) -> RequestBinding {
    RequestBinding {
        caller: caller(from),
        deployment: deployment(),
        scope: scope(),
        target,
        sequence,
        grant_issuer: issuer(),
        authority_revision: REVISION,
        forwarding: None,
    }
}

fn scope() -> RequestScope {
    RequestScope {
        tenant: name("simulation"),
        actor: ScopedActorId {
            controller: "DGNvdW50ZXItY29udHJvbGxlcgAAAAAAAAAAAAAAAAAA"
                .parse()
                .expect("valid fixture identifier"),
            name: name("counter"),
        },
        protocol: name("counter-v1"),
        operation: Operation {
            name: name("Increment"),
            permission: OperationPermission::Send,
        },
    }
}

fn delegation(request: &RequestBinding) -> DelegationChain {
    let parent = "EGNvdW50ZXItcGFyZW50AAAAAAAAAAAAAAAAAAAAAAAA"
        .parse::<GrantId>()
        .expect("valid fixture grant");
    let scopes = BTreeSet::from([scope()]);
    DelegationChain::new(
        vec![
            DelegationGrant {
                id: parent.clone(),
                deployment: deployment(),
                parent: GrantParent::Root,
                issuer: scope().actor.controller,
                subject: issuer(),
                issuer_revision: REVISION,
                expires_at: GRANT_EXPIRY,
                scopes: scopes.clone(),
            },
            DelegationGrant {
                id: "EGNvdW50ZXItbGVhZgAAAAAAAAAAAAAAAAAAAAAAAAAA"
                    .parse()
                    .expect("valid fixture identifier"),
                deployment: deployment(),
                parent: GrantParent::Delegated(parent),
                issuer: issuer(),
                subject: request.caller.principal.clone(),
                issuer_revision: REVISION,
                expires_at: GRANT_EXPIRY,
                scopes,
            },
        ],
        DelegationLimits {
            depth: NonZeroUsize::new(2).expect("two fixture grants"),
            scopes_per_grant: NonZeroUsize::MIN,
        },
    )
    .expect("fixture delegation is within the configured limits")
}

pub(super) type Directory = Rc<RefCell<Authority>>;

pub(super) struct Authority {
    hosting: Vec<ActorHost>,
    issuers: BTreeMap<PrincipalAid, IssuerAuthority>,
    callers: BTreeMap<CallerSession, Caller>,
    epoch: VerificationEpoch,
    keys: BTreeMap<PrincipalAid, u64>,
    proofs: Vec<ProofRecord>,
}

struct Caller {
    endpoint: Endpoint,
    status: CallerAuthority,
}

impl Authority {
    pub(super) fn new() -> Self {
        let issuers = BTreeMap::from([
            (
                scope().actor.controller,
                IssuerAuthority::Active { revision: REVISION },
            ),
            (issuer(), IssuerAuthority::Active { revision: REVISION }),
        ]);
        Self {
            hosting: Vec::new(),
            issuers,
            callers: BTreeMap::new(),
            epoch: VerificationEpoch(1),
            keys: BTreeMap::new(),
            proofs: Vec::new(),
        }
    }

    pub(super) fn rehost(&mut self, placement: &ActorHost, endpoint: &Endpoint) {
        let session = caller(endpoint);
        self.hosting.retain(|entry| entry.node != placement.node);
        self.hosting.push(placement.clone());
        for (registered, current) in &mut self.callers {
            if registered.principal == session.principal {
                current.status = CallerAuthority::Retired;
            }
        }
        self.callers.insert(
            session,
            Caller {
                endpoint: endpoint.clone(),
                status: CallerAuthority::Current,
            },
        );
    }

    pub(super) fn reply_to(&self, session: &CallerSession) -> Option<&Endpoint> {
        self.callers.get(session).map(|entry| &entry.endpoint)
    }

    pub(super) fn revoke(&mut self, principal: PrincipalAid) {
        self.issuers.insert(principal, IssuerAuthority::Revoked);
    }

    pub(super) fn rotate(&mut self, principal: PrincipalAid) {
        let revision = self.keys.entry(principal).or_insert(REVISION);
        *revision = revision.checked_add(1).expect("finite key changes");
        self.epoch.0 = self.epoch.0.checked_add(1).expect("finite proof epochs");
    }

    fn revision(&self, principal: &PrincipalAid) -> u64 {
        self.keys.get(principal).copied().unwrap_or(REVISION)
    }
}

pub(super) struct Policy {
    directory: Directory,
    now: Rc<Cell<AuthorityTime>>,
}

pub(super) struct AuthorityLoan<'a> {
    _authority: Ref<'a, Authority>,
    snapshot: AuthoritySnapshot,
}

impl Policy {
    pub(super) fn new(directory: Directory, now: Rc<Cell<AuthorityTime>>) -> Self {
        Self { directory, now }
    }
}

impl Deref for AuthorityLoan<'_> {
    type Target = AuthoritySnapshot;

    fn deref(&self) -> &Self::Target {
        &self.snapshot
    }
}

impl AuthorizationPolicy for Policy {
    type Error = Infallible;
    type Guard<'a> = AuthorityLoan<'a>;

    fn current<'a>(
        &'a self,
        request: &RequestBinding,
    ) -> Result<Self::Guard<'a>, AuthorizationRefusal<Self::Error>> {
        let authority = self.directory.borrow();
        let placement = authority
            .hosting
            .iter()
            .find(|entry| entry.node == request.target.node)
            .ok_or(AuthorizationRefusal::Hosting)?;
        let scope = scope();
        let snapshot = AuthoritySnapshot {
            epoch: authority.epoch,
            now: self.now.get(),
            caller: authority
                .callers
                .get(&request.caller)
                .map_or(CallerAuthority::Unknown, |entry| entry.status),
            hosting: HostingGrant {
                deployment: deployment(),
                target: HostedActor {
                    actor: scope.actor.clone(),
                    placement: placement.clone(),
                },
                controller_revision: REVISION,
                expires_at: HOSTING_EXPIRY,
            },
            root: DelegationRoot {
                deployment: deployment(),
                issuer: scope.actor.controller.clone(),
                expires_at: ROOT_EXPIRY,
                depth: DelegationDepth::Exactly(NonZeroUsize::new(2).expect("two fixture grants")),
                scopes: BTreeSet::from([scope]),
            },
            issuers: authority.issuers.clone(),
            local_delegation: Some(delegation(request)),
        };
        Ok(AuthorityLoan {
            _authority: authority,
            snapshot,
        })
    }
}

struct ProofRecord {
    protected: Arc<[u8]>,
    binding: RequestBinding,
    purpose: ProofPurpose,
    signer: PrincipalAid,
    revision: u64,
}

pub(super) struct Provider {
    endpoint: Endpoint,
    directory: Directory,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub(super) enum ProofError {
    #[error("unknown fixture transcript")]
    UnknownTranscript,
    #[error("fixture endpoint cannot protect this transcript")]
    WrongEndpoint,
    #[error("fixture transcript exceeds the byte limit")]
    ByteLimit,
    #[error("fixture proof record limit reached")]
    RecordLimit,
    #[error("fixture signer key revision has changed")]
    KeyRevision,
}

impl Provider {
    pub(super) fn new(endpoint: Endpoint, directory: Directory) -> Self {
        Self {
            endpoint,
            directory,
        }
    }

    fn protect_transcript(&self, input: ProtectionInput<'_>) -> Result<Box<[u8]>, ProofError> {
        let Some(request) = input.subject.request() else {
            return Err(ProofError::WrongEndpoint);
        };
        let purpose = input.subject.purpose();
        match purpose {
            ProofPurpose::Request if request.caller == caller(&self.endpoint) => {}
            ProofPurpose::Reply | ProofPurpose::Denial
                if &request.target.node == self.endpoint.node()
                    && &request.target.runtime == self.endpoint.session() => {}
            _ => return Err(ProofError::WrongEndpoint),
        }
        if input.protected.len() > BYTE_LIMIT {
            return Err(ProofError::ByteLimit);
        }
        let mut authority = self.directory.borrow_mut();
        if authority.proofs.len() == PROOF_LIMIT {
            return Err(ProofError::RecordLimit);
        }
        let signer = caller(&self.endpoint).principal;
        let index = u64::try_from(authority.proofs.len()).expect("bounded fixture proof index");
        let revision = authority.revision(&signer);
        authority.proofs.push(ProofRecord {
            protected: Arc::from(input.protected),
            binding: request.clone(),
            purpose,
            signer,
            revision,
        });
        Ok(Box::new(index.to_be_bytes()))
    }

    fn verify_transcript(
        &self,
        input: VerificationInput<'_>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<ProofError>> {
        let authority = self.directory.borrow();
        let record = <[u8; 8]>::try_from(input.proof)
            .ok()
            .and_then(|id| usize::try_from(u64::from_be_bytes(id)).ok())
            .and_then(|id| authority.proofs.get(id))
            .filter(|record| record.protected.as_ref() == input.protected)
            .ok_or(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
                ProofError::UnknownTranscript,
            ))))?;
        if authority.revision(&record.signer) != record.revision {
            return Err(VerificationFailure::Stale(Some(ProofError::KeyRevision)));
        }
        let request = &record.binding;
        let expected = match input.context {
            VerificationContext::InboundRequest { deployment } => {
                if &request.deployment != deployment {
                    return Err(VerificationFailure::Invalid(InvalidEvidence::Binding));
                }
                ProofPurpose::Request
            }
            VerificationContext::Expected(expected) => {
                if expected.request() != Some(request) {
                    return Err(VerificationFailure::Invalid(InvalidEvidence::Binding));
                }
                expected.purpose()
            }
            VerificationContext::InboundAdvertisement { .. }
            | VerificationContext::InboundWithdrawal { .. }
            | VerificationContext::InboundTopicPublication { .. } => {
                return Err(VerificationFailure::Invalid(InvalidEvidence::Purpose));
            }
        };
        if record.purpose != expected {
            return Err(VerificationFailure::Invalid(InvalidEvidence::Purpose));
        }
        let proof = match record.purpose {
            ProofPurpose::Request => ProofEvidence::Request {
                binding: request.clone(),
                delegation: delegation(request),
            },
            ProofPurpose::Forward => ProofEvidence::Forward(request.clone()),
            ProofPurpose::Reply => ProofEvidence::Reply(request.clone()),
            ProofPurpose::Denial => ProofEvidence::Denial(request.clone()),
            ProofPurpose::NodeAdvertisement
            | ProofPurpose::AdvertisementWithdrawal
            | ProofPurpose::TopicPublication => {
                return Err(VerificationFailure::Invalid(InvalidEvidence::Purpose));
            }
        };
        Ok(Arc::new(EvidenceClaims {
            epoch: authority.epoch,
            expires_at: EVIDENCE_EXPIRY,
            proof,
        }))
    }
}

impl IdentityPort for Provider {
    type Error = ProofError;

    fn assurance(&self) -> IdentityAssurance {
        IdentityAssurance::SimulatedTestOnly
    }

    fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<Self::Error>>> + 'a
    {
        ready(self.verify_transcript(input))
    }

    fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, Self::Error>> + 'a {
        ready(self.protect_transcript(input))
    }
}
