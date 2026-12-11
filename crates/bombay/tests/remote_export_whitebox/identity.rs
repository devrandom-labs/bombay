//! Typed proof routing through native Export and the actor mailbox.
use super::super::super::RemoteRuntimeId;
use super::super::super::export::SubmissionOriginal;
use super::super::super::export::{
    Attempt, ExportProtocol, IdentityExportConfig, SubmissionPermission, reply, submission,
};
use super::super::super::identity::{
    FORBIDDEN, IdentityDeployment, IdentityPreflight, NodeIdentity,
};
use super::{
    Counter, CounterMessage, CounterValue, EndpointRole, Export, ExportError, ExportLimits,
    Exports, MailAddr, RefusalRetention, TrySendError, User, configuration, limits,
};
use crate::App;
use crate::MailboxCapacity;
use crate::actors::ActorExt;
use crate::application::node::NodeHandle;
use crate::application::node::whitebox;
use crate::ports::identity::{
    ActorHost, ActorName, AuthoritySnapshot, AuthorityTime, AuthorizationPolicy,
    AuthorizationRefusal, CallerAuthority, CallerSession, DelegationChain, DelegationDepth,
    DelegationGrant, DelegationLimits, DelegationRoot, DeploymentId, DeploymentMode,
    EvidenceClaims, EvidenceIssuance, GrantId, GrantParent, GrantRefusal, HostedActor,
    HostingGrant, Identity, IdentityAssurance, IdentityPort, IdentityVerificationFailure,
    InvalidEvidence, IssuerAuthority, NodeAid, Operation, OperationName, OperationPermission,
    PrincipalAid, ProofEvidence, ProofPurpose, ProtectionInput, ProtocolName, ReplayRefusal,
    RequestBinding, RequestScope, RuntimeSessionId, ScopedActorId, TenantId, VerificationContext,
    VerificationEpoch, VerificationFailure, VerificationInput, VerifiedEvidence,
};
use crate::remote::InstalledFamilies;
use crate::remote::NodeRun;
use crate::remote::NodeWork;
use behavior::{Behavior, EstablishedActor, EstablishedRecipient};
use behavior_actors::StopOnShutdown;
use core::future::Future;
use core::ops::Deref;
use core::pin::{Pin, pin};
use core::task::{Context, Poll};
use futures_util::FutureExt;
use futures_util::future::Either;
use serde::{Deserialize, Serialize};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::num::NonZeroUsize;
use std::panic::resume_unwind;
use std::sync::{Arc, Mutex, MutexGuard, mpsc};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::timeout;
use zenoh::Session;
use zenoh::query::{ConsolidationMode, Reply};
use zenoh::sample::Locality;

#[cfg(all(feature = "durable", not(bombay_layer_check)))]
#[path = "identity/durable.rs"]
mod durable;

#[path = "../application_clients/node_exports/actors.rs"]
#[allow(
    clippy::duplicate_mod,
    dead_code,
    unfulfilled_lint_expectations,
    reason = "reuse the native Counter topology without the separate entity suite or its lint expectations"
)]
mod actors;

const REQUEST_PROOF: &[u8] = b"recorded request";
const ALTERNATE_PROOF: &[u8] = b"recorded alternate delegation";
const REPLY_PROOF: &[u8] = b"recorded reply";
const DENIAL_PROOF: &[u8] = b"recorded denial";
const SUBMITTED: &[u8] = br#"{"submitted":true}"#;
const KEY: &str = "bombay/identity/typed-export";
const MAILBOX_SLOTS: usize = 2;
const VERIFY_DISPOSAL: u64 = 14;
const PROTECT_DISPOSAL: u64 = 15;
const RETRY_PERMITTED: u64 = 16;
const VERIFY_ROTATION: u64 = 17;
const ROTATION_ISSUER: &str = "DHJvdGF0aW9uLWRlbGVnYXRlAAAAAAAAAAAAAAAAAAAA";

#[derive(Clone, Copy, Deserialize, Serialize)]
enum Action {
    Increment,
    Read,
}

impl Action {
    fn operation(self) -> Operation {
        let name = match self {
            Self::Increment => "increment",
            Self::Read => "read",
        };
        Operation {
            name: OperationName::try_from(Box::<str>::from(name)).unwrap(),
            permission: OperationPermission::Send,
        }
    }
}

// Deliberately non-Clone: command selection moves the decoded request.
#[derive(Deserialize, Serialize)]
struct Envelope {
    sequence: u64,
    claimed: Action,
    selected: Action,
    marker: u8,
}

impl Envelope {
    fn binding(&self, template: &RequestBinding) -> RequestBinding {
        let mut binding = template.clone();
        binding.sequence = self.sequence;
        binding.scope.operation = self.claimed.operation();
        if self.sequence == VERIFY_ROTATION {
            binding.grant_issuer = ROTATION_ISSUER.parse::<PrincipalAid>().unwrap();
        }
        binding
    }
}

struct Codec<'fixture> {
    template: &'fixture RequestBinding,
    decoded: &'fixture Cell<usize>,
}

impl ExportProtocol for Codec<'_> {
    type Input = Envelope;
    type DecodeError = serde_json::Error;

    fn decode(&self, protected: &[u8]) -> Result<Envelope, Self::DecodeError> {
        self.decoded.set(self.decoded.get() + 1);
        serde_json::from_slice(protected)
    }

    fn binding(&self, input: &Envelope) -> Result<RequestBinding, AuthorizationRefusal> {
        Ok(input.binding(self.template))
    }
}

#[derive(Clone, Copy)]
enum GrantRoute {
    Primary,
    Alternate,
    Retry,
}

impl GrantRoute {
    fn issuer(self) -> PrincipalAid {
        let qb64 = match self {
            Self::Primary => "DHByaW1hcnktaW50ZXJtZWRpYXRlAAAAAAAAAAAAAAAA",
            Self::Alternate => "DGFsdGVybmF0ZS1pbnRlcm1lZGlhdGUAAAAAAAAAAAAA",
            Self::Retry => "DHJldHJ5LWludGVybWVkaWF0ZQAAAAAAAAAAAAAAAAAA",
        };
        qb64.parse().unwrap()
    }

    fn proof(self) -> &'static [u8] {
        match self {
            Self::Primary => REQUEST_PROOF,
            Self::Alternate => ALTERNATE_PROOF,
            Self::Retry => b"recorded retry delegation",
        }
    }
}

struct Record {
    proof: &'static [u8],

    protected: Box<[u8]>,
    claims: Arc<EvidenceClaims>,
}

impl Record {
    fn new(
        envelope: &Envelope,
        template: &RequestBinding,
        scopes: &BTreeSet<RequestScope>,
        route: GrantRoute,
    ) -> Self {
        let binding = envelope.binding(template);
        let root = "DHRlc3Qtcm9vdAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse::<PrincipalAid>()
            .unwrap();
        let middle = route.issuer();
        let root_grant = "EHJvb3QtZ3JhbnQAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse::<GrantId>()
            .unwrap();
        let middle_grant = "EG1pZGRsZS1ncmFudAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse::<GrantId>()
            .unwrap();
        let leaf_grant = "EGxlYWYtZ3JhbnQAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse::<GrantId>()
            .unwrap();
        let delegation = DelegationChain::new(
            [
                (root_grant.clone(), GrantParent::Root, root, middle.clone()),
                (
                    middle_grant.clone(),
                    GrantParent::Delegated(root_grant),
                    middle,
                    binding.grant_issuer.clone(),
                ),
                (
                    leaf_grant,
                    GrantParent::Delegated(middle_grant),
                    binding.grant_issuer.clone(),
                    binding.caller.principal.clone(),
                ),
            ]
            .into_iter()
            .map(|(id, parent, issuer, subject)| DelegationGrant {
                id,
                deployment: binding.deployment.clone(),
                parent,
                issuer,
                subject,
                issuer_revision: binding.authority_revision,
                expires_at: AuthorityTime(100),
                scopes: scopes.clone(),
            })
            .collect(),
            DelegationLimits {
                depth: NonZeroUsize::new(3).unwrap(),
                scopes_per_grant: NonZeroUsize::new(scopes.len()).unwrap(),
            },
        )
        .unwrap();
        Self {
            protected: serde_json::to_vec(envelope).unwrap().into_boxed_slice(),
            proof: route.proof(),
            claims: Arc::new(EvidenceClaims {
                binding,
                epoch: VerificationEpoch(1),
                expires_at: AuthorityTime(100),
                proof: ProofEvidence::Request(delegation),
            }),
        }
    }
}

struct Signature {
    purpose: ProofPurpose,
    sequence: u64,
}

struct ProviderReturns<Output> {
    ready: Option<Output>,
    disposal: Option<Box<[u8; 2]>>,
}

impl<Output: Unpin> Future for ProviderReturns<Output> {
    type Output = Output;

    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
        let original = self
            .get_mut()
            .ready
            .take()
            .expect("a single provider return");
        Poll::Ready(original)
    }
}

impl<Output> Drop for ProviderReturns<Output> {
    fn drop(&mut self) {
        if let Some(original) = self.disposal.take() {
            resume_unwind(original);
        }
    }
}

type ReturnedProtection = ProviderReturns<Result<Box<[u8]>, Infallible>>;

struct ProviderDisposals {
    verification: Cell<Option<Box<[u8; 2]>>>,
    protection: Cell<Option<ReturnedProtection>>,
}

struct Provider<'fixture> {
    records: &'fixture [Record],
    signed: &'fixture RefCell<Vec<Signature>>,
    rotate_during: Option<u64>,
    disposals: Option<&'fixture ProviderDisposals>,
    authority: &'fixture Mutex<AuthoritySnapshot>,
}

impl IdentityPort for Provider<'_> {
    type Error = Infallible;

    fn assurance(&self) -> IdentityAssurance {
        IdentityAssurance::SimulatedTestOnly
    }

    fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<Self::Error>>> + 'a
    {
        let result = match input.context {
            VerificationContext::InboundRequest { deployment } => self
                .records
                .iter()
                .find(|record| {
                    record.proof == input.proof
                        && record.protected.as_ref() == input.protected
                        && record.claims.binding.deployment == *deployment
                })
                .map(|record| Arc::clone(&record.claims))
                .ok_or(VerificationFailure::Invalid(InvalidEvidence::Proof(None))),
            VerificationContext::Expected(_) => {
                Err(VerificationFailure::Invalid(InvalidEvidence::Purpose))
            }
        };
        if matches!(&result, Ok(claims) if claims.binding.sequence == VERIFY_ROTATION) {
            return Either::Right(async move {
                tokio::task::yield_now().await;
                let mut authority = self
                    .authority
                    .try_lock()
                    .expect("verification holds no authority loan");
                assert_eq!(authority.epoch, VerificationEpoch(2));
                authority.epoch = VerificationEpoch(3);
                result
            });
        }
        let disposal = self
            .disposals
            .filter(|_| matches!(&result, Ok(claims) if claims.binding.sequence == VERIFY_DISPOSAL))
            .and_then(|disposals| disposals.verification.take());
        let ready = if disposal.is_some() {
            Err(VerificationFailure::Stale(None))
        } else {
            result
        };
        Either::Left(ProviderReturns {
            ready: Some(ready),
            disposal,
        })
    }

    fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, Self::Error>> + 'a {
        let sequence = input.binding.request.sequence;
        if sequence == PROTECT_DISPOSAL
            && let Some(disposals) = self.disposals
            && let Some(production) = disposals.protection.take()
        {
            return Either::Left(production);
        }
        Either::Right(async move {
            if self.rotate_during == Some(sequence) && input.binding.purpose == ProofPurpose::Denial
            {
                tokio::task::yield_now().await;
                let mut authority = self
                    .authority
                    .try_lock()
                    .expect("no authority loan during protection");
                authority.epoch = VerificationEpoch(2);
            }
            self.signed.borrow_mut().push(Signature {
                sequence,
                purpose: input.binding.purpose,
            });
            Ok(match input.binding.purpose {
                ProofPurpose::Reply => REPLY_PROOF.into(),
                ProofPurpose::Denial => {
                    assert_eq!(input.protected, FORBIDDEN);
                    DENIAL_PROOF.into()
                }
                ProofPurpose::Request => panic!("Export never signs the caller's request"),
            })
        })
    }
}

struct Policy<'fixture> {
    authority: &'fixture Mutex<AuthoritySnapshot>,
    revoke_after_loan: &'fixture Cell<Option<PrincipalAid>>,
}

struct Loan<'authority> {
    current: Option<MutexGuard<'authority, AuthoritySnapshot>>,
    authority: &'authority Mutex<AuthoritySnapshot>,
    revocation: Option<PrincipalAid>,
}

impl Deref for Loan<'_> {
    type Target = AuthoritySnapshot;

    fn deref(&self) -> &Self::Target {
        self.current.as_deref().unwrap()
    }
}

impl Drop for Loan<'_> {
    fn drop(&mut self) {
        drop(self.current.take());
        if let Some(issuer) = self.revocation.take() {
            let mut authority = self
                .authority
                .try_lock()
                .expect("the current loan has ended");
            authority.issuers.insert(issuer, IssuerAuthority::Revoked);
        }
    }
}

impl AuthorizationPolicy for Policy<'_> {
    type Error = Infallible;
    type Guard<'a>
        = Loan<'a>
    where
        Self: 'a;

    fn current<'a>(&'a self, _: &RequestBinding) -> Result<Self::Guard<'a>, AuthorizationRefusal> {
        Ok(Loan {
            current: Some(self.authority.try_lock().expect("no other loan is held")),
            authority: self.authority,
            revocation: self.revoke_after_loan.take(),
        })
    }
}

fn request(runtime: &RuntimeSessionId, generation: MailAddr) -> RequestBinding {
    RequestBinding {
        caller: CallerSession {
            principal: "DHRlc3QtY2FsbGVyAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                .parse::<PrincipalAid>()
                .unwrap(),
            runtime: RuntimeSessionId::try_from(Box::<str>::from("test-caller-runtime")).unwrap(),
        },
        deployment: DeploymentId::try_from(Box::<str>::from("test-deployment")).unwrap(),
        scope: RequestScope {
            tenant: TenantId::try_from(Box::<str>::from("test-tenant")).unwrap(),
            actor: ScopedActorId {
                controller: "DHByaXZhdGUtY29udHJvbGxlcgAAAAAAAAAAAAAAAAAA"
                    .parse::<PrincipalAid>()
                    .unwrap(),
                name: ActorName::try_from(Box::<str>::from("private-actor")).unwrap(),
            },
            protocol: ProtocolName::try_from(Box::<str>::from("counter-protocol")).unwrap(),
            operation: Action::Increment.operation(),
        },
        target: ActorHost {
            node: "EHRlc3Qtbm9kZQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                .parse::<NodeAid>()
                .unwrap(),
            runtime: runtime.clone(),
            generation: generation.0,
        },
        sequence: 0,
        grant_issuer: "DHByaXZhdGUtZGVsZWdhdGUAAAAAAAAAAAAAAAAAAAAA"
            .parse::<PrincipalAid>()
            .unwrap(),
        authority_revision: 1,
    }
}

fn policy(request: &RequestBinding, scopes: BTreeSet<RequestScope>) -> AuthoritySnapshot {
    let root = "DHRlc3Qtcm9vdAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse::<PrincipalAid>()
        .unwrap();
    AuthoritySnapshot {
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
            issuer: root.clone(),
            expires_at: AuthorityTime(100),
            depth: DelegationDepth::Exactly(NonZeroUsize::new(3).unwrap()),
            scopes,
        },
        issuers: BTreeMap::from([
            (root, IssuerAuthority::Active { revision: 1 }),
            (
                GrantRoute::Primary.issuer(),
                IssuerAuthority::Active { revision: 1 },
            ),
            (
                GrantRoute::Alternate.issuer(),
                IssuerAuthority::Active { revision: 1 },
            ),
            (
                GrantRoute::Retry.issuer(),
                IssuerAuthority::Active { revision: 1 },
            ),
            (
                request.scope.actor.controller.clone(),
                IssuerAuthority::Active { revision: 1 },
            ),
            (
                request.grant_issuer.clone(),
                IssuerAuthority::Active { revision: 1 },
            ),
            (
                ROTATION_ISSUER.parse::<PrincipalAid>().unwrap(),
                IssuerAuthority::Active { revision: 1 },
            ),
        ]),
        local_delegation: None,
    }
}

async fn deliver(session: &Session, record: &Record) -> Vec<Reply> {
    deliver_to(session, KEY, record).await
}

async fn deliver_to(session: &Session, key: &str, record: &Record) -> Vec<Reply> {
    deliver_in(session, key, record, Locality::SessionLocal).await
}

async fn deliver_in(
    session: &Session,
    key: &str,
    record: &Record,
    locality: Locality,
) -> Vec<Reply> {
    let receiving = session
        .get(key)
        .allowed_destination(locality)
        .consolidation(ConsolidationMode::None)
        .timeout(Duration::from_secs(5))
        .payload(record.protected.to_vec())
        .attachment(record.proof.to_vec())
        .await
        .unwrap();
    let mut responses = Vec::new();
    while let Ok(response) = receiving.recv_async().await {
        responses.push(response);
    }
    responses
}

#[derive(Clone, Copy)]
enum Retry {
    Revoke,
    Permit,
}

impl Retry {
    fn counter_after_capacity(self) -> u64 {
        let slots = u64::try_from(MAILBOX_SLOTS).unwrap();
        match self {
            // Only the two earlier exports and the first set of fillers entered.
            Self::Revoke => 2 + slots,
            // The second set of fillers and exactly one retried export also entered.
            Self::Permit => 3 + 2 * slots,
        }
    }
}

async fn wait_for_construction(constructed: &Cell<usize>, before: usize) {
    while constructed.get() == before {
        tokio::task::yield_now().await;
    }
}

fn check_full_reservation(
    node: &NodeIdentity,
    request: &RequestBinding,
    authority: &Mutex<AuthoritySnapshot>,
    retry: Retry,
) {
    let reservation = node
        .replay()
        .lock()
        .unwrap()
        .inspect(&request.caller, request.sequence);
    assert_eq!(reservation, Err(ReplayRefusal::Replayed));
    // The mailbox stays full throughout this change. A loan held by the
    // producer across its wait would refuse this actual lock acquisition.
    let mut current = authority
        .try_lock()
        .expect("capacity wait releases authority");
    if matches!(retry, Retry::Revoke) {
        current
            .issuers
            .insert(GrantRoute::Retry.issuer(), IssuerAuthority::Revoked);
    }
}

async fn deliver_while_full(
    session: &Session,
    record: &Record,
    application: &NodeHandle<StopOnShutdown<Counter>>,
    constructed: &Cell<usize>,
    authority: &Mutex<AuthoritySnapshot>,
    node: &NodeIdentity,
    retry: Retry,
) -> Vec<Reply> {
    // The test runs on the caller and parks its sole worker, keeping the
    // actual actor mailbox full until we release the worker.
    let (release, released) = mpsc::sync_channel(1);
    let (announce, parked) = oneshot::channel();
    let worker = tokio::spawn(async move {
        let announced = announce.send(());
        let released = released.recv_timeout(Duration::from_secs(10));
        (announced, released)
    });
    parked.await.expect("the sole actor worker is parked");
    let mut ordinary = application
        .client::<CounterValue>()
        .unwrap_or_else(|_| panic!("an independent actor client allocates"));
    let filled = (0..MAILBOX_SLOTS).all(|_| ordinary.try_send(CounterMessage::Increment).is_ok());
    assert!(filled);
    let full = ordinary.try_send(CounterMessage::Increment);
    assert!(matches!(
        full,
        Err(TrySendError::Full(CounterMessage::Increment))
    ));

    let before = constructed.get();
    let mut request = pin!(deliver(session, record));
    tokio::select! {
        () = wait_for_construction(constructed, before) => {}
        _ = request.as_mut() => panic!("the full actor cannot receive before capacity opens"),
    }
    check_full_reservation(node, &record.claims.binding, authority, retry);
    release.send(()).expect("the actor worker resumes");
    let replies = request.await;
    let (announced, released) = worker.await.expect("the actor worker returns");
    announced.expect("the parked worker announced itself");
    released.expect("the test released the parked worker");

    let sent = ordinary
        .send(CounterMessage::Read(ordinary.recipient()))
        .await;
    assert!(sent.is_ok());
    let observed = ordinary
        .receive()
        .await
        .expect("the actor returns its value");
    assert_eq!(observed.message, retry.counter_after_capacity());
    replies
}

fn assert_reply(responses: Vec<Reply>, protected: &[u8], proof: &[u8]) {
    let [response]: [Reply; 1] = responses
        .try_into()
        .unwrap_or_else(|responses: Vec<Reply>| {
            panic!("expected one acquired response, got {}", responses.len());
        });
    let sample = response.into_result().unwrap();
    assert_eq!(sample.payload().to_bytes().as_ref(), protected);
    assert_eq!(sample.attachment().unwrap().to_bytes().as_ref(), proof);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn retained_typed_attempts_distinguish_duplicates_conflicts_and_revocation() {
    timeout(Duration::from_secs(45), typed_attempts())
        .await
        .expect("all actual queries and Application cleanup finish");
}

#[expect(
    clippy::too_many_lines,
    reason = "one native exchange retains both original and repeated arrivals through authority changes"
)]
#[allow(
    clippy::disallowed_methods,
    reason = "exercise directly owned native test exchange"
)]
async fn typed_attempts() {
    let mut network = configuration("tls/localhost:0", &EndpointRole::Receiver);
    let maximum = NonZeroUsize::new(14).unwrap();
    network.max_retained_queries = maximum;
    let session = zenoh::open(network.to_configuration().unwrap())
        .await
        .unwrap();
    let runtime = RuntimeSessionId::try_from(session.zid().to_string().into_boxed_str()).unwrap();
    let session = &session;
    let runtime = &runtime;
    let outcome = whitebox::run::<StopOnShutdown<Counter>, _, _, _, _, _>(App::new().actor(Counter::new().stop_on_shutdown()).mailbox_capacity(MailboxCapacity::new(MAILBOX_SLOTS).unwrap()), async move |application: NodeHandle<StopOnShutdown<Counter>>| {
            let template = request(runtime, application.root().address());
            let scopes = [Action::Increment, Action::Read]
                .into_iter()
                .map(|operation| RequestScope {
                    operation: operation.operation(),
                    ..template.scope.clone()
                })
                .collect::<BTreeSet<_>>();
            let authority = Mutex::new(policy(&template, scopes.clone()));
            let records = [
                (
                    9,
                    Action::Increment,
                    Action::Increment,
                    0,
                    GrantRoute::Primary,
                ),
                (
                    9,
                    Action::Increment,
                    Action::Increment,
                    1,
                    GrantRoute::Primary,
                ),
                (10, Action::Increment, Action::Read, 0, GrantRoute::Primary),
                (
                    10,
                    Action::Increment,
                    Action::Increment,
                    0,
                    GrantRoute::Primary,
                ),
                (11, Action::Read, Action::Read, 0, GrantRoute::Primary),
                (
                    12,
                    Action::Increment,
                    Action::Increment,
                    0,
                    GrantRoute::Primary,
                ),
                (
                    9,
                    Action::Increment,
                    Action::Increment,
                    0,
                    GrantRoute::Alternate,
                ),
                (
                    13,
                    Action::Increment,
                    Action::Increment,
                    0,
                    GrantRoute::Retry,
                ),
                (
                    VERIFY_DISPOSAL,
                    Action::Increment,
                    Action::Increment,
                    0,
                    GrantRoute::Primary,
                ),
                (
                    PROTECT_DISPOSAL,
                    Action::Increment,
                    Action::Increment,
                    0,
                    GrantRoute::Primary,
                ),
                (
                    RETRY_PERMITTED,
                    Action::Increment,
                    Action::Increment,
                    0,
                    GrantRoute::Primary,
                ),
                (
                    VERIFY_ROTATION,
                    Action::Increment,
                    Action::Increment,
                    0,
                    GrantRoute::Primary,
                ),
            ]
            .map(|(sequence, claimed, selected, marker, route)| {
                let mut record = Record::new(
                    &Envelope {
                        sequence,
                        claimed,
                        selected,
                        marker,
                    },
                    &template,
                    &scopes,
                    route,
                );
                if sequence == VERIFY_ROTATION {
                    // The existing denial-protection case advances to this epoch first.
                    Arc::get_mut(&mut record.claims)
                        .expect("the record is still unshared")
                        .epoch = VerificationEpoch(2);
                }
                record
            });
            let constructed = &Cell::new(0);
            let decoded = &Cell::new(0);
            let signed = &RefCell::new(Vec::new());
            let revoke_after_loan = &Cell::new(None);
            let verification_panic = Box::new([97_u8, 101]);
            let verification_original = verification_panic.as_ptr();
            let protection_proof = Box::<[u8]>::from([103, 107]);
            let proof_original = protection_proof.as_ptr();
            let protection_panic = Box::new([109_u8, 113]);
            let protection_original = protection_panic.as_ptr();
            let disposals = ProviderDisposals {
                verification: Cell::new(Some(verification_panic)),
                protection: Cell::new(Some(ProviderReturns {
                    ready: Some(Ok(protection_proof)),
                    disposal: Some(protection_panic),
                })),
            };
            let declaring = Identity::new(
                DeploymentMode::ExplicitTest,
                template.deployment.clone(),
                Provider {
                    records: &records,
                    signed,
                    rotate_during: Some(12),
                    disposals: Some(&disposals),
                    authority: &authority,
                },
                Policy {
                    authority: &authority,
                    revoke_after_loan,
                },
            )
            .unwrap();
            let node = NodeIdentity::new(
                IdentityDeployment {
                    mode: DeploymentMode::ExplicitTest,
                    deployment: template.deployment.clone(),
                    host: template.target.node.clone(),
                    replay_sessions: NonZeroUsize::MIN,
                },
                runtime.clone(),
            );
            let increment = submission::<_, Counter, _, _>(
                |request: Envelope| match request.selected {
                    Action::Increment => Ok(|| {
                        constructed.set(constructed.get() + 1);
                        CounterMessage::Increment
                    }),
                    Action::Read => Err(request),
                },
                |_: &VerifiedEvidence,
                 attempt: &Attempt<Result<(), TrySendError<CounterMessage>>>| {
                    assert!(matches!(attempt, Attempt::Returned(Ok(()))));
                    Ok::<_, Infallible>(SUBMITTED.into())
                },
            )
            .with_operation(
                Action::Increment.operation().name,
                SubmissionPermission::Send,
            );
            let read = reply::<_, Counter, CounterValue, _, _>(
                |request: Envelope| match request.selected {
                    Action::Read => Ok(|reply_to| {
                        constructed.set(constructed.get() + 1);
                        CounterMessage::Read(reply_to)
                    }),
                    Action::Increment => Err(request),
                },
                |_: &VerifiedEvidence, original: &User<MailAddr, u64>| {
                    Ok::<_, Infallible>(
                        format!(r#"{{"value":{}}}"#, original.message)
                            .into_bytes()
                            .into_boxed_slice(),
                    )
                },
            )
            .with_operation(Action::Read.operation().name);
            let mut export = Export::with_identity(
                IdentityExportConfig {
                    key: KEY.to_owned(),
                    limits: ExportLimits {
                        queued_queries: maximum,
                        retained_queries: maximum,
                        retained_requests: maximum,
                        diagnostics: maximum,
                        refusals: RefusalRetention::Retain,
                    },
                    json: limits(),
                    actor: template.scope.actor.clone(),
                    tenant: template.scope.tenant.clone(),
                    protocol: template.scope.protocol.clone(),
                },
                (increment, read),
                Codec {
                    template: &template,
                    decoded,
                },
                declaring,
            );
            let target = application.root().established_recipient();
            let controls = export
                .preflight(
                    &application,
                    &target,
                    &mut Vec::new(),
                    &mut IdentityPreflight::new(Some(&node)),
                )
                .unwrap();
            <_ as Exports<Counter, super::Event, (), EstablishedRecipient<Counter>>>::declare(
                &mut export,
                session,
            )
            .await
            .unwrap();
            let (unused, joined) = oneshot::channel();
            {
                let serving = <_ as Exports<
                    Counter,
                    super::Event,
                    (),
                    EstablishedRecipient<Counter>,
                >>::serve(
                    &mut export,
                    controls,
                    RemoteRuntimeId::for_test(runtime.as_str()),
                    joined.shared(),
                );
                let mut serving = pin!(serving);
                let exchange = async {
                    assert_reply(deliver(session, &records[0]).await, SUBMITTED, REPLY_PROOF);
                    assert_reply(deliver(session, &records[0]).await, SUBMITTED, REPLY_PROOF);
                    let conflict = deliver(session, &records[1]).await;
                    assert!(conflict.is_empty());
                    let mismatched = deliver(session, &records[2]).await;
                    assert!(mismatched.is_empty());
                    assert_reply(deliver(session, &records[3]).await, SUBMITTED, REPLY_PROOF);
                    assert_reply(
                        deliver(session, &records[4]).await,
                        br#"{"value":2}"#,
                        REPLY_PROOF,
                    );
                    revoke_after_loan.set(Some(GrantRoute::Alternate.issuer()));
                    let refused_duplicate = deliver(session, &records[6]).await;
                    assert!(refused_duplicate.is_empty());
                    let refused_retry = deliver_while_full(
                        session,
                        &records[7],
                        &application,
                        constructed,
                        &authority,
                        &node,
                        Retry::Revoke,
                    )
                    .await;
                    assert_reply(refused_retry, FORBIDDEN, DENIAL_PROOF);
                    let permitted_retry = deliver_while_full(
                        session,
                        &records[10],
                        &application,
                        constructed,
                        &authority,
                        &node,
                        Retry::Permit,
                    )
                    .await;
                    assert_reply(permitted_retry, SUBMITTED, REPLY_PROOF);
                    let verification_fault = deliver(session, &records[8]).await;
                    assert!(verification_fault.is_empty());
                    let protection_fault = deliver(session, &records[9]).await;
                    assert!(protection_fault.is_empty());
                    {
                        let mut authority = authority.try_lock().expect("authorization ended");
                        authority
                            .issuers
                            .insert(template.grant_issuer.clone(), IssuerAuthority::Revoked);
                    }
                    assert_reply(deliver(session, &records[0]).await, FORBIDDEN, DENIAL_PROOF);
                    let suppressed = deliver(session, &records[5]).await;
                    assert!(suppressed.is_empty());
                    let before_rotation = constructed.get();
                    let rotated = deliver(session, &records[11]).await;
                    assert!(rotated.is_empty());
                    assert_eq!(
                        constructed.get(),
                        before_rotation,
                        "stale verification must not construct a command"
                    );
                    let reservation = node
                        .replay()
                        .lock()
                        .unwrap()
                        .inspect(&template.caller, VERIFY_ROTATION);
                    assert_eq!(
                        reservation,
                        Ok(()),
                        "stale verification must leave its sequence available"
                    );
                };
                tokio::select! {
                    () = exchange => {}
                    () = serving.as_mut() => panic!("the export outlives its test exchange"),
                }
            }
            <_ as Exports<Counter, super::Event, (), EstablishedRecipient<Counter>>>::withdraw(
                &mut export,
            )
            .await;
            drop(unused);
            let (_, _, startup, withdrawal, diagnostics, entries) = export.into_parts();
            assert!(matches!(startup, Some(Ok(()))));
            assert!(matches!(withdrawal, Some(Ok(()))));
            assert!(diagnostics.is_empty());
            let mut entries = entries
                .into_iter()
                .map(|request| {
                    request
                        .try_into_parts()
                        .unwrap_or_else(|_| panic!("all producers have retired"))
                })
                .collect::<Vec<_>>();
            assert_eq!(entries.len(), maximum.get());
            let rotated = entries
                .pop()
                .expect("the in-flight epoch rotation was the final arrival");
            let permitted = entries.remove(8);
            assert!(permitted.key.is_some());
            assert!(permitted.refusals.request.is_none());
            assert!(matches!(
                &permitted.native,
                Some(Either::Left(SubmissionOriginal { admission: Attempt::Returned(Ok(())), .. }))
            ));
            assert!(matches!(&permitted.publications[..], [Ok(())]));
            assert!(rotated.key.is_none());
            assert!(
                matches!(&rotated.verified, Some(Ok(evidence)) if evidence.epoch() == VerificationEpoch(2))
            );
            assert!(matches!(rotated.refusals.request, Some(AuthorizationRefusal::Stale)));
            assert!(matches!(
                rotated.native,
                Some(Either::Left(SubmissionOriginal { sender: Attempt::Unattempted, admission: Attempt::Unattempted, .. }))
            ));
            assert!(matches!(
                &entries[0].native,
                Some(Either::Left(SubmissionOriginal { admission: Attempt::Returned(Ok(())), .. }))
            ));
            assert_eq!(entries[0].key, entries[1].key);
            assert!(matches!(&entries[2].refusals.export, Some(ExportError::Conflict)));
            assert!(matches!(
                &entries[3].refusals.request,
                Some(AuthorizationRefusal::Binding)
            ));
            assert!(entries[3].key.is_none());
            assert!(entries[6].refusals.request.is_none());
            assert!(matches!(
                &entries[6].refusals.reply,
                Some(AuthorizationRefusal::Delegation(GrantRefusal::Revoked))
            ));
            assert!(entries[6].publications.is_empty());
            assert!(entries[7].key.is_some());
            assert!(matches!(
                &entries[7].native,
                Some(Either::Left(SubmissionOriginal { admission: Attempt::Returned(Err(TrySendError::Full(CounterMessage::Increment))), .. }))
            ));
            assert!(matches!(
                &entries[7].refusals.request,
                Some(AuthorizationRefusal::Delegation(GrantRefusal::Revoked))
            ));
            assert!(matches!(
                &entries[8].verified,
                Some(Err(IdentityVerificationFailure::Provider(
                    VerificationFailure::Stale(None)
                )))
            ));
            assert!(entries[8].native.is_none());
            assert!(entries[8].panics.verification.poll.is_none());
            let verification_panic = entries[8].panics.verification.disposal
                .as_ref()
                .unwrap()
                .downcast_ref::<[u8; 2]>()
                .unwrap();
            assert_eq!(verification_panic.as_ptr(), verification_original);
            assert!(matches!(
                &entries[9].native,
                Some(Either::Left(SubmissionOriginal { admission: Attempt::Returned(Ok(())), .. }))
            ));
            let protection = entries[9].protection.as_ref().unwrap().as_ref().unwrap();
            assert_eq!(protection.as_ptr(), proof_original);
            assert!(entries[9].publications.is_empty());
            assert!(entries[9].panics.protection.poll.is_none());
            let protection_panic = entries[9].panics.protection.disposal
                .as_ref()
                .unwrap()
                .downcast_ref::<[u8; 2]>()
                .unwrap();
            assert_eq!(protection_panic.as_ptr(), protection_original);
            assert!(entries[10].key.is_none());
            assert!(entries[10].native.is_none());
            assert!(matches!(
                &entries[10].refusals.request,
                Some(AuthorizationRefusal::Delegation(GrantRefusal::Revoked))
            ));
            assert!(matches!(&entries[10].publications[..], [Ok(())]));
            assert!(matches!(&entries[11].protection, Some(Ok(proof)) if proof.as_ref() == DENIAL_PROOF));
            assert!(entries[11].publications.is_empty());
            assert!(matches!(
                &entries[11].refusals.reply,
                Some(AuthorizationRefusal::Stale)
            ));
            let signatures = signed.borrow();
            let purposes = signatures
                .iter()
                .map(|signed| (signed.sequence, signed.purpose))
                .collect::<Vec<_>>();
            assert_eq!(
                purposes,
                [
                    (9, ProofPurpose::Reply),
                    (10, ProofPurpose::Reply),
                    (11, ProofPurpose::Reply),
                    (13, ProofPurpose::Denial),
                    (RETRY_PERMITTED, ProofPurpose::Reply),
                    (9, ProofPurpose::Denial),
                    (12, ProofPurpose::Denial)
                ]
            );
            assert_eq!(decoded.get(), 9);
            assert_eq!(constructed.get(), 6);
            let shutdown = application.shutdown();
            assert!(shutdown.is_ok());
        })
        .await
        .unwrap_or_else(|_| panic!("the actual Counter Application starts"));
    let work = outcome.work;
    let NodeWork::Completed(()) = work else {
        panic!("the actual Work returns")
    };
}

#[derive(Clone, Copy)]
enum VerificationPhase {
    Startup,
    Returned,
}

struct IssuanceProvider<'fixture> {
    provider: Provider<'fixture>,
    phase: Cell<VerificationPhase>,
    panic: Cell<Option<Box<[u8; 2]>>>,
}

impl IdentityPort for IssuanceProvider<'_> {
    type Error = Infallible;

    fn assurance(&self) -> IdentityAssurance {
        if matches!(self.phase.get(), VerificationPhase::Returned)
            && let Some(original) = self.panic.take()
        {
            resume_unwind(original);
        }
        self.provider.assurance()
    }

    async fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<Self::Error>> {
        let original = self.provider.verify(input).await;
        if original.is_ok() {
            self.phase.set(VerificationPhase::Returned);
        }
        original
    }

    fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, Self::Error>> + 'a {
        self.provider.protect(input)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(
    clippy::disallowed_methods,
    reason = "exercise the directly owned native session"
)]
async fn discharge_keeps_successful_claims_after_issuance_panic() {
    timeout(Duration::from_secs(10), async {
        let network = configuration("tls/localhost:0", &EndpointRole::Receiver);
        let session = zenoh::open(network.to_configuration().unwrap())
            .await
            .unwrap();
        let outcome = whitebox::run::<StopOnShutdown<Counter>, _, _, _, _, _>(
            App::new().actor(Counter::new().stop_on_shutdown()),
            |application: NodeHandle<StopOnShutdown<Counter>>| {
                verify_issuance_custody(application, &session)
            },
        )
        .await
        .unwrap_or_else(|_| panic!("the actual Counter starts"));
        let NodeRun {
            work: NodeWork::Completed(()),
            shutdown,
        } = outcome
        else {
            panic!("the custody check completes")
        };
        whitebox::assert_clean(whitebox::root(
            &shutdown.expect("the Counter cleanup joins"),
        ));
        session.close().await.unwrap();
    })
    .await
    .expect("the Export joins after serving the issuance panic");
}

#[expect(
    clippy::too_many_lines,
    reason = "trace one actual native Export through issuance, discharge and consuming handoff"
)]
async fn verify_issuance_custody(
    application: NodeHandle<StopOnShutdown<Counter>>,
    session: &Session,
) {
    let runtime = RuntimeSessionId::try_from(session.zid().to_string().into_boxed_str()).unwrap();
    let template = request(&runtime, application.root().address());
    let node = NodeIdentity::new(
        IdentityDeployment {
            mode: DeploymentMode::ExplicitTest,
            deployment: template.deployment.clone(),
            host: template.target.node.clone(),
            replay_sessions: NonZeroUsize::MIN,
        },
        runtime,
    );
    let scopes = BTreeSet::from([template.scope.clone()]);
    let [refused, record] = [18, 19].map(|sequence| {
        Record::new(
            &Envelope {
                sequence,
                claimed: Action::Increment,
                selected: Action::Increment,
                marker: 0,
            },
            &template,
            &scopes,
            GrantRoute::Primary,
        )
    });
    let authority = Mutex::new(policy(&template, scopes));
    let signed = RefCell::new(Vec::new());
    let revoke_after_loan = Cell::new(None);
    let original = Box::new([127_u8, 131]);
    let panic_pointer = original.as_ptr();
    let issuer = Identity::new(
        DeploymentMode::ExplicitTest,
        template.deployment.clone(),
        IssuanceProvider {
            provider: Provider {
                records: std::slice::from_ref(&record),
                signed: &signed,
                rotate_during: None,
                disposals: None,
                authority: &authority,
            },
            phase: Cell::new(VerificationPhase::Startup),
            panic: Cell::new(Some(original)),
        },
        Policy {
            authority: &authority,
            revoke_after_loan: &revoke_after_loan,
        },
    )
    .unwrap();
    let decoded = Cell::new(0);
    let constructed = Cell::new(0);
    let mut export = Export::with_identity(
        IdentityExportConfig {
            key: KEY.to_owned(),
            limits: ExportLimits {
                queued_queries: NonZeroUsize::MIN,
                retained_queries: NonZeroUsize::MIN,
                retained_requests: NonZeroUsize::MIN,
                diagnostics: NonZeroUsize::MIN,
                refusals: RefusalRetention::Discharge,
            },
            json: limits(),
            actor: template.scope.actor.clone(),
            tenant: template.scope.tenant.clone(),
            protocol: template.scope.protocol.clone(),
        },
        submission::<_, Counter, _, _>(
            |_: Envelope| {
                Ok::<_, Envelope>(|| {
                    constructed.set(constructed.get() + 1);
                    CounterMessage::Increment
                })
            },
            |_: &VerifiedEvidence, _: &Attempt<Result<(), TrySendError<CounterMessage>>>| {
                Ok::<_, Infallible>(Box::from(SUBMITTED))
            },
        )
        .with_operation(
            Action::Increment.operation().name,
            SubmissionPermission::Send,
        ),
        Codec {
            template: &template,
            decoded: &decoded,
        },
        issuer,
    );
    let target = application.root().established_recipient();
    let controls = export
        .preflight(
            &application,
            &target,
            &mut Vec::new(),
            &mut IdentityPreflight::new(Some(&node)),
        )
        .unwrap();
    <_ as Exports<Counter, super::Event, (), EstablishedRecipient<Counter>>>::declare(
        &mut export,
        session,
    )
    .await
    .unwrap();
    let (unused, joined) = oneshot::channel();
    let serving = <_ as Exports<Counter, super::Event, (), EstablishedRecipient<Counter>>>::serve(
        &mut export,
        controls,
        RemoteRuntimeId::for_test(node.runtime().as_str()),
        joined.shared(),
    );
    // An ordinary refusal must free the single retention slot for the panic.
    assert_no_publication(session, [&refused, &record], serving).await;
    <_ as Exports<Counter, super::Event, (), EstablishedRecipient<Counter>>>::withdraw(&mut export)
        .await;
    drop(unused);
    let (_, _, startup, _, diagnostics, mut retained) = export.into_parts();
    assert!(matches!(startup, Some(Ok(()))));
    assert_eq!(
        retained.len(),
        1,
        "discharge must preserve an issuance panic"
    );
    let row = retained
        .pop()
        .unwrap()
        .try_into_parts()
        .unwrap_or_else(|_| panic!("the exact retained row is ready for handoff"));
    let Some(Err(IdentityVerificationFailure::Unissued {
        claims,
        issuance: EvidenceIssuance::Panicked(original),
    })) = row.verified
    else {
        panic!("only the issuance panic and its claims survive ordinary refusal discharge");
    };
    assert!(diagnostics.is_empty());
    assert!(Arc::ptr_eq(&claims, &record.claims));
    assert_eq!(
        original.downcast_ref::<[u8; 2]>().unwrap().as_ptr(),
        panic_pointer
    );
    assert!(row.key.is_none());
    assert!(row.native.is_none());
    assert!(row.panics.verification.poll.is_none() && row.panics.verification.disposal.is_none());
    assert_eq!((decoded.get(), constructed.get()), (0, 0));
    assert!(signed.borrow().is_empty());
    application.shutdown().expect("the running root shuts down");
}

async fn assert_no_publication(
    session: &Session,
    records: [&Record; 2],
    serving: impl Future<Output = ()>,
) {
    let exchange = async {
        for record in records {
            let replies = deliver(session, record).await;
            assert!(replies.is_empty());
        }
    };
    tokio::select! {
        () = exchange => {}
        () = serving => panic!("the declared Export outlives its exchange"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_typed_exports_share_the_current_node_replay_window() {
    timeout(Duration::from_secs(30), shared_replay())
        .await
        .expect("the two real declarations and both actors finish");
}

#[expect(
    clippy::too_many_lines,
    reason = "one native exchange traces both independent target bindings through a single replay window"
)]
#[allow(
    clippy::disallowed_methods,
    reason = "exercise directly owned native test exchange"
)]
async fn shared_replay() {
    type RootEvent = <StopOnShutdown<actors::Creator> as Behavior>::Event;
    type CounterTarget = EstablishedActor<actors::ManagedCounter>;

    const FIRST: &str = "bombay/identity/replay/first";
    const SECOND: &str = "bombay/identity/replay/second";
    let maximum = NonZeroUsize::new(2).unwrap();
    let mut network = configuration("tls/localhost:0", &EndpointRole::Receiver);
    network.max_retained_queries = maximum;
    let session = zenoh::open(network.to_configuration().unwrap())
        .await
        .unwrap();
    let runtime = RuntimeSessionId::try_from(session.zid().to_string().into_boxed_str()).unwrap();

    let session = &session;
    let runtime = &runtime;
    let outcome = whitebox::run::<StopOnShutdown<actors::Creator>, _, _, _, _, _>(
        App::new().actor(actors::Creator::default().stop_on_shutdown()),
        async move |application: NodeHandle<StopOnShutdown<actors::Creator>>| {
            let mut children = application.external::<actors::Exports>().unwrap();
            let sent = children
                .send(&application.root().established_recipient(), children.recipient())
                .await;
            assert!(sent.is_ok());
            let children = children.receive().await.expect("the two owned counters are established");
            let actors::ActorExports { counter, sibling, .. } = children.message;
            let first = request(runtime, application.actor_address(&counter.recipient()).unwrap());
            let mut second = request(runtime, application.actor_address(&sibling.recipient()).unwrap());
            second.scope.actor.name = ActorName::try_from(Box::<str>::from("sibling-actor")).unwrap();
            let bindings = [first, second];
            let [first, second] = &bindings;
            assert_ne!(first.target, second.target);
            let scopes = [&first.scope, &second.scope].map(|scope| BTreeSet::from([scope.clone()]));
            let envelope = Envelope {
                sequence: 31,
                claimed: Action::Increment,
                selected: Action::Increment,
                marker: 0,
            };
            let records = [
                [Record::new(&envelope, first, &scopes[0], GrantRoute::Primary)],
                [Record::new(&envelope, second, &scopes[1], GrantRoute::Primary)],
            ];
            let [first_scope, second_scope] = scopes;
            let authorities = [Mutex::new(policy(first, first_scope)), Mutex::new(policy(second, second_scope))];
            let node = NodeIdentity::new(
                IdentityDeployment {
                    mode: DeploymentMode::ExplicitTest,
                    deployment: first.deployment.clone(),
                    host: first.target.node.clone(),
                    replay_sessions: NonZeroUsize::MIN,
                },
                runtime.clone(),
            );
            let constructed = &Cell::new(0);
            let signed = &RefCell::new(Vec::new());
            let revoke_after_loan = &Cell::new(None);
            let decoded = &Cell::new(0);
            let [one, two] = [0, 1].map(|index| {
                let binding = &bindings[index];
                let authority = &authorities[index];
                Export::with_identity(
                    IdentityExportConfig {
                        key: [FIRST, SECOND][index].to_owned(),
                        limits: ExportLimits {
                            queued_queries: maximum,
                            retained_queries: maximum,
                            retained_requests: maximum,
                            diagnostics: maximum,
                            refusals: RefusalRetention::Retain,
                        },
                        json: limits(),
                        actor: binding.scope.actor.clone(),
                        tenant: binding.scope.tenant.clone(),
                        protocol: binding.scope.protocol.clone(),
                    },
                    submission::<_, Counter, _, _>(
                        |_: Envelope| Ok::<_, Envelope>(|| {
                            constructed.set(constructed.get() + 1);
                            CounterMessage::Increment
                        }),
                        |_: &VerifiedEvidence, attempt: &Attempt<Result<(), TrySendError<CounterMessage>>>| {
                            assert!(matches!(attempt, Attempt::Returned(Ok(()))));
                            Ok::<_, Infallible>(SUBMITTED.into())
                        }
                    )
                    .with_operation(Action::Increment.operation().name, SubmissionPermission::Send),
                    Codec { template: binding, decoded },
                    Identity::new(
                        DeploymentMode::ExplicitTest,
                        binding.deployment.clone(),
                        Provider {
                            records: &records[index],
                            signed,
                            rotate_during: None,
                            disposals: None,
                            authority,
                        },
                        Policy { authority, revoke_after_loan },
                    )
                    .unwrap(),
                )
            });
            let mut exports = (one, two);
            let controls = exports.preflight(
                &application,
                &(counter, sibling),
                &mut Vec::new(),
                &mut IdentityPreflight::new(Some(&node)),
            ).unwrap();
            <_ as Exports<actors::Creator, RootEvent, InstalledFamilies, (CounterTarget, CounterTarget)>>::declare(&mut exports, session).await.unwrap();
            let (unused, joined) = oneshot::channel();
            {
                let serving = <_ as Exports<actors::Creator, RootEvent, InstalledFamilies, (CounterTarget, CounterTarget)>>::serve(
                    &mut exports, controls, RemoteRuntimeId::for_test(runtime.as_str()), joined.shared(),
                );
                let mut serving = pin!(serving);
                let exchange = async {
                    assert_reply(deliver_to(session, FIRST, &records[0][0]).await, SUBMITTED, REPLY_PROOF);
                    let repeated = deliver_to(session, SECOND, &records[1][0]).await;
                    assert!(repeated.is_empty());
                };
                tokio::select! {
                    () = exchange => {}
                    () = serving.as_mut() => panic!("both exports outlive their exchange"),
                }
            }
            <_ as Exports<actors::Creator, RootEvent, InstalledFamilies, (CounterTarget, CounterTarget)>>::withdraw(&mut exports).await;
            drop(unused);
            let (_, _, _, _, diagnostics, mut requests) = exports.1.into_parts();
            assert!(diagnostics.is_empty());
            assert_eq!(requests.len(), 1);
            let refused = requests.pop().unwrap().try_into_parts().unwrap_or_else(|_| panic!("producer retired"));
            assert!(matches!(
                refused.refusals.request,
                Some(AuthorizationRefusal::Replay(ReplayRefusal::Replayed))
            ));
            assert!(matches!(
                refused.native,
                Some(SubmissionOriginal { sender: Attempt::Unattempted, admission: Attempt::Unattempted, .. })
            ));
            assert!(refused.key.is_none());
            assert_eq!(decoded.get(), 2);
            assert_eq!(constructed.get(), 1);
            let requested = application.shutdown();
            assert!(requested.is_ok());
        })
        .await
        .unwrap_or_else(|_| panic!("the actual Creator Application starts"));
    let work = outcome.work;
    let NodeWork::Completed(()) = work else {
        panic!("the actual Work returns")
    };
}
