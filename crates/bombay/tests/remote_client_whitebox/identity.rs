use super::super::super::RemoteRuntimeId;
use super::super::super::client::tests::routes::configuration;
use super::super::super::client::{
    Client, ClientLimits, ClientRoute, OutboundRequest, OutboundRoute, RequestTransport,
};
use super::super::super::identity::{FORBIDDEN, IdentityDeployment, NodeIdentity};
use super::super::super::{
    Attempt, Export, ExportLimits, ExportProtocol, Exports, IdentityExportConfig, RefusalRetention,
    SubmissionPermission, json, submission,
};
use super::{
    ClientProtocol, ClientSession, IdentityClient, IdentityClientConfig, IdentityReplyRefusal,
    IdentityRequestRefusal, OutgoingOperation,
};
use crate::actors::ActorExt;
use crate::address::ApplicationAddresses;
use crate::application::node::whitebox;
use crate::interface::ExternalActor;
use crate::local::endpoint::ExtractLocalEndpoint;
use crate::local::mailbox::MailboxCapacity;
use crate::ports::identity::{
    ActorHost, AuthoritySnapshot, AuthorityTime, AuthorizationDenial, AuthorizationPolicy,
    AuthorizationRefusal, CallerAuthority, CallerSession, DelegationChain, DelegationDepth,
    DelegationGrant, DelegationLimits, DelegationRoot, DeploymentId, DeploymentMode,
    EvidenceClaims, EvidenceIssuance, GrantId, GrantParent, GrantRefusal, HostedActor,
    HostingGrant, IdentifierError, Identity, IdentityAssurance, IdentityNameError, IdentityPort,
    IdentityStartupError, IdentityVerificationFailure, InvalidEvidence, IssuanceRefusal,
    IssuerAuthority, Operation, OperationPermission, PrincipalAid, ProofEvidence, ProofPurpose,
    ProtectionInput, RequestBinding, RequestScope, RuntimeSessionId, ScopedActorId,
    VerificationContext, VerificationEpoch, VerificationFailure, VerificationInput,
    VerifiedEvidence,
};
use crate::remote::{NodeParts, NodeWork};
use crate::{App, MailAddr, RunningApp};
use behavior::{Actions, BehaviorActed, EstablishedRecipient, MessageProtocol, Never, User};
use behavior_actors::StopOnShutdown;
use communication::TrySendError;
use futures_util::FutureExt;
use futures_util::future::Either;
use std::cell::{Cell, Ref, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::future::{Future, ready};
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::str::FromStr;
use std::sync::{Arc, PoisonError};
use std::time::Duration;
use tokio::sync::{Semaphore, oneshot};
use tokio::time::timeout;
use zenoh::Session;
use zenoh::sample::Locality;

#[path = "../network_support/mod.rs"]
#[allow(
    clippy::duplicate_mod,
    reason = "reuse the established TLS fixture's listener configuration in this test owner"
)]
mod network_support;

const KEY: &str = "bombay/test/identity-client";
const MESSAGE: &[u8] = br#"{"value":7}"#;
const MIXED: &[u8] = br#"{"value":7,"bombay_denial":{"version":1,"code":"forbidden"}}"#;

enum Selection {
    NoGet,
    Send,
}

type Requests = MessageProtocol<MailAddr, Selection>;
type Replies = MessageProtocol<MailAddr, u64>;
type BoundClient = IdentityClient<Requests, Provider, Policy, Codec>;

fn bounded(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("positive fixture limit")
}

fn name<Name: TryFrom<Box<str>, Error = IdentityNameError>>(raw: &str) -> Name {
    Name::try_from(raw.into()).expect("valid fixture name")
}

fn identifier<Value: FromStr<Err = IdentifierError>>(qb64: &str) -> Value {
    qb64.parse().expect("valid fixture identifier")
}

struct Fixture {
    deployment: DeploymentId,
    caller: PrincipalAid,
    target: HostedActor,
    middle: PrincipalAid,
    leaf: PrincipalAid,
    scope: RequestScope,
    authority: Rc<RefCell<AuthoritySnapshot>>,
    protections: Rc<Cell<usize>>,
    verifications: Rc<Cell<usize>>,
}

impl Fixture {
    fn new() -> Self {
        let deployment: DeploymentId = name("deployment");
        let caller: PrincipalAid = identifier("DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
        let root: PrincipalAid = identifier("DHJvb3QtaXNzdWVyAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
        let middle: PrincipalAid = identifier("DG1pZGRsZS1pc3N1ZXIAAAAAAAAAAAAAAAAAAAAAAAAA");
        let leaf: PrincipalAid = identifier("DGxlYWYtaXNzdWVyAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
        let target = Self::target();
        let scope = RequestScope {
            actor: target.actor.clone(),
            tenant: name("tenant"),
            protocol: name("counter"),
            operation: Operation {
                name: name("increment"),
                permission: OperationPermission::Send,
            },
        };
        let expiration = AuthorityTime(90);
        let scopes = BTreeSet::from([scope.clone()]);
        let root_grant: GrantId = identifier("EGdyYW50LXJvb3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
        let middle_grant: GrantId = identifier("EGdyYW50LW1pZGRsZQAAAAAAAAAAAAAAAAAAAAAAAAAA");
        let leaf_grant: GrantId = identifier("EGdyYW50LWxlYWYAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
        let grants = [
            (root_grant.clone(), GrantParent::Root, &root, &middle),
            (
                middle_grant.clone(),
                GrantParent::Delegated(root_grant),
                &middle,
                &leaf,
            ),
            (
                leaf_grant,
                GrantParent::Delegated(middle_grant),
                &leaf,
                &caller,
            ),
        ]
        .into_iter()
        .map(|(id, parent, issuer, subject)| DelegationGrant {
            id,
            deployment: deployment.clone(),
            parent,
            issuer: issuer.clone(),
            subject: subject.clone(),
            issuer_revision: 1,
            expires_at: expiration,
            scopes: scopes.clone(),
        })
        .collect();
        let current = IssuerAuthority::Active { revision: 1 };
        let authority = AuthoritySnapshot {
            epoch: VerificationEpoch(3),
            now: AuthorityTime(10),
            caller: CallerAuthority::Current,
            hosting: HostingGrant {
                deployment: deployment.clone(),
                target: target.clone(),
                controller_revision: 1,
                expires_at: expiration,
            },
            root: DelegationRoot {
                deployment: deployment.clone(),
                issuer: root.clone(),
                expires_at: expiration,
                depth: DelegationDepth::Exactly(bounded(3)),
                scopes,
            },
            issuers: BTreeMap::from([
                (target.actor.controller.clone(), current),
                (root.clone(), current),
                (middle.clone(), current),
                (leaf.clone(), current),
            ]),
            local_delegation: Some(
                DelegationChain::new(
                    grants,
                    DelegationLimits {
                        depth: bounded(3),
                        scopes_per_grant: bounded(1),
                    },
                )
                .expect("the fixture delegation is valid"),
            ),
        };
        Self {
            deployment,
            caller,
            target,
            middle,
            leaf,
            scope,
            authority: Rc::new(RefCell::new(authority)),
            protections: Rc::new(Cell::new(0)),
            verifications: Rc::new(Cell::new(0)),
        }
    }

    fn target() -> HostedActor {
        HostedActor {
            actor: ScopedActorId {
                controller: identifier("DGhvc3QtY29udHJvbGxlcgAAAAAAAAAAAAAAAAAAAAAA"),
                name: name("counter"),
            },
            placement: ActorHost {
                node: identifier("EHJlbW90ZS1ub2RlAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
                runtime: name("remote-runtime"),
                generation: 37,
            },
        }
    }

    fn deployment(&self) -> IdentityDeployment {
        IdentityDeployment {
            mode: DeploymentMode::ExplicitTest,
            deployment: self.deployment.clone(),
            host: identifier("EGxvY2FsLW5vZGUAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
            replay_sessions: bounded(4),
        }
    }

    fn node(&self, runtime: &str) -> NodeIdentity {
        NodeIdentity::new(self.deployment(), name(runtime))
    }

    fn client(
        &self,
        allocations: &ApplicationAddresses,
        node: &NodeIdentity,
        decoded: Option<oneshot::Sender<()>>,
    ) -> BoundClient {
        let source = ExternalActor::establish(
            allocations,
            MailboxCapacity::new(2).expect("two mailbox slots are valid"),
        )
        .expect("the fixture source allocates");
        let mut client = self.cold_client(source, node.runtime().clone(), decoded);
        client.inputs.session = Some(ClientSession::register(node, &self.caller));
        client
    }

    fn cold_client(
        &self,
        source: ExternalActor<Requests>,
        runtime: RuntimeSessionId,
        decoded: Option<oneshot::Sender<()>>,
    ) -> BoundClient {
        let config = IdentityClientConfig {
            key: KEY.to_owned(),
            limits: ClientLimits {
                concurrent_requests: bounded(1),
                retained_requests: bounded(2),
                retained_responses: bounded(4),
            },
            json: json::Limits {
                input_bytes: bounded(200),
                proof_bytes: bounded(10),
                token_bytes: bounded(30),
                nesting: bounded(4),
                parser_states: bounded(16),
            },
            timeout: Duration::from_secs(5),
            source: ScopedActorId {
                controller: self.caller.clone(),
                name: name("return-endpoint"),
            },
            caller: self.caller.clone(),
            target: self.target.clone(),
            tenant: self.scope.tenant.clone(),
            protocol: self.scope.protocol.clone(),
        };
        Client::with_identity(
            source,
            config,
            Codec {
                grant_issuer: self.leaf.clone(),
                operation: self.scope.operation.clone(),
                decoded: RefCell::new(decoded),
            },
            self.identity(runtime),
        )
    }

    fn binding(&self, runtime: RuntimeSessionId) -> RequestBinding {
        RequestBinding {
            caller: CallerSession {
                principal: self.caller.clone(),
                runtime,
            },
            deployment: self.deployment.clone(),
            scope: self.scope.clone(),
            target: self.target.placement.clone(),
            sequence: 0,
            grant_issuer: self.leaf.clone(),
            authority_revision: 1,
        }
    }

    fn identity(&self, runtime: RuntimeSessionId) -> Identity<Provider, Policy> {
        Identity::new(
            DeploymentMode::ExplicitTest,
            self.deployment.clone(),
            Provider {
                protections: Rc::clone(&self.protections),
                verifications: Rc::clone(&self.verifications),
                expected: self.binding(runtime),
            },
            Policy(Rc::clone(&self.authority)),
        )
        .expect("the explicit test deployment accepts the fixture provider")
    }
}

struct Codec {
    grant_issuer: PrincipalAid,
    operation: Operation,
    decoded: RefCell<Option<oneshot::Sender<()>>>,
}

impl ClientProtocol<Requests> for Codec {
    type Message = u64;
    type EncodeError = Infallible;
    type DecodeError = Infallible;

    fn select(
        &self,
        request: &User<MailAddr, Selection>,
    ) -> Result<Option<OutgoingOperation>, Self::EncodeError> {
        Ok(match request.message {
            Selection::NoGet => None,
            Selection::Send => Some(OutgoingOperation {
                operation: self.operation.clone(),
                grant_issuer: self.grant_issuer.clone(),
                authority_revision: 1,
            }),
        })
    }

    fn encode(
        &self,
        _request: &User<MailAddr, Selection>,
        binding: &RequestBinding,
    ) -> Result<Box<[u8]>, Self::EncodeError> {
        Ok(format!(r#"{{"sequence":{}}}"#, binding.sequence)
            .into_bytes()
            .into_boxed_slice())
    }

    fn decode(
        &self,
        protected: &[u8],
        _request: &User<MailAddr, Selection>,
    ) -> Result<Self::Message, Self::DecodeError> {
        assert_eq!(protected, MESSAGE);
        if let Some(decoded) = self.decoded.borrow_mut().take() {
            decoded.send(()).expect("the fixture observes decoding");
        }
        Ok(7)
    }
}

struct Provider {
    protections: Rc<Cell<usize>>,
    verifications: Rc<Cell<usize>>,
    expected: RequestBinding,
}

impl IdentityPort for Provider {
    type Error = Infallible;

    fn assurance(&self) -> IdentityAssurance {
        IdentityAssurance::SimulatedTestOnly
    }

    fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<Self::Error>>> + 'a
    {
        self.verifications.set(self.verifications.get() + 1);
        let checked = match (input.protected, input.proof, input.context) {
            (MESSAGE, [2], VerificationContext::Expected(context))
                if context.request == &self.expected && context.purpose == ProofPurpose::Reply =>
            {
                Ok((self.expected.clone(), ProofEvidence::Reply))
            }
            (FORBIDDEN, [3 | 4], VerificationContext::Expected(context))
                if context.request == &self.expected && context.purpose == ProofPurpose::Denial =>
            {
                let mut binding = self.expected.clone();
                if input.proof == [4] {
                    // This fixture represents an authentic but independently different request.
                    binding.sequence = 19;
                }
                Ok((binding, ProofEvidence::Denial))
            }
            _ => Err(VerificationFailure::Invalid(InvalidEvidence::Proof(None))),
        };
        ready(checked.map(|(binding, proof)| {
            Arc::new(EvidenceClaims {
                binding,
                proof,
                epoch: VerificationEpoch(3),
                expires_at: AuthorityTime(50),
            })
        }))
    }

    fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, Self::Error>> + 'a {
        self.protections.set(self.protections.get() + 1);
        assert_eq!(input.protected, br#"{"sequence":0}"#);
        assert_eq!(input.binding.request, &self.expected);
        assert_eq!(input.binding.purpose, ProofPurpose::Request);
        ready(Ok(Box::from([1])))
    }
}

struct Policy(Rc<RefCell<AuthoritySnapshot>>);

impl AuthorizationPolicy for Policy {
    type Error = Infallible;
    type Guard<'a> = Ref<'a, AuthoritySnapshot>;

    fn current<'a>(
        &'a self,
        _request: &RequestBinding,
    ) -> Result<Self::Guard<'a>, AuthorizationRefusal<Self::Error>> {
        Ok(self.0.borrow())
    }
}

type Row = OutboundRequest<
    Requests,
    VerifiedEvidence,
    u64,
    Infallible,
    Infallible,
    IdentityVerificationFailure<Infallible>,
    Infallible,
    IdentityRequestRefusal<Infallible>,
    IdentityReplyRefusal<Infallible>,
>;

struct Trace {
    session: Session,
    client: BoundClient,
    target: ClientRoute<Replies>,
    node: NodeIdentity,
}

impl Trace {
    #[allow(
        clippy::disallowed_methods,
        reason = "exercise the actual native Client with a directly owned test session"
    )]
    async fn open(
        fixture: &Fixture,
        decoded: Option<oneshot::Sender<()>>,
    ) -> (Self, ExternalActor<Replies>) {
        let session = zenoh::open(configuration())
            .await
            .expect("the fixture session opens");
        let scopes = ApplicationAddresses::new();
        let node = fixture.node(&session.zid().to_string());
        let mut client = fixture.client(&scopes, &node, decoded);
        let target = ExternalActor::<Replies>::establish(
            &scopes,
            MailboxCapacity::new(2).expect("two mailbox slots are valid"),
        )
        .expect("the fixture return endpoint allocates");
        let endpoint = target.recipient().interpret(&mut ExtractLocalEndpoint);
        <BoundClient as Exports<Replies, Never, (), EstablishedRecipient<Replies>>>::declare(
            &mut client,
            &session,
        )
        .await
        .expect("the fixture Client declares its querier");
        *client.visibility.borrow_mut() = Some(Ok(()));
        (
            Self {
                session,
                client,
                target: ClientRoute {
                    endpoint,
                    address: target.address(),
                },
                node,
            },
            target,
        )
    }

    async fn request(&self, row: &Row) {
        let (_ending, joined) = oneshot::channel();
        Client::request(
            &self.client.inputs,
            row,
            &OutboundRoute {
                target: &self.target,
                source: self.client.source.address(),
                runtime: &RemoteRuntimeId::from_zid(self.session.zid()),
            },
            RequestTransport {
                querier: self
                    .client
                    .querier
                    .as_ref()
                    .expect("the fixture declared its querier"),
                capacity: Arc::new(Semaphore::new(1)),
                visible: ready(&self.client.visibility),
            },
            joined.shared(),
        )
        .await;
    }

    fn selected(&self, selection: Selection) -> Row {
        let address = self.target.address;
        let request = OutboundRequest::new(User::new(address, selection));
        Client::select(
            &self.client.inputs,
            &request,
            &RemoteRuntimeId::from_zid(self.session.zid()),
            address,
        );
        request
    }

    async fn close(mut self) {
        self.client.retire().await;
        self.session
            .close()
            .await
            .expect("the fixture session closes");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn identity_sequence_shares_one_counter_and_preserves_exhaustion() {
    let fixture = Fixture::new();
    let (trace, _target) = Trace::open(&fixture, None).await;
    let row = trace.selected(Selection::NoGet);
    assert!(matches!(*row.encoded.borrow(), Some(Ok(None))));

    let first = trace.selected(Selection::Send);
    let address = trace.target.address;
    let runtime = trace.session.zid().to_string();
    let shared = &trace.client.inputs.session.as_ref().unwrap().sequence;
    let allocations = ApplicationAddresses::new();
    let sibling = fixture.client(&allocations, &trace.node, None);
    let second: Row = OutboundRequest::new(User::new(address, Selection::Send));
    Client::select(
        &sibling.inputs,
        &second,
        &RemoteRuntimeId::for_test(&runtime),
        address,
    );
    assert_eq!(first.binding.get().unwrap().sequence, 0);
    assert_eq!(second.binding.get().unwrap().sequence, 1);

    {
        let mut sequence = shared.lock().unwrap_or_else(PoisonError::into_inner);
        *sequence = crate::domain::auth::RequestSequence::at(u64::MAX);
    }
    let exhausted = trace.selected(Selection::Send);
    trace.request(&exhausted).await;
    trace.close().await;

    assert!(matches!(
        *exhausted.permission.borrow(),
        Some(IdentityRequestRefusal::SequenceExhausted(_))
    ));
    assert!(matches!(*exhausted.query.borrow(), Attempt::Unattempted));
    assert!(exhausted.binding.get().is_none());
    assert!(exhausted.protected.borrow().is_none());
    assert_eq!(fixture.protections.get(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn identity_denial_requires_exact_frame_proof_and_binding() {
    timeout(Duration::from_secs(10), async {
        let fixture = Fixture::new();
        let (trace, _target) = Trace::open(&fixture, None).await;
        let queryable = trace
            .session
            .declare_queryable(KEY)
            .allowed_origin(Locality::SessionLocal)
            .await
            .unwrap();
        let row = trace.selected(Selection::Send);
        let publish = async {
            let query = queryable.recv_async().await.unwrap();
            fixture
                .authority
                .borrow_mut()
                .issuers
                .insert(fixture.middle.clone(), IssuerAuthority::Revoked);
            for (payload, proof) in [(MIXED, 3), (FORBIDDEN, 5), (FORBIDDEN, 4), (FORBIDDEN, 3)] {
                query
                    .reply(KEY, payload)
                    .attachment(vec![proof])
                    .await
                    .unwrap();
            }
            drop(query);
        };
        tokio::join!(trace.request(&row), publish);
        queryable.undeclare().await.unwrap();
        trace.close().await;

        assert!(matches!(*row.query.borrow(), Attempt::Returned(Ok(()))));
        assert_eq!(*row.callback_eof.borrow(), Some(()));
        let replies = row.replies.into_inner();
        let [mixed, unsigned, mismatched, denied]: [_; 4] = replies.try_into().unwrap();
        assert_eq!(mixed.authorization_denial(), None);
        let (_, _, _, mixed_verification, _, mixed_permission, _) = mixed.into_parts();
        assert!(mixed_verification.is_none());
        assert_eq!(
            mixed_permission,
            Some(IdentityReplyRefusal::MalformedDenial)
        );

        assert_eq!(unsigned.authorization_denial(), None);
        let (_, _, _, unsigned_verification, _, unsigned_permission, _) = unsigned.into_parts();
        assert!(matches!(
            unsigned_verification,
            Some(Err(IdentityVerificationFailure::Provider(
                VerificationFailure::Invalid(InvalidEvidence::Proof(None))
            )))
        ));
        assert!(unsigned_permission.is_none());

        assert_eq!(mismatched.authorization_denial(), None);
        let (_, _, _, mismatched_verification, _, mismatched_permission, _) =
            mismatched.into_parts();
        assert!(matches!(
            mismatched_verification,
            Some(Err(IdentityVerificationFailure::Unissued {
                issuance: EvidenceIssuance::Refused(IssuanceRefusal::Binding),
                ..
            }))
        ));
        assert!(mismatched_permission.is_none());

        assert_eq!(
            denied.authorization_denial(),
            Some(AuthorizationDenial::Forbidden)
        );
        let (_, original, shape, receipt, decoded, permission, _) = denied.into_parts();
        let (protected, proof) = original.unwrap();
        assert_eq!(protected.as_ref(), FORBIDDEN);
        assert_eq!(proof.as_ref(), [3]);
        assert!(matches!(shape, Some(Ok(()))));
        assert!(
            matches!(receipt, Some(Ok(ref receipt)) if receipt.purpose() == ProofPurpose::Denial)
        );
        assert!(decoded.is_none());
        assert_eq!(
            permission,
            Some(IdentityReplyRefusal::Remote(AuthorizationDenial::Forbidden))
        );
        assert_eq!(fixture.verifications.get(), 3);
    })
    .await
    .expect("the actual native replies discharge");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn identity_reply_capacity_retry_checks_revoked_intermediate_grant() {
    timeout(Duration::from_secs(10), async {
        let fixture = Fixture::new();
        let (decoded, decoding) = oneshot::channel();
        let (trace, mut target) = Trace::open(&fixture, Some(decoded)).await;
        let queryable = trace
            .session
            .declare_queryable(KEY)
            .allowed_origin(Locality::SessionLocal)
            .await
            .unwrap();
        let source = trace.client.source.address();
        trace.target.endpoint.try_send_from(source, 81).unwrap();
        trace.target.endpoint.try_send_from(source, 82).unwrap();
        let row = trace.selected(Selection::Send);
        let publish = async {
            let query = queryable.recv_async().await.unwrap();
            query.reply(KEY, MESSAGE).attachment(vec![2]).await.unwrap();
            drop(query);
            decoding.await.unwrap();

            let acquired = row.replies.borrow();
            let full = matches!(
                *acquired[0].decoded.borrow(),
                Some(Ok(Either::Right(Attempt::Returned(Err(
                    TrySendError::Full(7)
                )))))
            );
            drop(acquired);
            let released = fixture
                .authority
                .try_borrow_mut()
                .ok()
                .map(|mut authority| {
                    authority
                        .issuers
                        .insert(fixture.middle.clone(), IssuerAuthority::Revoked)
                });
            (full, released)
        };
        // The native query and delivery run in one task. The decoded notification
        // allows observing the first Full and changing authority before capacity.
        let drive = trace.request(&row);
        let (full, released, first) = {
            let mut drive = std::pin::pin!(drive);
            let (full, released) = tokio::select! {
                biased;
                result = publish => result,
                () = &mut drive => panic!("reply returned before capacity became available"),
            };
            let first = target.receive().await;
            drive.await;
            (full, released, first)
        };
        let second = target.receive().await;
        target.close_admission();
        let remaining = target.receive().await;
        queryable.undeclare().await.unwrap();
        trace.close().await;

        assert!(full);
        assert!(matches!(
            released,
            Some(Some(IssuerAuthority::Active { revision: 1 }))
        ));
        assert_eq!(first.unwrap().message, 81);
        assert_eq!(second.unwrap().message, 82);
        assert!(remaining.is_none());
        let [response]: [_; 1] = row.replies.into_inner().try_into().unwrap();
        let (_, _, _, receipt, decoded, permission, _) = response.into_parts();
        assert!(matches!(receipt, Some(Ok(_))));
        assert!(matches!(
            decoded,
            Some(Ok(Either::Right(Attempt::Returned(Err(
                TrySendError::Full(7)
            )))))
        ));
        assert_eq!(
            permission,
            Some(IdentityReplyRefusal::Local(
                AuthorizationRefusal::Delegation(GrantRefusal::Revoked)
            ))
        );
    })
    .await
    .expect("the actual native retry releases its capacity wait");
}

struct ReturnActor;

struct ExportCodec(RequestBinding);

impl ExportProtocol for ExportCodec {
    type Input = u64;
    type DecodeError = serde_json::Error;

    fn decode(&self, protected: &[u8]) -> Result<Self::Input, Self::DecodeError> {
        serde_json::from_slice(protected)
    }

    fn binding(&self, sequence: &u64) -> Result<RequestBinding, AuthorizationRefusal> {
        let mut binding = self.0.clone();
        binding.sequence = *sequence;
        Ok(binding)
    }
}

#[crate::actor]
impl ReturnActor {
    fn receive(&mut self, _reply: u64) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::too_many_lines,
    reason = "keep both startup dispositions and their original Node owners in one comparison"
)]
async fn identity_node_checks_client_ownership_and_shares_the_local_sequence() {
    timeout(Duration::from_secs(10), async {
        for expected in [Err(IdentityStartupError::Runtime), Ok(())] {
            let fixture = Fixture::new();
            let scope = App::new();
            let other = App::new();
            let local = scope.external::<Requests>().expect("local source");
            let foreign = other.external::<Requests>().expect("foreign source");
            assert_eq!(local.address(), foreign.address());
            let source = if expected.is_ok() { local } else { foreign };
            let sibling = scope.external::<Requests>().expect("second local source");

            let node = scope
                .actor(ReturnActor.stop_on_shutdown())
                .open_identity_node(
                    network_support::network::configuration(
                        "tls/localhost:0",
                        &network_support::network::EndpointRole::Receiver,
                    ),
                    fixture.deployment(),
                )
                .await
                .expect("the identity Node opens");
            let runtime = name::<RuntimeSessionId>(&node.runtime_id());
            let first = fixture.cold_client(source, runtime.clone(), None);
            let second = fixture.cold_client(sibling, runtime.clone(), None);
            let export = Export::with_identity(
                IdentityExportConfig {
                    key: "bombay/test/identity-export".to_owned(),
                    limits: ExportLimits {
                        queued_queries: NonZeroUsize::MIN,
                        retained_queries: NonZeroUsize::MIN,
                        retained_requests: NonZeroUsize::MIN,
                        diagnostics: NonZeroUsize::MIN,
                        refusals: RefusalRetention::Retain,
                    },
                    json: first.inputs.config.json,
                    actor: fixture.scope.actor.clone(),
                    tenant: fixture.scope.tenant.clone(),
                    protocol: fixture.scope.protocol.clone(),
                },
                submission::<_, ReturnActor, _, _>(
                    |value| Ok::<_, u64>(move || value),
                    |_: &VerifiedEvidence, _: &Attempt<Result<(), TrySendError<u64>>>| {
                        Ok::<_, Infallible>(Box::from(MESSAGE))
                    },
                )
                .with_operation(
                    fixture.scope.operation.name.clone(),
                    SubmissionPermission::Send,
                ),
                ExportCodec(fixture.binding(runtime.clone())),
                fixture.identity(runtime.clone()),
            );
            let mut node = node.exports::<StopOnShutdown<ReturnActor>, _, _, _, _>(
                ((first, second), export),
                async |application| {
                    let target = application.root().established_recipient();
                    Ok::<_, Infallible>(((target.clone(), target.clone()), target))
                },
            );
            let work = Cell::new(0);
            let outcome = node
                .run_with(async |running: &RunningApp<_, _>| {
                    work.set(work.get() + 1);
                    whitebox::handle::<StopOnShutdown<ReturnActor>, _, _, _>(running)
                        .shutdown()
                        .expect("the running root shuts down");
                })
                .await
                .expect("the Node retains joined startup and Work");
            assert_eq!(node.identity_startup(), Some(&expected));
            let NodeParts {
                exports: ((first, second), export),
                binding: _,
                close,
                ..
            } = node.into_parts().expect("joined Node");
            close.expect("the native session closes");
            let (_, _, declaration, _, _, _) = export.into_parts();
            if expected.is_ok() {
                assert_eq!(work.get(), 1);
                assert!(matches!(declaration, Some(Ok(()))));
                assert!(matches!(outcome.work, NodeWork::Completed(())));
                for client in [&first, &second] {
                    assert!(matches!(&client.startup, Some(Ok(()))));
                    assert!(matches!(&client.listener_creation, Some(Ok(()))));
                }
                let first = first.inputs.session.expect("first route is registered");
                let second = second.inputs.session.expect("second route is registered");
                assert_eq!(first.caller.runtime, runtime);
                assert_eq!(first.caller, second.caller);
                assert!(Arc::ptr_eq(&first.sequence, &second.sequence));
            } else {
                assert_eq!(work.get(), 0);
                assert!(declaration.is_none());
                assert!(matches!(outcome.work, NodeWork::NotInvoked(_)));
                for client in [&first, &second] {
                    assert!(client.startup.is_none());
                    assert!(client.listener_creation.is_none());
                }
            }
        }
    })
    .await
    .expect("both startup results join");
}
