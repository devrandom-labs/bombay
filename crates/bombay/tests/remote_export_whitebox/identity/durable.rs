//! Protected receipt recovery through the native Node and Entity entry points.

use core::error::Error;
use core::num::{NonZeroU64, NonZeroUsize};
use core::sync::atomic::Ordering;
use core::time::Duration;
use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use behavior::{
    Actions, BehaviorActed, EstablishedDelivery, EstablishedRecipient, InterpreterRequests,
    MessageProtocol, User,
};
use mnesis::Version;
use mnesis_inmemory::{InMemoryAllPos, InMemoryStore};
use mnesis_store::bytes::Bytes;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandOutcome, CommandReceipt, GuardedCommit,
    GuardedWrite, PolicyInbox, PolicyRevision,
};
use mnesis_store::{PendingBatch, RawEventStore, Store, StreamKey, pending_envelope};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;
use tokio::time::timeout;
use zenoh::query::Reply as QueryReply;
use zenoh::sample::Locality;

use crate::actors::ActorExt;
use crate::durable::placement::Ownership;
use crate::durable::tests::native::assignment::{Authority, Gate};
use crate::durable::tests::native::inbox::{Counts, Cursor, Observed};
use crate::durable::tests::native::{CHANGE, FIRST, WalletModel, WalletReply, command, entity};
use crate::durable::{
    Answer, AssignedKeys, AuthorityError, Decision, DurableCall, DurableEntity, DurableProtocol,
    DurableRequest, DurableTarget, Mnesis, Model, Namespace, Resolution, ResultOf, ScopeError,
};
use crate::entity::AdmissionFailure;
use crate::local::reply::ApplicationCallResult;
use crate::ports::identity::{ActorName, RuntimeSessionId};
use crate::remote::NodeParts;
use crate::remote::export::ExportRefusals;
use crate::{Application, ExternalActor, MailAddr, Reply, ReplyToCaller};

use super::{
    Action, AuthorizationRefusal, Codec, DENIAL_PROOF, DeploymentMode, EndpointRole, Envelope,
    Export, ExportLimits, FORBIDDEN, GrantRefusal, GrantRoute, Identity, IdentityDeployment,
    IdentityExportConfig, IssuerAuthority, KEY, Policy, Provider, REPLY_PROOF, Record,
    RefusalRetention, VerifiedEvidence, assert_reply, configuration, deliver_in, limits, policy,
    reply, request,
};

const ENTITY: &str = "private-actor";
const DEADLINE: Duration = Duration::from_secs(25);

type Port = Mnesis<Observed, WalletModel, Authority>;
type NativeResult = ResultOf<Observed, WalletModel, Authority>;
type Answered = Answer<DurableRequest, NativeResult>;
type Build = fn(Reply<Answered>) -> DurableCall<Port>;
type Recovered = ApplicationCallResult<Answered, Build, AdmissionFailure<DurableCall<Port>>>;
type Replies = MessageProtocol<MailAddr, Recovered>;
type Forward = MessageProtocol<MailAddr, Forwarded>;

struct Forwarded {
    reply_to: EstablishedRecipient<Replies>,
}

struct Forwarding {
    bridge: ExternalActor<Forward>,
    target: DurableTarget<DurableEntity<Port, topology::Topology>>,
}

enum Command {
    Install {
        forward: EstablishedRecipient<Forward>,
        reply: Reply<()>,
    },
    Recover(Forwarded),
}

struct Ingress {
    forward: Option<EstablishedRecipient<Forward>>,
}

#[crate::actor(sends = {
    forwards: Vec<EstablishedDelivery<Forward>>,
    installed: InterpreterRequests<ReplyToCaller<()>>,
})]
impl Ingress {
    fn receive(&mut self, command: Command) -> BehaviorActed<Self> {
        Ok(match command {
            Command::Install { forward, reply } => {
                self.forward = Some(forward);
                Actions::cont().send_installed(reply.respond(()))
            }
            Command::Recover(forwarded) => {
                let recipient = self
                    .forward
                    .as_ref()
                    .expect("Node binds before export starts");
                Actions::cont()
                    .send_forwards(EstablishedDelivery::new(recipient.clone(), forwarded))
            }
        })
    }
}

#[derive(Clone, Copy)]
struct Counters;

crate::topology! {
    topology {
        root: Ingress {}
        hosts { forwards: Forward; counters: DurableProtocol<Port>; }
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "status", rename_all = "snake_case")]
enum ReceiptReply<'bytes> {
    Recorded {
        version: Option<u64>,
        position: Option<WirePosition>,
        original: Cow<'bytes, [u8]>,
    },
    Missing,
    Refused,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
struct WirePosition {
    partition: [u8; 8],
    position: u64,
}

impl From<Cursor> for WirePosition {
    fn from(cursor: Cursor) -> Self {
        Self {
            partition: cursor.partition,
            position: cursor.position.as_u64(),
        }
    }
}

fn recover(reply: Reply<Answered>) -> DurableCall<Port> {
    DurableCall::new(DurableRequest::Recover(command(b"original")), reply)
}

fn execute(reply: Reply<Answered>) -> DurableCall<Port> {
    DurableCall::new(DurableRequest::execute(command(CHANGE)), reply)
}

fn encode(
    _: &VerifiedEvidence,
    reply: &User<MailAddr, Recovered>,
) -> Result<Box<[u8]>, serde_json::Error> {
    let reply = match &reply.message {
        Ok(Answer::Outcome(crate::durable::Outcome {
            offer,
            result: Resolution::Recovered(record) | Resolution::Committed { answer: record, .. },
            ..
        })) => {
            assert!(matches!(&record.decision, Decision::Changed(value) if value.get() == 19));
            ReceiptReply::Recorded {
                version: record.receipt.version.map(Version::as_u64),
                position: record.receipt.position.map(WirePosition::from),
                original: Cow::Borrowed(offer.original()),
            }
        }
        Ok(Answer::Outcome(outcome)) if matches!(outcome.result, Resolution::Missing) => {
            ReceiptReply::Missing
        }
        Ok(Answer::Outcome(outcome))
            if matches!(
                &outcome.result,
                Resolution::Authority(
                    AuthorityError::WrongTarget { .. }
                        | AuthorityError::Scope(ScopeError::Controller { .. })
                )
            ) =>
        {
            ReceiptReply::Refused
        }
        _ => {
            return Err(serde::ser::Error::custom(
                "receipt lookup produced no encodable result",
            ));
        }
    };
    serde_json::to_vec(&reply).map(Vec::into_boxed_slice)
}

fn set_issuer(
    authority: &Mutex<crate::ports::identity::AuthoritySnapshot>,
    record: &Record,
    state: IssuerAuthority,
) {
    let mut current = authority
        .try_lock()
        .expect("the export released its authority loan");
    let _previous = current
        .issuers
        .insert(record.claims.binding.grant_issuer.clone(), state);
}

#[derive(Clone, Copy)]
enum Visit {
    BeforeRestart,
    AfterRestart,
    Fresh,
    WrongSession,
    Remapped,
}

impl Visit {
    fn operation(self) -> Action {
        match self {
            Self::Fresh | Self::WrongSession => Action::Increment,
            Self::BeforeRestart | Self::AfterRestart | Self::Remapped => Action::Read,
        }
    }

    fn check_native(
        self,
        seed: &Seed,
        outcome: &Recovered,
        runtime: &RuntimeSessionId,
        host: &crate::ports::identity::NodeAid,
    ) {
        let Ok(Answer::Outcome(outcome)) = outcome else {
            panic!("protected Entity outcome")
        };
        match self {
            Self::BeforeRestart | Self::AfterRestart => {
                assert!(
                    matches!(&outcome.result, Resolution::Recovered(record) if record.receipt == seed.original)
                );
            }
            Self::Fresh => {
                assert!(
                    matches!(&outcome.result, Resolution::Committed { answer, receipt_check: Ok(()) }
                    if answer.receipt == seed.original)
                );
                let installed = seed
                    .owner
                    .installed_holder()
                    .expect("real writer is installed");
                assert_eq!(&installed.runtime, runtime);
                assert_eq!(&installed.node, host);
                assert_eq!(seed.counts.transfers.load(Ordering::Relaxed), 1);
                assert_eq!(seed.counts.submits.load(Ordering::Relaxed), 1);
            }
            Self::WrongSession => {
                assert_wrong_session(seed, outcome, runtime, host);
            }
            Self::Remapped => {
                assert!(matches!(
                    &outcome.result,
                    Resolution::Authority(AuthorityError::Scope(ScopeError::Controller { .. }))
                ));
                seed.assert_recovery_counts(0);
            }
        }
    }

    async fn select<'records>(
        self,
        peer: &zenoh::Session,
        records: &'records [Record; 6],
        authority: &Mutex<crate::ports::identity::AuthoritySnapshot>,
        constructed: &Cell<usize>,
        seed: &Seed,
    ) -> &'records Record {
        if matches!(self, Self::Remapped) {
            for record in [&records[0], &records[4], &records[5]] {
                let replies = deliver_in(peer, KEY, record, Locality::Remote).await;
                for reply in replies {
                    if let Ok(sample) = reply.into_result() {
                        let payload = sample.payload().to_bytes();
                        assert!(!matches!(
                            serde_json::from_slice::<ReceiptReply<'_>>(&payload),
                            Ok(ReceiptReply::Recorded { .. })
                        ));
                    }
                }
                seed.assert_recovery_counts(0);
            }
            assert_eq!(constructed.get(), 0);
            let mut map = seed
                .namespace
                .placement(&entity(ENTITY))
                .expect("declared actor")
                .actor;
            map.controller = alternate_controller();
            seed.owner.remap(map);
            return &records[3];
        }
        let Self::BeforeRestart = self else {
            return &records[3];
        };
        let unbound = deliver_in(peer, KEY, &records[0], Locality::Remote).await;
        assert!(unbound.is_empty());
        set_issuer(authority, &records[1], IssuerAuthority::Revoked);
        let denied = deliver_in(peer, KEY, &records[1], Locality::Remote).await;
        assert_reply(denied, FORBIDDEN, DENIAL_PROOF);
        assert_eq!(constructed.get(), 0);
        seed.assert_recovery_counts(0);
        set_issuer(
            authority,
            &records[2],
            IssuerAuthority::Active { revision: 1 },
        );
        &records[2]
    }
}

fn assert_wrong_session(
    seed: &Seed,
    outcome: &NativeResult,
    runtime: &RuntimeSessionId,
    host: &crate::ports::identity::NodeAid,
) {
    let Resolution::Authority(AuthorityError::WrongTarget {
        expected,
        reservation,
    }) = &outcome.result
    else {
        panic!("the native writer must refuse WrongTarget");
    };
    assert_eq!(&expected.runtime, runtime);
    assert_eq!(&expected.node, host);
    assert_ne!(&reservation.target().holder, expected);
    assert!(seed.owner.installed_holder().is_none());
    seed.assert_recovery_counts(1);
}

fn alternate_controller() -> crate::ports::identity::PrincipalAid {
    "DGFsdGVybmF0ZS1pbnRlcm1lZGlhdGUAAAAAAAAAAAAA"
        .parse()
        .expect("independent controller")
}

fn assert_original(replies: Vec<QueryReply>, receipt: CommandReceipt<Cursor>, body: &[u8]) {
    let [reply]: [QueryReply; 1] = replies
        .try_into()
        .unwrap_or_else(|replies: Vec<QueryReply>| {
            panic!(
                "expected one protected recovery, received {}",
                replies.len()
            );
        });
    let reply = reply.into_result().expect("the recovery has a sample");
    let proof = reply.attachment().expect("the export attaches a proof");
    assert_eq!(proof.to_bytes().as_ref(), REPLY_PROOF);
    let payload = reply.payload().to_bytes();
    let decoded =
        serde_json::from_slice::<ReceiptReply<'_>>(&payload).expect("the receipt round-trips");
    assert_eq!(
        decoded,
        ReceiptReply::Recorded {
            version: receipt.version.map(Version::as_u64),
            position: receipt.position.map(WirePosition::from),
            original: Cow::Borrowed(body),
        }
    );
}

fn assert_refused(replies: Vec<QueryReply>) {
    let [reply] =
        <[QueryReply; 1]>::try_from(replies).unwrap_or_else(|_| panic!("one protected refusal"));
    let sample = reply.into_result().expect("protected no-result reply");
    let payload = sample.payload().to_bytes();
    assert_eq!(
        serde_json::from_slice::<ReceiptReply<'_>>(&payload).expect("typed refusal"),
        ReceiptReply::Refused
    );
    assert_eq!(
        sample
            .attachment()
            .expect("reply proof")
            .to_bytes()
            .as_ref(),
        REPLY_PROOF
    );
}

#[expect(
    clippy::too_many_lines,
    reason = "one native Node owns the route, authority, exact reply and retained refusals"
)]
#[allow(
    clippy::disallowed_methods,
    reason = "reuse the native TLS test peer for the public Node listener"
)]
async fn visit(seed: &Seed, visit: Visit) {
    let port = &seed.port;
    let original = seed.original;
    let app = Application::with_topology(
        Ingress { forward: None }.stop_on_shutdown(),
        topology::Topology::new(),
    )
    .entities(Counters, DurableEntity::new(port.clone()));
    let bootstrap = request(
        &RuntimeSessionId::try_from(Box::<str>::from("protected-recovery"))
            .expect("fixture runtime"),
        MailAddr::APPLICATION_ROOT,
    );
    let mut network = configuration("tls/localhost:0", &EndpointRole::Receiver);
    let maximum = NonZeroUsize::new(4).expect("four retained requests");
    network.max_retained_queries = maximum;
    let node = app
        .open_identity_node(
            network,
            IdentityDeployment {
                mode: DeploymentMode::ExplicitTest,
                deployment: bootstrap.deployment,
                host: bootstrap.target.node,
                replay_sessions: NonZeroUsize::MIN,
            },
        )
        .await
        .unwrap_or_else(|_| panic!("the recovery Node opens"));
    let [address] =
        <[String; 1]>::try_from(node.listen_addresses().await).expect("one TLS listener");
    let connection = configuration(&format!("tls/{address}"), &EndpointRole::Caller);
    let runtime =
        RuntimeSessionId::try_from(node.runtime_id().into_boxed_str()).expect("native runtime ID");
    let mut template = request(&runtime, MailAddr::APPLICATION_ROOT);
    let node_host = template.target.node.clone();
    let operation = visit.operation();
    template.scope.operation = operation.operation();
    template.scope.actor = seed
        .namespace
        .placement(&entity(ENTITY))
        .expect("same canonical placement scope")
        .actor;
    let scopes = BTreeSet::from([template.scope.clone()]);
    let authority = Mutex::new(policy(&template, scopes.clone()));
    let mut wrong = template.clone();
    wrong.scope.actor.name =
        ActorName::try_from(Box::<str>::from("another-counter")).expect("actor name");
    let mut wrong_controller = template.clone();
    wrong_controller.scope.actor.controller = alternate_controller();
    let mut wrong_deployment = template.clone();
    wrong_deployment.deployment =
        crate::ports::identity::DeploymentId::try_from(Box::<str>::from("another-deployment"))
            .expect("deployment");
    let records = [
        (1, &wrong),
        (2, &template),
        (3, &template),
        (4, &template),
        (8, &wrong_controller),
        (9, &wrong_deployment),
    ]
    .map(|(sequence, binding)| {
        Record::new(
            &Envelope {
                sequence,
                claimed: operation,
                selected: operation,
                marker: 0,
            },
            binding,
            &scopes,
            GrantRoute::Primary,
        )
    });
    let constructed = Cell::new(0);
    let decoded = Cell::new(0);
    let signed = RefCell::new(Vec::new());
    let revoke_after_loan = Cell::new(None);
    let identity = Identity::new(
        DeploymentMode::ExplicitTest,
        template.deployment.clone(),
        Provider {
            records: &records,
            signed: &signed,
            rotate_during: None,
            disposals: None,
            authority: &authority,
        },
        Policy {
            authority: &authority,
            revoke_after_loan: &revoke_after_loan,
        },
    )
    .expect("the production identity interpreter accepts the recorded test provider");
    let descriptor = seed
        .port
        .describe_target(ENTITY.to_owned())
        .expect("immutable declared durable target");
    let constructed = &constructed;
    let project = |input: Envelope| match (visit.operation(), input.selected) {
        (Action::Read, Action::Read) | (Action::Increment, Action::Increment) => {
            Ok(move |reply_to| {
                constructed.set(constructed.get() + 1);
                Command::Recover(Forwarded { reply_to })
            })
        }
        _ => Err(input),
    };
    let config = IdentityExportConfig::for_descriptor(
        &descriptor,
        KEY.to_owned(),
        ExportLimits {
            queued_queries: maximum,
            retained_queries: maximum,
            retained_requests: maximum,
            diagnostics: maximum,
            refusals: RefusalRetention::Retain,
        },
        limits(),
    );
    let export = Export::with_durable_target(
        config,
        &descriptor,
        reply::<_, Ingress, Replies, _, _>(project, encode)
            .with_operation(template.scope.operation.name.clone()),
        Codec {
            template: &template,
            decoded: &decoded,
        },
        identity,
    )
    .expect("export agrees with the declared Entity route");

    let (publish, receiver) = oneshot::channel::<Forwarding>();
    let mut node = node.exports(export, async move |live| {
        let bridge = live
            .external::<Forward>()
            .expect("bounded forwarding mailbox");
        let forward = bridge.recipient();
        let target = live.root().established_recipient();
        assert_eq!(
            live.actor_address(&target).expect("installed root"),
            MailAddr::APPLICATION_ROOT
        );
        live.call_to(&target, move |reply| Command::Install { forward, reply })
            .await
            .expect("the ingress acknowledges its forwarding recipient");
        let bound = live.entities(Counters).bind_target(&descriptor)?;
        let published = publish.send(Forwarding {
            bridge,
            target: bound,
        });
        assert!(published.is_ok(), "Node Work receives the affine mailbox");
        Ok::<_, crate::durable::ScopeError<crate::durable::tests::native::assignment::Refusal>>(
            target,
        )
    });
    let records = &records;
    let authority = &authority;
    let outcome = node
        .run_with(move |live| async move {
            let Forwarding { mut bridge, target } = receiver
                .await
                .expect("the completed binding hands off the mailbox");
            let peer = zenoh::open(
                connection
                    .to_configuration()
                    .expect("TLS peer configuration"),
            )
            .await
            .expect("the authenticated test peer connects");
            let selected = visit
                .select(&peer, records, authority, constructed, seed)
                .await;
            let serve = async {
                let User { message, .. } = bridge
                    .receive()
                    .await
                    .expect("the export forwards one authorized request");
                let build = match visit.operation() {
                    Action::Read => recover as Build,
                    Action::Increment => execute as Build,
                };
                let recovered = target.call(&live, build).await;
                visit.check_native(seed, &recovered, &runtime, &node_host);
                match visit {
                    Visit::BeforeRestart => {
                        seed.assert_recovery_counts(1);
                        set_issuer(authority, selected, IssuerAuthority::Revoked);
                    }
                    Visit::AfterRestart => seed.assert_recovery_counts(2),
                    Visit::Fresh | Visit::WrongSession | Visit::Remapped => {}
                }
                bridge.send(&message.reply_to, recovered).await
            };
            let (replies, sent) =
                tokio::join!(deliver_in(&peer, KEY, selected, Locality::Remote), serve);
            match visit {
                Visit::BeforeRestart => assert!(
                    replies.is_empty(),
                    "the revoked reply cannot leave the Node"
                ),
                Visit::AfterRestart => assert_original(replies, original, b"original"),
                Visit::Fresh => assert_original(replies, original, CHANGE),
                Visit::WrongSession | Visit::Remapped => assert_refused(replies),
            }
            assert_eq!(constructed.get(), 1);
            peer.close().await.expect("test peer joins its close");
            live.shutdown().expect("Node Work stops its root");
            sent
        })
        .await
        .unwrap_or_else(|_| panic!("the native Node executes its Work"));
    assert_eq!(node.identity_startup(), Some(&Ok(())));
    let completed = outcome
        .try_into_completed()
        .unwrap_or_else(|_| panic!("the protected exchange completes"));
    assert!(completed.retirement.cleanup().is_ok());
    completed
        .output
        .expect("the original result reaches its exact reply recipient");
    let NodeParts {
        exports,
        binding,
        close,
        ..
    } = node.into_parts().expect("joined Node");
    binding
        .expect("the binding was invoked")
        .expect("the ingress was bound");
    close.expect("the native session closes");
    let (_, _, declaration, _, _, requests) = exports.into_parts();
    declaration
        .expect("the export declared")
        .expect("native queryable");
    let retained: Vec<_> = requests
        .into_iter()
        .map(|request| {
            let Ok(parts) = request.try_into_parts() else {
                panic!("Node must return ownership of the completed export request");
            };
            Retained {
                refusals: parts.refusals,
                publications: parts.publications,
            }
        })
        .collect();
    assert_retained(visit, &retained);
}

struct Retained {
    refusals: ExportRefusals<AuthorizationRefusal, AuthorizationRefusal>,
    publications: Vec<Result<(), Box<dyn Error + Send + Sync>>>,
}

fn assert_retained(visit: Visit, retained: &[Retained]) {
    match visit {
        Visit::BeforeRestart => {
            assert_revoked_publications(retained);
        }
        Visit::AfterRestart => {
            let [recovered] = retained else {
                panic!("the restarted export keeps the recovered request");
            };
            assert!(matches!(recovered.publications.as_slice(), [Ok(())]));
        }
        Visit::Fresh | Visit::WrongSession => {
            let [only] = retained else {
                panic!("one protected Execute")
            };
            assert!(matches!(only.publications.as_slice(), [Ok(())]));
        }
        Visit::Remapped => {
            assert!(
                retained
                    .iter()
                    .any(|request| matches!(request.publications.as_slice(), [Ok(())]))
            );
        }
    }
}

fn assert_revoked_publications(retained: &[Retained]) {
    let [wrong, denied, revoked] = retained else {
        panic!("the export keeps all three observations");
    };
    assert!(matches!(
        &wrong.refusals.request,
        Some(AuthorizationRefusal::Binding)
    ));
    assert!(wrong.publications.is_empty());
    assert!(matches!(
        &denied.refusals.request,
        Some(AuthorizationRefusal::Delegation(GrantRefusal::Revoked))
    ));
    assert!(matches!(denied.publications.as_slice(), [Ok(())]));
    assert!(matches!(
        &revoked.refusals.reply,
        Some(AuthorizationRefusal::Delegation(GrantRefusal::Revoked))
    ));
    assert!(revoked.publications.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn protected_native_node_uses_its_live_session_and_fences_wrong_session_and_route() {
    timeout(DEADLINE, async {
        for case in [Visit::Fresh, Visit::WrongSession, Visit::Remapped] {
            let seed = Seed::configured(case).await;
            visit(&seed, case).await;
        }
    })
    .await
    .expect("actual protected Node traces complete");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn protected_node_recovers_original_receipt_after_reply_authority_is_revoked() {
    timeout(DEADLINE, async {
        let seed = Seed::new().await;
        let original = seed.original;
        assert_eq!(original.version, Some(Version::INITIAL));
        assert_eq!(original.position, Some(Cursor::at(InMemoryAllPos::INITIAL)));
        visit(&seed, Visit::BeforeRestart).await;
        seed.owner.gate(Gate::Unavailable);
        visit(&seed, Visit::AfterRestart).await;
        seed.assert_recovery_counts(2);
    })
    .await
    .expect("both protected Node executions and their native owners finish");
}

struct Seed {
    port: Port,
    namespace: Namespace,
    original: CommandReceipt<Cursor>,
    counts: Arc<Counts>,
    owner: Authority,
}

impl Seed {
    async fn new() -> Self {
        Self::configured(Visit::BeforeRestart).await
    }

    async fn configured(visit: Visit) -> Self {
        let template = request(
            &RuntimeSessionId::try_from(Box::<str>::from("protected-recovery"))
                .expect("fixture runtime"),
            MailAddr::APPLICATION_ROOT,
        );
        let protocol = template.scope.protocol.clone();
        let namespace = Namespace::new(
            template.deployment,
            template.scope.tenant,
            template.scope.protocol,
            template.scope.actor.controller,
        );
        let id = entity(ENTITY);
        let stream = namespace.stream(&id);
        let raw = InMemoryStore::new().into_store();
        let observed = Observed::new(raw.clone());
        let counts = Arc::clone(&observed.counts);
        let authority = Authority::scoped(
            ENTITY.as_bytes(),
            namespace.placement(&id).expect("actual export scope"),
            protocol,
            "recovery",
            Ownership::Unassigned,
        );
        let authority = match visit {
            Visit::WrongSession => authority,
            _ => authority.live(),
        };
        let model = WalletModel::default();
        let result = model
            .encode_result(&Decision::Changed(WalletReply::new(19)))
            .expect("original result");
        let port = Mnesis::assigned(
            Store::new(observed),
            model,
            namespace.clone(),
            authority.clone(),
            AssignedKeys::Shared,
        );
        let revision = port
            .advance(&id, FIRST, None)
            .await
            .expect("persisted policy");
        let original = if matches!(visit.operation(), Action::Increment) {
            CommandReceipt {
                version: Some(Version::INITIAL),
                position: Some(Cursor::at(InMemoryAllPos::INITIAL)),
            }
        } else {
            retained_original(raw.raw(), &stream, revision, &result).await
        };
        Self {
            port,
            namespace,
            original,
            counts,
            owner: authority,
        }
    }

    fn assert_recovery_counts(&self, lookups: usize) {
        assert_eq!(self.counts.reads.load(Ordering::Relaxed), lookups);
        assert_eq!(self.counts.scans.load(Ordering::Relaxed), 0);
        assert_eq!(self.counts.transfers.load(Ordering::Relaxed), 0);
        assert_eq!(self.counts.submits.load(Ordering::Relaxed), 0);
    }
}

async fn retained_original(
    raw: &InMemoryStore,
    stream: &StreamKey,
    revision: PolicyRevision,
    result: &CommandOutcome,
) -> CommandReceipt<Cursor> {
    let epoch = NonZeroU64::MIN;
    assert_eq!(
        raw.transfer_authority(stream, None)
            .await
            .expect("original store epoch"),
        AuthorityChange::Advanced(epoch)
    );
    let offer = command(b"original");
    let first = pending_envelope(Version::INITIAL)
        .event_type("increment")
        .payload(Bytes::from_static(b"bad"))
        .build()
        .expect("unreadable application event");
    let wrote = raw
        .commit_guarded(
            stream,
            Some(revision),
            GuardedWrite {
                key: crate::durable::ledger::key(stream, &offer),
                epoch,
                expected: None,
                events: Some(PendingBatch::of(&first)),
                record: Some(
                    crate::durable::command::record::encode(&offer, result)
                        .expect("original frame"),
                ),
            },
        )
        .await
        .expect("saved native result and corrupt application history");
    let GuardedCommit::Checked(CommandCommit::Committed(original)) = wrote else {
        panic!("the native inbox confirms the original result");
    };
    CommandReceipt {
        version: original.version,
        position: original.position.map(Cursor::at),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_live_nodes_with_one_cloned_port_use_their_own_authenticated_sessions() {
    timeout(DEADLINE, async {
        let seed = Seed::configured(Visit::Fresh).await;
        let open = |port: Port| async move {
            let app = Application::with_topology(Ingress { forward: None }.stop_on_shutdown(), topology::Topology::new())
                .entities(Counters, DurableEntity::new(port));
            let template = request(&RuntimeSessionId::try_from(Box::<str>::from("startup")).expect("template session"), MailAddr::APPLICATION_ROOT);
            app.open_identity_node(configuration("tls/localhost:0", &EndpointRole::Receiver), IdentityDeployment {
                mode: DeploymentMode::ExplicitTest, deployment: template.deployment, host: template.target.node, replay_sessions: NonZeroUsize::MIN,
            }).await.unwrap_or_else(|_| panic!("native node opens"))
        };
        let (mut first, mut second) = tokio::join!(open(seed.port.clone()), open(seed.port.clone()));
        let first_session = first.runtime_id();
        let second_session = second.runtime_id();
        assert_ne!(first_session, second_session);
        let (ready, after_first) = oneshot::channel();
        let (done, after_second) = oneshot::channel();
        let owner = &seed.owner;
        let (left, right) = tokio::join!(first.run_with(|live| async move {
            let target = live.entities(Counters).entity(ENTITY.to_owned());
            let result = target.call(&live, execute as Build).await.expect("first real writer");
            assert!(matches!(result, Answer::Outcome(result) if matches!(result.result, Resolution::Committed { .. })));
            assert_eq!(owner.installed_holder().expect("first holder").runtime.as_str(), first_session);
            assert!(ready.send(()).is_ok());
            after_second.await.expect("second runtime writes while first stays live");
            live.shutdown().expect("stop first node");
        }), second.run_with(|live| async move {
            after_first.await.expect("first runtime written");
            let target = live.entities(Counters).entity(ENTITY.to_owned());
            let result = target.call(&live, |reply| DurableCall::new(DurableRequest::execute(crate::durable::tests::native::offer(FIRST, 10, CHANGE)), reply)).await.expect("second real writer");
            assert!(matches!(result, Answer::Outcome(result) if matches!(result.result, Resolution::Committed { .. })));
            assert_eq!(owner.installed_holder().expect("second holder").runtime.as_str(), second_session);
            assert!(done.send(()).is_ok());
            live.shutdown().expect("stop second node");
        }));
        assert!(left.is_ok());
        assert!(right.is_ok());
        assert_eq!(seed.counts.transfers.load(Ordering::Relaxed), 2);
        assert_eq!(seed.counts.submits.load(Ordering::Relaxed), 2);
    }).await.expect("both live Node sessions settle");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retained_hit_on_a_different_native_node_deployment_never_reads_the_store() {
    let seed = Seed::new().await;
    let target = seed
        .port
        .describe_target(ENTITY.to_owned())
        .expect("retained target");
    let template = request(
        &RuntimeSessionId::try_from(Box::<str>::from("startup")).expect("template session"),
        MailAddr::APPLICATION_ROOT,
    );
    let actual =
        crate::ports::identity::DeploymentId::try_from(Box::<str>::from("wrong-native-deployment"))
            .expect("valid different deployment");
    let app = Application::with_topology(
        Ingress { forward: None }.stop_on_shutdown(),
        topology::Topology::new(),
    )
    .entities(Counters, DurableEntity::new(seed.port.clone()));
    let mut node = app
        .open_identity_node(
            configuration("tls/localhost:0", &EndpointRole::Receiver),
            IdentityDeployment {
                mode: DeploymentMode::ExplicitTest,
                deployment: actual.clone(),
                host: template.target.node,
                replay_sessions: NonZeroUsize::MIN,
            },
        )
        .await
        .expect("different real Node opens");
    let expected = target.scope().deployment.clone();
    let outcome = node.run_with(move |live| async move {
        let target = live.entities(Counters).bind_target(&target).expect("correct declared family");
        let reply = target.call(&live, recover as Build).await.expect("native pre-read refusal");
        assert!(matches!(reply, Answer::Outcome(outcome)
            if matches!(&outcome.result, Resolution::Authority(AuthorityError::WrongDeployment { expected: want, observed })
                if want == &expected && observed == &actual)));
        assert_eq!(live.shutdown(), Ok(()));
    }).await;
    assert!(outcome.is_ok());
    seed.assert_recovery_counts(0);
}
