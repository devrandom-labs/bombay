//! Protected receipt recovery through the native Node and Entity entry points.

use core::convert::Infallible;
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
    AuthorityChange, CommandCommit, CommandInbox, CommandReceipt, GuardedCommit, GuardedWrite,
    PolicyInbox,
};
use mnesis_store::{PendingBatch, RawEventStore, Store, pending_envelope};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;
use tokio::time::timeout;
use zenoh::query::Reply as QueryReply;
use zenoh::sample::Locality;

use crate::actors::ActorExt;
use crate::durable::placement::Ownership;
use crate::durable::tests::native::assignment::Authority;
use crate::durable::tests::native::inbox::{Counts, Cursor, Observed};
use crate::durable::tests::native::{FIRST, WalletModel, command, entity};
use crate::durable::{
    Answer, Decision, DurableCall, DurableEntity, DurableProtocol, DurableRequest, Mnesis, Model,
    Namespace, Resolution, ResultOf,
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
type Answered = Answer<DurableRequest, ResultOf<Observed, WalletModel, Authority>>;
type Build = fn(Reply<Answered>) -> DurableCall<Port>;
type Recovered = ApplicationCallResult<Answered, Build, AdmissionFailure<DurableCall<Port>>>;
type Replies = MessageProtocol<MailAddr, Recovered>;
type Forward = MessageProtocol<MailAddr, Forwarded>;

struct Forwarded {
    id: String,
    reply_to: EstablishedRecipient<Replies>,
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

fn encode(
    _: &VerifiedEvidence,
    reply: &User<MailAddr, Recovered>,
) -> Result<Box<[u8]>, serde_json::Error> {
    let reply = match &reply.message {
        Ok(Answer::Outcome(crate::durable::Outcome {
            offer,
            result: Resolution::Recovered(record),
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
}

impl Visit {
    async fn select<'records>(
        self,
        peer: &zenoh::Session,
        records: &'records [Record; 4],
        authority: &Mutex<crate::ports::identity::AuthoritySnapshot>,
        constructed: &Cell<usize>,
        seed: &Seed,
    ) -> &'records Record {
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

fn assert_original(replies: Vec<QueryReply>, receipt: CommandReceipt<Cursor>) {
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
            original: Cow::Borrowed(b"original"),
        }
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
    template.scope.operation = Action::Read.operation();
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
    let records =
        [(1, &wrong), (2, &template), (3, &template), (4, &template)].map(|(sequence, binding)| {
            Record::new(
                &Envelope {
                    sequence,
                    claimed: Action::Read,
                    selected: Action::Read,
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
    let id = ENTITY;
    let constructed = &constructed;
    let project = |input: Envelope| match input.selected {
        Action::Read => Ok(move |reply_to| {
            constructed.set(constructed.get() + 1);
            Command::Recover(Forwarded {
                id: id.to_owned(),
                reply_to,
            })
        }),
        Action::Increment => Err(input),
    };
    let export = Export::with_identity(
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
        reply::<_, Ingress, Replies, _, _>(project, encode)
            .with_operation(template.scope.operation.name.clone()),
        Codec {
            template: &template,
            decoded: &decoded,
        },
        identity,
    );

    let (publish, receiver) = oneshot::channel::<ExternalActor<Forward>>();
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
        let published = publish.send(bridge);
        assert!(published.is_ok(), "Node Work receives the affine mailbox");
        Ok::<_, Infallible>(target)
    });
    let records = &records;
    let authority = &authority;
    let outcome = node
        .run_with(move |live| async move {
            let mut bridge = receiver
                .await
                .expect("the completed binding hands off the mailbox");
            let peer = zenoh::open(
                connection
                    .to_configuration()
                    .expect("TLS peer configuration"),
            )
            .await
            .expect("the authenticated test peer connects");
            let selected = visit.select(&peer, records, authority, constructed, seed).await;
            let serve = async {
                let User { message, .. } = bridge
                    .receive()
                    .await
                    .expect("the export forwards one authorized request");
                let counter = live.entities(Counters).entity(message.id);
                let recovered = counter.call(&live, recover as Build).await;
                assert!(matches!(
                    &recovered,
                    Ok(Answer::Outcome(outcome))
                        if matches!(&outcome.result, Resolution::Recovered(record) if record.receipt == original)
                ));
                match visit {
                    Visit::BeforeRestart => {
                        seed.assert_recovery_counts(1);
                        set_issuer(authority, selected, IssuerAuthority::Revoked);
                    }
                    Visit::AfterRestart => seed.assert_recovery_counts(2),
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
                Visit::AfterRestart => assert_original(replies, original),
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
        Visit::AfterRestart => {
            let [recovered] = retained else {
                panic!("the restarted export keeps the recovered request");
            };
            assert!(matches!(recovered.publications.as_slice(), [Ok(())]));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn protected_node_recovers_original_receipt_after_reply_authority_is_revoked() {
    timeout(DEADLINE, async {
        let seed = Seed::new().await;
        let original = seed.original;
        assert_eq!(original.version, Some(Version::INITIAL));
        assert_eq!(original.position, Some(Cursor::at(InMemoryAllPos::INITIAL)));
        visit(&seed, Visit::BeforeRestart).await;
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
}

impl Seed {
    async fn new() -> Self {
        let template = request(
            &RuntimeSessionId::try_from(Box::<str>::from("protected-recovery"))
                .expect("fixture runtime"),
            MailAddr::APPLICATION_ROOT,
        );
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
        let authority = Authority::new(ENTITY, "recovery", Ownership::Unassigned);
        let model = WalletModel::default();
        let result = model
            .encode_result(&Decision::Changed(Box::new(Cell::new(19))))
            .expect("original result");
        let port = Mnesis::assigned(
            Store::new(observed),
            model,
            namespace.clone(),
            authority.holder.clone(),
            authority,
        );
        let revision = port
            .advance(&id, FIRST, None)
            .await
            .expect("persisted policy");
        let epoch = NonZeroU64::MIN;
        assert_eq!(
            raw.raw()
                .transfer_authority(&stream, None)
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
            .raw()
            .commit_guarded(
                &stream,
                Some(revision),
                GuardedWrite {
                    key: crate::durable::ledger::key(&stream, &offer),
                    epoch,
                    expected: None,
                    events: Some(PendingBatch::of(&first)),
                    record: Some(
                        crate::durable::command::record::encode(&offer, &result)
                            .expect("original frame"),
                    ),
                },
            )
            .await
            .expect("saved native result and corrupt application history");
        let GuardedCommit::Checked(CommandCommit::Committed(original)) = wrote else {
            panic!("the native inbox confirms the original result");
        };
        let original = CommandReceipt {
            version: original.version,
            position: original.position.map(Cursor::at),
        };
        Self {
            port,
            namespace,
            original,
            counts,
        }
    }

    fn assert_recovery_counts(&self, lookups: usize) {
        assert_eq!(self.counts.reads.load(Ordering::Relaxed), lookups);
        assert_eq!(self.counts.scans.load(Ordering::Relaxed), 0);
        assert_eq!(self.counts.transfers.load(Ordering::Relaxed), 0);
        assert_eq!(self.counts.submits.load(Ordering::Relaxed), 0);
    }
}
