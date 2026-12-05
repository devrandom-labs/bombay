//! Transaction evidence observed through native Entity calls.

use core::fmt::Write as _;
use core::num::{NonZeroU8, NonZeroU64};
use core::sync::atomic::Ordering;
use std::sync::Arc;

use bombay_durable_drivers::memory::{InMemoryAllPos, InMemoryStore};
use futures_util::TryStreamExt;
use mnesis::Version;
use mnesis_store::bytes::Bytes;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandLookup, CommandReceipt, GuardedCommit,
    GuardedWrite, PolicyChange, PolicyInbox,
};
use mnesis_store::{AppendError, PendingBatch, RawEventStore, Store, StreamKey, pending_envelope};
use tokio::sync::mpsc;
use tokio::time::timeout;

use crate::Application;
use crate::actors::ActorExt;
use crate::domain::durable::Horizon;
use crate::durable::{DeduplicationRefusal, HorizonError};
use crate::entity::{DirectoryConfig, DrainStage, EntityCapacity, EntityId, RetirementMode};

use super::super::super::command::record;
use super::super::super::ledger;
use super::super::super::{
    AdoptionError, AdvanceError, Answer, AuthorityError, CommandGeneration, CommandOffer, Decision,
    DeduplicationStop, DurableCall, DurableEntity, DurableProtocol, DurableRequest, Evidence,
    IssueError, LegacyIssuance, LegacyStream, Mnesis, Model, Receipts, RecordError,
    RecordedEvidence, Resolution, ResultOf, Retry,
};
use super::super::{DEADLINE, Root};
use super::inbox::{Acknowledgement, Commit, Counts, Cursor, Fault, Observed, Pending};
use super::{
    CHANGE, FIRST, NO_OP, Observations, REJECT, ResultEncoding, WalletModel, WalletReply, command,
    entity, namespace, offer,
};

type Port = Mnesis<Observed, WalletModel>;
type Response = ResultOf<Observed, WalletModel>;
type ResultKind = Resolution<Observed, WalletModel, core::convert::Infallible>;

#[derive(Clone, Copy)]
struct Wallets;

crate::topology! {
    topology {
        root: Root {}
        hosts { wallets: DurableProtocol<Port>; }
    }
}

fn execute(offer: CommandOffer, retry: Retry) -> DurableRequest {
    DurableRequest::Execute { offer, retry }
}

fn settle(answer: Answer<DurableRequest, Response>) -> Response {
    match answer {
        Answer::Outcome(result) => result,
        Answer::Busy(_) => panic!("the native host had capacity"),
        Answer::Interrupted(cause) => panic!("the native job interrupted: {cause:?}"),
    }
}

async fn visit(port: Port, id: EntityId<String>, request: DurableRequest) -> Response {
    let app = Application::with_topology(Root.stop_on_shutdown(), topology::Topology::new())
        .entities(Wallets, DurableEntity::new(port));
    let result = app
        .run_with(move |live| async move {
            let answer = settle(
                live.entities(Wallets)
                    .entity(id.into_inner())
                    .call(&live, |reply| DurableCall::new(request, reply))
                    .await
                    .expect("native call"),
            );
            assert_eq!(live.shutdown(), Ok(()));
            answer
        })
        .await;
    let Ok(result) = result else {
        panic!("application starts")
    };
    let Ok(work) = result.try_into_completed() else {
        panic!("application completes")
    };
    assert!(work.retirement.cleanup().is_ok());
    work.output
}

mod timelines;

struct Service {
    port: Port,
    raw: Store<InMemoryStore>,
    observe: Arc<Observations>,
    counts: Arc<Counts>,
    submissions: mpsc::Receiver<Pending>,
    reads: Arc<super::inbox::Reads>,
    id: EntityId<String>,
    stream: StreamKey,
}

impl Service {
    async fn new(results: ResultEncoding, receipts: Receipts) -> Self {
        let raw = InMemoryStore::new().into_store();
        let observe = Arc::new(Observations::default());
        let (gate, submissions) = mpsc::channel(1);
        let mut store = Observed::new(raw.clone());
        store.gate = Some(gate);
        let counts = Arc::clone(&store.counts);
        let reads = Arc::clone(&store.reads);
        let namespace = namespace();
        let id = entity("wallet");
        let stream = namespace.stream(&id);
        let port = Mnesis::scoped_local(
            Store::new(store),
            WalletModel::new(Arc::clone(&observe), results),
            namespace,
        )
        .with_receipts(receipts);
        assert_eq!(
            port.advance(&id, FIRST, None)
                .await
                .expect("initialize window")
                .get(),
            1
        );
        Self {
            port,
            raw,
            observe,
            counts,
            submissions,
            reads,
            id,
            stream,
        }
    }

    async fn pending(&mut self) -> Pending {
        timeout(DEADLINE, self.submissions.recv())
            .await
            .expect("prepared work reached store")
            .expect("service accepts the guarded operation")
    }

    async fn events(&self) -> Vec<Version> {
        self.raw
            .raw()
            .read_stream(&self.stream, Version::INITIAL)
            .await
            .expect("read stream")
            .map_ok(|event| event.version())
            .try_collect()
            .await
            .expect("valid history")
    }

    async fn lookup(&self, offer: &CommandOffer) -> CommandLookup<InMemoryAllPos> {
        self.raw
            .raw()
            .lookup_command(&self.stream, ledger::key(&self.stream, offer))
            .await
            .expect("read native receipt")
    }

    async fn append(&self, count: u64) {
        let events: Vec<_> = (1..=count).map(|version| event(version, b"1")).collect();
        let (first, rest) = events.split_first().expect("nonempty append");
        let _position = self
            .raw
            .raw()
            .append(&self.stream, None, PendingBatch::from_parts(first, rest))
            .await
            .expect("independent event append");
    }
}

fn event(version: u64, payload: &'static [u8]) -> mnesis_store::PendingEnvelope {
    pending_envelope(Version::new(version).expect("positive fixture version"))
        .event_type("increment")
        .payload(Bytes::from_static(payload))
        .build()
        .expect("bounded event")
}

fn committed(result: &Commit) -> CommandReceipt<Cursor> {
    match result {
        Ok(GuardedCommit::Checked(CommandCommit::Committed(receipt))) => *receipt,
        _ => panic!("the native inbox committed this submission"),
    }
}

fn original(result: ResultKind, bytes: &[u8], prior: u32, receipt: CommandReceipt<Cursor>) {
    let (Resolution::Committed {
        answer,
        receipt_check: Ok(()),
    }
    | Resolution::Recovered(answer)) = result
    else {
        panic!("expected the original accepted decision and receipt");
    };
    match (bytes, answer.decision) {
        (CHANGE, Decision::Changed(reply)) | (NO_OP, Decision::NoOp(reply)) => {
            assert_eq!(reply.get(), prior + 19);
        }
        (REJECT, Decision::Rejected(_)) => {}
        _ => panic!("the returned decision belongs to the original command"),
    }
    assert_eq!(answer.receipt, receipt);
}

#[test]
fn fingerprint_preserves_the_complete_original_representation() {
    let stream = StreamKey::from_slice(b"scope-wallet");
    let mut id = [0; 32];
    id[15] = 1;
    id[31] = 8;
    for (bytes, expected) in [
        (
            CHANGE,
            "4c0b1997c9c8c0b11d0c4fb4b78e020f144bc270a45d252990b8999aba5c60a1",
        ),
        (
            &[2, 1, 2, 3],
            "335f7f4b9be721135894bd6519d69ba5bc00829bf65e7f9878fce31652d94554",
        ),
        (
            &[1, 2, 2, 3],
            "9ad38456e5d733a053a1bf7f0e2eb1b913e987fc21b017d4178238519e3b9448",
        ),
        (
            &[1, 1, 2, 4],
            "db185f5bad566591c31a130acbea6b270e81c1f475c718e6d7c75f259e59558b",
        ),
    ] {
        let key = ledger::key(&stream, &command(bytes));
        assert_eq!(key.id, id);
        let mut actual = String::with_capacity(64);
        for byte in key.fingerprint {
            write!(actual, "{byte:02x}").expect("write to a String");
        }
        assert_eq!(actual, expected);
    }
}

#[tokio::test]
async fn cutoff_and_commit_share_one_native_order_for_changed_and_eventless_commands() {
    for bytes in [CHANGE, NO_OP] {
        for order in [Order::CutoffFirst, Order::CommitFirst] {
            let mut service = Service::new(ResultEncoding::Enabled, Receipts::Record).await;
            let call = visit(
                service.port.clone(),
                service.id.clone(),
                execute(command(bytes), Retry::Once),
            );
            let (result, receipt) = tokio::join!(call, async {
                let Pending { write, ack } = service.pending().await;
                assert_eq!(write.expected, None);
                assert!(write.record.is_some());
                let before = service
                    .raw
                    .raw()
                    .read_policy(&service.stream, None)
                    .await
                    .expect("before cutoff");
                let (result, receipt) = match order {
                    Order::CutoffFirst => {
                        let through = FIRST.checked_next().expect("second generation");
                        let revision = service
                            .port
                            .advance(&service.id, through, Some(FIRST))
                            .await
                            .expect("expire the offered generation");
                        assert_eq!(revision.get(), 2);
                        let after = service
                            .raw
                            .raw()
                            .read_policy(&service.stream, None)
                            .await
                            .expect("after cutoff");
                        assert_eq!(before.epoch, after.epoch);
                        assert_eq!(before.head, after.head);
                        let result = write.apply(service.raw.raw()).await;
                        assert!(matches!(result, Ok(GuardedCommit::StalePolicy(_))));
                        (result, None)
                    }
                    Order::CommitFirst => {
                        let result = write.apply(service.raw.raw()).await;
                        let receipt = committed(&result);
                        service
                            .port
                            .advance(&service.id, FIRST, Some(FIRST))
                            .await
                            .expect("expire already committed generation");
                        (result, Some(receipt))
                    }
                };
                assert!(ack.send(result).is_ok());
                receipt
            });
            assert_eq!(result.offer.original(), bytes);
            assert_eq!(service.observe.decisions(), 1);
            assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
            assert_cutoff(&service, result.result, bytes, receipt).await;
        }
    }
}

async fn assert_cutoff(
    service: &Service,
    result: ResultKind,
    bytes: &'static [u8],
    receipt: Option<CommandReceipt<Cursor>>,
) {
    let Some(receipt) = receipt else {
        assert_cutoff_refusal(service, result, bytes).await;
        return;
    };
    original(result, bytes, 0, receipt);
    assert_eq!(
        receipt.version,
        (bytes == CHANGE).then_some(Version::INITIAL)
    );
    assert_eq!(
        receipt.position,
        (bytes == CHANGE).then_some(Cursor::at(InMemoryAllPos::INITIAL))
    );
    let CommandLookup::Recorded(saved) = service.lookup(&command(bytes)).await else {
        panic!("the first transaction retains its receipt");
    };
    assert_eq!(saved.receipt.version, receipt.version);
    assert_eq!(saved.receipt.position.map(Cursor::at), receipt.position);
    let recovered = visit(
        service.port.clone(),
        service.id.clone(),
        DurableRequest::Recover(command(bytes)),
    )
    .await;
    let Resolution::Retention(DeduplicationStop::RetentionExpired {
        through: FIRST,
        recorded: Some(RecordedEvidence::Matching(Evidence::Matching(record))),
    }) = recovered.result
    else {
        panic!("expired recovery retains the recorded evidence")
    };
    assert_eq!(record.into_recorded().receipt, receipt);
    assert_eq!(service.events().await.len(), usize::from(bytes == CHANGE));
    assert_eq!(service.counts.scans.load(Ordering::Relaxed), 1);
    assert_eq!(service.counts.transfers.load(Ordering::Relaxed), 1);
}

async fn assert_cutoff_refusal(service: &Service, result: ResultKind, bytes: &'static [u8]) {
    assert!(matches!(
        result,
        Resolution::Retention(DeduplicationStop::RetentionExpired {
            through: FIRST,
            recorded: None,
        })
    ));
    assert!(matches!(
        service.lookup(&command(bytes)).await,
        CommandLookup::Missing
    ));
    assert_eq!(service.events().await, Vec::<Version>::new());
}

#[tokio::test]
async fn omitted_eventless_write_checks_a_second_generation_cutoff() {
    let mut service = Service::new(ResultEncoding::Forbidden, Receipts::Omit).await;
    let second = FIRST.checked_next().expect("second generation");
    let third = second.checked_next().expect("third generation");
    let offered = offer(second, 8, NO_OP);
    let _issued = service
        .port
        .advance(&service.id, second, None)
        .await
        .expect("issue generation two");
    let call = visit(
        service.port.clone(),
        service.id.clone(),
        execute(offered.clone(), Retry::Once),
    );
    let (answer, ()) = tokio::join!(call, async {
        let Pending { write, ack } = service.pending().await;
        assert!(write.events.is_empty());
        assert!(write.record.is_none());
        assert!(write.key == ledger::key(&service.stream, &offered));
        let revision = service
            .port
            .advance(&service.id, third, Some(second))
            .await
            .expect("close generation two");
        assert_eq!(revision.get(), 3);
        let result = write.apply(service.raw.raw()).await;
        assert!(
            matches!(&result, Ok(GuardedCommit::StalePolicy(point)) if point.head.is_none()
            && point.epoch == Some(write.epoch) && matches!(&point.command, Some(CommandLookup::Missing)))
        );
        assert!(ack.send(result).is_ok());
    });
    assert_eq!(answer.offer.original(), NO_OP);
    assert!(
        matches!(answer.result, Resolution::Retention(DeduplicationStop::RetentionExpired {
        through, recorded: None,
    }) if through == second)
    );
    assert!(matches!(
        service.lookup(&offered).await,
        CommandLookup::Missing
    ));
    assert_eq!(service.events().await, [] as [Version; 0]);
    assert_eq!(service.observe.encodes(), 0);
    assert_eq!(service.observe.decisions(), 1);
    assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn omitted_eventless_write_checks_native_replay_and_real_fingerprint_mismatch() {
    for bytes in [NO_OP, REJECT] {
        let mut service = Service::new(ResultEncoding::Forbidden, Receipts::Omit).await;
        let call = visit(
            service.port.clone(),
            service.id.clone(),
            execute(command(NO_OP), Retry::Once),
        );
        let (answer, saved) = tokio::join!(call, async {
            let Pending { write, ack } = service.pending().await;
            assert!(write.events.is_empty());
            assert!(write.record.is_none());
            let saved = save_eventless(&service, &write, bytes).await;
            let result = write.apply(service.raw.raw()).await;
            match (bytes, &result) {
                (NO_OP, Ok(GuardedCommit::Checked(CommandCommit::Replayed(replayed)))) => {
                    assert_eq!(replayed.receipt, saved);
                }
                (REJECT, Ok(GuardedCommit::Checked(CommandCommit::FingerprintMismatch))) => {}
                _ => panic!("native inbox did not classify the real fingerprint"),
            }
            assert!(ack.send(result).is_ok());
            saved
        });
        assert_eq!(answer.offer.original(), NO_OP);
        if bytes == NO_OP {
            original(answer.result, NO_OP, 0, saved);
        } else {
            assert!(matches!(
                answer.result,
                Resolution::Retention(DeduplicationStop::ConflictingPayload)
            ));
            assert!(matches!(
                service.lookup(&command(NO_OP)).await,
                CommandLookup::FingerprintMismatch
            ));
        }
        assert!(
            matches!(service.lookup(&command(bytes)).await, CommandLookup::Recorded(kept)
            if super::inbox::receipt(kept.receipt) == saved)
        );
        assert_eq!(service.events().await, [] as [Version; 0]);
        assert_eq!(service.observe.encodes(), 0);
        assert_eq!(service.observe.decisions(), 1);
        assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
    }
}

async fn save_eventless(
    service: &Service,
    write: &super::inbox::StoredWrite,
    bytes: &'static [u8],
) -> CommandReceipt<Cursor> {
    let offered = command(bytes);
    let key = ledger::key(&service.stream, &offered);
    assert_eq!(key.id, write.key.id);
    assert_eq!(key.fingerprint == write.key.fingerprint, bytes == NO_OP);
    let model = WalletModel::default();
    let decision = if bytes == NO_OP {
        Decision::NoOp(WalletReply::new(19))
    } else {
        Decision::Rejected(super::Rejection(Box::new(13)))
    };
    let encoded = model
        .encode_result(&decision)
        .expect("original eventless decision");
    let written = service
        .raw
        .raw()
        .commit_guarded(
            &service.stream,
            write.revision,
            GuardedWrite {
                key,
                epoch: write.epoch,
                expected: write.expected,
                events: None,
                record: Some(record::encode(&offered, &encoded).expect("original receipt frame")),
            },
        )
        .await
        .expect("independent eventless commit");
    let GuardedCommit::Checked(CommandCommit::Committed(saved)) = written else {
        panic!("saved a genuine record prior to the omitted submission");
    };
    super::inbox::receipt(saved)
}

enum Order {
    CutoffFirst,
    CommitFirst,
}

#[tokio::test]
async fn a_late_original_beats_the_last_attempt_even_after_head_advance() {
    for bytes in [CHANGE, NO_OP, REJECT] {
        let mut service = Service::new(ResultEncoding::Enabled, Receipts::Record).await;
        let app = Application::with_topology(Root.stop_on_shutdown(), topology::Topology::new())
            .entities(Wallets, DurableEntity::new(service.port.clone()));
        let id = service.id.clone();
        let calls = app.run_with(move |live| async move {
            let wallet = live.entities(Wallets).entity(id.into_inner());
            let first = settle(
                wallet
                    .call(&live, |reply| {
                        DurableCall::new(execute(command(bytes), Retry::Once), reply)
                    })
                    .await
                    .expect("original native call"),
            );
            assert!(matches!(
                first.result,
                Resolution::Uncertain(AppendError::Store(Fault::Lost(_)))
            ));
            let answer = settle(
                wallet
                    .call(&live, |reply| {
                        DurableCall::new(execute(command(bytes), Retry::Once), reply)
                    })
                    .await
                    .expect("retry native call"),
            );
            assert_eq!(live.shutdown(), Ok(()));
            answer
        });
        let (reply, receipt) = tokio::join!(calls, async {
            let Pending {
                write: original,
                ack,
            } = service.pending().await;
            drop(ack);
            let Pending { write: retry, ack } = service.pending().await;
            assert_eq!(retry.expected, None);
            let receipt = committed(&original.apply(service.raw.raw()).await);
            let result = retry.apply(service.raw.raw()).await;
            assert!(
                matches!(&result, Ok(GuardedCommit::Checked(CommandCommit::Replayed(saved))) if saved.receipt == receipt)
            );
            assert!(ack.send(result).is_ok());
            receipt
        });
        let Ok(reply) = reply else {
            panic!("native application starts")
        };
        let Ok(reply) = reply.try_into_completed() else {
            panic!("both native calls finish")
        };
        let reply = reply.output;
        assert!(matches!(&reply.result, Resolution::Recovered(_)));
        assert_eq!(reply.offer.original(), bytes);
        original(reply.result, bytes, 0, receipt);
        assert_eq!(
            receipt.position,
            (bytes == CHANGE).then_some(Cursor::at(InMemoryAllPos::INITIAL))
        );
        assert_eq!(
            receipt.version,
            (bytes == CHANGE).then_some(Version::INITIAL)
        );
        assert_eq!(service.events().await.len(), usize::from(bytes == CHANGE));
        assert_eq!(service.observe.decisions(), 2);
        assert_eq!(service.counts.submits.load(Ordering::Relaxed), 2);
        assert!(
            matches!(service.lookup(&command(bytes)).await, CommandLookup::Recorded(saved) if super::inbox::receipt(saved.receipt) == receipt)
        );
    }
}

#[tokio::test]
async fn forward_conflict_reloads_once_and_checks_expiry_before_deciding() {
    for order in [Order::CommitFirst, Order::CutoffFirst] {
        let mut service = Service::new(ResultEncoding::Enabled, Receipts::Record).await;
        let retry = Retry::OnConflict(NonZeroU8::new(2).expect("two attempts"));
        let call = visit(
            service.port.clone(),
            service.id.clone(),
            execute(command(CHANGE), retry),
        );
        let (answer, receipt) = tokio::join!(call, async {
            let Pending { write, ack } = service.pending().await;
            assert_eq!(write.expected, None);
            service.append(3).await;
            let result = write.apply(service.raw.raw()).await;
            assert!(
                matches!(&result, Err(AppendError::Conflict { expected: None, actual, .. }) if *actual == Version::new(3))
            );
            if matches!(order, Order::CutoffFirst) {
                service
                    .port
                    .advance(&service.id, FIRST, Some(FIRST))
                    .await
                    .expect("expiry before conflict is observed");
            }
            assert!(ack.send(result).is_ok());
            if matches!(order, Order::CutoffFirst) {
                return None;
            }
            let Pending { write, ack } = service.pending().await;
            assert_eq!(write.expected, Version::new(3));
            let result = write.apply(service.raw.raw()).await;
            let receipt = committed(&result);
            assert!(ack.send(result).is_ok());
            Some(receipt)
        });
        if let Some(receipt) = receipt {
            original(answer.result, CHANGE, 3, receipt);
            assert_eq!(receipt.version, Version::new(4));
            assert_eq!(receipt.position, InMemoryAllPos::new(4).map(Cursor::at));
            assert_eq!(service.events().await.len(), 4);
            assert_eq!(service.observe.decisions(), 2);
            assert!(
                matches!(service.lookup(&command(CHANGE)).await, CommandLookup::Recorded(saved) if saved.receipt.version == receipt.version && saved.receipt.position.map(Cursor::at) == receipt.position)
            );
        } else {
            assert!(matches!(
                answer.result,
                Resolution::Retention(DeduplicationStop::RetentionExpired {
                    through: FIRST,
                    recorded: None
                })
            ));
            assert_eq!(service.events().await.len(), 3);
            assert_eq!(service.observe.decisions(), 1);
            assert!(matches!(
                service.lookup(&command(CHANGE)).await,
                CommandLookup::Missing
            ));
        }
    }
}

#[tokio::test]
async fn original_bytes_win_over_a_matching_digest_and_unreadable_results_keep_evidence() {
    for bytes in [&[2, 1, 2, 3][..], NO_OP, &[1, 1, 2, 4][..], CHANGE] {
        let mut service = Service::new(ResultEncoding::Unreadable, Receipts::Record).await;
        let call = visit(
            service.port.clone(),
            service.id.clone(),
            execute(command(CHANGE), Retry::Once),
        );
        let (answer, evidence) = tokio::join!(call, async {
            let Pending { write, ack } = service.pending().await;
            let replacement = command(bytes);
            let other_result = WalletModel::default()
                .encode_result(&Decision::NoOp(WalletReply::new(3)))
                .expect("result");
            let record = record::encode(&replacement, &other_result).expect("native frame");
            // Preserve this fingerprint intentionally to exercise the exact byte check.
            let stored = service
                .raw
                .raw()
                .commit_guarded(
                    &service.stream,
                    write.revision,
                    GuardedWrite {
                        key: write.key,
                        epoch: write.epoch,
                        expected: None,
                        events: None,
                        record: Some(record),
                    },
                )
                .await
                .expect("independent recorded no-op");
            let GuardedCommit::Checked(CommandCommit::Committed(receipt)) = stored else {
                panic!("original fixture saved as a record-only write");
            };
            assert_eq!(
                receipt,
                CommandReceipt {
                    version: None,
                    position: None
                }
            );
            let receipt = super::inbox::receipt(receipt);
            let result = write.apply(service.raw.raw()).await;
            assert!(
                matches!(&result, Ok(GuardedCommit::Checked(CommandCommit::Replayed(saved))) if saved.receipt == receipt)
            );
            assert!(ack.send(result).is_ok());
            receipt
        });
        if bytes == CHANGE {
            let Resolution::Unreadable(RecordError::Result(unreadable)) = answer.result else {
                panic!("result decoder refusal preserves the original outcome");
            };
            assert_eq!(unreadable.record.receipt, evidence);
            assert!(
                record::inspect(&unreadable.record.outcome, CHANGE)
                    .expect("valid frame")
                    .is_some()
            );
        } else {
            assert!(matches!(
                answer.result,
                Resolution::Retention(DeduplicationStop::ConflictingPayload)
            ));
        }
        assert_eq!(service.events().await, Vec::<Version>::new());
        assert_eq!(service.observe.decisions(), 1);
        assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
    }
}

#[tokio::test]
async fn stale_epoch_and_regressed_head_take_precedence_over_a_saved_receipt() {
    for stale in [false, true] {
        let mut service = Service::new(ResultEncoding::Enabled, Receipts::Record).await;
        service.append(2).await;
        let call = visit(
            service.port.clone(),
            service.id.clone(),
            execute(command(CHANGE), Retry::Once),
        );
        let (answer, ()) = tokio::join!(call, async {
            let Pending { write, ack } = service.pending().await;
            assert_eq!(write.expected, Version::new(2));
            let record = write.record.clone();
            let native = service.raw.raw();
            let saved = native
                .commit_guarded(
                    &service.stream,
                    write.revision,
                    GuardedWrite {
                        key: write.key,
                        epoch: write.epoch,
                        expected: write.expected,
                        events: None,
                        record: record.clone(),
                    },
                )
                .await
                .expect("original receipt at the observed head");
            assert!(
                matches!(saved, GuardedCommit::Checked(CommandCommit::Committed(receipt))
                if receipt.version == Version::new(2) && receipt.position.is_none())
            );

            let restored = InMemoryStore::new();
            let policy = native
                .read_policy(&service.stream, None)
                .await
                .expect("original policy")
                .policy
                .expect("present policy");
            assert!(
                matches!(restored.compare_policy(&service.stream, None, policy.value).await.expect("restore policy"),
                mnesis_store::inbox::PolicyChange::Applied(revision) if Some(revision) == write.revision)
            );
            assert_eq!(
                restored
                    .transfer_authority(&service.stream, None)
                    .await
                    .expect("restore epoch"),
                AuthorityChange::Advanced(write.epoch)
            );
            let first = event(1, b"1");
            let _position = restored
                .append(&service.stream, None, PendingBatch::of(&first))
                .await
                .expect("restored head");
            let _saved = restored
                .commit_guarded(
                    &service.stream,
                    write.revision,
                    GuardedWrite {
                        key: write.key,
                        epoch: write.epoch,
                        expected: Version::new(1),
                        events: None,
                        record,
                    },
                )
                .await
                .expect("retained record in restored store");
            if stale {
                let moved = restored
                    .transfer_authority(&service.stream, Some(write.epoch))
                    .await
                    .expect("next authority");
                assert_eq!(
                    moved,
                    AuthorityChange::Advanced(NonZeroU64::new(2).expect("next epoch"))
                );
            }
            let outcome = write.apply(&restored).await;
            assert!(
                matches!(restored.lookup_command(&service.stream, write.key).await.expect("record still present"),
                CommandLookup::Recorded(saved) if saved.receipt.version == Version::new(1))
            );
            assert!(ack.send(outcome).is_ok());
        });
        if stale {
            assert!(
                matches!(answer.result, Resolution::Authority(AuthorityError::Stale { offered, current: Some(current) })
                if offered.get().get() == 1 && current.get().get() == 2)
            );
        } else {
            assert!(
                matches!(answer.result, Resolution::Regressed { floor, actual }
                if floor == Version::new(2) && actual == Version::new(1))
            );
        }
        assert_eq!(service.events().await.len(), 2);
        assert_eq!(service.observe.decisions(), 1);
        assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
    }
}

#[tokio::test]
async fn omission_still_submits_each_kind_without_encoding_or_recording() {
    for bytes in [CHANGE, NO_OP, REJECT] {
        let mut service = Service::new(ResultEncoding::Forbidden, Receipts::Omit).await;
        let call = visit(
            service.port.clone(),
            service.id.clone(),
            execute(command(bytes), Retry::Once),
        );
        let (answer, ()) = tokio::join!(call, async {
            let Pending { write, ack } = service.pending().await;
            assert!(write.record.is_none());
            assert_eq!(
                write.key.id,
                ledger::key(&service.stream, &command(bytes)).id
            );
            assert_eq!(
                service
                    .raw
                    .raw()
                    .transfer_authority(&service.stream, Some(write.epoch))
                    .await
                    .expect("new writer"),
                AuthorityChange::Advanced(NonZeroU64::new(2).expect("next epoch"))
            );
            assert!(ack.send(write.apply(service.raw.raw()).await).is_ok());
        });
        assert!(matches!(
            answer.result,
            Resolution::Authority(AuthorityError::Stale { .. })
        ));
        assert_eq!(service.observe.decisions(), 1);
        assert_eq!(service.observe.encodes(), 0);
        assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
        assert_eq!(service.events().await, Vec::<Version>::new());
        assert!(matches!(
            service.lookup(&command(bytes)).await,
            CommandLookup::Missing
        ));
    }
}

#[tokio::test]
async fn cold_recovery_reads_retention_and_receipt_without_admission_or_corrupt_history() {
    let mut service = Service::new(ResultEncoding::Enabled, Receipts::Record).await;
    let second = FIRST.checked_next().expect("second generation");
    service
        .port
        .advance(&service.id, second, None)
        .await
        .expect("issue a second generation");
    let later = offer(second, 8, NO_OP);
    let call = visit(
        service.port.clone(),
        service.id.clone(),
        execute(later.clone(), Retry::Once),
    );
    let (answer, receipt) = tokio::join!(call, async {
        let Pending { write, ack } = service.pending().await;
        let result = write.apply(service.raw.raw()).await;
        let receipt = committed(&result);
        assert!(ack.send(result).is_ok());
        receipt
    });
    original(answer.result, NO_OP, 0, receipt);
    let corrupt = event(1, b"bad");
    let _position = service
        .raw
        .raw()
        .append(&service.stream, None, PendingBatch::of(&corrupt))
        .await
        .expect("unreadable application event");
    service
        .port
        .advance(&service.id, second, Some(FIRST))
        .await
        .expect("cutoff");
    let recovered = visit(
        service.port.clone(),
        service.id.clone(),
        DurableRequest::Recover(later),
    )
    .await;
    original(recovered.result, NO_OP, 0, receipt);
    let missing = visit(
        service.port.clone(),
        service.id.clone(),
        DurableRequest::Recover(command(CHANGE)),
    )
    .await;
    assert!(matches!(
        missing.result,
        Resolution::Retention(DeduplicationStop::RetentionExpired {
            through: FIRST,
            recorded: None
        })
    ));
    let id = service
        .port
        .issue(&service.id)
        .await
        .expect("issuance from persisted window");
    assert_eq!(id.get().generation(), second);
    assert_eq!(id.get().discriminator().get() & 1, 0);
    assert_eq!(service.counts.transfers.load(Ordering::Relaxed), 1);
    assert_eq!(service.counts.scans.load(Ordering::Relaxed), 1);
    assert_eq!(service.observe.decisions(), 1);
    service
        .port
        .advance(&service.id, second, Some(second))
        .await
        .expect("close window");
    assert!(
        matches!(service.port.issue(&service.id).await, Err(IssueError::Closed { through }) if through == second)
    );
}

mod fjall {
    use bombay_durable_drivers::fjall::FjallStore;
    use futures_util::TryStreamExt;
    use mnesis_store::inbox::{CommandInbox, CommandLookup};
    use mnesis_store::{PersistedEnvelope, RawEventStore};

    use super::super::WalletFamily;
    use super::*;

    type DiskModel = WalletFamily<StreamKey>;
    type DiskPort = Mnesis<FjallStore, DiskModel>;
    type DiskResponse = ResultOf<FjallStore, DiskModel>;
    type DiskReceipt = CommandReceipt<<FjallStore as RawEventStore>::AllPosition>;

    crate::topology! {
        topology {
            root: Root {}
            hosts { wallets: DurableProtocol<DiskPort>; }
        }
    }

    async fn call(port: DiskPort, key: StreamKey, request: DurableRequest) -> DiskResponse {
        let app = Application::with_topology(Root.stop_on_shutdown(), topology::Topology::new())
            .entities(Wallets, DurableEntity::new(port));
        let result = app
            .run_with(move |live| async move {
                let answer = live
                    .entities(Wallets)
                    .entity(key)
                    .call(&live, |reply| DurableCall::new(request, reply))
                    .await
                    .expect("Fjall Entity call");
                assert_eq!(live.shutdown(), Ok(()));
                let Answer::Outcome(answer) = answer else {
                    panic!("durable outcome")
                };
                answer
            })
            .await
            .unwrap_or_else(|_| panic!("Fjall application starts"));
        let completed = result
            .try_into_completed()
            .unwrap_or_else(|_| panic!("Fjall call completes"));
        assert!(completed.retirement.cleanup().is_ok());
        completed.output
    }

    #[tokio::test]
    async fn close_and_reopen_preserves_issued_generation_and_exact_receipt() {
        let directory = bombay_durable_drivers::tempdir().expect("isolated Fjall path");
        let stream = StreamKey::from_bytes(Bytes::from_static(b"existing/\xff\x00wallet"));
        let id = EntityId::new(stream.clone());
        let second = FIRST.checked_next().expect("generation two");
        let store = FjallStore::builder(directory.path())
            .open()
            .expect("first open")
            .into_store();
        let original = offer(second, 12, CHANGE);
        let saved = seed_native_receipt(&store, &stream, second, &original).await;
        let port = Mnesis::local(store.clone(), DiskModel::default());
        let original_answer = call(
            port.clone(),
            stream.clone(),
            DurableRequest::Recover(original.clone()),
        )
        .await;
        assert_eq!(original_answer.stream, stream);
        let Resolution::Recovered(answer) = original_answer.result else {
            panic!("recover the pre-existing native record")
        };
        assert_eq!(answer.receipt, saved);
        assert!(matches!(answer.decision, Decision::Changed(reply) if reply.get() == 19));
        let issue = port.issue(&id).await.expect("issued id");
        let offered = CommandOffer::new(issue, Bytes::from_static(CHANGE));
        let result = call(port, stream.clone(), execute(offered.clone(), Retry::Once)).await;
        let Resolution::Committed {
            answer,
            receipt_check: Ok(()),
        } = result.result
        else {
            panic!("the application committed through Fjall");
        };
        let receipt = answer.receipt;
        assert!(matches!(answer.decision, Decision::Changed(reply) if reply.get() == 20));
        disk_history(&store, &stream, &saved, &receipt).await;
        drop(store);

        let store = FjallStore::builder(directory.path())
            .open()
            .expect("reopen persisted Fjall")
            .into_store();
        let port = Mnesis::local(store.clone(), DiskModel::default());
        assert_eq!(
            port.issue(&id)
                .await
                .expect("persisted issued generation")
                .get()
                .generation(),
            second
        );
        let recovered = call(
            port.clone(),
            stream.clone(),
            DurableRequest::Recover(offered.clone()),
        )
        .await;
        assert_eq!(recovered.stream, stream);
        let previous = call(
            port,
            stream.clone(),
            DurableRequest::Recover(original.clone()),
        )
        .await;
        assert!(
            matches!(previous.result, Resolution::Recovered(answer) if answer.receipt == saved
                && matches!(&answer.decision, Decision::Changed(reply) if reply.get() == 19))
        );
        assert_eq!(previous.offer.original(), original.original());
        let point = store
            .raw()
            .read_policy(&stream, None)
            .await
            .expect("reopened native head");
        assert_eq!(point.head, Version::new(2));
        let Resolution::Recovered(answer) = recovered.result else {
            panic!("cold point recovery")
        };
        assert_eq!(answer.receipt, receipt);
        assert!(matches!(answer.decision, Decision::Changed(reply) if reply.get() == 20));
        assert_eq!(recovered.offer.original(), CHANGE);
        assert!(
            matches!(store.raw().lookup_command(&stream, ledger::key(&stream, &offered)).await.expect("saved receipt"),
            CommandLookup::Recorded(saved) if saved.receipt == receipt)
        );
        disk_history(&store, &stream, &saved, &receipt).await;
    }

    async fn disk_history(
        store: &Store<FjallStore>,
        stream: &StreamKey,
        original: &DiskReceipt,
        later: &DiskReceipt,
    ) {
        let history = store
            .raw()
            .read_all(None)
            .await
            .expect("read native positions")
            .try_collect::<Vec<_>>()
            .await
            .expect("read persisted events");
        let [
            (original_cursor, original_key, first),
            (later_cursor, later_key, second),
        ] = history.as_slice()
        else {
            panic!("the original event and its sole successor are preserved");
        };
        assert_eq!(original_key, stream);
        assert_eq!(later_key, stream);
        assert_eq!(first.metadata(), Some(b"pre-existing".as_slice()));
        assert_eq!(second.metadata(), None);
        assert_eq!(first.version(), Version::INITIAL);
        assert_eq!(Some(second.version()), Version::new(2));
        disk_event(first);
        disk_event(second);
        assert_eq!(original.position.as_ref(), Some(original_cursor));
        assert_eq!(later.position.as_ref(), Some(later_cursor));
        assert_eq!(original.version, Some(Version::INITIAL));
        assert_eq!(later.version, Version::new(2));
    }

    fn disk_event(event: &PersistedEnvelope) {
        assert_eq!(event.event_type(), "increment");
        assert_eq!(event.schema_version(), 1);
        assert_eq!(event.payload(), b"1");
    }

    async fn seed_native_receipt(
        store: &Store<FjallStore>,
        stream: &StreamKey,
        generation: CommandGeneration,
        offer: &CommandOffer,
    ) -> DiskReceipt {
        let window = Horizon::new(stream.as_bytes(), generation, Some(FIRST)).expect("seed window");
        let changed = store
            .raw()
            .compare_policy(stream, None, ledger::encode(&window))
            .await
            .expect("native CAS");
        let PolicyChange::Applied(revision) = changed else {
            panic!("native policy installed")
        };
        let epoch = NonZeroU64::MIN;
        assert_eq!(
            store
                .raw()
                .transfer_authority(stream, None)
                .await
                .expect("native ownership"),
            AuthorityChange::Advanced(epoch)
        );
        let event = pending_envelope(Version::INITIAL)
            .event_type("increment")
            .payload(Bytes::from_static(b"1"))
            .metadata(Bytes::from_static(b"pre-existing"))
            .build()
            .expect("native event frame");
        let decision = DiskModel::default()
            .encode_result(&Decision::Changed(WalletReply::new(19)))
            .expect("persisted result schema");
        let committed = store
            .raw()
            .commit_guarded(
                stream,
                Some(revision),
                GuardedWrite {
                    key: ledger::key(stream, offer),
                    epoch,
                    expected: None,
                    events: Some(PendingBatch::of(&event)),
                    record: Some(
                        record::encode(offer, &decision).expect("original command record"),
                    ),
                },
            )
            .await
            .expect("native stream created before the Entity");
        let GuardedCommit::Checked(CommandCommit::Committed(receipt)) = committed else {
            panic!("native receipt")
        };
        receipt
    }

    async fn append_legacy(
        store: &FjallStore,
        stream: &StreamKey,
        epoch: NonZeroU64,
    ) -> DiskReceipt {
        let original = pending_envelope(Version::INITIAL)
            .event_type("increment")
            .payload(Bytes::from_static(b"1"))
            .metadata(Bytes::from_static(b"pre-existing"))
            .build()
            .expect("legacy event");
        let saved = store
            .append(stream, None, PendingBatch::of(&original))
            .await
            .expect("raw owner appends before running Bombay");
        assert_eq!(
            store
                .transfer_authority(stream, None)
                .await
                .expect("legacy epoch"),
            AuthorityChange::Advanced(epoch)
        );
        DiskReceipt {
            version: Some(Version::INITIAL),
            position: Some(saved),
        }
    }

    #[tokio::test]
    async fn adopts_a_raw_legacy_fjall_stream_with_attested_generation_and_expiry() {
        let directory = bombay_durable_drivers::tempdir().expect("legacy Fjall path");
        let stream = StreamKey::from_slice(b"legacy/\xff\x00wallet");
        let id = EntityId::new(stream.clone());
        let expired = FIRST.checked_next().expect("legacy cutoff");
        let issued = expired.checked_next().expect("legacy issuance");
        let store = FjallStore::builder(directory.path())
            .open()
            .expect("legacy open")
            .into_store();
        let epoch = NonZeroU64::MIN;
        let original = append_legacy(store.raw(), &stream, epoch).await;
        let port = Mnesis::local(store.clone(), DiskModel::default());
        assert!(matches!(
            port.advance(&id, issued, Some(expired)).await,
            Err(AdvanceError::MissingOnExistingStream {
                epoch: Some(_),
                head: Some(Version::INITIAL)
            })
        ));
        let attested = LegacyStream {
            stream: stream.clone(),
            head: Some(Version::INITIAL),
            epoch: Some(crate::durable::HostingEpoch::new(epoch)),
            issuance: LegacyIssuance::Reconciled {
                issued_through: issued,
                expired_through: Some(expired),
            },
        };
        assert_eq!(
            port.adopt_existing(&id, &attested)
                .await
                .expect("maintenance owner adopts")
                .get(),
            1
        );
        let observed = store
            .raw()
            .read_policy(&stream, None)
            .await
            .expect("adoption preserves raw stream");
        assert_eq!(observed.head, attested.head);
        assert_eq!(observed.epoch, Some(epoch));
        let old = call(
            port.clone(),
            stream.clone(),
            DurableRequest::Recover(offer(expired, 8, CHANGE)),
        )
        .await;
        assert!(
            matches!(old.result, Resolution::Retention(DeduplicationStop::RetentionExpired { through, recorded: None }) if through == expired)
        );
        let id = port.issue(&id).await.expect("existing issuance survives");
        assert_eq!(id.get().generation(), issued);
        let offered = CommandOffer::new(id, Bytes::from_static(CHANGE));
        let wrote = call(port, stream.clone(), execute(offered.clone(), Retry::Once)).await;
        let Resolution::Committed {
            answer,
            receipt_check: Ok(()),
        } = wrote.result
        else {
            panic!("the first ordinary Entity command extends the legacy head");
        };
        assert!(matches!(answer.decision, Decision::Changed(reply) if reply.get() == 20));
        let retained = answer.receipt;
        drop(store);
        let store = FjallStore::builder(directory.path())
            .open()
            .expect("legacy reopen")
            .into_store();
        disk_history(&store, &stream, &original, &retained).await;
        let port = Mnesis::local(store, DiskModel::default());
        let recovered = call(port, stream, DurableRequest::Recover(offered)).await;
        assert!(
            matches!(recovered.result, Resolution::Recovered(answer) if answer.receipt == retained)
        );
    }
}

#[tokio::test]
async fn a_forward_conflict_at_the_limit_preserves_the_proven_head_and_sets_no_record() {
    for retry in [
        Retry::Once,
        Retry::OnConflict(NonZeroU8::MIN),
        Retry::OnConflict(NonZeroU8::new(2).expect("two attempts")),
        Retry::OnConflict(NonZeroU8::MAX),
    ] {
        let limit = match &retry {
            Retry::Once => 1,
            Retry::OnConflict(limit) => limit.get(),
        };
        let mut service = Service::new(ResultEncoding::Enabled, Receipts::Record).await;
        let call = visit(
            service.port.clone(),
            service.id.clone(),
            execute(command(CHANGE), retry),
        );
        let (answer, ()) = tokio::join!(call, async {
            for next in 1..=u64::from(limit) {
                let Pending { write, ack } = service.pending().await;
                let expected = Version::new(next - 1);
                assert_eq!(write.expected, expected);
                let next_event = event(next, b"1");
                let _position = service
                    .raw
                    .raw()
                    .append(&service.stream, expected, PendingBatch::of(&next_event))
                    .await
                    .expect("independent writer advances the head");
                let conflict = write.apply(service.raw.raw()).await;
                assert!(
                    matches!(&conflict, Err(AppendError::Conflict { actual, .. }) if *actual == Version::new(next))
                );
                assert!(ack.send(conflict).is_ok());
            }
        });
        assert!(matches!(
            answer.result,
            Resolution::Conflict { expected, actual, attempts }
                if actual == Version::new(u64::from(limit)) && expected == Version::new(u64::from(limit) - 1) && attempts == limit
        ));
        let versions: Vec<_> = (1..=u64::from(limit))
            .map(|version| Version::new(version).expect("positive version"))
            .collect();
        assert_eq!(service.events().await, versions);
        assert_eq!(service.observe.decisions(), usize::from(limit));
        assert_eq!(
            service.counts.scans.load(Ordering::Relaxed),
            usize::from(limit)
        );
        assert_eq!(
            service.counts.submits.load(Ordering::Relaxed),
            usize::from(limit)
        );
        assert!(matches!(
            service.lookup(&command(CHANGE)).await,
            CommandLookup::Missing
        ));
    }
}

#[tokio::test]
async fn recovery_distinguishes_a_future_record_from_an_unissued_miss() {
    let mut service = Service::new(ResultEncoding::Enabled, Receipts::Record).await;
    let second = FIRST.checked_next().expect("second generation");
    service
        .port
        .advance(&service.id, second, None)
        .await
        .expect("issue a second generation");
    let late = offer(second, 8, NO_OP);
    let call = visit(
        service.port.clone(),
        service.id.clone(),
        execute(late.clone(), Retry::Once),
    );
    let (reply, receipt) = tokio::join!(call, async {
        let Pending { write, ack } = service.pending().await;
        let result = write.apply(service.raw.raw()).await;
        let receipt = committed(&result);
        assert!(ack.send(result).is_ok());
        receipt
    });
    original(reply.result, NO_OP, 0, receipt);
    let policy = service
        .raw
        .raw()
        .read_policy(&service.stream, None)
        .await
        .expect("prior policy")
        .policy
        .expect("persisted window");
    let window = Horizon::new(service.stream.as_bytes(), FIRST, None)
        .expect("policy value from a prior history");
    let change = service
        .raw
        .raw()
        .compare_policy(
            &service.stream,
            Some(policy.revision),
            ledger::encode(&window),
        )
        .await
        .expect("simulate policy corruption outside Bombay's write authority");
    assert!(matches!(
        change,
        mnesis_store::inbox::PolicyChange::Applied(_)
    ));
    let recovered = visit(
        service.port.clone(),
        service.id.clone(),
        DurableRequest::Recover(late),
    )
    .await;
    let Resolution::Retention(DeduplicationStop::InconsistentHorizon {
        issued_through: FIRST,
        observed,
        recorded: RecordedEvidence::Matching(Evidence::Matching(saved)),
    }) = recovered.result
    else {
        panic!("current policy disagrees with the retained record")
    };
    assert_eq!(observed, second);
    assert_eq!(saved.recorded().receipt, receipt);
    let missing = visit(
        service.port.clone(),
        service.id.clone(),
        DurableRequest::Recover(offer(second, 10, CHANGE)),
    )
    .await;
    assert!(matches!(missing.result,
        Resolution::Retention(DeduplicationStop::Refused(DeduplicationRefusal::UnissuedGeneration { issued_through: FIRST, requested }))
        if requested == second));
    assert_eq!(service.counts.scans.load(Ordering::Relaxed), 1);
    assert_eq!(service.counts.transfers.load(Ordering::Relaxed), 1);
    assert_eq!(service.observe.decisions(), 1);
}

#[tokio::test]
async fn quarantine_keeps_the_first_incompatible_envelope_while_recovery_stays_available() {
    let mut service = Service::new(ResultEncoding::Enabled, Receipts::Record).await;
    let call = visit(
        service.port.clone(),
        service.id.clone(),
        execute(command(NO_OP), Retry::Once),
    );
    let (reply, receipt) = tokio::join!(call, async {
        let Pending { write, ack } = service.pending().await;
        let result = write.apply(service.raw.raw()).await;
        let receipt = committed(&result);
        assert!(ack.send(result).is_ok());
        receipt
    });
    original(reply.result, NO_OP, 0, receipt);
    let first = event(1, b"corrupt first event");
    let second = event(2, b"corrupt second event");
    let _position = service
        .raw
        .raw()
        .append(
            &service.stream,
            None,
            PendingBatch::from_parts(&first, &[second]),
        )
        .await
        .expect("the storage frames still have valid envelopes");

    let app = Application::with_topology(Root.stop_on_shutdown(), topology::Topology::new())
        .entities(Wallets, DurableEntity::new(service.port.clone()));
    let result = app
        .run_with(|live| async move {
            let wallet = live.entities(Wallets).entity("wallet".to_owned());
            let mut quarantined = Vec::new();
            for id in [10, 12] {
                let outcome = settle(
                    wallet
                        .call(&live, |reply| {
                            DurableCall::new(execute(offer(FIRST, id, CHANGE), Retry::Once), reply)
                        })
                        .await
                        .expect("fresh native call"),
                );
                let Resolution::Quarantined(record) = outcome.result else {
                    panic!("fresh work must stop at corrupt history")
                };
                assert_eq!(record.original().version(), Version::INITIAL);
                assert_eq!(record.original().payload(), b"corrupt first event");
                assert_eq!(record.target(), mnesis_store::SchemaVersion::INITIAL);
                assert!(matches!(
                    record.cause(),
                    crate::durable::IncompatibleEvent::Decode(_)
                ));
                quarantined.push(record);
            }
            assert!(Arc::ptr_eq(&quarantined[0], &quarantined[1]));
            let recovered = settle(
                wallet
                    .call(&live, |reply| {
                        DurableCall::new(DurableRequest::Recover(command(NO_OP)), reply)
                    })
                    .await
                    .expect("point lookup on quarantined writer"),
            );
            original(recovered.result, NO_OP, 0, receipt);
            assert_eq!(live.shutdown(), Ok(()));
        })
        .await;
    assert!(result.is_ok());
    assert_eq!(service.counts.scans.load(Ordering::Relaxed), 2);
    assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
    assert_eq!(service.observe.decisions(), 1);
}

#[tokio::test]
async fn native_recovery_bypasses_two_held_writer_scans() {
    let raw = InMemoryStore::new().into_store();
    let mut observed = Observed::new(raw.clone());
    let scans = super::super::Gate::closed();
    observed.scans = Some(Arc::clone(&scans));
    let counts = Arc::clone(&observed.counts);
    let port = Mnesis::scoped_local(Store::new(observed), WalletModel::default(), namespace());
    for id in ["first", "second", "third", "recovered"] {
        let _revision = port
            .advance(&entity(id), FIRST, None)
            .await
            .expect("initialized stream policy");
    }
    let seed = Mnesis::scoped_local(
        Store::new(Observed::new(raw)),
        WalletModel::default(),
        namespace(),
    );
    let initial = visit(
        seed,
        entity("recovered"),
        DurableRequest::execute(command(CHANGE)),
    )
    .await;
    let Resolution::Committed {
        answer,
        receipt_check: Ok(()),
    } = initial.result
    else {
        panic!("the public Entity records the original reply");
    };
    let receipt = answer.receipt;

    let app = Application::with_topology(Root.stop_on_shutdown(), topology::Topology::new())
        .entities(Wallets, DurableEntity::new(port));
    let result = timeout(
        DEADLINE,
        app.run_with(move |live| async move {
            let wallets = live.entities(Wallets);
            let mut pending = Vec::new();
            for id in ["first", "second", "third"] {
                let client = live.clone();
                let wallet = wallets.entity(id.to_owned());
                pending.push(tokio::spawn(async move {
                    let request = DurableRequest::execute(command(NO_OP));
                    settle(
                        wallet
                            .call(&client, |reply| DurableCall::new(request, reply))
                            .await
                            .expect("healthy writer answers"),
                    )
                }));
            }
            scans.entered(2).await;
            let recovered = wallets
                .entity("recovered".to_owned())
                .call(&live, |reply| {
                    DurableCall::new(DurableRequest::Recover(command(CHANGE)), reply)
                })
                .await
                .expect("point lookup while the writer scans are held");
            original(settle(recovered).result, CHANGE, 0, receipt);
            assert_eq!(scans.calls(), 2);
            assert_eq!(counts.scans.load(Ordering::Relaxed), 2);
            assert_eq!(counts.submits.load(Ordering::Relaxed), 0);
            scans.release.add_permits(1);
            scans.entered(1).await;
            scans.release.add_permits(2);
            for call in pending {
                let answer = call.await.expect("writer call joined");
                original(
                    answer.result,
                    NO_OP,
                    0,
                    CommandReceipt {
                        version: None,
                        position: None,
                    },
                );
            }
            assert_eq!(counts.scans.load(Ordering::Relaxed), 3);
            assert_eq!(counts.submits.load(Ordering::Relaxed), 3);
            assert_eq!(live.shutdown(), Ok(()));
        }),
    )
    .await
    .expect("replay and point lookup finish");
    let Ok(result) = result else {
        panic!("application runs")
    };
    let (family, ()) = result.into_parts().families;
    let (_, family) = family.expect("family cleanup publishes");
    assert_eq!(family.metrics().peak_hydrations, 2);
    assert_eq!(family.metrics().hydration_failures, 0);
}

#[tokio::test]
async fn administration_preserves_compare_mismatch_and_uncertain_advancement() {
    let raw = InMemoryStore::new().into_store();
    let id = entity("wallet");
    let second = FIRST.checked_next().expect("second generation");
    let third = second.checked_next().expect("third generation");
    let baseline = Mnesis::scoped_local(raw.clone(), WalletModel::default(), namespace());
    let first = baseline
        .advance(&id, FIRST, None)
        .await
        .expect("initial policy");
    let gate = super::super::Gate::closed();
    let mut observed = Observed::new(raw.clone());
    observed.policy_gate = Some(Arc::clone(&gate));
    let port = Mnesis::scoped_local(Store::new(observed), WalletModel::default(), namespace());
    let (left, right, ()) = tokio::join!(
        port.advance(&id, second, Some(FIRST)),
        port.advance(&id, second, Some(FIRST)),
        async {
            gate.entered(2).await;
            gate.release.add_permits(2);
        },
    );
    let ((Ok(installed), Err(mismatch)) | (Err(mismatch), Ok(installed))) = (left, right) else {
        panic!("only one compare-and-set can replace the observed revision");
    };
    assert_eq!(installed.get(), 2);
    assert!(
        matches!(mismatch, AdvanceError::Mismatch { expected: Some(expected), current: Some(current) }
        if expected == first && current == installed)
    );

    let mut observed = Observed::new(raw);
    observed.policy_reply = Acknowledgement::Lost;
    let port = Mnesis::scoped_local(Store::new(observed), WalletModel::default(), namespace());
    let observed = port.advance(&id, third, Some(second)).await;
    assert!(matches!(
        observed,
        Err(AdvanceError::Uncertain(Fault::LostPolicy))
    ));
    let issue = baseline
        .issue(&id)
        .await
        .expect("issuing rereads the durable advancement");
    assert_eq!(issue.get().generation(), third);
    assert_eq!(issue.get().discriminator().get() & 1, 0);
    assert!(matches!(
        baseline.advance(&id, second, Some(second)).await,
        Err(AdvanceError::Invalid(HorizonError::IssuanceRegressed))
    ));
    assert!(matches!(
        baseline.advance(&id, third, Some(FIRST)).await,
        Err(AdvanceError::Invalid(HorizonError::ExpirationRegressed))
    ));
}

#[tokio::test]
async fn forced_retirement_keeps_the_native_commit_and_returns_the_replacement_offer() {
    let mut service = Service::new(ResultEncoding::Enabled, Receipts::Record).await;
    let one = core::num::NonZeroUsize::MIN;
    let capacity = EntityCapacity::new(one, one).expect("one resident and one durable job");
    let app = Application::with_topology(Root.stop_on_shutdown(), topology::Topology::new())
        .entity_family(
            Wallets,
            DurableEntity::new(service.port.clone()).losing_fence(),
            DirectoryConfig::default(),
            capacity,
        );
    let calls = app.run_with(|live| async move {
        let wallet = live.entities(Wallets).entity("wallet".to_owned());
        let client = live.clone();
        let first = wallet.clone();
        let writer = tokio::spawn(async move {
            settle(
                first
                    .call(&client, |reply| {
                        DurableCall::new(DurableRequest::execute(command(CHANGE)), reply)
                    })
                    .await
                    .expect("the original caller remains live"),
            )
        });
        let Pending { write, ack } = service.pending().await;
        let retirement = live
            .retire_entity(Wallets, wallet.id())
            .await
            .expect("force retirement");
        assert!(matches!(retirement, RetirementMode::Forced(failed)
            if failed.stage == DrainStage::FenceAcknowledgement));
        assert!(!writer.is_finished());
        let offered = offer(FIRST, 10, CHANGE);
        let pointer = offered.original().as_ptr();
        let received = wallet
            .call(&live, |reply| {
                DurableCall::new(DurableRequest::execute(offered), reply)
            })
            .await
            .expect("replacement reports saturation");
        let Answer::Busy(DurableRequest::Execute {
            offer,
            retry: Retry::Once,
        }) = received
        else {
            panic!("the replacement returns the untouched request");
        };
        assert_eq!(offer.id().get().discriminator().get(), 10);
        assert_eq!(offer.original().as_ptr(), pointer);
        assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
        let result = write.apply(service.raw.raw()).await;
        let receipt = committed(&result);
        assert!(ack.send(result).is_ok());
        let confirmed = writer.await.expect("writer joins");
        original(confirmed.result, CHANGE, 0, receipt);
        let recovered = wallet
            .call(&live, |reply| {
                DurableCall::new(DurableRequest::Recover(command(CHANGE)), reply)
            })
            .await
            .expect("replacement can recover the original response");
        original(settle(recovered).result, CHANGE, 0, receipt);
        assert_eq!(service.events().await, [Version::INITIAL]);
        assert_eq!(service.counts.scans.load(Ordering::Relaxed), 1);
        assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
        assert_eq!(service.observe.decisions(), 1);
        assert_eq!(live.shutdown(), Ok(()));
    });
    let result = timeout(DEADLINE, calls)
        .await
        .expect("retirement and native commit both settle");
    assert!(result.is_ok());
}

#[tokio::test]
async fn independent_stores_can_host_the_same_native_key() {
    let first = Store::new(Observed::new(InMemoryStore::new().into_store()));
    let second = Store::new(Observed::new(InMemoryStore::new().into_store()));
    let one = Mnesis::local(first.clone(), WalletModel::default());
    let two = Mnesis::local(second.clone(), WalletModel::default());
    let id = entity("already-scoped/wallet");
    let key = StreamKey::from_slice(id.get().as_bytes());
    let _revision = one.advance(&id, FIRST, None).await.expect("first policy");
    let _revision = two.advance(&id, FIRST, None).await.expect("second policy");
    let answer = visit(one, id.clone(), DurableRequest::execute(command(CHANGE))).await;
    assert_eq!(answer.stream, key);
    assert!(matches!(answer.result, Resolution::Committed { .. }));
    let missing = visit(
        two.clone(),
        id.clone(),
        DurableRequest::Recover(command(CHANGE)),
    )
    .await;
    assert_eq!(missing.stream, key);
    assert!(matches!(missing.result, Resolution::Missing));
    let answer = visit(two, id, DurableRequest::execute(command(NO_OP))).await;
    assert!(matches!(answer.result, Resolution::Committed { answer, .. }
        if matches!(answer.decision, Decision::NoOp(_)) && answer.receipt.position.is_none()));
    let first = first
        .raw()
        .read_policy(&key, None)
        .await
        .expect("first head");
    let second = second
        .raw()
        .read_policy(&key, None)
        .await
        .expect("second head");
    assert_eq!(first.head, Some(Version::INITIAL));
    assert_eq!(second.head, None);
}

#[tokio::test]
async fn shared_local_namespaces_isolate_equal_ids_in_distinct_families() {
    let store = Store::new(Observed::new(InMemoryStore::new().into_store()));
    let wallet = namespace();
    let savings = super::family_namespace("savings");
    let id = entity("same-id");
    let wallet_key = wallet.stream(&id);
    let savings_key = savings.stream(&id);
    assert_ne!(wallet_key, savings_key);
    let wallet = Mnesis::scoped_local(store.clone(), WalletModel::default(), wallet);
    let savings = Mnesis::scoped_local(store.clone(), WalletModel::default(), savings);
    let _revision = wallet
        .advance(&id, FIRST, None)
        .await
        .expect("wallet window");
    let _revision = savings
        .advance(&id, FIRST, None)
        .await
        .expect("savings window");
    let written = visit(wallet, id.clone(), DurableRequest::execute(command(CHANGE))).await;
    assert_eq!(written.stream, wallet_key);
    assert!(matches!(written.result, Resolution::Committed { .. }));
    let recovered = visit(savings, id, DurableRequest::Recover(command(CHANGE))).await;
    assert_eq!(recovered.stream, savings_key);
    assert!(matches!(recovered.result, Resolution::Missing));
    assert_eq!(
        store
            .raw()
            .read_policy(&wallet_key, None)
            .await
            .expect("wallet stream")
            .head,
        Some(Version::INITIAL)
    );
    assert_eq!(
        store
            .raw()
            .read_policy(&savings_key, None)
            .await
            .expect("savings stream")
            .head,
        None
    );
}

#[test]
fn durable_contracts_follow_their_payloads_thread_traits() {
    fn shared<Payload: Send + Sync + Unpin>() {}
    fn owned<Payload: Send + Unpin>() {}

    shared::<CommandOffer>();
    shared::<DurableRequest>();
    shared::<CommandReceipt<Cursor>>();
    shared::<crate::durable::Outcome<u32>>();
    owned::<Response>();
    owned::<Answer<DurableRequest, Response>>();
}

#[derive(Clone, Copy)]
enum ModelPanic {
    Apply,
    LosingReply,
}

impl ModelPanic {
    fn result_encoding(self) -> ResultEncoding {
        match self {
            Self::Apply => ResultEncoding::Enabled,
            Self::LosingReply => ResultEncoding::PanickingReply,
        }
    }

    fn body(self) -> &'static [u8] {
        match self {
            Self::Apply => CHANGE,
            Self::LosingReply => NO_OP,
        }
    }

    fn message(self) -> &'static str {
        match self {
            Self::Apply => "actual aggregate apply",
            Self::LosingReply => "losing model reply disposal",
        }
    }
}

#[tokio::test]
async fn real_apply_and_losing_reply_panics_keep_the_confirmed_original_result() {
    for fault in [ModelPanic::Apply, ModelPanic::LosingReply] {
        let mut service = Service::new(fault.result_encoding(), Receipts::Record).await;
        let app = Application::with_topology(Root.stop_on_shutdown(), topology::Topology::new())
            .entities(Wallets, DurableEntity::new(service.port.clone()));
        let app = app.run_with(move |live| async move {
            let wallet = live.entities(Wallets).entity("wallet".to_owned());
            let original_offer = command(fault.body());
            let call = wallet.call(&live, |reply| {
                DurableCall::new(execute(original_offer.clone(), Retry::Once), reply)
            });
            let (answer, saved) =
                tokio::join!(call, acknowledge_panicking_model(&mut service, fault));
            original(
                settle(answer.expect("definitive reply despite model panic")).result,
                fault.body(),
                0,
                saved,
            );
            let recovered = wallet
                .call(&live, |reply| {
                    DurableCall::new(DurableRequest::Recover(original_offer.clone()), reply)
                })
                .await
                .expect("recover independent of writer");
            original(settle(recovered).result, fault.body(), 0, saved);
            assert!(
                matches!(service.lookup(&original_offer).await, CommandLookup::Recorded(record)
                if super::inbox::receipt(record.receipt) == saved)
            );
            assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
            assert_eq!(service.observe.decisions(), 1);
            assert_eq!(live.shutdown(), Ok(()));
        });
        let Ok(ended) = timeout(DEADLINE, app)
            .await
            .expect("panic application settles")
        else {
            panic!("native application starts");
        };
        let (family, ()) = ended.into_parts().families;
        let (_, family) = family.expect("family collects the model panic");
        let (shutdown, _, _) = family.into_parts();
        let crate::entity::EntityShutdown::Unsettled { mut failures, .. } = shutdown else {
            panic!("native detached job retains its original panic");
        };
        assert_eq!(failures.len(), 1);
        let payload = failures.pop().expect("the model panic").into_panic();
        let panic = payload
            .downcast::<Arc<crate::entity::durable::DurablePanic>>()
            .expect("owned native panic");
        panic.inspect(|payload| {
            let message = payload
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| payload.downcast_ref::<String>().map(String::as_str));
            assert_eq!(message, Some(fault.message()));
        });
    }
}

async fn acknowledge_panicking_model(
    service: &mut Service,
    fault: ModelPanic,
) -> CommandReceipt<Cursor> {
    let Pending { write, ack } = service.pending().await;
    let (native, saved) = match fault {
        ModelPanic::Apply => {
            let native = write.apply(service.raw.raw()).await;
            let receipt = committed(&native);
            super::super::APPLY_PANIC.with(|armed| armed.set(Some(())));
            (native, receipt)
        }
        ModelPanic::LosingReply => {
            let receipt = save_eventless(service, &write, NO_OP).await;
            let native = write.apply(service.raw.raw()).await;
            assert!(
                matches!(&native, Ok(GuardedCommit::Checked(CommandCommit::Replayed(replayed))) if replayed.receipt == receipt)
            );
            (native, receipt)
        }
    };
    assert!(ack.send(native).is_ok());
    saved
}

#[tokio::test]
async fn adoption_checks_the_attestation_and_rereads_after_the_original_compare_uncertainty() {
    let raw = InMemoryStore::new().into_store();
    let key = StreamKey::from_slice(b"legacy");
    let id = entity("legacy");
    let _position = raw
        .raw()
        .append(&key, None, PendingBatch::of(&event(1, b"1")))
        .await
        .expect("raw legacy append");
    let mut backend = Observed::new(raw.clone());
    backend.policy_reply = Acknowledgement::Lost;
    let port = Mnesis::local(Store::new(backend), WalletModel::default());
    let evidence = LegacyStream {
        stream: key.clone(),
        head: Some(Version::INITIAL),
        epoch: None,
        issuance: LegacyIssuance::NoPriorIssuer,
    };
    let wrong = LegacyStream {
        stream: StreamKey::from_slice(b"other"),
        ..evidence.clone()
    };
    assert!(
        matches!(port.adopt_existing(&id, &wrong).await, Err(AdoptionError::WrongStream { selected, attested })
        if selected == key && attested == wrong.stream)
    );
    let wrong_head = LegacyStream {
        head: Version::new(2),
        ..evidence.clone()
    };
    let wrong_epoch = LegacyStream {
        epoch: Some(crate::durable::HostingEpoch::new(NonZeroU64::MIN)),
        ..evidence.clone()
    };
    for wrong in [&wrong_head, &wrong_epoch] {
        assert!(
            matches!(port.adopt_existing(&id, wrong).await, Err(AdoptionError::Changed(actual))
            if actual.head == evidence.head && actual.epoch == evidence.epoch && actual.policy.is_none())
        );
    }
    assert!(
        raw.raw()
            .read_policy(&key, None)
            .await
            .expect("pre-adoption observation")
            .policy
            .is_none()
    );
    let Err(AdoptionError::Uncertain {
        cause: Fault::LostPolicy,
        observed: Ok(observed),
    }) = port.adopt_existing(&id, &evidence).await
    else {
        panic!("the applied but unacknowledged CAS returns its original error and a fresh read");
    };
    assert_eq!(observed.head, evidence.head);
    assert_eq!(observed.epoch, evidence.epoch);
    let policy = observed
        .policy
        .as_ref()
        .expect("native initial policy was installed");
    assert_eq!(policy.revision.get(), 1);
    assert_eq!(policy.issued_through, FIRST);
    assert_eq!(policy.expired_through, None);
    assert!(
        matches!(port.adopt_existing(&id, &evidence).await, Err(AdoptionError::AlreadyInstalled(actual)) if actual == observed)
    );
    assert_eq!(
        port.issue(&id)
            .await
            .expect("trust the reconciled read")
            .get()
            .generation(),
        FIRST
    );
}

#[tokio::test]
async fn dropping_only_the_caller_after_backend_acceptance_keeps_the_real_commit() {
    let mut service = Service::new(ResultEncoding::Enabled, Receipts::Record).await;
    let app = Application::with_topology(Root.stop_on_shutdown(), topology::Topology::new())
        .entities(Wallets, DurableEntity::new(service.port.clone()));
    let result = timeout(
        DEADLINE,
        app.run_with(move |live| async move {
            let wallet = live.entities(Wallets).entity("wallet".to_owned());
            let caller = wallet.clone();
            let client = live.clone();
            let waiting = tokio::spawn(async move {
                caller
                    .call(&client, |reply| {
                        DurableCall::new(DurableRequest::execute(command(CHANGE)), reply)
                    })
                    .await
            });
            let Pending { write, ack } = service.pending().await;
            waiting.abort();
            assert!(matches!(waiting.await, Err(error) if error.is_cancelled()));
            let native = write.apply(service.raw.raw()).await;
            let saved = committed(&native);
            assert!(ack.send(native).is_ok());
            let recovered = wallet
                .call(&live, |reply| {
                    DurableCall::new(DurableRequest::Recover(command(CHANGE)), reply)
                })
                .await
                .expect("same host recovers after caller cancellation");
            original(settle(recovered).result, CHANGE, 0, saved);
            assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
            assert_eq!(service.observe.decisions(), 1);
            assert_eq!(service.events().await, [Version::INITIAL]);
            assert_eq!(live.shutdown(), Ok(()));
        }),
    )
    .await
    .expect("caller cancellation and native commit settle");
    assert!(result.is_ok());
}

#[tokio::test]
async fn a_normal_fence_waits_behind_the_admitted_write_and_keeps_its_original_receipt() {
    let mut service = Service::new(ResultEncoding::Enabled, Receipts::Record).await;
    let app = Application::with_topology(Root.stop_on_shutdown(), topology::Topology::new())
        .entities(Wallets, DurableEntity::new(service.port.clone()));
    let result = timeout(
        DEADLINE,
        app.run_with(move |live| async move {
            let wallet = live.entities(Wallets).entity("wallet".to_owned());
            let caller = wallet.clone();
            let client = live.clone();
            let waiting = tokio::spawn(async move {
                settle(
                    caller
                        .call(&client, |reply| {
                            DurableCall::new(DurableRequest::execute(command(CHANGE)), reply)
                        })
                        .await
                        .expect("accepted writer answers"),
                )
            });
            let Pending { write, ack } = service.pending().await;
            let mut retiring = core::pin::pin!(live.retire_entity(Wallets, wallet.id()));
            assert!(futures_util::poll!(retiring.as_mut()).is_pending());
            assert!(matches!(
                live.passivate_entity(Wallets, wallet.id()),
                crate::entity::Passivation::AlreadyPassivating
            ));
            assert!(!waiting.is_finished());
            assert_eq!(service.events().await, [] as [Version; 0]);
            let native = write.apply(service.raw.raw()).await;
            let saved = committed(&native);
            assert!(ack.send(native).is_ok());
            let (reported, fenced) = tokio::join!(waiting, retiring);
            original(
                reported.expect("the original caller joins").result,
                CHANGE,
                0,
                saved,
            );
            assert!(matches!(fenced, Ok(RetirementMode::Graceful)));
            assert!(
                matches!(service.lookup(&command(CHANGE)).await, CommandLookup::Recorded(record)
            if super::inbox::receipt(record.receipt) == saved)
            );
            assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
            assert_eq!(live.shutdown(), Ok(()));
        }),
    )
    .await
    .expect("ordinary fence and native commit settle");
    assert!(result.is_ok());
}

#[tokio::test]
async fn capacity_one_can_reenter_immediately_after_a_normal_durable_reply() {
    let mut service = Service::new(ResultEncoding::Forbidden, Receipts::Omit).await;
    let one = core::num::NonZeroUsize::MIN;
    let app = Application::with_topology(Root.stop_on_shutdown(), topology::Topology::new())
        .entity_family(
            Wallets,
            DurableEntity::new(service.port.clone()),
            DirectoryConfig::default(),
            EntityCapacity::new(one, one).expect("one resident and durable job"),
        );
    let result = timeout(
        DEADLINE,
        app.run_with(move |live| async move {
            let wallet = live.entities(Wallets).entity("wallet".to_owned());
            for offered in [offer(FIRST, 8, NO_OP), offer(FIRST, 10, NO_OP)] {
                let call = wallet.call(&live, |reply| {
                    DurableCall::new(DurableRequest::execute(offered), reply)
                });
                let (answer, saved) = tokio::join!(call, async {
                    let Pending { write, ack } = service.pending().await;
                    let native = write.apply(service.raw.raw()).await;
                    let saved = committed(&native);
                    assert!(ack.send(native).is_ok());
                    saved
                });
                original(
                    settle(answer.expect("no Busy on a normal handoff")).result,
                    NO_OP,
                    0,
                    saved,
                );
            }
            assert_eq!(service.counts.transfers.load(Ordering::Relaxed), 1);
            assert_eq!(service.counts.submits.load(Ordering::Relaxed), 2);
            assert_eq!(live.shutdown(), Ok(()));
        }),
    )
    .await
    .expect("normal reentry settles");
    assert!(result.is_ok());
}
