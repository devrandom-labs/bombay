//! Transaction evidence observed through native Entity calls.

use core::fmt::Write as _;
use core::num::NonZeroU64;
use core::sync::atomic::Ordering;
use std::sync::Arc;

use bombay_durable_drivers::memory::{InMemoryAllPos, InMemoryStore};
use futures_util::TryStreamExt;
use mnesis::Version;
use mnesis_store::bytes::Bytes;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandLookup, CommandOutcome, CommandReceipt,
    GuardedCommit, GuardedWrite, PolicyChange, PolicyInbox,
};
use mnesis_store::{
    AppendError, Payload, PendingBatch, RawEventStore, SchemaVersion, Store, StreamKey,
    pending_envelope,
};
use tokio::sync::mpsc;
use tokio::time::timeout;

use crate::domain::durable::Horizon;
use crate::durable::{DeduplicationRefusal, HorizonError, MalformedRecord};
use crate::entity::durable::{Answer, DurableCall, DurableEntity};
use crate::entity::{DirectoryConfig, DrainStage, EntityCapacity, EntityId, RetirementMode};

use super::super::super::command::record;
use super::super::super::ledger;
use super::super::super::{
    Accepted, AdvanceError, AuthorityError, CommandGeneration, CommandOffer, DeduplicationStop,
    DurableRequest, Evidence, IssueError, Receipts, RecordError, RecordedEvidence,
    RecordedPosition, Resolution,
};
use super::super::{CallEntity, Counter, DEADLINE, Live};
use super::inbox::{Acknowledgement, Commit, Counts, Cursor, Fault, Observed, Pending};
use super::{
    CHANGE, FIRST, NO_OP, Observations, REJECT, Wallet, WalletPort, command, entity, execute,
    local, namespace, offer, scoped_local,
};

type Port = WalletPort<Observed>;
type Request = DurableRequest<Wallet<String>>;
type ResultKind = Resolution<Wallet<String>>;

fn settle(answer: Answer<Request, ResultKind>) -> ResultKind {
    match answer {
        Answer::Outcome(result) => result,
        Answer::Busy(_) => panic!("the native host had capacity"),
        Answer::Interrupted(cause) => panic!("the native job interrupted: {cause:?}"),
    }
}

async fn visit(port: Port, id: EntityId<String>, request: Request) -> ResultKind {
    let live = Live::start(DurableEntity::new(port)).await;
    let answer = settle(
        live.family()
            .entity(id.into_inner())
            .call(&live, |reply| DurableCall::new(request, reply))
            .await
            .expect("native call"),
    );
    live.shut_down().await;
    answer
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
    async fn new(receipts: Receipts) -> Self {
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
        let port = scoped_local(Store::new(store), namespace).with_receipts(receipts);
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

    /// Decide the command `offer`'s bytes name, counted by this service.
    fn execute(&self, offer: CommandOffer) -> Request {
        execute(offer, &self.observe)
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

/// A receipt as retained diagnostic evidence keeps it.
fn diagnostic(receipt: CommandReceipt<Cursor>) -> CommandReceipt<RecordedPosition> {
    CommandReceipt {
        version: receipt.version,
        position: receipt.position.as_ref().map(RecordedPosition::new),
    }
}

/// Require the original accepted decision of `bytes`, decided from counter
/// value `prior`, and its receipt's version.
fn original(result: ResultKind, bytes: &[u8], prior: u32, receipt: CommandReceipt<Cursor>) {
    match result {
        Resolution::Committed {
            accepted,
            version,
            receipt_check: Ok(()),
        } => {
            let decided = match bytes {
                CHANGE => Accepted::Changed(Counter(prior + 1)),
                NO_OP => Accepted::NoOp(Counter(prior)),
                _ => panic!("only an accepted command commits"),
            };
            assert_eq!(accepted, decided);
            assert_eq!(version, receipt.version);
        }
        Resolution::Recovered { accepted, version } => {
            let recorded = match bytes {
                CHANGE => Accepted::Changed(()),
                NO_OP => Accepted::NoOp(()),
                _ => panic!("only an accepted command is recorded"),
            };
            assert_eq!(accepted, recorded);
            assert_eq!(version, receipt.version);
        }
        _ => panic!("expected the original accepted decision and receipt"),
    }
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
            let mut service = Service::new(Receipts::Record).await;
            let call = visit(
                service.port.clone(),
                service.id.clone(),
                service.execute(command(bytes)),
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
            assert_eq!(service.observe.decisions(), 1);
            assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
            assert_cutoff(&service, result, bytes, receipt).await;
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
        recorded: Some(RecordedEvidence::Matching(evidence)),
    }) = recovered
    else {
        panic!("expired recovery retains the recorded evidence")
    };
    let Evidence::Matching(record) = *evidence else {
        panic!("expired recovery retains the recorded evidence")
    };
    assert_eq!(record.into_recorded().receipt, diagnostic(receipt));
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
    let mut service = Service::new(Receipts::Omit).await;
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
        service.execute(offered.clone()),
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
    assert!(
        matches!(answer, Resolution::Retention(DeduplicationStop::RetentionExpired {
        through, recorded: None,
    }) if through == second)
    );
    assert!(matches!(
        service.lookup(&offered).await,
        CommandLookup::Missing
    ));
    assert_eq!(service.events().await, [] as [Version; 0]);
    assert_eq!(service.observe.decisions(), 1);
    assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn omitted_eventless_write_checks_native_replay_and_real_fingerprint_mismatch() {
    for bytes in [NO_OP, REJECT] {
        let mut service = Service::new(Receipts::Omit).await;
        let call = visit(
            service.port.clone(),
            service.id.clone(),
            service.execute(command(NO_OP)),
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
        if bytes == NO_OP {
            original(answer, NO_OP, 0, saved);
        } else {
            assert!(matches!(
                answer,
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
    let encoded = record::outcome(Accepted::NoOp(()));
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
    for bytes in [CHANGE, NO_OP] {
        let mut service = Service::new(Receipts::Record).await;
        let definition = DurableEntity::new(service.port.clone());
        let id = service.id.clone();
        let first = service.execute(command(bytes));
        let retry = service.execute(command(bytes));
        let calls = async move {
            let live = Live::start(definition).await;
            let wallet = live.family().entity(id.into_inner());
            let first = settle(
                wallet
                    .call(&live, |reply| DurableCall::new(first, reply))
                    .await
                    .expect("original native call"),
            );
            assert!(matches!(
                first,
                Resolution::Uncertain(AppendError::Store(cause))
                    if matches!(cause.downcast_ref(), Some(Fault::Lost(_)))
            ));
            let answer = settle(
                wallet
                    .call(&live, |reply| DurableCall::new(retry, reply))
                    .await
                    .expect("retry native call"),
            );
            live.shut_down().await;
            answer
        };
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
        assert!(matches!(&reply, Resolution::Recovered { .. }));
        original(reply, bytes, 0, receipt);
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
async fn a_forward_conflict_reloads_on_the_next_call_and_checks_expiry_before_deciding() {
    for order in [Order::CommitFirst, Order::CutoffFirst] {
        let mut service = Service::new(Receipts::Record).await;
        let definition = DurableEntity::new(service.port.clone());
        let first = service.execute(command(CHANGE));
        let retry = service.execute(command(CHANGE));
        let calls = async move {
            let live = Live::start(definition).await;
            let wallet = live.family().entity("wallet".to_owned());
            let conflicted = settle(
                wallet
                    .call(&live, |reply| DurableCall::new(first, reply))
                    .await
                    .expect("original native call"),
            );
            let retried = settle(
                wallet
                    .call(&live, |reply| DurableCall::new(retry, reply))
                    .await
                    .expect("retried native call"),
            );
            live.shut_down().await;
            (conflicted, retried)
        };
        let ((conflicted, retried), receipt) = tokio::join!(calls, async {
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
                    .expect("expiry before the retry is decided");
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
        assert!(
            matches!(conflicted, Resolution::Conflict { expected: None, actual } if actual == Version::new(3))
        );
        if let Some(receipt) = receipt {
            original(retried, CHANGE, 3, receipt);
            assert_eq!(receipt.version, Version::new(4));
            assert_eq!(receipt.position, InMemoryAllPos::new(4).map(Cursor::at));
            assert_eq!(service.events().await.len(), 4);
            assert_eq!(service.observe.decisions(), 2);
            assert!(
                matches!(service.lookup(&command(CHANGE)).await, CommandLookup::Recorded(saved) if saved.receipt.version == receipt.version && saved.receipt.position.map(Cursor::at) == receipt.position)
            );
        } else {
            assert!(matches!(
                retried,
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
async fn original_bytes_win_over_a_matching_digest_and_unreadable_decisions_keep_evidence() {
    for bytes in [&[2, 1, 2, 3][..], NO_OP, &[1, 1, 2, 4][..], CHANGE] {
        let mut service = Service::new(Receipts::Record).await;
        let call = visit(
            service.port.clone(),
            service.id.clone(),
            service.execute(command(CHANGE)),
        );
        let (answer, evidence) = tokio::join!(call, async {
            let Pending { write, ack } = service.pending().await;
            let replacement = command(bytes);
            let unknown = CommandOutcome {
                schema: SchemaVersion::INITIAL,
                payload: Payload::from_bytes(Bytes::from_static(&[9])).expect("one byte"),
            };
            let record = record::encode(&replacement, &unknown).expect("native frame");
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
            let Resolution::Unreadable(RecordError::Result(unreadable)) = answer else {
                panic!("an unknown recorded decision preserves the original outcome");
            };
            assert!(matches!(unreadable.cause, MalformedRecord::Decision));
            assert_eq!(unreadable.record.receipt, diagnostic(evidence));
            assert!(
                record::inspect(&unreadable.record.outcome, CHANGE)
                    .expect("valid frame")
                    .is_some()
            );
        } else {
            assert!(matches!(
                answer,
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
        let mut service = Service::new(Receipts::Record).await;
        service.append(2).await;
        let call = visit(
            service.port.clone(),
            service.id.clone(),
            service.execute(command(CHANGE)),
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
                matches!(answer, Resolution::Authority(AuthorityError::Stale { offered, current: Some(current) })
                if offered.get().get() == 1 && current.get().get() == 2)
            );
        } else {
            assert!(matches!(answer, Resolution::Regressed { floor, actual }
                if floor == Version::new(2) && actual == Version::new(1)));
        }
        assert_eq!(service.events().await.len(), 2);
        assert_eq!(service.observe.decisions(), 1);
        assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
    }
}

#[tokio::test]
async fn omission_still_submits_each_accepted_kind_without_recording() {
    for bytes in [CHANGE, NO_OP] {
        let mut service = Service::new(Receipts::Omit).await;
        let call = visit(
            service.port.clone(),
            service.id.clone(),
            service.execute(command(bytes)),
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
            answer,
            Resolution::Authority(AuthorityError::Stale { .. })
        ));
        assert_eq!(service.observe.decisions(), 1);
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
    let mut service = Service::new(Receipts::Record).await;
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
        service.execute(later.clone()),
    );
    let (answer, receipt) = tokio::join!(call, async {
        let Pending { write, ack } = service.pending().await;
        let result = write.apply(service.raw.raw()).await;
        let receipt = committed(&result);
        assert!(ack.send(result).is_ok());
        receipt
    });
    original(answer, NO_OP, 0, receipt);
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
    original(recovered, NO_OP, 0, receipt);
    let missing = visit(
        service.port.clone(),
        service.id.clone(),
        DurableRequest::Recover(command(CHANGE)),
    )
    .await;
    assert!(matches!(
        missing,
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

    use super::*;

    type DiskPort = WalletPort<FjallStore, StreamKey>;
    type DiskResponse = Resolution<Wallet<StreamKey>>;
    type DiskReceipt = CommandReceipt<<FjallStore as RawEventStore>::AllPosition>;

    async fn call(
        port: DiskPort,
        key: StreamKey,
        request: DurableRequest<Wallet<StreamKey>>,
    ) -> DiskResponse {
        let live = Live::start(DurableEntity::new(port)).await;
        let answer = live
            .family()
            .entity(key)
            .call(&live, |reply| DurableCall::new(request, reply))
            .await
            .expect("Fjall Entity call");
        live.shut_down().await;
        let Answer::Outcome(answer) = answer else {
            panic!("durable outcome")
        };
        answer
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
        let port: DiskPort = local(store.clone());
        let original_answer = call(
            port.clone(),
            stream.clone(),
            DurableRequest::Recover(original.clone()),
        )
        .await;
        let Resolution::Recovered { accepted, version } = original_answer else {
            panic!("recover the pre-existing native record")
        };
        assert_eq!(version, saved.version);
        assert_eq!(saved_receipt(&store, &stream, &original).await, saved);
        assert_eq!(accepted, Accepted::Changed(()));
        let issue = port.issue(&id).await.expect("issued id");
        let offered = CommandOffer::new(issue, Bytes::from_static(CHANGE));
        let result = call(
            port,
            stream.clone(),
            execute(offered.clone(), &Arc::default()),
        )
        .await;
        let Resolution::Committed {
            accepted,
            version,
            receipt_check: Ok(()),
        } = result
        else {
            panic!("the application committed through Fjall");
        };
        let receipt = saved_receipt(&store, &stream, &offered).await;
        assert_eq!(version, receipt.version);
        assert_eq!(accepted, Accepted::Changed(Counter(2)));
        disk_history(&store, &stream, &saved, &receipt).await;
        drop(store);

        let store = FjallStore::builder(directory.path())
            .open()
            .expect("reopen persisted Fjall")
            .into_store();
        let port: DiskPort = local(store.clone());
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
        let previous = call(
            port,
            stream.clone(),
            DurableRequest::Recover(original.clone()),
        )
        .await;
        assert!(
            matches!(previous, Resolution::Recovered { accepted, version } if version == saved.version
                && accepted == Accepted::Changed(()))
        );
        assert_eq!(saved_receipt(&store, &stream, &original).await, saved);
        let point = store
            .raw()
            .read_policy(&stream, None)
            .await
            .expect("reopened native head");
        assert_eq!(point.head, Version::new(2));
        let Resolution::Recovered { accepted, version } = recovered else {
            panic!("cold point recovery")
        };
        assert_eq!(version, receipt.version);
        assert_eq!(accepted, Accepted::Changed(()));
        assert!(
            matches!(store.raw().lookup_command(&stream, ledger::key(&stream, &offered)).await.expect("saved receipt"),
            CommandLookup::Recorded(saved) if saved.receipt == receipt)
        );
        disk_history(&store, &stream, &saved, &receipt).await;
    }

    async fn saved_receipt(
        store: &Store<FjallStore>,
        stream: &StreamKey,
        offer: &CommandOffer,
    ) -> DiskReceipt {
        let CommandLookup::Recorded(saved) = store
            .raw()
            .lookup_command(stream, ledger::key(stream, offer))
            .await
            .expect("saved receipt")
        else {
            panic!("the store records the command");
        };
        saved.receipt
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
        let decision = record::outcome(Accepted::Changed(()));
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
}

#[tokio::test]
async fn a_forward_conflict_preserves_the_proven_head_and_sets_no_record() {
    let mut service = Service::new(Receipts::Record).await;
    let call = visit(
        service.port.clone(),
        service.id.clone(),
        service.execute(command(CHANGE)),
    );
    let (answer, ()) = tokio::join!(call, async {
        let Pending { write, ack } = service.pending().await;
        assert_eq!(write.expected, None);
        let next_event = event(1, b"1");
        let _position = service
            .raw
            .raw()
            .append(&service.stream, None, PendingBatch::of(&next_event))
            .await
            .expect("independent writer advances the head");
        let conflict = write.apply(service.raw.raw()).await;
        assert!(
            matches!(&conflict, Err(AppendError::Conflict { actual, .. }) if *actual == Version::new(1))
        );
        assert!(ack.send(conflict).is_ok());
    });
    assert!(matches!(
        answer,
        Resolution::Conflict { expected: None, actual } if actual == Version::new(1)
    ));
    assert_eq!(service.events().await, [Version::INITIAL]);
    assert_eq!(service.observe.decisions(), 1);
    assert_eq!(service.counts.scans.load(Ordering::Relaxed), 1);
    assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
    assert!(matches!(
        service.lookup(&command(CHANGE)).await,
        CommandLookup::Missing
    ));
}

#[tokio::test]
async fn recovery_distinguishes_a_future_record_from_an_unissued_miss() {
    let mut service = Service::new(Receipts::Record).await;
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
        service.execute(late.clone()),
    );
    let (reply, receipt) = tokio::join!(call, async {
        let Pending { write, ack } = service.pending().await;
        let result = write.apply(service.raw.raw()).await;
        let receipt = committed(&result);
        assert!(ack.send(result).is_ok());
        receipt
    });
    original(reply, NO_OP, 0, receipt);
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
        recorded: RecordedEvidence::Matching(evidence),
    }) = recovered
    else {
        panic!("current policy disagrees with the retained record")
    };
    let Evidence::Matching(saved) = *evidence else {
        panic!("current policy disagrees with the retained record")
    };
    assert_eq!(observed, second);
    assert_eq!(saved.recorded().receipt, diagnostic(receipt));
    let missing = visit(
        service.port.clone(),
        service.id.clone(),
        DurableRequest::Recover(offer(second, 10, CHANGE)),
    )
    .await;
    assert!(matches!(missing,
        Resolution::Retention(DeduplicationStop::Refused(DeduplicationRefusal::UnissuedGeneration { issued_through: FIRST, requested }))
        if requested == second));
    assert_eq!(service.counts.scans.load(Ordering::Relaxed), 1);
    assert_eq!(service.counts.transfers.load(Ordering::Relaxed), 1);
    assert_eq!(service.observe.decisions(), 1);
}

#[tokio::test]
async fn quarantine_keeps_the_first_incompatible_envelope_while_recovery_stays_available() {
    let mut service = Service::new(Receipts::Record).await;
    let call = visit(
        service.port.clone(),
        service.id.clone(),
        service.execute(command(NO_OP)),
    );
    let (reply, receipt) = tokio::join!(call, async {
        let Pending { write, ack } = service.pending().await;
        let result = write.apply(service.raw.raw()).await;
        let receipt = committed(&result);
        assert!(ack.send(result).is_ok());
        receipt
    });
    original(reply, NO_OP, 0, receipt);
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

    {
        let live = Live::start(DurableEntity::new(service.port.clone())).await;
        let wallet = live.family().entity("wallet".to_owned());
        let mut quarantined = Vec::new();
        for id in [10, 12] {
            let request = service.execute(offer(FIRST, id, CHANGE));
            let outcome = settle(
                wallet
                    .call(&live, |reply| DurableCall::new(request, reply))
                    .await
                    .expect("fresh native call"),
            );
            let Resolution::Quarantined(record) = outcome else {
                panic!("fresh work must stop at corrupt history")
            };
            assert_eq!(record.original().version(), Version::INITIAL);
            assert_eq!(record.original().payload(), b"corrupt first event");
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
        original(recovered, NO_OP, 0, receipt);
        live.shut_down().await;
    }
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
    let port = scoped_local(Store::new(observed), namespace());
    for id in ["first", "second", "third", "recovered"] {
        let _revision = port
            .advance(&entity(id), FIRST, None)
            .await
            .expect("initialized stream policy");
    }
    let seed = scoped_local(Store::new(Observed::new(raw.clone())), namespace());
    let initial = visit(
        seed,
        entity("recovered"),
        execute(command(CHANGE), &Arc::default()),
    )
    .await;
    let Resolution::Committed {
        version,
        receipt_check: Ok(()),
        ..
    } = initial
    else {
        panic!("the public Entity records the original reply");
    };
    let stream = namespace().stream(&entity("recovered"));
    let CommandLookup::Recorded(saved) = raw
        .raw()
        .lookup_command(&stream, ledger::key(&stream, &command(CHANGE)))
        .await
        .expect("read the original receipt")
    else {
        panic!("the store records the original reply");
    };
    let receipt = super::inbox::receipt(saved.receipt);
    assert_eq!(version, receipt.version);

    let definition = DurableEntity::new(port);
    let family = timeout(DEADLINE, async move {
        let live = Live::start(definition).await;
        let wallets = live.family();
        let mut pending = Vec::new();
        for id in ["first", "second", "third"] {
            let client = live.caller();
            let wallet = wallets.entity(id.to_owned());
            pending.push(tokio::spawn(async move {
                let request = execute(command(NO_OP), &Arc::default());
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
        original(settle(recovered), CHANGE, 0, receipt);
        assert_eq!(scans.calls(), 2);
        assert_eq!(counts.scans.load(Ordering::Relaxed), 2);
        assert_eq!(counts.submits.load(Ordering::Relaxed), 0);
        scans.release.add_permits(1);
        scans.entered(1).await;
        scans.release.add_permits(2);
        for call in pending {
            let answer = call.await.expect("writer call joined");
            original(
                answer,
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
        live.retire().await
    })
    .await
    .expect("replay and point lookup finish");
    assert_eq!(family.metrics().peak_hydrations, 2);
    assert_eq!(family.metrics().hydration_failures, 0);
}

#[tokio::test]
async fn administration_preserves_compare_mismatch_and_uncertain_advancement() {
    let raw = InMemoryStore::new().into_store();
    let id = entity("wallet");
    let second = FIRST.checked_next().expect("second generation");
    let third = second.checked_next().expect("third generation");
    let baseline = scoped_local(raw.clone(), namespace());
    let first = baseline
        .advance(&id, FIRST, None)
        .await
        .expect("initial policy");
    let gate = super::super::Gate::closed();
    let mut observed = Observed::new(raw.clone());
    observed.policy_gate = Some(Arc::clone(&gate));
    let port = scoped_local(Store::new(observed), namespace());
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
    let port = scoped_local(Store::new(observed), namespace());
    let observed = port.advance(&id, third, Some(second)).await;
    assert!(matches!(
        observed,
        Err(AdvanceError::Uncertain(cause))
            if matches!(cause.downcast_ref(), Some(Fault::LostPolicy))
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
    let mut service = Service::new(Receipts::Record).await;
    let one = core::num::NonZeroUsize::MIN;
    let capacity = EntityCapacity::new(one, one).expect("one resident and one durable job");
    let definition = DurableEntity::new(service.port.clone()).losing_fence();
    let original_request = service.execute(command(CHANGE));
    let offered = offer(FIRST, 10, CHANGE);
    let pointer = offered.original().as_ptr();
    let replacement = service.execute(offered);
    let calls = async move {
        let live = Live::start_family(definition, DirectoryConfig::default(), capacity, None).await;
        let wallet = live.family().entity("wallet".to_owned());
        let client = live.caller();
        let first = wallet.clone();
        let writer = tokio::spawn(async move {
            settle(
                first
                    .call(&client, |reply| DurableCall::new(original_request, reply))
                    .await
                    .expect("the original caller remains live"),
            )
        });
        let Pending { write, ack } = service.pending().await;
        let retirement = live
            .family()
            .retire_entity(&"wallet".to_owned())
            .await
            .expect("force retirement");
        assert!(matches!(retirement, RetirementMode::Forced(failed)
            if failed.stage == DrainStage::FenceAcknowledgement));
        assert!(!writer.is_finished());
        let received = wallet
            .call(&live, |reply| DurableCall::new(replacement, reply))
            .await
            .expect("replacement reports saturation");
        let Answer::Busy(DurableRequest::Execute { offer, .. }) = received else {
            panic!("the replacement returns the untouched request");
        };
        assert_eq!(offer.id().get().discriminator().get(), 10);
        assert_eq!(offer.original().as_ptr(), pointer);
        assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
        let result = write.apply(service.raw.raw()).await;
        let receipt = committed(&result);
        assert!(ack.send(result).is_ok());
        let confirmed = writer.await.expect("writer joins");
        original(confirmed, CHANGE, 0, receipt);
        let recovered = wallet
            .call(&live, |reply| {
                DurableCall::new(DurableRequest::Recover(command(CHANGE)), reply)
            })
            .await
            .expect("replacement can recover the original response");
        original(settle(recovered), CHANGE, 0, receipt);
        assert_eq!(service.events().await, [Version::INITIAL]);
        assert_eq!(service.counts.scans.load(Ordering::Relaxed), 1);
        assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
        assert_eq!(service.observe.decisions(), 1);
        live.shut_down().await;
    };
    timeout(DEADLINE, calls)
        .await
        .expect("retirement and native commit both settle");
}

#[tokio::test]
async fn independent_stores_can_host_the_same_native_key() {
    let first = Store::new(Observed::new(InMemoryStore::new().into_store()));
    let second = Store::new(Observed::new(InMemoryStore::new().into_store()));
    let one: Port = local(first.clone());
    let two: Port = local(second.clone());
    let id = entity("already-scoped/wallet");
    let key = StreamKey::from_slice(id.get().as_bytes());
    let _revision = one.advance(&id, FIRST, None).await.expect("first policy");
    let _revision = two.advance(&id, FIRST, None).await.expect("second policy");
    let answer = visit(one, id.clone(), execute(command(CHANGE), &Arc::default())).await;
    assert!(matches!(answer, Resolution::Committed { .. }));
    let missing = visit(
        two.clone(),
        id.clone(),
        DurableRequest::Recover(command(CHANGE)),
    )
    .await;
    assert!(matches!(missing, Resolution::Missing));
    let answer = visit(two, id, execute(command(NO_OP), &Arc::default())).await;
    assert!(
        matches!(answer, Resolution::Committed { accepted, version: None, .. }
        if accepted == Accepted::NoOp(Counter(0)))
    );
    assert!(matches!(
        second
            .raw()
            .lookup_command(&key, ledger::key(&key, &command(NO_OP)))
            .await
            .expect("second receipt"),
        CommandLookup::Recorded(saved) if saved.receipt.position.is_none()
    ));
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
    let wallet = scoped_local(store.clone(), wallet);
    let savings = scoped_local(store.clone(), savings);
    let _revision = wallet
        .advance(&id, FIRST, None)
        .await
        .expect("wallet window");
    let _revision = savings
        .advance(&id, FIRST, None)
        .await
        .expect("savings window");
    let written = visit(
        wallet,
        id.clone(),
        execute(command(CHANGE), &Arc::default()),
    )
    .await;
    assert!(matches!(written, Resolution::Committed { .. }));
    let recovered = visit(savings, id, DurableRequest::Recover(command(CHANGE))).await;
    assert!(matches!(recovered, Resolution::Missing));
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
    shared::<CommandReceipt<Cursor>>();
    owned::<Request>();
    owned::<ResultKind>();
    owned::<Answer<Request, ResultKind>>();
}

#[tokio::test]
async fn a_real_apply_panic_keeps_the_confirmed_original_result() {
    let mut service = Service::new(Receipts::Record).await;
    let definition = DurableEntity::new(service.port.clone());
    let original_offer = command(CHANGE);
    let request = service.execute(original_offer.clone());
    let app = async move {
        let live = Live::start(definition).await;
        let wallet = live.family().entity("wallet".to_owned());
        let call = wallet.call(&live, |reply| DurableCall::new(request, reply));
        let (answer, saved) = tokio::join!(call, acknowledge_and_arm_apply(&mut service));
        original(
            settle(answer.expect("definitive reply despite the apply panic")),
            CHANGE,
            0,
            saved,
        );
        let recovered = wallet
            .call(&live, |reply| {
                DurableCall::new(DurableRequest::Recover(original_offer.clone()), reply)
            })
            .await
            .expect("recover independent of writer");
        original(settle(recovered), CHANGE, 0, saved);
        assert!(
            matches!(service.lookup(&original_offer).await, CommandLookup::Recorded(record)
            if super::inbox::receipt(record.receipt) == saved)
        );
        assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
        assert_eq!(service.observe.decisions(), 1);
        live.retire().await
    };
    let family = timeout(DEADLINE, app)
        .await
        .expect("panic application settles");
    let shutdown = family.into_parts().shutdown;
    let crate::entity::EntityShutdown::Unsettled { mut failures, .. } = shutdown else {
        panic!("native detached job retains its original panic");
    };
    assert_eq!(failures.len(), 1);
    let payload = failures.pop().expect("the apply panic").into_panic();
    let panic = payload
        .downcast::<Arc<crate::entity::durable::DurablePanic>>()
        .expect("owned native panic");
    panic.inspect(|payload| {
        assert_eq!(
            payload.downcast_ref::<&str>().copied(),
            Some("actual aggregate apply")
        );
    });
}

async fn acknowledge_and_arm_apply(service: &mut Service) -> CommandReceipt<Cursor> {
    let Pending { write, ack } = service.pending().await;
    let native = write.apply(service.raw.raw()).await;
    let receipt = committed(&native);
    super::super::APPLY_PANIC.with(|armed| armed.set(Some(())));
    assert!(ack.send(native).is_ok());
    receipt
}

#[tokio::test]
async fn dropping_only_the_caller_after_backend_acceptance_keeps_the_real_commit() {
    let mut service = Service::new(Receipts::Record).await;
    let definition = DurableEntity::new(service.port.clone());
    let request = service.execute(command(CHANGE));
    timeout(DEADLINE, async move {
        let live = Live::start(definition).await;
        let wallet = live.family().entity("wallet".to_owned());
        let caller = wallet.clone();
        let client = live.caller();
        let waiting = tokio::spawn(async move {
            caller
                .call(&client, |reply| DurableCall::new(request, reply))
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
        original(settle(recovered), CHANGE, 0, saved);
        assert_eq!(service.counts.submits.load(Ordering::Relaxed), 1);
        assert_eq!(service.observe.decisions(), 1);
        assert_eq!(service.events().await, [Version::INITIAL]);
        live.shut_down().await;
    })
    .await
    .expect("caller cancellation and native commit settle");
}

#[tokio::test]
async fn a_normal_fence_waits_behind_the_admitted_write_and_keeps_its_original_receipt() {
    let mut service = Service::new(Receipts::Record).await;
    let definition = DurableEntity::new(service.port.clone());
    let request = service.execute(command(CHANGE));
    timeout(DEADLINE, async move {
        let live = Live::start(definition).await;
        let wallet = live.family().entity("wallet".to_owned());
        let caller = wallet.clone();
        let client = live.caller();
        let waiting = tokio::spawn(async move {
            settle(
                caller
                    .call(&client, |reply| DurableCall::new(request, reply))
                    .await
                    .expect("accepted writer answers"),
            )
        });
        let Pending { write, ack } = service.pending().await;
        let wallets = live.family();
        let id = "wallet".to_owned();
        let mut retiring = core::pin::pin!(wallets.retire_entity(&id));
        assert!(futures_util::poll!(retiring.as_mut()).is_pending());
        assert!(matches!(
            wallets.passivate(&id),
            crate::entity::Passivation::AlreadyPassivating
        ));
        assert!(!waiting.is_finished());
        assert_eq!(service.events().await, [] as [Version; 0]);
        let native = write.apply(service.raw.raw()).await;
        let saved = committed(&native);
        assert!(ack.send(native).is_ok());
        let (reported, fenced) = tokio::join!(waiting, retiring);
        original(
            reported.expect("the original caller joins"),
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
        live.shut_down().await;
    })
    .await
    .expect("ordinary fence and native commit settle");
}

#[tokio::test]
async fn capacity_one_can_reenter_immediately_after_a_normal_durable_reply() {
    let mut service = Service::new(Receipts::Omit).await;
    let one = core::num::NonZeroUsize::MIN;
    let definition = DurableEntity::new(service.port.clone());
    timeout(DEADLINE, async move {
        let live = Live::start_family(
            definition,
            DirectoryConfig::default(),
            EntityCapacity::new(one, one).expect("one resident and durable job"),
            None,
        )
        .await;
        let wallet = live.family().entity("wallet".to_owned());
        for offered in [offer(FIRST, 8, NO_OP), offer(FIRST, 10, NO_OP)] {
            let request = service.execute(offered);
            let call = wallet.call(&live, |reply| DurableCall::new(request, reply));
            let (answer, saved) = tokio::join!(call, async {
                let Pending { write, ack } = service.pending().await;
                let native = write.apply(service.raw.raw()).await;
                let saved = committed(&native);
                assert!(ack.send(native).is_ok());
                saved
            });
            original(
                settle(answer.expect("no Busy on a normal handoff")),
                NO_OP,
                0,
                saved,
            );
        }
        assert_eq!(service.counts.transfers.load(Ordering::Relaxed), 1);
        assert_eq!(service.counts.submits.load(Ordering::Relaxed), 2);
        live.shut_down().await;
    })
    .await
    .expect("normal reentry settles");
}
