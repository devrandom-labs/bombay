use core::cell::Cell;
use core::convert::Infallible;
use core::num::{NonZeroU32, NonZeroU64, NonZeroU128};
use core::sync::atomic::{AtomicUsize, Ordering};
use std::panic::{AssertUnwindSafe, catch_unwind};

use bombay_durable_drivers::fjall::FjallStore;
use bombay_durable_drivers::memory::{InMemoryAllPos, InMemoryStore};
use futures_util::TryStreamExt;
use mnesis::{
    Aggregate, AggregateRoot, AggregateState, DomainEvent, Events, Handle, KernelError, Message,
    Version,
};
use mnesis_store::bytes::Bytes;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandOutcome,
    CommandReceipt, CommandWrite, Recording,
};
use mnesis_store::wire;
use mnesis_store::{
    Decode, Encode, EventMorsel, Metadata, MetadataProvider, Payload, PersistedEnvelope,
    RawEventStore, SchemaVersion, StreamKey,
};

use crate::durable::replay::lookup;
use crate::durable::{
    CommandGeneration, CommandId, CommandOffer, Decision, Model, OrdinaryCommandId, Receipts,
};

use super::record::{self, MalformedRecord, RecordedLookup};
use super::{PrepareError, PreparedWrite, ReceiptMismatch, prepare};

#[derive(Debug)]
struct Credit(u8);

impl Message for Credit {}

impl DomainEvent for Credit {
    fn name(&self) -> &'static str {
        "credit"
    }
}

#[derive(Debug)]
struct Balance(u32);

impl AggregateState for Balance {
    type Event = Credit;

    fn initial() -> Self {
        Self(0)
    }

    fn apply(self, event: &Credit) -> Self {
        assert_ne!(event.0, u8::MAX, "fixture apply fails after persistence");
        Self(self.0 + u32::from(event.0))
    }
}

enum AccountCommand {
    Credit(Box<[u8; 2]>),
    Read,
    Decline(u8),
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("credit was refused with code {0}")]
struct Declined(u8);

struct Wallet;

impl Aggregate for Wallet {
    type Id = String;
    type State = Balance;
    type Error = Declined;
}

impl Handle<AccountCommand, 1> for Wallet {
    fn handle(_: &Balance, command: AccountCommand) -> Result<Option<Events<Credit, 1>>, Declined> {
        match command {
            AccountCommand::Credit(amounts) => {
                let [first, second] = *amounts;
                Ok(Some(mnesis::events![Credit(first), Credit(second)]))
            }
            AccountCommand::Read => Ok(None),
            AccountCommand::Decline(code) => Err(Declined(code)),
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("invalid command tag {0:?}")]
struct InvalidCommand(Option<u8>);

#[derive(Debug, thiserror::Error)]
#[error("credit payload was refused")]
struct InvalidEvent;

#[derive(Debug, thiserror::Error)]
enum InvalidResult {
    #[error("fixture refuses to encode outcomes")]
    Encoding,
    #[error("unsupported fixture result schema {0}")]
    Schema(u32),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

enum ResultEncoding {
    Available,
    Refused,
}

const RESULT_SCHEMA: SchemaVersion = SchemaVersion::new(NonZeroU32::new(3).expect("result schema"));

struct WalletModel {
    encoding: ResultEncoding,
    result_decodes: AtomicUsize,
}

impl WalletModel {
    fn new(encoding: ResultEncoding) -> Self {
        Self {
            encoding,
            result_decodes: AtomicUsize::new(0),
        }
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum SavedResult {
    Changed(u32),
    Balance(u32),
    Declined(u8),
}

impl Encode<Credit> for WalletModel {
    type Error = InvalidEvent;

    fn encode(&self, event: &Credit) -> Result<Bytes, InvalidEvent> {
        if event.0 == 0 {
            return Err(InvalidEvent);
        }
        Ok(Bytes::copy_from_slice(&[event.0]))
    }
}

impl Decode<Credit> for WalletModel {
    type Output<'event> = Credit;
    type Error = InvalidEvent;

    fn decode<'event>(
        &'event self,
        envelope: &'event PersistedEnvelope,
    ) -> Result<Credit, InvalidEvent> {
        match envelope.payload() {
            [amount] => Ok(Credit(*amount)),
            _ => Err(InvalidEvent),
        }
    }
}

impl MetadataProvider<Credit> for WalletModel {
    fn metadata(&self, version: Version, _: &Credit, payload: &Payload) -> Option<Metadata> {
        let version = version.as_u64().to_be_bytes();
        let metadata = [version.as_slice(), payload.as_slice()].concat();
        Some(Metadata::from_bytes(Bytes::from(metadata)).expect("valid test metadata"))
    }
}

impl Model<1> for WalletModel {
    type Aggregate = Wallet;
    type Command = AccountCommand;
    type Reply = Cell<u32>;
    type Codec = Self;
    type Metadata = Self;
    type VerifyError = Infallible;
    type UpcastError = Infallible;
    type CommandError = InvalidCommand;
    type ResultError = InvalidResult;

    fn codec(&self) -> &Self {
        self
    }

    fn metadata(&self) -> &Self {
        self
    }

    fn event_schema(&self, _: &str) -> SchemaVersion {
        SchemaVersion::new(NonZeroU32::new(2).expect("event schema"))
    }

    fn verify(&self, _: &PersistedEnvelope) -> Result<(), Infallible> {
        Ok(())
    }

    fn upcast<'event>(
        &self,
        event: EventMorsel<'event>,
    ) -> Result<EventMorsel<'event>, Infallible> {
        Ok(event)
    }

    fn decode_command(&self, original: &[u8]) -> Result<AccountCommand, InvalidCommand> {
        match original {
            [1 | 2, 1, first, second] => Ok(AccountCommand::Credit(Box::new([*first, *second]))),
            [1, 2] => Ok(AccountCommand::Read),
            [1, 3, code] => Ok(AccountCommand::Decline(*code)),
            _ => Err(InvalidCommand(original.first().copied())),
        }
    }

    fn reply(&self, prior: &Balance, _: &[u8], events: Option<&Events<Credit, 1>>) -> Cell<u32> {
        let added = events.map_or(0, |events| {
            events.iter().map(|event| u32::from(event.0)).sum()
        });
        Cell::new(prior.0 + added)
    }

    fn encode_result(
        &self,
        decision: &Decision<Cell<u32>, Declined>,
    ) -> Result<CommandOutcome, InvalidResult> {
        if matches!(self.encoding, ResultEncoding::Refused) {
            return Err(InvalidResult::Encoding);
        }
        let encoded = match decision {
            Decision::Changed(reply) => serde_json::json!({ "changed": reply.get() }),
            Decision::NoOp(reply) => serde_json::json!({ "balance": reply.get() }),
            Decision::Rejected(Declined(code)) => serde_json::json!({ "declined": code }),
        };
        Ok(CommandOutcome {
            schema: RESULT_SCHEMA,
            payload: Payload::from_bytes(Bytes::from(
                serde_json::to_vec(&encoded).expect("fixture result"),
            ))
            .expect("bounded result"),
        })
    }

    fn decode_result(
        &self,
        result: &CommandOutcome,
    ) -> Result<Decision<Cell<u32>, Declined>, InvalidResult> {
        self.result_decodes.fetch_add(1, Ordering::Relaxed);
        if result.schema != RESULT_SCHEMA {
            return Err(InvalidResult::Schema(result.schema.get()));
        }
        let saved = serde_json::from_slice(result.payload.as_slice())?;
        Ok(match saved {
            SavedResult::Changed(balance) => Decision::Changed(Cell::new(balance)),
            SavedResult::Balance(balance) => Decision::NoOp(Cell::new(balance)),
            SavedResult::Declined(code) => Decision::Rejected(Declined(code)),
        })
    }
}

fn offer(original: &'static [u8]) -> CommandOffer {
    CommandOffer::new(
        OrdinaryCommandId::try_from(CommandId::new(
            CommandGeneration::new(NonZeroU64::MIN),
            NonZeroU128::new(8).expect("ordinary discriminator"),
        ))
        .expect("unreserved command identity"),
        Bytes::from_static(original),
    )
}

async fn store(stream: &StreamKey) -> InMemoryStore {
    let store = InMemoryStore::new();
    let transfer = store
        .transfer_authority(stream, None)
        .await
        .expect("valid fixture stream");
    assert_eq!(transfer, AuthorityChange::Advanced(NonZeroU64::MIN));
    store
}

// Submit the production batch through Mnesis 0.6.0 only in this test. No
// recording here can stand in for the released policy transaction.
async fn submit(
    store: &InMemoryStore,
    stream: &StreamKey,
    write: PreparedWrite<'_>,
) -> CommandReceipt<InMemoryAllPos> {
    assert!(write.result.is_none());
    commit(
        store,
        stream,
        CommandWrite {
            epoch: NonZeroU64::MIN,
            expected: write.expected,
            events: write.events,
            recording: Recording::Omit,
        },
    )
    .await
}

async fn commit<Backend: CommandInbox>(
    store: &Backend,
    stream: &StreamKey,
    write: CommandWrite<'_>,
) -> CommandReceipt<Backend::AllPosition> {
    let committed = store
        .commit_command(stream, write)
        .await
        .expect("native store accepts the prepared batch");
    let CommandCommit::Committed(receipt) = committed else {
        panic!("the fixture has one writer and the exact current version");
    };
    receipt
}

#[tokio::test]
async fn native_receipt_precedes_single_application_of_the_prepared_events() {
    let stream = StreamKey::from_slice(b"wallet");
    let store = store(&stream).await;
    let mut root = AggregateRoot::<Wallet>::new("wallet".to_owned());
    let model = WalletModel::new(ResultEncoding::Refused);

    let seed = offer(&[1, 1, 7, 8]);
    let first = prepare(&mut root, &model, &seed, Receipts::Omit).expect("prepare initial credit");
    let seed_receipt = submit(&store, &stream, first.write()).await;
    first
        .confirm(seed_receipt)
        .cache
        .expect("initial receipt")
        .apply()
        .expect("initial credit");
    let warm_version = Version::new(2).expect("second event");
    assert_eq!(root.version(), Some(warm_version));
    assert_eq!(root.state().expect("warm state").0, 15);

    let original = offer(&[2, 1, 2, 3]);
    let next =
        prepare(&mut root, &model, &original, Receipts::Omit).expect("prepare the next credit");
    assert_eq!(next.write().expected, Some(warm_version));
    assert_eq!(
        next.root.state().expect("unchanged before submission").0,
        15
    );
    let batch = next.write().events.expect("two proposed events");
    let versions: Vec<_> = batch.iter().map(|event| event.version().as_u64()).collect();
    assert_eq!(versions, [3, 4]);

    let native = submit(&store, &stream, next.write()).await;
    assert_eq!(next.root.version(), Some(warm_version));
    assert_eq!(
        next.root.state().expect("unchanged before confirmation").0,
        15
    );
    let confirmed = next.confirm(native);
    assert_eq!(confirmed.answer.receipt, native);
    assert!(matches!(confirmed.answer.decision, Decision::Changed(reply) if reply.get() == 20));
    confirmed
        .cache
        .expect("native receipt matches the proposal")
        .apply()
        .expect("apply once");
    assert_eq!(root.version(), Version::new(4));
    assert_eq!(root.state().expect("confirmed state").0, 20);

    let persisted: Vec<_> = store
        .read_all(seed_receipt.position)
        .await
        .expect("read the native cursor")
        .try_collect()
        .await
        .expect("read both credits");
    let [(_, first_stream, first), (last_position, last_stream, last)] = persisted.as_slice()
    else {
        panic!("one contiguous two-event batch reached storage");
    };
    assert_eq!(first_stream, &stream);
    assert_eq!(last_stream, &stream);
    assert_eq!(Some(*last_position), native.position);
    assert_eq!(Some(last.version()), native.version);
    assert_eq!(first.version(), Version::new(3).expect("third event"));
    assert_eq!(first.schema_version(), 2);
    assert_eq!(last.schema_version(), 2);
    assert_eq!(first.event_type(), "credit");
    assert_eq!(last.event_type(), "credit");
    assert_eq!(first.payload(), &[2]);
    assert_eq!(last.payload(), &[3]);
    assert_eq!(first.metadata(), Some(&[0, 0, 0, 0, 0, 0, 0, 3, 2][..]));
    assert_eq!(last.metadata(), Some(&[0, 0, 0, 0, 0, 0, 0, 4, 3][..]));
}

#[tokio::test]
async fn no_op_and_domain_refusal_confirm_without_events_or_encoding() {
    let stream = StreamKey::from_slice(b"wallet");
    let store = store(&stream).await;
    let mut root = AggregateRoot::<Wallet>::new("wallet".to_owned());
    let model = WalletModel::new(ResultEncoding::Refused);
    let original = offer(&[1, 1, 4, 5]);
    let initial =
        prepare(&mut root, &model, &original, Receipts::Omit).expect("prepare an eventful command");
    let native = submit(&store, &stream, initial.write()).await;
    initial
        .confirm(native)
        .cache
        .expect("valid receipt")
        .apply()
        .expect("persisted state");

    let read = offer(&[1, 2]);
    let no_op = prepare(&mut root, &model, &read, Receipts::Omit)
        .expect("prepare the no-op without encoding");
    assert!(no_op.write().events.is_none());
    assert_eq!(no_op.write().expected, native.version);
    let receipt = submit(&store, &stream, no_op.write()).await;
    assert_eq!(receipt.version, native.version);
    assert_eq!(receipt.position, None);
    let confirm = no_op.confirm(receipt);
    assert_eq!(confirm.answer.receipt, receipt);
    assert!(matches!(confirm.answer.decision, Decision::NoOp(reply) if reply.get() == 9));
    confirm
        .cache
        .expect("valid eventless receipt")
        .apply()
        .expect("no state update");

    let rejected = offer(&[1, 3, 29]);
    let rejected = prepare(&mut root, &model, &rejected, Receipts::Omit)
        .expect("prepare the rejection without encoding");
    assert!(rejected.write().events.is_none());
    assert_eq!(rejected.write().expected, native.version);
    let receipt = submit(&store, &stream, rejected.write()).await;
    assert_eq!(receipt.version, native.version);
    assert_eq!(receipt.position, None);
    let confirm = rejected.confirm(receipt);
    assert_eq!(confirm.answer.receipt, receipt);
    assert!(matches!(
        confirm.answer.decision,
        Decision::Rejected(Declined(29))
    ));
    confirm
        .cache
        .expect("valid eventless receipt")
        .apply()
        .expect("no state update");
    assert_eq!(root.version(), native.version);
    assert_eq!(root.state().expect("unchanged warm root").0, 9);
}

#[test]
fn recording_lends_original_command_bytes_and_versioned_result_together() {
    let model = WalletModel::new(ResultEncoding::Available);
    let mut root = AggregateRoot::<Wallet>::new("wallet".to_owned());
    let first = offer(&[1, 1, 2, 3]);
    let second = offer(&[2, 1, 2, 3]);
    let changed = offer(&[2, 1, 2, 4]);
    let read = offer(&[1, 2]);
    let rejected = offer(&[1, 3, 29]);
    for (command, expected) in [
        (&first, &b"{\"changed\":5}"[..]),
        (&second, &b"{\"changed\":5}"[..]),
        (&changed, &b"{\"changed\":6}"[..]),
        (&read, &b"{\"balance\":0}"[..]),
        (&rejected, &b"{\"declined\":29}"[..]),
    ] {
        let prepared =
            prepare(&mut root, &model, command, Receipts::Record).expect("prepare recording");
        let write = prepared.write();
        let outcome = write.result.expect("recording retains encoded result");
        assert!(core::ptr::eq(write.offer, command));
        assert_eq!(write.offer.original(), command.original());
        assert_eq!(outcome.schema, SchemaVersion::INITIAL);
        let result = record::inspect(outcome, command.original())
            .expect("valid command record")
            .expect("record contains the exact offered bytes");
        assert_eq!(result.schema.get(), 3);
        assert_eq!(result.payload.as_slice(), expected);
    }
    assert_eq!(first.id(), second.id());
    assert_eq!(second.id(), changed.id());
    assert_ne!(first.original(), second.original());
    assert_ne!(second.original(), changed.original());
    assert_eq!(root.version(), None);
    assert_eq!(root.state().expect("unsubmitted preparations").0, 0);
}

#[tokio::test]
async fn recorded_lookup_checks_the_original_even_when_mnesis_matches_the_fingerprint() {
    let model = WalletModel::new(ResultEncoding::Available);
    let stream = StreamKey::from_slice(b"wallet");
    let store = store(&stream).await.into_store();
    let mut root = AggregateRoot::<Wallet>::new("wallet".to_owned());
    let original = offer(&[1, 1, 2, 3]);
    let other = offer(&[2, 1, 2, 3]);
    assert_eq!(original.id(), other.id());
    assert_ne!(original.original(), other.original());
    for command in [&original, &other] {
        let decoded = model.decode_command(command.original()).expect("credit");
        assert!(matches!(decoded, AccountCommand::Credit(amounts) if *amounts == [2, 3]));
    }

    let prepared = prepare(&mut root, &model, &original, Receipts::Record).expect("prepare credit");
    let write = prepared.write();
    let encoded = write.result.expect("prepared record");
    let key = CommandKey {
        id: [1; 32],
        fingerprint: [2; 32],
    };
    let receipt = commit(
        store.raw(),
        &stream,
        CommandWrite {
            epoch: NonZeroU64::MIN,
            expected: write.expected,
            events: write.events,
            recording: Recording::Record {
                key,
                outcome: encoded.clone(),
            },
        },
    )
    .await;

    let observed = lookup(&store, &stream, key)
        .await
        .expect("one native lookup");
    let CommandLookup::Recorded(retained) = &observed else {
        panic!("Mnesis matches the supplied fingerprint");
    };
    assert_eq!(retained.receipt, receipt);
    assert!(retained.outcome == *encoded);
    let refused = record::classify(&other, observed);
    assert!(matches!(refused, RecordedLookup::ConflictingPayload));
    assert_eq!(model.result_decodes.load(Ordering::Relaxed), 0);

    let observed = lookup(&store, &stream, key)
        .await
        .expect("one native lookup");
    let RecordedLookup::Matching(found) = record::classify(&original, observed) else {
        panic!("the exact original still matches");
    };
    let Ok(answer) = found.decode(&model) else {
        panic!("the application's versioned result decodes");
    };
    assert_eq!(answer.receipt, receipt);
    assert!(matches!(answer.decision, Decision::Changed(reply) if reply.get() == 5));
    assert_eq!(model.result_decodes.load(Ordering::Relaxed), 1);
    let subsequent: Vec<_> = store
        .raw()
        .read_all(receipt.position)
        .await
        .expect("native cursor")
        .try_collect()
        .await
        .expect("stream after recovery");
    assert!(subsequent.is_empty());
}

#[tokio::test]
async fn fjall_reopens_the_original_answer_and_its_last_event_cursor() {
    let directory = bombay_durable_drivers::tempdir().expect("create a private Fjall database");
    let open = || {
        FjallStore::builder(directory.path())
            .open()
            .expect("open Fjall")
    };
    let stream = StreamKey::from_slice(b"wallet");
    let original = offer(&[1, 1, 2, 3]);
    let key = CommandKey {
        id: [1; 32],
        fingerprint: [2; 32],
    };
    let (receipt, encoded) = {
        let store = open();
        let authority = store
            .transfer_authority(&stream, None)
            .await
            .expect("initial authority");
        assert_eq!(authority, AuthorityChange::Advanced(NonZeroU64::MIN));
        let model = WalletModel::new(ResultEncoding::Available);
        let mut root = AggregateRoot::<Wallet>::new("wallet".to_owned());
        let prepared =
            prepare(&mut root, &model, &original, Receipts::Record).expect("prepare two credits");
        let write = prepared.write();
        let encoded = write.result.expect("recorded answer").clone();
        let receipt = commit(
            &store,
            &stream,
            CommandWrite {
                epoch: NonZeroU64::MIN,
                expected: write.expected,
                events: write.events,
                recording: Recording::Record {
                    key,
                    outcome: encoded.clone(),
                },
            },
        )
        .await;
        store.close().await.expect("close the committing store");
        (receipt, encoded)
    };
    let reopened = open();
    let observed = reopened
        .lookup_command(&stream, key)
        .await
        .expect("read from the reopened database");
    let CommandLookup::Recorded(retained) = &observed else {
        panic!("the reopened database must retain the recorded command");
    };
    assert_eq!(retained.outcome.schema, encoded.schema);
    assert_eq!(
        retained.outcome.payload.as_slice(),
        encoded.payload.as_slice()
    );
    let RecordedLookup::Matching(found) = record::classify(&original, observed) else {
        panic!("the original offer must match its stored answer");
    };
    let model = WalletModel::new(ResultEncoding::Available);
    let Ok(answer) = found.decode(&model) else {
        panic!("the reopened answer must decode at its original schema");
    };
    assert_eq!(answer.receipt, receipt);
    assert!(matches!(answer.decision, Decision::Changed(reply) if reply.get() == 5));
    let events: Vec<_> = reopened
        .read_all(None)
        .await
        .expect("start the native ledger")
        .try_collect()
        .await
        .expect("read both committed events");
    let [(_, first_stream, first), (last_cursor, last_stream, last)] = events.as_slice() else {
        panic!("recovery must leave exactly the original two events");
    };
    assert_eq!(first_stream, &stream);
    assert_eq!(last_stream, &stream);
    assert_eq!(first.version(), Version::INITIAL);
    assert_eq!(first.payload(), &[2]);
    assert_eq!(last.payload(), &[3]);
    assert_eq!(Some(last.version()), Version::new(2));
    assert_eq!(answer.receipt.version, Some(last.version()));
    assert_eq!(answer.receipt.position.as_ref(), Some(last_cursor));
    reopened.close().await.expect("close the recovered store");
}

#[tokio::test]
async fn unreadable_stored_records_keep_the_native_receipt_and_exact_outcome() {
    let model = WalletModel::new(ResultEncoding::Available);
    let stream = StreamKey::from_slice(b"wallet");
    let store = store(&stream).await.into_store();
    let mut root = AggregateRoot::<Wallet>::new("wallet".to_owned());
    let credit = offer(&[1, 1, 2, 3]);
    let prepared = prepare(&mut root, &model, &credit, Receipts::Omit).expect("prepare credit");
    let write = prepared.write();
    let read = offer(&[1, 2]);
    let corrupt = CommandOutcome {
        schema: SchemaVersion::INITIAL,
        payload: Payload::from_bytes(Bytes::new()).expect("legal but corrupt outcome"),
    };
    let foreign_schema = CommandOutcome {
        schema: SchemaVersion::new(NonZeroU32::MAX),
        payload: Payload::from_bytes(Bytes::from_static(b"{\"balance\":0}"))
            .expect("application bytes"),
    };
    let undecodable = record::encode(&read, &foreign_schema).expect("valid framing");

    let key = CommandKey {
        id: [1; 32],
        fingerprint: [2; 32],
    };
    let receipt = commit(
        store.raw(),
        &stream,
        CommandWrite {
            epoch: NonZeroU64::MIN,
            expected: write.expected,
            events: write.events,
            recording: Recording::Record {
                key,
                outcome: corrupt.clone(),
            },
        },
    )
    .await;
    assert_eq!(receipt.version, Version::new(2));
    assert!(receipt.position.is_some());
    let observed = lookup(&store, &stream, key)
        .await
        .expect("lookup corrupted record");
    let RecordedLookup::Unreadable(failure) = record::classify(&credit, observed) else {
        panic!("a missing frame is malformed before application decode");
    };
    assert!(matches!(failure.cause, MalformedRecord::Frame(_)));
    assert!(failure.record.outcome == corrupt);
    assert_eq!(failure.record.receipt, receipt);
    assert_eq!(model.result_decodes.load(Ordering::Relaxed), 0);

    let key = CommandKey { id: [3; 32], ..key };
    let receipt = commit(
        store.raw(),
        &stream,
        CommandWrite {
            epoch: NonZeroU64::MIN,
            expected: receipt.version,
            events: None,
            recording: Recording::Record {
                key,
                outcome: undecodable.clone(),
            },
        },
    )
    .await;
    let observed = lookup(&store, &stream, key)
        .await
        .expect("lookup undecodable result");
    let RecordedLookup::Matching(found) = record::classify(&read, observed) else {
        panic!("the exact original is readable before result decoding");
    };
    let Err(failure) = found.decode(&model) else {
        panic!("the application rejects an unsupported schema");
    };
    assert!(matches!(failure.cause, InvalidResult::Schema(u32::MAX)));
    assert!(failure.record.outcome == undecodable);
    assert_eq!(failure.record.receipt, receipt);
    assert_eq!(model.result_decodes.load(Ordering::Relaxed), 1);
}

#[test]
fn command_frame_round_trips_empty_originals_and_independent_result_schemas() {
    let first = offer(&[]);
    let second = offer(&[0]);
    for (original, different, schema) in [
        (&first, &second, RESULT_SCHEMA),
        (&second, &first, SchemaVersion::new(NonZeroU32::MAX)),
    ] {
        let result = CommandOutcome {
            schema,
            payload: Payload::from_bytes(Bytes::from_static(b"result")).expect("result payload"),
        };
        let packed = record::encode(original, &result).expect("representable record");
        assert_eq!(packed.schema, SchemaVersion::INITIAL);
        let decoded = record::inspect(&packed, original.original())
            .expect("valid record")
            .expect("exact original");
        assert!(decoded == result);
        assert!(
            record::inspect(&packed, different.original())
                .expect("valid record")
                .is_none()
        );

        let frame = wire::decode_frame(packed.payload.as_slice()).expect("native frame");
        assert_eq!(
            frame.offsets.metadata.is_none(),
            original.original().is_empty()
        );
        let start = usize::try_from(frame.offsets.payload.start).expect("valid payload offset");
        assert_eq!(
            decoded.payload.as_slice().as_ptr(),
            packed.payload.as_slice()[start..].as_ptr()
        );

        let unknown_format = CommandOutcome { schema, ..packed };
        let rejected = record::inspect(&unknown_format, original.original());
        assert!(matches!(rejected, Err(MalformedRecord::Format(actual)) if actual == schema));
    }
}

#[test]
fn preparation_keeps_codec_and_kernel_errors_distinct() {
    let mut root = AggregateRoot::<Wallet>::new("wallet".to_owned());
    let model = WalletModel::new(ResultEncoding::Refused);
    let malformed = offer(&[9]);
    let decode = prepare(&mut root, &model, &malformed, Receipts::Omit);
    assert!(matches!(
        decode,
        Err(PrepareError::Command(InvalidCommand(Some(9))))
    ));
    drop(decode);
    let unencodable = offer(&[1, 1, 2, 0]);
    let encode = prepare(&mut root, &model, &unencodable, Receipts::Omit);
    assert!(matches!(encode, Err(PrepareError::Event(InvalidEvent))));
    drop(encode);
    let original = offer(&[1, 1, 2, 3]);
    let record = prepare(&mut root, &model, &original, Receipts::Record);
    assert!(matches!(
        record,
        Err(PrepareError::Result(InvalidResult::Encoding))
    ));
    drop(record);
    assert_eq!(root.version(), None);
    assert_eq!(root.state().expect("failed preparations kept state").0, 0);

    let maximum = Version::new(u64::MAX).expect("exhausted stream version");
    let mut exhausted = AggregateRoot::<Wallet>::restore("wallet".to_owned(), Balance(9), maximum);
    let rejected = prepare(&mut exhausted, &model, &original, Receipts::Omit);
    assert!(matches!(
        rejected,
        Err(PrepareError::Kernel(KernelError::VersionOverflow))
    ));
    drop(rejected);
    assert_eq!(exhausted.version(), Some(maximum));
    assert_eq!(exhausted.state().expect("kernel refusal kept state").0, 9);
}

#[tokio::test]
async fn the_native_receipt_survives_failure_to_apply_confirmed_events() {
    let stream = StreamKey::from_slice(b"wallet");
    let store = store(&stream).await;
    let mut root = AggregateRoot::<Wallet>::new("wallet".to_owned());
    let model = WalletModel::new(ResultEncoding::Refused);
    let original = offer(&[1, 1, 1, u8::MAX]);
    let prepared = prepare(&mut root, &model, &original, Receipts::Omit).expect("prepare events");
    let native = submit(&store, &stream, prepared.write()).await;

    let confirmed = prepared.confirm(native);
    let answer = confirmed.answer;
    let apply = confirmed
        .cache
        .expect("store acknowledged the exact proposed write");
    let failed = catch_unwind(AssertUnwindSafe(|| apply.apply()));
    assert!(failed.is_err());
    assert_eq!(answer.receipt, native);
    assert!(matches!(answer.decision, Decision::Changed(reply) if reply.get() == 256));
    assert_eq!(root.version(), native.version);
    assert!(matches!(root.state(), Err(KernelError::PoisonedAggregate)));
}

#[tokio::test]
async fn an_old_native_receipt_cannot_apply_a_new_proposal() {
    let stream = StreamKey::from_slice(b"wallet");
    let store = store(&stream).await;
    let mut root = AggregateRoot::<Wallet>::new("wallet".to_owned());
    let model = WalletModel::new(ResultEncoding::Refused);
    let original = offer(&[1, 1, 2, 3]);
    let prepared =
        prepare(&mut root, &model, &original, Receipts::Omit).expect("prepare first command");
    let native = submit(&store, &stream, prepared.write()).await;
    prepared
        .confirm(native)
        .cache
        .expect("valid receipt")
        .apply()
        .expect("persisted first command");

    let prepared = prepare(&mut root, &model, &original, Receipts::Omit).expect("prepare again");
    let confirmed = prepared.confirm(native);
    assert_eq!(confirmed.answer.receipt, native);
    assert!(
        matches!(confirmed.cache, Err(ReceiptMismatch::Version { expected }) if expected == Version::new(4))
    );
    drop(confirmed);
    assert_eq!(root.version(), native.version);
    assert_eq!(
        root.state().expect("no events from the second proposal").0,
        5
    );
}
