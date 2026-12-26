use core::cell::Cell;
use core::num::{NonZeroU32, NonZeroU64, NonZeroU128, NonZeroUsize};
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
    Decode, Encode, Payload, PersistedEnvelope, RawEventStore, SchemaVersion, StreamKey,
};

use crate::durable::family_port::ErasedCommand;
use crate::durable::ledger;
use crate::durable::replay::lookup;
use crate::durable::{
    Accepted, CommandGeneration, CommandId, CommandOffer, HostingEpoch, OrdinaryCommandId,
    Receipts, Typed,
};
use crate::ports::outbox::OwnedStreamScope;
use crate::ports::reminder::{
    CatchUpPolicy, OwnedReminderKey, OwnedReminderToken, PersistentTimestamp, ReminderDraft,
    ReminderGeneration, ReminderSchedule, canonical_reminder_command_bytes,
};

use super::record::{self, MalformedRecord, RecordedLookup};
use super::{
    OutboxPrepareContext, Preparation, PrepareError, PrepareInput, Prepared, PreparedWrite,
    ReceiptMismatch, prepare as prepare_input,
};

fn prepare<'attempt, Codec: Encode<Credit>>(
    root: &'attempt mut AggregateRoot<Wallet>,
    codec: &'attempt Codec,
    offer: &'attempt CommandOffer,
    command: ErasedCommand<Wallet>,
    receipts: Receipts,
) -> Result<Preparation<'attempt, Wallet>, PrepareError> {
    prepare_input(PrepareInput {
        root,
        codec,
        offer,
        command,
        receipts,
        outbox: None,
    })
}

#[derive(Debug)]
struct Credit(u8);

impl Message for Credit {}

impl DomainEvent for Credit {
    fn name(&self) -> &'static str {
        "credit"
    }
}

thread_local! {
    static APPLY_PANIC: Cell<Option<u8>> = const { Cell::new(None) };
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Balance(u32);

impl AggregateState for Balance {
    type Event = Credit;

    fn initial() -> Self {
        Self(0)
    }

    fn apply(self, event: &Credit) -> Self {
        APPLY_PANIC.with(|armed| {
            if armed.get() == Some(event.0) {
                armed.set(None);
                panic!("fixture apply fails after persistence");
            }
        });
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

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("credit payload was refused")]
struct InvalidEvent;

/// One byte per credit; a zero credit cannot be encoded.
struct CreditCodec;

impl Encode<Credit> for CreditCodec {
    type Error = InvalidEvent;

    fn encode(&self, event: &Credit) -> Result<Bytes, InvalidEvent> {
        if event.0 == 0 {
            return Err(InvalidEvent);
        }
        Ok(Bytes::copy_from_slice(&[event.0]))
    }
}

impl Decode<Credit> for CreditCodec {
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

const RESULT_SCHEMA: SchemaVersion = SchemaVersion::new(NonZeroU32::new(3).expect("result schema"));

fn credit(first: u8, second: u8) -> ErasedCommand<Wallet> {
    ErasedCommand::new(Typed::<AccountCommand, 1>(AccountCommand::Credit(
        Box::new([first, second]),
    )))
}

fn read() -> ErasedCommand<Wallet> {
    ErasedCommand::new(Typed::<AccountCommand, 1>(AccountCommand::Read))
}

fn decline(code: u8) -> ErasedCommand<Wallet> {
    ErasedCommand::new(Typed::<AccountCommand, 1>(AccountCommand::Decline(code)))
}

fn written(prepared: Result<Preparation<'_, Wallet>, PrepareError>) -> Prepared<'_, Wallet> {
    match prepared {
        Ok(Ok(prepared)) => prepared,
        Ok(Err(cause)) => panic!("the fixture command was refused: {cause}"),
        Err(cause) => panic!("the fixture command was not prepared: {cause}"),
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

// Submit the production batch through the unguarded native inbox only in this
// test. No recording here can stand in for the released policy transaction.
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

    let seed = offer(&[1, 1, 7, 8]);
    let first = written(prepare(
        &mut root,
        &CreditCodec,
        &seed,
        credit(7, 8),
        Receipts::Omit,
    ));
    let seed_receipt = submit(&store, &stream, first.write()).await;
    first
        .confirm(seed_receipt)
        .cache
        .expect("initial receipt")
        .apply()
        .expect("initial credit");
    let warm_version = Version::new(2).expect("second event");
    assert_eq!(root.version(), Some(warm_version));
    assert_eq!(root.state().expect("warm state"), &Balance(15));

    let original = offer(&[2, 1, 2, 3]);
    let next = written(prepare(
        &mut root,
        &CreditCodec,
        &original,
        credit(2, 3),
        Receipts::Omit,
    ));
    assert_eq!(next.write().expected, Some(warm_version));
    assert_eq!(
        next.root.state().expect("unchanged before submission"),
        &Balance(15)
    );
    let batch = next.write().events.expect("two proposed events");
    let versions: Vec<_> = batch.iter().map(|event| event.version().as_u64()).collect();
    assert_eq!(versions, [3, 4]);

    let native = submit(&store, &stream, next.write()).await;
    assert_eq!(next.root.version(), Some(warm_version));
    assert_eq!(
        next.root.state().expect("unchanged before confirmation"),
        &Balance(15)
    );
    let confirmed = next.confirm(native);
    assert_eq!(confirmed.answer.receipt, native);
    assert_eq!(confirmed.answer.accepted, Accepted::Changed(Balance(20)));
    confirmed
        .cache
        .expect("native receipt matches the proposal")
        .apply()
        .expect("apply once");
    assert_eq!(root.version(), Version::new(4));
    assert_eq!(root.state().expect("confirmed state"), &Balance(20));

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
    assert_eq!(first.schema_version_value(), SchemaVersion::INITIAL);
    assert_eq!(last.schema_version_value(), SchemaVersion::INITIAL);
    assert_eq!(first.event_type(), "credit");
    assert_eq!(last.event_type(), "credit");
    assert_eq!(first.payload(), &[2]);
    assert_eq!(last.payload(), &[3]);
    assert_eq!(first.metadata(), None);
    assert_eq!(last.metadata(), None);
}

#[tokio::test]
async fn a_no_op_confirms_without_events_and_a_domain_refusal_prepares_no_write() {
    let stream = StreamKey::from_slice(b"wallet");
    let store = store(&stream).await;
    let mut root = AggregateRoot::<Wallet>::new("wallet".to_owned());
    let original = offer(&[1, 1, 4, 5]);
    let initial = written(prepare(
        &mut root,
        &CreditCodec,
        &original,
        credit(4, 5),
        Receipts::Omit,
    ));
    let native = submit(&store, &stream, initial.write()).await;
    initial
        .confirm(native)
        .cache
        .expect("valid receipt")
        .apply()
        .expect("persisted state");

    let reading = offer(&[1, 2]);
    let no_op = written(prepare(
        &mut root,
        &CreditCodec,
        &reading,
        read(),
        Receipts::Omit,
    ));
    assert!(no_op.write().events.is_none());
    assert_eq!(no_op.write().expected, native.version);
    let receipt = submit(&store, &stream, no_op.write()).await;
    assert_eq!(receipt.version, native.version);
    assert_eq!(receipt.position, None);
    let confirm = no_op.confirm(receipt);
    assert_eq!(confirm.answer.receipt, receipt);
    assert_eq!(confirm.answer.accepted, Accepted::NoOp(Balance(9)));
    confirm
        .cache
        .expect("valid eventless receipt")
        .apply()
        .expect("no state update");

    let refused = offer(&[1, 3, 29]);
    let rejected = prepare(
        &mut root,
        &CreditCodec,
        &refused,
        decline(29),
        Receipts::Record,
    );
    assert!(matches!(rejected, Ok(Err(Declined(29)))));
    drop(rejected);
    assert_eq!(root.version(), native.version);
    assert_eq!(root.state().expect("unchanged warm root"), &Balance(9));
}

#[test]
fn recording_lends_original_command_bytes_and_the_engine_decision_together() {
    let mut root = AggregateRoot::<Wallet>::new("wallet".to_owned());
    let first = offer(&[1, 1, 2, 3]);
    let second = offer(&[2, 1, 2, 3]);
    let reading = offer(&[1, 2]);
    for (command, decide, expected) in [
        (&first, credit(2, 3), Accepted::Changed(())),
        (&second, credit(2, 3), Accepted::Changed(())),
        (&reading, read(), Accepted::NoOp(())),
    ] {
        let prepared = written(prepare(
            &mut root,
            &CreditCodec,
            command,
            decide,
            Receipts::Record,
        ));
        let write = prepared.write();
        let outcome = write.result.expect("recording retains encoded result");
        assert!(core::ptr::eq(write.offer, command));
        assert_eq!(write.offer.original(), command.original());
        assert_eq!(outcome.schema, SchemaVersion::INITIAL);
        let result = record::inspect(outcome, command.original())
            .expect("valid command record")
            .expect("record contains the exact offered bytes");
        assert!(result == record::outcome(expected));
    }
    assert_eq!(first.id(), second.id());
    assert_ne!(first.original(), second.original());
    assert_eq!(root.version(), None);
    assert_eq!(root.state().expect("unsubmitted preparations"), &Balance(0));
}

#[tokio::test]
async fn recorded_lookup_checks_the_original_even_when_mnesis_matches_the_fingerprint() {
    let stream = StreamKey::from_slice(b"wallet");
    let store = store(&stream).await.into_store();
    let mut root = AggregateRoot::<Wallet>::new("wallet".to_owned());
    let original = offer(&[1, 1, 2, 3]);
    let other = offer(&[2, 1, 2, 3]);
    assert_eq!(original.id(), other.id());
    assert_ne!(original.original(), other.original());

    let prepared = written(prepare(
        &mut root,
        &CreditCodec,
        &original,
        credit(2, 3),
        Receipts::Record,
    ));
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

    let observed = lookup(&store, &stream, key)
        .await
        .expect("one native lookup");
    let RecordedLookup::Matching(found) = record::classify(&original, observed) else {
        panic!("the exact original still matches");
    };
    let Ok(answer) = found.decode() else {
        panic!("the engine's recorded decision decodes");
    };
    assert_eq!(answer.receipt, receipt);
    assert_eq!(answer.accepted, Accepted::Changed(()));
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
        let mut root = AggregateRoot::<Wallet>::new("wallet".to_owned());
        let prepared = written(prepare(
            &mut root,
            &CreditCodec,
            &original,
            credit(2, 3),
            Receipts::Record,
        ));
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
    let Ok(answer) = found.decode() else {
        panic!("the reopened decision must decode");
    };
    assert_eq!(answer.receipt, receipt);
    assert_eq!(answer.accepted, Accepted::Changed(()));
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
    let stream = StreamKey::from_slice(b"wallet");
    let store = store(&stream).await.into_store();
    let mut root = AggregateRoot::<Wallet>::new("wallet".to_owned());
    let changed = offer(&[1, 1, 2, 3]);
    let prepared = written(prepare(
        &mut root,
        &CreditCodec,
        &changed,
        credit(2, 3),
        Receipts::Omit,
    ));
    let write = prepared.write();
    let corrupt = CommandOutcome {
        schema: SchemaVersion::INITIAL,
        payload: Payload::from_bytes(Bytes::new()).expect("legal but corrupt outcome"),
    };

    let key = CommandKey {
        id: [1; 32],
        fingerprint: [2; 32],
    };
    let mut receipt = commit(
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
    let RecordedLookup::Unreadable(failure) = record::classify(&changed, observed) else {
        panic!("a missing frame is malformed before the decision is read");
    };
    assert!(matches!(failure.cause, MalformedRecord::Frame(_)));
    assert!(failure.record.outcome == corrupt);
    assert_eq!(failure.record.receipt, receipt);

    let reading = offer(&[1, 2]);
    for (marker, decision) in [
        (
            3,
            CommandOutcome {
                schema: SchemaVersion::new(NonZeroU32::MAX),
                payload: Payload::from_bytes(Bytes::from_static(&[2])).expect("decision byte"),
            },
        ),
        (
            4,
            CommandOutcome {
                schema: SchemaVersion::INITIAL,
                payload: Payload::from_bytes(Bytes::from_static(&[9])).expect("unknown decision"),
            },
        ),
    ] {
        let undecodable = record::encode(&reading, &decision).expect("valid framing");
        let key = CommandKey {
            id: [marker; 32],
            ..key
        };
        receipt = commit(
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
        let RecordedLookup::Matching(found) = record::classify(&reading, observed) else {
            panic!("the exact original is readable before its decision is read");
        };
        let Err(failure) = found.decode() else {
            panic!("an unknown decision schema or tag is unreadable");
        };
        assert!(matches!(failure.cause, MalformedRecord::Decision));
        assert!(failure.record.outcome == undecodable);
        assert_eq!(failure.record.receipt, receipt);
    }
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
    let unencodable = offer(&[1, 1, 2, 0]);
    let encode = prepare(
        &mut root,
        &CreditCodec,
        &unencodable,
        credit(2, 0),
        Receipts::Omit,
    );
    assert!(matches!(&encode, Err(PrepareError::Event(cause)) if cause.is::<InvalidEvent>()));
    drop(encode);
    assert_eq!(root.version(), None);
    assert_eq!(
        root.state().expect("failed preparations kept state"),
        &Balance(0)
    );

    let original = offer(&[1, 1, 2, 3]);
    let maximum = Version::new(u64::MAX).expect("exhausted stream version");
    let mut exhausted = AggregateRoot::<Wallet>::restore("wallet".to_owned(), Balance(9), maximum);
    let rejected = prepare(
        &mut exhausted,
        &CreditCodec,
        &original,
        credit(2, 3),
        Receipts::Omit,
    );
    assert!(matches!(
        rejected,
        Err(PrepareError::Kernel(KernelError::VersionOverflow))
    ));
    drop(rejected);
    assert_eq!(exhausted.version(), Some(maximum));
    assert_eq!(
        exhausted.state().expect("kernel refusal kept state"),
        &Balance(9)
    );
}

#[tokio::test]
async fn the_native_receipt_survives_failure_to_apply_confirmed_events() {
    let stream = StreamKey::from_slice(b"wallet");
    let store = store(&stream).await;
    let mut root = AggregateRoot::<Wallet>::new("wallet".to_owned());
    let original = offer(&[1, 1, 1, 2]);
    let prepared = written(prepare(
        &mut root,
        &CreditCodec,
        &original,
        credit(1, 2),
        Receipts::Omit,
    ));
    let native = submit(&store, &stream, prepared.write()).await;

    let confirmed = prepared.confirm(native);
    let answer = confirmed.answer;
    let apply = confirmed
        .cache
        .expect("store acknowledged the exact proposed write");
    APPLY_PANIC.with(|armed| armed.set(Some(2)));
    let failed = catch_unwind(AssertUnwindSafe(|| apply.apply()));
    assert!(failed.is_err());
    assert_eq!(answer.receipt, native);
    assert_eq!(answer.accepted, Accepted::Changed(Balance(3)));
    assert_eq!(root.version(), native.version);
    assert!(matches!(root.state(), Err(KernelError::PoisonedAggregate)));
}

#[tokio::test]
async fn an_old_native_receipt_cannot_apply_a_new_proposal() {
    let stream = StreamKey::from_slice(b"wallet");
    let store = store(&stream).await;
    let mut root = AggregateRoot::<Wallet>::new("wallet".to_owned());
    let original = offer(&[1, 1, 2, 3]);
    let prepared = written(prepare(
        &mut root,
        &CreditCodec,
        &original,
        credit(2, 3),
        Receipts::Omit,
    ));
    let native = submit(&store, &stream, prepared.write()).await;
    prepared
        .confirm(native)
        .cache
        .expect("valid receipt")
        .apply()
        .expect("persisted first command");

    let prepared = written(prepare(
        &mut root,
        &CreditCodec,
        &original,
        credit(2, 3),
        Receipts::Omit,
    ));
    let confirmed = prepared.confirm(native);
    assert_eq!(confirmed.answer.receipt, native);
    assert!(
        matches!(confirmed.cache, Err(ReceiptMismatch::Version { expected }) if expected == Version::new(4))
    );
    drop(confirmed);
    assert_eq!(root.version(), native.version);
    assert_eq!(
        root.state().expect("no events from the second proposal"),
        &Balance(5)
    );
}

#[test]
fn reminder_offer_prepares_metadata_on_last_event_and_rejects_noop_or_missing_context() {
    let id = OrdinaryCommandId::try_from(CommandId::new(
        CommandGeneration::new(NonZeroU64::MIN),
        NonZeroU128::new(16).expect("ordinary discriminator"),
    ))
    .expect("unreserved command identity");
    let stream = StreamKey::from_slice(b"wallet");
    let scope = OwnedStreamScope::new("local", "", b"wallet".as_slice());

    // Empty reminder drafts match CommandOffer::new byte-for-byte.
    let plain = CommandOffer::new(id, Bytes::from_static(b"payload"));
    let empty_reminders = CommandOffer::with_reminders(id, b"payload", &[]);
    assert_eq!(plain.record_tag(), empty_reminders.record_tag());
    let plain_key = ledger::key(&stream, &plain);
    let empty_key = ledger::key(&stream, &empty_reminders);
    assert_eq!(plain_key.id, empty_key.id);
    assert_eq!(plain_key.fingerprint, empty_key.fingerprint);

    let periodic = ReminderSchedule::Periodic {
        first: PersistentTimestamp::from_unix_millis(1_000),
        interval_ms: NonZeroU64::new(500).expect("non-zero interval"),
        catch_up: CatchUpPolicy::BoundedReplay {
            max_ticks: NonZeroUsize::new(4).expect("non-zero max_ticks"),
        },
    };
    let drafts = [
        ReminderDraft::upsert(b"tick".as_slice(), periodic, b"body".as_slice())
            .expect("valid schedule"),
        ReminderDraft::cancel(b"old".as_slice()),
    ];
    let with_reminders = CommandOffer::with_reminders(id, b"payload", &drafts);
    assert_eq!(
        with_reminders.record_tag(),
        "bombay.durable.command-with-reminders-result"
    );
    assert_ne!(
        ledger::key(&stream, &plain).fingerprint,
        ledger::key(&stream, &with_reminders).fingerprint
    );

    // NoOp with non-empty reminder drafts is rejected before committing.
    let mut root = AggregateRoot::<Wallet>::new("wallet".to_owned());
    let noop_err = prepare_input(PrepareInput {
        root: &mut root,
        codec: &CreditCodec,
        offer: &with_reminders,
        command: read(),
        receipts: Receipts::Record,
        outbox: Some(OutboxPrepareContext {
            origin_scope: &scope,
            epoch: HostingEpoch::new(NonZeroU64::MIN),
        }),
    });
    assert!(matches!(
        noop_err,
        Err(PrepareError::ReminderRequiresEvents)
    ));

    // Missing scope context is rejected explicitly.
    let missing_ctx = prepare_input(PrepareInput {
        root: &mut root,
        codec: &CreditCodec,
        offer: &with_reminders,
        command: credit(1, 2),
        receipts: Receipts::Record,
        outbox: None,
    });
    assert!(matches!(
        missing_ctx,
        Err(PrepareError::ReminderContextMissing)
    ));

    // Multi-event batch attaches reminder metadata solely to the last event.
    let prepared = written(prepare_input(PrepareInput {
        root: &mut root,
        codec: &CreditCodec,
        offer: &with_reminders,
        command: credit(1, 2),
        receipts: Receipts::Record,
        outbox: Some(OutboxPrepareContext {
            origin_scope: &scope,
            epoch: HostingEpoch::new(NonZeroU64::MIN),
        }),
    }));
    let write = prepared.write();
    let batch = write.events.expect("multi-event batch");
    let envelopes: Vec<_> = batch.iter().collect();
    assert_eq!(envelopes.len(), 2);
    assert!(envelopes[0].metadata().is_none());
    let last_meta = envelopes[1]
        .metadata()
        .expect("last event carries reminder-mutations frame");
    let frame = wire::decode_frame(last_meta).expect("valid native wire frame");
    let event_type =
        &last_meta[frame.offsets.event_type.start as usize..frame.offsets.event_type.end as usize];
    assert_eq!(event_type, b"bombay.durable.reminder-mutations");
}

#[test]
fn reminder_delivery_command_key_namespace_is_disjoint_from_ordinary_commands() {
    let stream = StreamKey::from_slice(b"wallet");
    let scope = OwnedStreamScope::new("local", "", b"wallet".as_slice());
    let key = OwnedReminderKey::new(scope, b"due".as_slice());
    let token = OwnedReminderToken::new(
        key.clone(),
        ReminderGeneration::FIRST,
        0,
        CommandGeneration::new(NonZeroU64::MIN),
    );
    let original = canonical_reminder_command_bytes(
        &key,
        ReminderGeneration::FIRST,
        0,
        PersistentTimestamp::from_unix_millis(1_000),
        b"body",
    );
    let delivery_offer = CommandOffer::reminder_delivery(token, &original);
    assert_eq!(
        delivery_offer.record_tag(),
        "bombay.durable.reminder-delivery-result"
    );
    let delivery_key = ledger::key(&stream, &delivery_offer);
    assert_eq!(delivery_key.id[0], 0x00);
    assert_eq!(delivery_key.id[31] & 1, 1);

    let ordinary = offer(b"ordinary");
    let ordinary_key = ledger::key(&stream, &ordinary);
    assert_eq!(ordinary_key.id[0], 0x00);
    assert_eq!(ordinary_key.id[31] & 1, 0);
    assert_ne!(delivery_key.id, ordinary_key.id);
}
