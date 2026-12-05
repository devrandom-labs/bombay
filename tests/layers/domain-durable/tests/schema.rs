#![cfg(feature = "durable")]

use std::num::{NonZeroU32, NonZeroU64, NonZeroU128};
use std::ptr;
use std::sync::OnceLock;

use bombay_domain_durable::schema::{
    HydrationCompatibility, Incompatibility, InvalidSchemaChain, Quarantine, SchemaUpcaster,
    StoredRecord, Upcast,
};
use bombay_domain_durable::{
    CommandGeneration, CommandId, CommandResult, CommitPosition, CommitReceipt, DeduplicationKey,
    DeduplicationLookup, DeduplicationRecord, DeduplicationStop, DeduplicationVerdict,
    DeduplicationWindow, StreamScope, StreamVersion,
};
use mnesis_store::SchemaVersion;
use proptest::prelude::*;

#[test]
fn zero_version_is_quarantined_before_decoding() {
    let current = SchemaVersion::new(NonZeroU32::MIN);
    let chain = SchemaUpcaster::new(current, &[], |bytes| Ok::<_, ()>(bytes.len())).unwrap();
    let record = StoredRecord::new(0, b"original");
    let HydrationCompatibility::Incompatible(quarantine) = chain.hydrate(record) else {
        panic!("zero version must be quarantined");
    };
    assert_eq!(quarantine.record().version(), 0);
    assert_eq!(quarantine.record().bytes(), b"original");
    assert_eq!(quarantine.reason(), &Incompatibility::InvalidVersion);
}

const FIRST: SchemaVersion = SchemaVersion::new(NonZeroU32::MIN);

const fn version(raw: u32) -> SchemaVersion {
    SchemaVersion::new(NonZeroU32::new(raw).expect("positive schema version"))
}

#[derive(Debug, PartialEq, Eq)]
struct ReadError(Vec<u8>);

#[derive(Debug, PartialEq, Eq)]
struct Snapshot(Vec<u8>);

fn end(bytes: &[u8]) -> Result<Vec<u8>, ReadError> {
    if bytes.starts_with(b"1!") {
        return Err(ReadError(bytes.to_vec()));
    }
    Ok([bytes, b")"].concat())
}

fn mark(bytes: &[u8]) -> Result<Vec<u8>, ReadError> {
    if bytes.starts_with(b"2!") {
        return Err(ReadError(bytes.to_vec()));
    }
    Ok([b"(", bytes, b"+"].concat())
}

fn wrap(bytes: &[u8]) -> Result<Vec<u8>, ReadError> {
    if bytes.starts_with(b"3!") || bytes.starts_with(b"(3!") {
        return Err(ReadError(bytes.to_vec()));
    }
    Ok([b"[", bytes, b"]"].concat())
}

fn snapshot(bytes: &[u8]) -> Result<Snapshot, ReadError> {
    if bytes.contains(&b'?') {
        return Err(ReadError(bytes.to_vec()));
    }
    Ok(Snapshot(bytes.to_vec()))
}

const STEPS: [Upcast<ReadError>; 3] = [
    Upcast::new(version(2), end),
    Upcast::new(version(3), mark),
    Upcast::new(version(4), wrap),
];

#[test]
fn registers_only_contiguous_steps_to_the_decoder_target() {
    let missing = [Upcast::new(FIRST, end), Upcast::new(version(3), mark)];
    let repeated = [Upcast::new(FIRST, end), Upcast::new(FIRST, mark)];
    let reordered = [Upcast::new(version(2), end), Upcast::new(FIRST, mark)];
    for (steps, expected, actual) in [
        (missing, version(2), version(3)),
        (repeated, version(2), FIRST),
        (reordered, version(3), FIRST),
    ] {
        let rejected = SchemaUpcaster::new(version(4), &steps, snapshot).unwrap_err();
        assert_eq!(
            rejected,
            InvalidSchemaChain::UnexpectedSource { expected, actual }
        );
    }

    for target in [version(4), version(6)] {
        let rejected = SchemaUpcaster::new(target, &STEPS, snapshot).unwrap_err();
        assert_eq!(
            rejected,
            InvalidSchemaChain::WrongTarget {
                current: target,
                actual: version(5)
            }
        );
    }

    let max = version(u32::MAX);
    let overflow_first = [Upcast::new(max, wrap)];
    let overflow_last = [
        Upcast::new(version(u32::MAX - 1), mark),
        Upcast::new(max, wrap),
    ];
    for steps in [&overflow_first[..], &overflow_last[..]] {
        let rejected = SchemaUpcaster::new(max, steps, snapshot).unwrap_err();
        assert_eq!(rejected, InvalidSchemaChain::VersionExhausted { from: max });
    }
}

#[test]
fn the_maximum_version_is_readable_without_a_successor() {
    let max = version(u32::MAX);
    let empty = SchemaUpcaster::new(max, &[], snapshot).unwrap();
    assert_eq!(empty.oldest(), max);
    assert_eq!(empty.current(), max);
    assert_eq!(max.get(), u32::MAX);
    let hydrated = empty.hydrate(StoredRecord::new(u32::MAX, b"current"));
    assert_eq!(
        hydrated,
        HydrationCompatibility::Current(Snapshot(b"current".to_vec()))
    );

    let penultimate = version(u32::MAX - 1);
    let steps = [Upcast::new(penultimate, wrap)];
    let chain = SchemaUpcaster::new(max, &steps, snapshot).unwrap();
    assert_eq!(chain.oldest(), penultimate);
    assert_eq!(chain.current(), max);
    let hydrated = chain.hydrate(StoredRecord::new(u32::MAX - 1, b"older"));
    assert_eq!(
        hydrated,
        HydrationCompatibility::Upgraded {
            from: penultimate,
            value: Snapshot(b"[older]".to_vec())
        }
    );
}

proptest! {
    #[test]
    fn hydration_applies_an_ordered_suffix_of_noncommuting_steps(payload in prop::collection::vec(b'a'..=b'z', 0..96)) {
        let current = version(5);
        let chain = SchemaUpcaster::new(current, &STEPS, snapshot).unwrap();
        let payload = payload.as_slice();
        prop_assert_eq!(chain.oldest(), version(2));
        prop_assert_eq!(chain.current(), current);
        for (tag, expected) in [
            (2, [b"[(", payload, b")+]"].concat()),
            (3, [b"[(", payload, b"+]"].concat()),
            (4, [b"[", payload, b"]"].concat()),
        ] {
            let actual = chain.hydrate(StoredRecord::new(tag, payload));
            prop_assert_eq!(
                actual,
                HydrationCompatibility::Upgraded { from: version(tag), value: Snapshot(expected) },
            );
        }
        let actual = chain.hydrate(StoredRecord::new(5, payload));
        prop_assert_eq!(actual, HydrationCompatibility::Current(Snapshot(payload.to_vec())));
    }
}

fn quarantined<Value, Error>(
    hydration: HydrationCompatibility<'_, Value, Error>,
) -> Quarantine<'_, Error> {
    let HydrationCompatibility::Incompatible(quarantine) = hydration else {
        panic!("expected the original record to be quarantined");
    };
    quarantine
}

#[test]
fn quarantine_keeps_the_original_tag_bytes_target_and_first_error() {
    let current = version(5);
    let chain = SchemaUpcaster::new(current, &STEPS, snapshot).unwrap();
    for (raw, bytes, expected) in [
        (0, &b"valid"[..], Incompatibility::InvalidVersion),
        (
            1,
            &b"valid"[..],
            Incompatibility::TooOld { oldest: version(2) },
        ),
        (6, &b"valid"[..], Incompatibility::FutureVersion),
        (u32::MAX, &b"valid"[..], Incompatibility::FutureVersion),
        (
            2,
            &b"1!?"[..],
            Incompatibility::UpcastFailed {
                from: version(2),
                source: ReadError(b"1!?".to_vec()),
            },
        ),
        (
            2,
            &b"2!?"[..],
            Incompatibility::UpcastFailed {
                from: version(3),
                source: ReadError(b"2!?)".to_vec()),
            },
        ),
        (
            2,
            &b"3!?"[..],
            Incompatibility::UpcastFailed {
                from: version(4),
                source: ReadError(b"(3!?)+".to_vec()),
            },
        ),
        (
            2,
            &b"corrupt?"[..],
            Incompatibility::DecodeFailed {
                source: ReadError(b"[(corrupt?)+]".to_vec()),
            },
        ),
        (
            5,
            &b"corrupt?"[..],
            Incompatibility::DecodeFailed {
                source: ReadError(b"corrupt?".to_vec()),
            },
        ),
    ] {
        let original = StoredRecord::new(raw, bytes);
        let quarantine = quarantined(chain.hydrate(original));
        assert_eq!(quarantine.record().version(), raw);
        assert!(ptr::eq(quarantine.record().bytes(), bytes));
        assert_eq!(quarantine.current(), current);
        assert_eq!(quarantine.reason(), &expected);
        let (record, target, cause) = quarantine.into_parts();
        assert_eq!(record, original);
        assert_eq!(target, current);
        assert_eq!(cause, expected);
        assert!(ptr::eq(record.bytes(), bytes));
    }
}

#[test]
fn hydration_checks_tags_and_stops_at_the_first_failed_codec() {
    static REFUSED: OnceLock<Vec<u8>> = OnceLock::new();
    static FIRST_INPUT: OnceLock<Vec<u8>> = OnceLock::new();
    static SECOND_INPUT: OnceLock<Vec<u8>> = OnceLock::new();
    static DECODER_INPUT: OnceLock<Vec<u8>> = OnceLock::new();

    fn first(bytes: &[u8]) -> Result<Vec<u8>, ReadError> {
        if bytes == b"fail" {
            REFUSED.set(bytes.to_vec()).expect("one refused migration");
            return Err(ReadError(bytes.to_vec()));
        }
        FIRST_INPUT
            .set(bytes.to_vec())
            .expect("one first migration");
        Ok([bytes, b"+1"].concat())
    }

    let first = Upcast::new(version(2), first);
    let second = Upcast::new(version(3), |bytes| {
        SECOND_INPUT
            .set(bytes.to_vec())
            .expect("one second migration");
        Ok([bytes, b"+2"].concat())
    });
    let steps = [first, second];
    let chain = SchemaUpcaster::new(version(4), &steps, |bytes| {
        DECODER_INPUT.set(bytes.to_vec()).expect("one final decode");
        Ok(Snapshot(bytes.to_vec()))
    })
    .unwrap();
    let calls = [&REFUSED, &FIRST_INPUT, &SECOND_INPUT, &DECODER_INPUT];
    for tag in [0, 1, 5] {
        let outcome = chain.hydrate(StoredRecord::new(tag, b"ignored"));
        assert!(matches!(outcome, HydrationCompatibility::Incompatible(_)));
    }
    let observed = calls.map(|call| call.get().map(Vec::as_slice));
    assert_eq!(observed, [None; 4]);

    let outcome = chain.hydrate(StoredRecord::new(2, b"fail"));
    let quarantine = quarantined(outcome);
    assert_eq!(
        quarantine.reason(),
        &Incompatibility::UpcastFailed {
            from: version(2),
            source: ReadError(b"fail".to_vec())
        }
    );
    let observed = calls.map(|call| call.get().map(Vec::as_slice));
    assert_eq!(observed, [Some(&b"fail"[..]), None, None, None]);

    let outcome = chain.hydrate(StoredRecord::new(2, b"start"));
    assert_eq!(
        outcome,
        HydrationCompatibility::Upgraded {
            from: version(2),
            value: Snapshot(b"start+1+2".to_vec())
        },
    );
    let observed = calls.map(|call| call.get().map(Vec::as_slice));
    assert_eq!(
        observed,
        [
            Some(&b"fail"[..]),
            Some(&b"start"[..]),
            Some(&b"start+1"[..]),
            Some(&b"start+1+2"[..])
        ]
    );
}

#[derive(Debug, PartialEq, Eq)]
enum Command {
    Increment,
}

fn upgrade_command(bytes: &[u8]) -> Result<Vec<u8>, ReadError> {
    match bytes {
        b"\x01+" => Ok(b"\x02+".to_vec()),
        _ => Err(ReadError(bytes.to_vec())),
    }
}

fn decode_command(bytes: &[u8]) -> Result<Command, ReadError> {
    match bytes {
        b"\x02+" => Ok(Command::Increment),
        _ => Err(ReadError(bytes.to_vec())),
    }
}

fn decode_event(bytes: &[u8]) -> Result<u8, ReadError> {
    match bytes {
        [b'E', count] => Ok(*count),
        _ => Err(ReadError(bytes.to_vec())),
    }
}

#[test]
fn snapshot_and_event_use_separate_chains_and_quarantine_corrupt_events() {
    let current = version(5);
    let snapshots = SchemaUpcaster::new(current, &STEPS, snapshot).unwrap();
    let events = SchemaUpcaster::new(current, &[], decode_event).unwrap();
    let record = StoredRecord::new(4, b"saved");
    let hydrated = snapshots.hydrate(record);
    assert_eq!(
        hydrated,
        HydrationCompatibility::Upgraded {
            from: version(4),
            value: Snapshot(b"[saved]".to_vec())
        }
    );
    let event = events.hydrate(StoredRecord::new(5, b"E\x07"));
    assert_eq!(event, HydrationCompatibility::Current(7));
    let corrupt = quarantined(events.hydrate(StoredRecord::new(5, b"saved")));
    assert_eq!(
        corrupt.reason(),
        &Incompatibility::DecodeFailed {
            source: ReadError(b"saved".to_vec())
        }
    );
    let obsolete = quarantined(events.hydrate(record));
    assert_eq!(
        obsolete.reason(),
        &Incompatibility::TooOld { oldest: current }
    );
}

#[test]
fn replay_checks_original_bytes_even_when_decoding_gives_the_same_command() {
    let scope = StreamScope::new("test", "counter", b"one");
    let generation = CommandGeneration::new(NonZeroU64::MIN);
    let key = DeduplicationKey::new(scope, CommandId::new(generation, NonZeroU128::MIN));
    let window = DeduplicationWindow::new(scope, generation, None).unwrap();
    let original = b"\x01+";
    let revised = b"\x02+";
    let result: CommandResult<u8, ()> = CommandResult::Committed {
        reply: 5,
        receipt: CommitReceipt::new(StreamVersion::new(5), CommitPosition::new(10)),
    };
    let record = DeduplicationRecord::new(key, original, &result).unwrap();
    let duplicate = window.classify(&key, original, DeduplicationLookup::Recorded(record));
    let DeduplicationVerdict::Stopped(DeduplicationStop::DuplicateRecorded(returned)) = duplicate
    else {
        panic!("the exact original must return the recorded answer");
    };
    assert!(ptr::eq(returned, &raw const result));
    let record = DeduplicationRecord::new(key, original, &result).unwrap();
    let conflict = window.classify(&key, revised, DeduplicationLookup::Recorded(record));
    assert!(matches!(
        conflict,
        DeduplicationVerdict::Stopped(DeduplicationStop::ConflictingPayload)
    ));

    let steps = [Upcast::new(FIRST, upgrade_command)];
    let commands = SchemaUpcaster::new(version(2), &steps, decode_command).unwrap();
    let old = commands.hydrate(StoredRecord::new(1, original));
    assert_eq!(
        old,
        HydrationCompatibility::Upgraded {
            from: FIRST,
            value: Command::Increment
        }
    );
    let current = commands.hydrate(StoredRecord::new(2, revised));
    assert_eq!(current, HydrationCompatibility::Current(Command::Increment));
}

#[test]
fn borrowed_schema_contracts_preserve_send_sync_and_unpin() {
    fn traits<Contract: Send + Sync + Unpin>() {}
    traits::<SchemaVersion>();
    traits::<StoredRecord<'_>>();
    traits::<Upcast<ReadError>>();
    traits::<SchemaUpcaster<'_, Snapshot, ReadError>>();
    traits::<HydrationCompatibility<'_, Snapshot, ReadError>>();
    traits::<Quarantine<'_, ReadError>>();
}
