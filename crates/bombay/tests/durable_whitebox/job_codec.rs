//! Whitebox tests of the stored job row codec.

use core::num::{NonZeroU32, NonZeroU64, NonZeroU128};
use core::time::Duration;

use mnesis_store::bytes::Bytes;

use super::{
    JobRowError, StoredJob, StoredPayload, VersionedError, decode_job, decode_owner, encode_job,
    encode_owner, encode_versioned,
};
use crate::domain::durable::{
    ClaimToken, DiscardReason, EventOrigin, IdempotencyKey, JobId, JobOrigin, JobPeriod, JobPhase,
    JobRow, JobRowFields, JobSchedule, MissedTicks, Occurrence, PersistentTimestamp, PriorAttempt,
    RetryPolicy, RowOrigin, UniqueKey, UniquePolicy,
};

fn at(millis: u64) -> PersistentTimestamp {
    PersistentTimestamp::from_unix_millis(millis)
}

fn fields() -> JobRowFields {
    JobRowFields {
        origin: JobOrigin::Event(EventOrigin::new([0, 255].as_slice(), NonZeroU64::MAX, 7)),
        schedule: JobSchedule::Now,
        retry: RetryPolicy::standard(),
        unique: UniquePolicy::Independent,
        phase: JobPhase::Scheduled,
        occurrence: Occurrence::Single,
        due: at(1),
        attention: at(2),
        attempt: 3,
        deferrals: 4,
        backlog_runs: 5,
        prior: PriorAttempt::Unresolved,
    }
}

fn stored(fields: JobRowFields, payload: Option<Vec<u8>>) -> StoredJob {
    StoredJob {
        row: JobRow::restore(fields).expect("consistent fields"),
        payload: payload.map(|bytes| StoredPayload {
            schema: NonZeroU32::MAX,
            bytes: Bytes::from(bytes),
        }),
    }
}

fn assert_round_trip(job: &StoredJob) {
    let bytes = encode_job(job).expect("encodes");
    assert_eq!(&decode_job(&bytes).expect("decodes"), job);
}

#[test]
fn a_row_round_trips_in_every_phase() {
    let running = JobPhase::Running {
        claim: ClaimToken::new(NonZeroU128::MAX),
        lease_end: at(2),
    };
    for phase in [
        JobPhase::Scheduled,
        running,
        JobPhase::Done,
        JobPhase::Discarded(DiscardReason::Rejected(Box::from("reason"))),
        JobPhase::Discarded(DiscardReason::AttemptsExhausted),
        JobPhase::Discarded(DiscardReason::Undecodable),
        JobPhase::Discarded(DiscardReason::ScheduleOverflow),
    ] {
        assert_round_trip(&stored(JobRowFields { phase, ..fields() }, None));
    }
}

#[test]
fn a_row_round_trips_with_every_origin_schedule_and_payload_size() {
    for origin in [
        JobOrigin::StateRow(RowOrigin::new(
            b"table".as_slice(),
            b"key".as_slice(),
            NonZeroU64::MIN,
            u32::MAX,
        )),
        JobOrigin::Caller(IdempotencyKey::from_random([9; 16])),
    ] {
        assert_round_trip(&stored(
            JobRowFields {
                origin,
                schedule: JobSchedule::At(at(u64::MAX)),
                ..fields()
            },
            Some(Vec::new()),
        ));
    }
    for missed in [
        MissedTicks::Skip,
        MissedTicks::Replay {
            limit: NonZeroU32::MAX,
        },
    ] {
        assert_round_trip(&stored(
            JobRowFields {
                schedule: JobSchedule::Every {
                    first: at(0),
                    period: JobPeriod::from_millis(NonZeroU64::MIN),
                    missed,
                },
                occurrence: Occurrence::Repeat(NonZeroU64::MAX),
                unique: UniquePolicy::OnePerKey(
                    UniqueKey::new([1; 512].as_slice()).expect("longest key"),
                ),
                retry: RetryPolicy::new(
                    Duration::from_nanos(1),
                    Duration::MAX,
                    1.0,
                    NonZeroU32::MIN,
                )
                .expect("valid policy"),
                ..fields()
            },
            Some(vec![200; 10_000]),
        ));
    }
}

#[test]
fn a_payload_takes_one_byte_per_byte() {
    let empty = encode_job(&stored(fields(), Some(Vec::new()))).expect("encodes");
    let full = encode_job(&stored(fields(), Some(vec![255; 1_000]))).expect("encodes");
    assert_eq!(full.len() - empty.len(), 1_002);
}

#[test]
fn another_row_format_is_refused_by_its_version() {
    let newer = NonZeroU32::MIN.saturating_add(1);
    let bytes = encode_versioned(newer, "a later body").expect("encodes");
    assert!(matches!(
        decode_job(&bytes),
        Err(JobRowError::Format(VersionedError::OtherVersion { stored })) if stored == newer
    ));
    assert!(matches!(
        decode_owner(&bytes),
        Err(JobRowError::Format(VersionedError::OtherVersion { stored })) if stored == newer
    ));
}

#[test]
fn an_owner_round_trips() {
    let owner = JobId::from_bytes([171; 32]);
    let bytes = encode_owner(&owner).expect("encodes");
    assert_eq!(decode_owner(&bytes).expect("decodes"), owner);
}
