//! A due row the runner cannot read stops it as a storage fault. It is never skipped.

use core::num::{NonZeroU32, NonZeroU64};
use std::collections::BTreeSet;

use mnesis_store::StreamKey;
use mnesis_store::bytes::Bytes;
use mnesis_store::table::{ExpiryTick, TableEntry, TableKey};

use super::super::change_plan::PlanStop;
use super::super::codec::{JobRowError, StoredJob, VersionedError, encode_job, encode_versioned};
use super::super::digest::{job_id, unique_digest};
use super::super::keys::job_key;
use super::super::receipt::{JobReceiptKey, command_id, key as receipt_key};
use super::read_due_row;
use crate::domain::durable::{
    EventOrigin, JobId, JobOrigin, JobQueueName, JobRow, JobSchedule, Occurrence,
    PersistentTimestamp, RetryPolicy, UniqueKey, UniquePolicy,
};
use crate::durable::follow::Setback;
use crate::durable::projection::worker::FailureOrigin;
use crate::ports::job::JobDelivery;

const JOB: JobId = JobId::from_bytes([7; 32]);

fn scheduled() -> StoredJob {
    StoredJob {
        row: JobRow::scheduled(
            JobOrigin::Event(EventOrigin::new(b"stream".as_slice(), NonZeroU64::MIN, 0)),
            JobSchedule::Now,
            RetryPolicy::standard(),
            UniquePolicy::Independent,
            PersistentTimestamp::from_unix_millis(1),
        ),
        payload: None,
    }
}

fn due(key: TableKey, value: Bytes) -> TableEntry {
    TableEntry {
        key,
        revision: NonZeroU64::MIN,
        expires_at: Some(ExpiryTick::from_raw(1)),
        value,
    }
}

fn origin_of(entry: &TableEntry) -> FailureOrigin {
    read_due_row(entry)
        .expect_err("the row cannot be read")
        .origin
}

#[test]
fn a_readable_due_row_yields_its_job() {
    let stored = scheduled();
    let entry = due(job_key(&JOB), encode_job(&stored).expect("encodes"));
    assert_eq!(read_due_row(&entry).expect("readable"), (JOB, stored));
}

#[test]
fn malformed_row_bytes_are_a_storage_fault() {
    let entry = due(job_key(&JOB), Bytes::from_static(&[0xff, 0x00, 0x13]));
    assert_eq!(origin_of(&entry), FailureOrigin::Store);
}

#[test]
fn an_empty_row_is_a_storage_fault() {
    let entry = due(job_key(&JOB), Bytes::new());
    assert_eq!(origin_of(&entry), FailureOrigin::Store);
}

#[test]
fn a_row_of_another_format_is_a_storage_fault() {
    let newer = NonZeroU32::MIN.saturating_add(1);
    let bytes = encode_versioned(newer, "a later body").expect("encodes");
    let entry = due(job_key(&JOB), bytes);
    assert_eq!(origin_of(&entry), FailureOrigin::Store);
}

#[test]
fn a_due_row_under_a_key_that_names_no_job_is_a_storage_fault() {
    let value = encode_job(&scheduled()).expect("encodes");
    for key in [b"u/".as_slice(), b"j/short".as_slice(), b"x".as_slice()] {
        let entry = due(
            TableKey::try_from_slice(key).expect("valid key"),
            value.clone(),
        );
        assert_eq!(origin_of(&entry), FailureOrigin::Store);
    }
}

#[test]
fn a_planned_row_that_cannot_be_read_is_a_storage_fault() {
    let unreadable = JobRowError::Format(VersionedError::OtherVersion {
        stored: NonZeroU32::MAX,
    });
    let Setback::Failed(failure) = Setback::from(PlanStop::Row(unreadable)) else {
        panic!("an unreadable row is not retried");
    };
    assert_eq!(failure.origin, FailureOrigin::Store);
}

#[test]
fn unique_digest_is_deterministic_non_constant_and_distinct_per_key() {
    let key_a = UniqueKey::new(*b"alpha").expect("valid unique key");
    let key_b = UniqueKey::new(*b"beta").expect("valid unique key");
    let digest_a = unique_digest(&key_a);
    let digest_b = unique_digest(&key_b);
    assert_ne!(digest_a, [0; 32]);
    assert_ne!(digest_a, [1; 32]);
    assert_ne!(digest_b, [0; 32]);
    assert_ne!(digest_b, [1; 32]);
    assert_ne!(digest_a, digest_b);
    assert_eq!(digest_a, unique_digest(&key_a));
}

#[test]
fn receipt_command_id_reserves_bit_and_preserves_upper_bits() {
    let queue_a = JobQueueName::new("alpha").expect("valid queue name");
    let origin = JobOrigin::Event(EventOrigin::new(b"orders".as_slice(), NonZeroU64::MIN, 0));
    let derived_id = job_id(&queue_a, &origin);
    let delivery = JobDelivery::issued(
        queue_a.clone(),
        origin,
        derived_id,
        Occurrence::Single,
        b"payload".as_slice(),
    );
    let from_delivery = JobReceiptKey::of(&delivery);
    assert_eq!(
        from_delivery,
        JobReceiptKey {
            queue: queue_a.clone(),
            id: derived_id,
            occurrence: Occurrence::Single,
        }
    );

    let mut sample_ids = Vec::new();
    for byte in 0_u8..8_u8 {
        let run = JobReceiptKey {
            queue: queue_a.clone(),
            id: JobId::from_bytes([byte; 32]),
            occurrence: Occurrence::Single,
        };
        let cid = command_id(&run);
        assert_ne!(cid, [0; 32]);
        assert_ne!(cid, [1; 32]);
        assert_eq!(&cid[0..8], &[0; 8]);
        assert_eq!(&cid[8..16], &1_u64.to_be_bytes());
        assert_eq!(cid[31] & 1, 1);
        sample_ids.push(cid);
    }
    assert!(
        sample_ids.iter().any(|cid| cid[31] > 1),
        "command_id must OR the reserved bit without masking upper bits"
    );
}

#[test]
fn receipt_key_and_command_id_separate_queues_jobs_occurrences_streams_and_payloads() {
    let alpha_queue = JobQueueName::new("alpha").expect("valid queue name");
    let beta_queue = JobQueueName::new("beta").expect("valid queue name");
    let two = NonZeroU64::new(2).expect("two is nonzero");
    let distinct_runs = [
        JobReceiptKey {
            queue: alpha_queue.clone(),
            id: JOB,
            occurrence: Occurrence::Single,
        },
        JobReceiptKey {
            queue: beta_queue,
            id: JOB,
            occurrence: Occurrence::Single,
        },
        JobReceiptKey {
            queue: alpha_queue.clone(),
            id: JobId::from_bytes([8; 32]),
            occurrence: Occurrence::Single,
        },
        JobReceiptKey {
            queue: alpha_queue.clone(),
            id: JOB,
            occurrence: Occurrence::Repeat(NonZeroU64::MIN),
        },
        JobReceiptKey {
            queue: alpha_queue,
            id: JOB,
            occurrence: Occurrence::Repeat(two),
        },
    ];
    let distinct_cids: BTreeSet<[u8; 32]> = distinct_runs.iter().map(command_id).collect();
    assert_eq!(distinct_cids.len(), distinct_runs.len());

    let primary_stream = StreamKey::from_slice(b"stream-a");
    let secondary_stream = StreamKey::from_slice(b"stream-b");
    let k1 = receipt_key(&primary_stream, &distinct_runs[0], b"p1");
    let k2 = receipt_key(&secondary_stream, &distinct_runs[0], b"p1");
    let k3 = receipt_key(&primary_stream, &distinct_runs[1], b"p1");
    let k4 = receipt_key(&primary_stream, &distinct_runs[0], b"p2");
    assert_eq!(k1.id, command_id(&distinct_runs[0]));
    assert_eq!(k2.id, k1.id);
    assert_ne!(k1.fingerprint, k2.fingerprint);
    assert_ne!(k1.id, k3.id);
    assert_ne!(k1.fingerprint, k3.fingerprint);
    assert_ne!(k1.fingerprint, k4.fingerprint);
}
