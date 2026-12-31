//! Length-framed SHA-256 identities of jobs, their unique keys and saga reactions.

use sha2::{Digest, Sha256};

use crate::ports::job::{JobId, JobOrigin, JobQueueName, UniqueKey};

const EVENT_ORIGIN: u8 = 1;
const ROW_ORIGIN: u8 = 2;
const CALLER_ORIGIN: u8 = 3;

/// Feed `component` prefixed by its length, so that no two component lists collide.
pub(in crate::durable) fn update_framed(digest: &mut Sha256, component: &[u8]) {
    digest.update((component.len() as u64).to_be_bytes());
    digest.update(component);
}

/// The identity of the job `origin` creates in `queue`.
pub(super) fn job_id(queue: &JobQueueName, origin: &JobOrigin) -> JobId {
    let tag = match origin {
        JobOrigin::Event(_) => EVENT_ORIGIN,
        JobOrigin::StateRow(_) => ROW_ORIGIN,
        JobOrigin::Caller(_) => CALLER_ORIGIN,
    };
    let mut digest = Sha256::new();
    digest.update([tag]);
    update_framed(&mut digest, queue.as_str().as_bytes());
    match origin {
        JobOrigin::Event(event) => {
            update_framed(&mut digest, event.stream());
            digest.update(event.version().get().to_be_bytes());
            digest.update(event.index().to_be_bytes());
        }
        JobOrigin::StateRow(row) => {
            update_framed(&mut digest, row.table());
            update_framed(&mut digest, row.key());
            digest.update(row.revision().get().to_be_bytes());
            digest.update(row.index().to_be_bytes());
        }
        JobOrigin::Caller(key) => update_framed(&mut digest, key.as_bytes()),
    }
    JobId::from_bytes(digest.finalize().into())
}

/// The fixed-size name of a unique key in a queue's table.
pub(super) fn unique_digest(key: &UniqueKey) -> [u8; 32] {
    Sha256::digest(key.as_bytes()).into()
}

#[cfg(test)]
mod tests {
    use core::num::NonZeroU64;
    use std::collections::BTreeSet;

    use super::job_id;
    use crate::ports::job::{EventOrigin, IdempotencyKey, JobOrigin, JobQueueName, RowOrigin};

    #[test]
    fn job_id_distinguishes_every_origin_component() {
        let queue = |name: &str| JobQueueName::new(name).expect("valid queue name");
        let one = NonZeroU64::MIN;
        let two = NonZeroU64::new(2).expect("two is nonzero");
        let event = |stream: &[u8], version, index| {
            JobOrigin::Event(EventOrigin::new(stream, version, index))
        };
        let row = |table: &[u8], key: &[u8], revision, index| {
            JobOrigin::StateRow(RowOrigin::new(table, key, revision, index))
        };
        let caller = |key: &[u8]| {
            JobOrigin::Caller(IdempotencyKey::new(key).expect("valid idempotency key"))
        };
        let ids = [
            job_id(&queue("a"), &event(b"s", one, 0)),
            job_id(&queue("b"), &event(b"s", one, 0)),
            job_id(&queue("a"), &event(b"t", one, 0)),
            job_id(&queue("a"), &event(b"s", two, 0)),
            job_id(&queue("a"), &event(b"s", one, 1)),
            job_id(&queue("a"), &row(b"ab", b"c", one, 0)),
            job_id(&queue("b"), &row(b"ab", b"c", one, 0)),
            job_id(&queue("a"), &row(b"a", b"bc", one, 0)),
            job_id(&queue("a"), &row(b"ab", b"c", two, 0)),
            job_id(&queue("a"), &row(b"ab", b"c", one, 1)),
            job_id(&queue("a"), &caller(b"k")),
            job_id(&queue("b"), &caller(b"k")),
            job_id(&queue("a"), &caller(b"l")),
        ];
        assert_eq!(ids.iter().collect::<BTreeSet<_>>().len(), ids.len());
    }
}
