//! The receipt identity under which a recipient applies one run of a job at most once.

use mnesis_store::StreamKey;
use mnesis_store::inbox::CommandKey;
use sha2::{Digest, Sha256};

use super::super::mnesis_port::FIRST_GENERATION;
use super::digest::update_framed;
use crate::ports::job::{JobDelivery, JobId, JobQueueName, Occurrence};

const DELIVERY_ID_DOMAIN: &[u8] = b"bombay/durable/job-delivery-id/v1\0";
const DELIVERY_DOMAIN: &[u8] = b"bombay/durable/job-delivery/v1\0";
/// The discriminator bit no ordinary command carries. It is also what keeps the
/// discriminator from being zero.
const RESERVED_BIT: u8 = 1;

/// One run of one job of one queue.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct JobReceiptKey {
    pub(in crate::durable) queue: JobQueueName,
    pub(in crate::durable) id: JobId,
    pub(in crate::durable) occurrence: Occurrence,
}

impl JobReceiptKey {
    pub(in crate::durable) fn of(delivery: &JobDelivery) -> Self {
        Self {
            queue: delivery.queue().clone(),
            id: *delivery.id(),
            occurrence: delivery.occurrence(),
        }
    }
}

/// The command ID of `run`: the layout of an ordinary command ID, in the
/// discriminator namespace reserved for jobs.
pub(in crate::durable) fn command_id(run: &JobReceiptKey) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(DELIVERY_ID_DOMAIN);
    update_framed(&mut digest, run.queue.as_str().as_bytes());
    digest.update(run.id.as_bytes());
    match run.occurrence {
        Occurrence::Single => digest.update([0]),
        Occurrence::Repeat(number) => {
            digest.update([1]);
            digest.update(number.get().to_be_bytes());
        }
    }
    let derived: [u8; 32] = digest.finalize().into();
    let mut id = [0; 32];
    id[8..16].copy_from_slice(&FIRST_GENERATION.get().get().to_be_bytes());
    id[16..].copy_from_slice(&derived[..16]);
    id[31] |= RESERVED_BIT;
    id
}

pub(in crate::durable) fn key(
    stream: &StreamKey,
    run: &JobReceiptKey,
    payload: &[u8],
) -> CommandKey {
    let id = command_id(run);
    let mut digest = Sha256::new();
    digest.update(DELIVERY_DOMAIN);
    update_framed(&mut digest, stream.as_bytes());
    digest.update(id);
    digest.update(payload);
    CommandKey {
        id,
        fingerprint: digest.finalize().into(),
    }
}
