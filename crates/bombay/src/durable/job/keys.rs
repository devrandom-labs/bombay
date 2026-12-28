//! Where a queue keeps its table and its intake checkpoint.

use mnesis_store::StreamKey;
use mnesis_store::table::TableKey;

use super::super::mnesis_port::Streams;
use super::super::projection::{CheckpointId, push_framed, store_scoped_key_with_namespace};
use super::super::state_table::{InvalidStateTableKey, unprojected_table_key};
use super::InvalidJobQueue;
use super::digest::unique_digest;
use crate::ports::identity::ProtocolName;
use crate::ports::job::{JobId, JobQueueName, JobQueueSchema, UniqueKey};

const INTAKE_CHECKPOINT_PREFIX: &[u8] = b"bombay/durable/job-intake/v1\0";
const JOB_ROWS: &[u8] = b"j/";
const UNIQUE_ROWS: &[u8] = b"u/";

/// The durable names of one queue, derived from its own name and the store's scope alone.
///
/// Every process that hosts the queue must derive the same names, whatever fallback family its
/// own store configuration has, so a shared store's scope is taken under the queue's name.
#[derive(Clone, Debug)]
pub(crate) struct JobQueueKeys {
    pub(crate) name: JobQueueName,
    pub(crate) checkpoint: CheckpointId,
    pub(crate) table: StreamKey,
}

impl JobQueueKeys {
    /// The durable names of queue `Q` in a store addressed by `streams`.
    pub(crate) fn of_schema<Q: JobQueueSchema, Authority>(
        streams: &Streams<Authority>,
    ) -> Result<Self, InvalidJobQueue> {
        let name = JobQueueName::new(Q::NAME).map_err(|cause| InvalidJobQueue::Name {
            raw: Q::NAME,
            cause,
        })?;
        Self::of(&name, streams)
    }

    pub(crate) fn of<Authority>(
        queue: &JobQueueName,
        streams: &Streams<Authority>,
    ) -> Result<Self, InvalidJobQueue> {
        let name = ProtocolName::try_from(Box::<str>::from(queue.as_str()))
            .map_err(InvalidJobQueue::Identity)?;
        let scope = match streams {
            Streams::Dedicated => None,
            Streams::Shared { namespace, .. } => Some(namespace.with_family(name.clone())),
        };
        let table = unprojected_table_key(&name, streams, scope.as_ref())?;
        let mut checkpoint =
            store_scoped_key_with_namespace(INTAKE_CHECKPOINT_PREFIX, streams, scope.as_ref());
        push_framed(&mut checkpoint, queue.as_str().as_bytes());
        Ok(Self {
            name: queue.clone(),
            checkpoint: CheckpointId::new(&name, checkpoint),
            table,
        })
    }
}

impl From<InvalidStateTableKey> for InvalidJobQueue {
    fn from(cause: InvalidStateTableKey) -> Self {
        match cause {
            InvalidStateTableKey::Name { reason, .. } => Self::Identity(reason),
            InvalidStateTableKey::TooLong { actual } => Self::TableKeyTooLong { actual },
        }
    }
}

fn row_key(family: &[u8], digest: &[u8; 32]) -> TableKey {
    TableKey::try_from_slice(&[family, digest.as_slice()].concat())
        .expect("34 bytes fit every table key")
}

/// The key of job `id`'s own row.
pub(in crate::durable) fn job_key(id: &JobId) -> TableKey {
    row_key(JOB_ROWS, id.as_bytes())
}

/// The key of the row that names the live job owning `key`.
pub(super) fn unique_key(key: &UniqueKey) -> TableKey {
    row_key(UNIQUE_ROWS, &unique_digest(key))
}

/// The job whose row lies at `key`, or `None` for a key of another kind.
pub(super) fn job_id_of(key: &TableKey) -> Option<JobId> {
    let digest = key.as_bytes().strip_prefix(JOB_ROWS)?;
    <[u8; 32]>::try_from(digest).ok().map(JobId::from_bytes)
}
