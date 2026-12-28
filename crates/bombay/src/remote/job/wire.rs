//! Job route-key validation and versioned JSON wire framing for Layer 3 Zenoh delivery.

use core::num::{NonZeroU32, NonZeroU64};

use serde::{Deserialize, Serialize};

use super::super::key::{self, QueryKey};
use super::JobDeliveryOutcome;
use crate::domain::auth::validate_concrete_segments;
use crate::ports::identity::{DeploymentId, IdentityNameError, NodeAid, ProtocolName};
use crate::ports::job::{
    EventOrigin, IdempotencyKey, JobAttempt, JobDelivery, JobId, JobOrigin, JobOutcome,
    JobQueueName, Occurrence, PriorAttempt, RowOrigin,
};

/// Wire schema version advertised and required for Layer 3 Zenoh job delivery (`DISC-03`).
///
/// Version 1 named a delivery token, an attempt fence and a recipient stream.
/// Version 2 names the job's queue, origin and occurrence.
pub const JOB_WIRE_SCHEMA_VERSION: NonZeroU64 =
    NonZeroU64::new(2).expect("the job frame succeeds the version 1 frame");

const JOB_KEY_PREFIX: &str = "bombay/v1";
const JOB_PROTOCOL_PREFIX: &str = "job/";

pub(in super::super) const JOB_DELIVER_OPERATION: &str = "deliver";

/// Pure route-syntax refusal for a job queue's protocol name or Zenoh route key.
#[derive(Debug, thiserror::Error)]
pub enum JobRouteError {
    /// The queue's name is `.` or `..`, which no concrete route segment may be.
    #[error("job queue `{queue}` is not a concrete route segment")]
    InvalidQueue {
        /// The refused queue.
        queue: JobQueueName,
    },
    /// The derived route key was refused by wire key validation.
    #[error("job route key was refused")]
    Key(#[source] key::Error),
    /// The derived protocol, actor, or operation name failed identity name validation.
    #[error("job identity name `{field}` is invalid: {cause:?}")]
    Name {
        /// Which identity name field failed validation.
        field: &'static str,
        /// The underlying identity name refusal.
        cause: IdentityNameError,
    },
}

fn concrete_queue(queue: &JobQueueName) -> Result<&str, JobRouteError> {
    let name = queue.as_str();
    if validate_concrete_segments(name, JobQueueName::MAX_LEN).is_err() {
        return Err(JobRouteError::InvalidQueue {
            queue: queue.clone(),
        });
    }
    Ok(name)
}

/// Build the validated [`ProtocolName`] (`job/<queue>`) for a job queue.
///
/// # Errors
/// Returns [`JobRouteError::InvalidQueue`] when the queue's name is not a concrete segment, or
/// [`JobRouteError::Name`] if identity name validation fails.
pub fn job_protocol_name(queue: &JobQueueName) -> Result<ProtocolName, JobRouteError> {
    let name = concrete_queue(queue)?;
    ProtocolName::try_from(format!("{JOB_PROTOCOL_PREFIX}{name}").into_boxed_str()).map_err(
        |cause| JobRouteError::Name {
            field: "protocol",
            cause,
        },
    )
}

/// Whether `protocol` names a well-formed job route (`job/<queue>` with a valid queue name).
pub(crate) fn is_job_protocol(protocol: &ProtocolName) -> bool {
    protocol
        .as_str()
        .strip_prefix(JOB_PROTOCOL_PREFIX)
        .and_then(|name| JobQueueName::new(name).ok())
        .is_some_and(|queue| concrete_queue(&queue).is_ok())
}

/// Build the validated concrete Zenoh route key `bombay/v1/<deployment>/<node>/job/<queue>`.
///
/// # Errors
/// Returns [`JobRouteError::InvalidQueue`] when the queue's name is not a concrete segment, or
/// [`JobRouteError::Key`] if wire key validation refuses the key.
pub fn job_key(
    deployment: &DeploymentId,
    node: &NodeAid,
    queue: &JobQueueName,
) -> Result<QueryKey, JobRouteError> {
    let name = concrete_queue(queue)?;
    QueryKey::try_from(format!(
        "{JOB_KEY_PREFIX}/{}/{}/{JOB_PROTOCOL_PREFIX}{name}",
        deployment.as_str(),
        node.to_qb64()
    ))
    .map_err(JobRouteError::Key)
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum WireJobRequestKind {
    #[serde(rename = "bombay.remote.job.deliver.v2")]
    DeliverV2,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum WireJobReplyKind {
    #[serde(rename = "bombay.remote.job.reply.v2")]
    ReplyV2,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum WireJobOrigin {
    Event {
        stream: Box<[u8]>,
        version: NonZeroU64,
        index: u32,
    },
    StateRow {
        table: Box<[u8]>,
        key: Box<[u8]>,
        revision: NonZeroU64,
        index: u32,
    },
    Caller {
        key: Box<[u8]>,
    },
}

impl From<&JobOrigin> for WireJobOrigin {
    fn from(origin: &JobOrigin) -> Self {
        match origin {
            JobOrigin::Event(event) => Self::Event {
                stream: event.stream().into(),
                version: event.version(),
                index: event.index(),
            },
            JobOrigin::StateRow(row) => Self::StateRow {
                table: row.table().into(),
                key: row.key().into(),
                revision: row.revision(),
                index: row.index(),
            },
            JobOrigin::Caller(key) => Self::Caller {
                key: key.as_bytes().into(),
            },
        }
    }
}

impl WireJobOrigin {
    fn into_origin(self) -> Option<JobOrigin> {
        match self {
            Self::Event {
                stream,
                version,
                index,
            } => Some(JobOrigin::Event(EventOrigin::new(stream, version, index))),
            Self::StateRow {
                table,
                key,
                revision,
                index,
            } => Some(JobOrigin::StateRow(RowOrigin::new(
                table, key, revision, index,
            ))),
            Self::Caller { key } => IdempotencyKey::new(key).ok().map(JobOrigin::Caller),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum WireOccurrence {
    Single,
    Repeat(NonZeroU64),
}

impl From<Occurrence> for WireOccurrence {
    fn from(occurrence: Occurrence) -> Self {
        match occurrence {
            Occurrence::Single => Self::Single,
            Occurrence::Repeat(run) => Self::Repeat(run),
        }
    }
}

impl From<WireOccurrence> for Occurrence {
    fn from(wire: WireOccurrence) -> Self {
        match wire {
            WireOccurrence::Single => Self::Single,
            WireOccurrence::Repeat(run) => Self::Repeat(run),
        }
    }
}

/// Which execution of which job a frame concerns.
///
/// A reply repeats it, so an answer to an earlier attempt of the same job is
/// never taken for an answer to this one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in super::super) struct WireJobRun {
    pub(super) id: [u8; 32],
    pub(super) occurrence: WireOccurrence,
    pub(super) attempt: NonZeroU32,
}

impl WireJobRun {
    pub(in super::super) fn of<Payload>(attempt: &JobAttempt<Payload>) -> Self {
        let delivery = attempt.delivery();
        Self {
            id: *delivery.id().as_bytes(),
            occurrence: WireOccurrence::from(delivery.occurrence()),
            attempt: attempt.attempt(),
        }
    }
}

// Intentionally omits `#[derive(Debug)]` so raw `payload` and origin bytes cannot leak to logs (`OBS-05`).
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in super::super) struct WireJobRequest {
    pub(super) version: NonZeroU64,
    pub(super) kind: WireJobRequestKind,
    pub(super) queue: Box<str>,
    pub(super) origin: WireJobOrigin,
    pub(super) run: WireJobRun,
    pub(super) payload: Box<[u8]>,
}

/// One received job whose names and keys all passed their own validation.
pub(in super::super) struct ReceivedJob {
    pub(super) delivery: JobDelivery,
    pub(super) attempt: NonZeroU32,
}

impl ReceivedJob {
    pub(super) fn run(&self) -> WireJobRun {
        WireJobRun {
            id: *self.delivery.id().as_bytes(),
            occurrence: WireOccurrence::from(self.delivery.occurrence()),
            attempt: self.attempt,
        }
    }
}

impl WireJobRequest {
    pub(in super::super) fn from_attempt<Payload>(attempt: &JobAttempt<Payload>) -> Self {
        let delivery = attempt.delivery();
        Self {
            version: JOB_WIRE_SCHEMA_VERSION,
            kind: WireJobRequestKind::DeliverV2,
            queue: delivery.queue().as_str().into(),
            origin: WireJobOrigin::from(delivery.origin()),
            run: WireJobRun::of(attempt),
            payload: delivery.payload().into(),
        }
    }

    pub(in super::super) fn into_validated(self) -> Option<ReceivedJob> {
        if self.version != JOB_WIRE_SCHEMA_VERSION || self.kind != WireJobRequestKind::DeliverV2 {
            return None;
        }
        Some(ReceivedJob {
            delivery: JobDelivery::received(
                JobQueueName::new(self.queue).ok()?,
                self.origin.into_origin()?,
                JobId::from_bytes(self.run.id),
                Occurrence::from(self.run.occurrence),
                self.payload,
            ),
            attempt: self.run.attempt,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(in super::super) enum WireJobReplyOutcome {
    Committed,
    Recorded,
    TransportAccepted,
    Rejected,
    Uncertain,
}

impl From<JobDeliveryOutcome> for WireJobReplyOutcome {
    fn from(outcome: JobDeliveryOutcome) -> Self {
        match outcome {
            JobDeliveryOutcome::Committed => Self::Committed,
            JobDeliveryOutcome::Recorded => Self::Recorded,
            JobDeliveryOutcome::TransportAccepted => Self::TransportAccepted,
            JobDeliveryOutcome::Rejected => Self::Rejected,
            JobDeliveryOutcome::Uncertain => Self::Uncertain,
        }
    }
}

impl WireJobReplyOutcome {
    /// Whether the recipient says what it did with the job.
    pub(in super::super) const fn resolution(self) -> PriorAttempt {
        match self {
            Self::Committed | Self::Recorded | Self::Rejected => PriorAttempt::Resolved,
            Self::TransportAccepted | Self::Uncertain => PriorAttempt::Unresolved,
        }
    }
}

impl From<WireJobReplyOutcome> for JobOutcome {
    fn from(outcome: WireJobReplyOutcome) -> Self {
        match outcome {
            WireJobReplyOutcome::Committed | WireJobReplyOutcome::Recorded => Self::Done,
            // Only a durable commit at the recipient finishes the job: an accepted
            // frame that is lost there would otherwise never be sent again.
            WireJobReplyOutcome::TransportAccepted
            | WireJobReplyOutcome::Rejected
            | WireJobReplyOutcome::Uncertain => Self::Retry,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in super::super) struct WireJobReply {
    pub(super) version: NonZeroU64,
    pub(super) kind: WireJobReplyKind,
    pub(super) run: WireJobRun,
    pub(in super::super) outcome: WireJobReplyOutcome,
}

impl WireJobReply {
    pub(in super::super) fn new(run: WireJobRun, outcome: JobDeliveryOutcome) -> Self {
        Self {
            version: JOB_WIRE_SCHEMA_VERSION,
            kind: WireJobReplyKind::ReplyV2,
            run,
            outcome: WireJobReplyOutcome::from(outcome),
        }
    }

    pub(in super::super) fn answers(&self, run: &WireJobRun) -> bool {
        self.version == JOB_WIRE_SCHEMA_VERSION
            && self.kind == WireJobReplyKind::ReplyV2
            && &self.run == run
    }
}
