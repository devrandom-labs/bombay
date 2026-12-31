//! The stored form of a queue's rows: `ciborium` of `(row format version, body)`.
//!
//! The row format has its own version, so a recipient that knows only a queue's name can
//! still read its rows. A payload carries the version of its queue's schema beside it.

use core::fmt;
use core::num::{NonZeroU32, NonZeroU64, NonZeroU128};
use core::time::Duration;

use mnesis_store::bytes::Bytes;
use mnesis_store::table::ExpiryTick;
use serde::de::{self, DeserializeOwned, IgnoredAny, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::super::error_cause::SharedError;
use crate::domain::durable::{
    ClaimToken, DiscardReason, EventOrigin, IdempotencyKey, InvalidJobRow, JobId, JobKeyError,
    JobOrigin, JobPeriod, JobPhase, JobRow, JobRowFields, JobSchedule, MissedTicks, Occurrence,
    PersistentTimestamp, PriorAttempt, RetryPolicy, RetryPolicyError, RowOrigin, UniqueKey,
    UniquePolicy,
};

const ROW_FORMAT: NonZeroU32 = NonZeroU32::MIN;

/// Why stored bytes are not a row of this queue.
#[derive(Debug, thiserror::Error)]
pub(in crate::durable) enum JobRowError {
    #[error("job row could not be read: {0}")]
    Format(#[from] VersionedError),
    #[error("job row holds a key that is not valid: {0}")]
    Key(#[from] JobKeyError),
    #[error("job row holds a retry policy that is not valid: {0}")]
    Retry(#[from] RetryPolicyError),
    #[error("job row fields contradict each other: {0}")]
    Fields(#[from] InvalidJobRow),
}

/// A payload exactly as stored, and the queue schema version that wrote it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct StoredPayload {
    pub(super) schema: NonZeroU32,
    pub(super) bytes: Bytes,
}

/// A `j/` row. A finished job has no payload.
#[derive(Clone, Debug, PartialEq)]
pub(in crate::durable) struct StoredJob {
    pub(in crate::durable) row: JobRow,
    pub(super) payload: Option<StoredPayload>,
}

/// Bytes written as one CBOR byte string instead of a list of numbers.
struct ByteString(Box<[u8]>);

impl From<&[u8]> for ByteString {
    fn from(bytes: &[u8]) -> Self {
        Self(Box::from(bytes))
    }
}

impl Serialize for ByteString {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0)
    }
}

impl<'de> Deserialize<'de> for ByteString {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_byte_buf(ByteStringVisitor)
    }
}

struct ByteStringVisitor;

impl Visitor<'_> for ByteStringVisitor {
    type Value = ByteString;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a byte string")
    }

    fn visit_bytes<E: de::Error>(self, bytes: &[u8]) -> Result<ByteString, E> {
        Ok(ByteString::from(bytes))
    }

    fn visit_byte_buf<E: de::Error>(self, bytes: Vec<u8>) -> Result<ByteString, E> {
        Ok(ByteString(bytes.into_boxed_slice()))
    }
}

#[derive(Deserialize, Serialize)]
struct JobBody {
    origin: OriginBody,
    schedule: ScheduleBody,
    retry: RetryBody,
    unique: Option<ByteString>,
    phase: PhaseBody,
    /// `None` for the only run of a job that does not repeat.
    occurrence: Option<NonZeroU64>,
    due: u64,
    attention: u64,
    attempt: u32,
    deferrals: u32,
    backlog_runs: u32,
    prior: PriorBody,
    payload: Option<PayloadBody>,
}

#[derive(Deserialize, Serialize)]
struct PayloadBody {
    schema: NonZeroU32,
    bytes: ByteString,
}

#[derive(Deserialize, Serialize)]
enum OriginBody {
    Event {
        stream: ByteString,
        version: NonZeroU64,
        index: u32,
    },
    StateRow {
        table: ByteString,
        key: ByteString,
        revision: NonZeroU64,
        index: u32,
    },
    Caller {
        key: ByteString,
    },
}

#[derive(Deserialize, Serialize)]
enum ScheduleBody {
    Now,
    At(u64),
    Every {
        first: u64,
        period: NonZeroU64,
        /// How many missed occurrences to replay; `None` skips them.
        replay: Option<NonZeroU32>,
    },
}

#[derive(Deserialize, Serialize)]
struct RetryBody {
    min_delay: Duration,
    max_delay: Duration,
    factor: f32,
    max_attempts: NonZeroU32,
}

#[derive(Deserialize, Serialize)]
enum PhaseBody {
    Scheduled,
    Running { claim: NonZeroU128, lease_end: u64 },
    Done,
    Rejected(Box<str>),
    AttemptsExhausted,
    Undecodable,
    ScheduleOverflow,
}

#[derive(Deserialize, Serialize)]
enum PriorBody {
    Resolved,
    Unresolved,
}

impl From<&JobOrigin> for OriginBody {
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

impl TryFrom<OriginBody> for JobOrigin {
    type Error = JobKeyError;

    fn try_from(body: OriginBody) -> Result<Self, JobKeyError> {
        Ok(match body {
            OriginBody::Event {
                stream,
                version,
                index,
            } => Self::Event(EventOrigin::new(stream.0, version, index)),
            OriginBody::StateRow {
                table,
                key,
                revision,
                index,
            } => Self::StateRow(RowOrigin::new(table.0, key.0, revision, index)),
            OriginBody::Caller { key } => Self::Caller(IdempotencyKey::new(key.0)?),
        })
    }
}

impl From<JobSchedule> for ScheduleBody {
    fn from(schedule: JobSchedule) -> Self {
        match schedule {
            JobSchedule::Now => Self::Now,
            JobSchedule::At(instant) => Self::At(instant.unix_millis()),
            JobSchedule::Every {
                first,
                period,
                missed,
            } => Self::Every {
                first: first.unix_millis(),
                period: period.as_millis(),
                replay: match missed {
                    MissedTicks::Skip => None,
                    MissedTicks::Replay { limit } => Some(limit),
                },
            },
        }
    }
}

impl From<ScheduleBody> for JobSchedule {
    fn from(body: ScheduleBody) -> Self {
        match body {
            ScheduleBody::Now => Self::Now,
            ScheduleBody::At(instant) => Self::At(PersistentTimestamp::from_unix_millis(instant)),
            ScheduleBody::Every {
                first,
                period,
                replay,
            } => Self::Every {
                first: PersistentTimestamp::from_unix_millis(first),
                period: JobPeriod::from_millis(period),
                missed: replay.map_or(MissedTicks::Skip, |limit| MissedTicks::Replay { limit }),
            },
        }
    }
}

impl From<&RetryPolicy> for RetryBody {
    fn from(policy: &RetryPolicy) -> Self {
        Self {
            min_delay: policy.min_delay(),
            max_delay: policy.max_delay(),
            factor: policy.factor(),
            max_attempts: policy.max_attempts(),
        }
    }
}

impl From<&JobPhase> for PhaseBody {
    fn from(phase: &JobPhase) -> Self {
        match phase {
            JobPhase::Scheduled => Self::Scheduled,
            JobPhase::Running { claim, lease_end } => Self::Running {
                claim: claim.get(),
                lease_end: lease_end.unix_millis(),
            },
            JobPhase::Done => Self::Done,
            JobPhase::Discarded(DiscardReason::Rejected(reason)) => Self::Rejected(reason.clone()),
            JobPhase::Discarded(DiscardReason::AttemptsExhausted) => Self::AttemptsExhausted,
            JobPhase::Discarded(DiscardReason::Undecodable) => Self::Undecodable,
            JobPhase::Discarded(DiscardReason::ScheduleOverflow) => Self::ScheduleOverflow,
        }
    }
}

impl From<PhaseBody> for JobPhase {
    fn from(body: PhaseBody) -> Self {
        match body {
            PhaseBody::Scheduled => Self::Scheduled,
            PhaseBody::Running { claim, lease_end } => Self::Running {
                claim: ClaimToken::new(claim),
                lease_end: PersistentTimestamp::from_unix_millis(lease_end),
            },
            PhaseBody::Done => Self::Done,
            PhaseBody::Rejected(reason) => Self::Discarded(DiscardReason::Rejected(reason)),
            PhaseBody::AttemptsExhausted => Self::Discarded(DiscardReason::AttemptsExhausted),
            PhaseBody::Undecodable => Self::Discarded(DiscardReason::Undecodable),
            PhaseBody::ScheduleOverflow => Self::Discarded(DiscardReason::ScheduleOverflow),
        }
    }
}

impl From<&StoredJob> for JobBody {
    fn from(job: &StoredJob) -> Self {
        let fields = job.row.fields();
        Self {
            origin: (&fields.origin).into(),
            schedule: fields.schedule.into(),
            retry: (&fields.retry).into(),
            unique: fields.unique.key().map(|key| key.as_bytes().into()),
            phase: (&fields.phase).into(),
            occurrence: match fields.occurrence {
                Occurrence::Single => None,
                Occurrence::Repeat(number) => Some(number),
            },
            due: fields.due.unix_millis(),
            attention: fields.attention.unix_millis(),
            attempt: fields.attempt,
            deferrals: fields.deferrals,
            backlog_runs: fields.backlog_runs,
            prior: match fields.prior {
                PriorAttempt::Resolved => PriorBody::Resolved,
                PriorAttempt::Unresolved => PriorBody::Unresolved,
            },
            payload: job.payload.as_ref().map(|payload| PayloadBody {
                schema: payload.schema,
                bytes: payload.bytes.as_ref().into(),
            }),
        }
    }
}

impl TryFrom<JobBody> for StoredJob {
    type Error = JobRowError;

    fn try_from(body: JobBody) -> Result<Self, JobRowError> {
        let RetryBody {
            min_delay,
            max_delay,
            factor,
            max_attempts,
        } = body.retry;
        let row = JobRow::restore(JobRowFields {
            origin: body.origin.try_into()?,
            schedule: body.schedule.into(),
            retry: RetryPolicy::new(min_delay, max_delay, factor, max_attempts)?,
            unique: match body.unique {
                None => UniquePolicy::Independent,
                Some(key) => UniquePolicy::OnePerKey(UniqueKey::new(key.0)?),
            },
            phase: body.phase.into(),
            occurrence: body
                .occurrence
                .map_or(Occurrence::Single, Occurrence::Repeat),
            due: PersistentTimestamp::from_unix_millis(body.due),
            attention: PersistentTimestamp::from_unix_millis(body.attention),
            attempt: body.attempt,
            deferrals: body.deferrals,
            backlog_runs: body.backlog_runs,
            prior: match body.prior {
                PriorBody::Resolved => PriorAttempt::Resolved,
                PriorBody::Unresolved => PriorAttempt::Unresolved,
            },
        })?;
        Ok(Self {
            row,
            payload: body.payload.map(|payload| StoredPayload {
                schema: payload.schema,
                bytes: Bytes::from(payload.bytes.0),
            }),
        })
    }
}

/// `ciborium` of `(version, body)`.
pub(in crate::durable) fn encode_versioned<Body: Serialize + ?Sized>(
    version: NonZeroU32,
    body: &Body,
) -> Result<Bytes, SharedError> {
    encode(&(version, body))
}

/// Why stored bytes do not hold a body of the expected version.
#[derive(Debug, thiserror::Error)]
pub(in crate::durable) enum VersionedError {
    #[error("stored bytes are malformed")]
    Malformed(#[source] SharedError),
    #[error("stored bytes have version {stored}")]
    OtherVersion { stored: NonZeroU32 },
}

/// Read what [`encode_versioned`] wrote under `expected`.
pub(in crate::durable) fn decode_versioned<Body: DeserializeOwned>(
    expected: NonZeroU32,
    bytes: &[u8],
) -> Result<Body, VersionedError> {
    match decode::<(NonZeroU32, Body)>(bytes) {
        Ok((stored, body)) if stored == expected => Ok(body),
        Ok((stored, _)) => Err(VersionedError::OtherVersion { stored }),
        // A body of another version need not have this shape, so its version is read alone.
        Err(cause) => match decode::<(NonZeroU32, IgnoredAny)>(bytes) {
            Ok((stored, _)) if stored != expected => Err(VersionedError::OtherVersion { stored }),
            Ok(_) | Err(_) => Err(VersionedError::Malformed(cause)),
        },
    }
}

pub(super) fn encode<Value: Serialize>(value: &Value) -> Result<Bytes, SharedError> {
    let mut bytes = Vec::new();
    ciborium::into_writer(value, &mut bytes).map_err(SharedError::new)?;
    Ok(Bytes::from(bytes))
}

pub(super) fn decode<Value: DeserializeOwned>(bytes: &[u8]) -> Result<Value, SharedError> {
    ciborium::from_reader(bytes).map_err(SharedError::new)
}

/// Upcast hook for payloads written by an earlier [`JobQueueSchema::SCHEMA_VERSION`](crate::ports::job::JobQueueSchema::SCHEMA_VERSION).
pub type OlderPayloadDecoder<Payload> = fn(NonZeroU32, &[u8]) -> Option<Payload>;

/// Decode a stored job payload from an earlier [`JobQueueSchema::SCHEMA_VERSION`](crate::ports::job::JobQueueSchema::SCHEMA_VERSION)
/// inside [`JobQueueHosting::decode_older`](super::JobQueueHosting::decode_older).
#[must_use]
pub fn decode_job_payload<Value: DeserializeOwned>(bytes: &[u8]) -> Option<Value> {
    ciborium::from_reader(bytes).ok()
}

pub(super) fn encode_job(job: &StoredJob) -> Result<Bytes, SharedError> {
    encode_versioned(ROW_FORMAT, &JobBody::from(job))
}

pub(in crate::durable) fn decode_job(bytes: &[u8]) -> Result<StoredJob, JobRowError> {
    decode_versioned::<JobBody>(ROW_FORMAT, bytes)?.try_into()
}

/// The value of a `u/` row: the job that owns the key.
pub(super) fn encode_owner(owner: &JobId) -> Result<Bytes, SharedError> {
    encode_versioned(ROW_FORMAT, owner.as_bytes())
}

pub(super) fn decode_owner(bytes: &[u8]) -> Result<JobId, JobRowError> {
    Ok(JobId::from_bytes(decode_versioned(ROW_FORMAT, bytes)?))
}

/// The instant at which a scan first returns a row that needs attention at `attention`.
pub(in crate::durable) const fn expiry_of(attention: PersistentTimestamp) -> ExpiryTick {
    ExpiryTick::from_raw(attention.unix_millis())
}

#[cfg(test)]
#[path = "../../../tests/durable_whitebox/job_codec.rs"]
mod tests;
