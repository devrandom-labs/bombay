//! What a caller, an event or a state change asks of a queue.

use core::fmt;

use serde::Serialize;

use super::super::error_cause::SharedError;
use super::codec::{StoredJob, StoredPayload, encode};
use super::digest::job_id;
use crate::domain::durable::{JobRow, RetryPolicy};
use crate::ports::job::{
    IdempotencyKey, JobId, JobOrigin, JobQueueName, JobQueueSchema, JobSchedule,
    PersistentTimestamp, UniqueKey, UniquePolicy,
};

/// A job that is not stored yet.
#[must_use = "a draft does nothing until it is enqueued"]
pub struct JobDraft<Q: JobQueueSchema> {
    payload: Q::Payload,
    schedule: JobSchedule,
    unique: UniquePolicy,
    pub(super) idempotency: Option<IdempotencyKey>,
    retry: Option<RetryPolicy>,
}

impl<Q: JobQueueSchema> JobDraft<Q> {
    /// A job that runs once, as soon as it is enqueued.
    pub const fn new(payload: Q::Payload) -> Self {
        Self {
            payload,
            schedule: JobSchedule::Now,
            unique: UniquePolicy::Independent,
            idempotency: None,
            retry: None,
        }
    }

    pub const fn scheduled(mut self, schedule: JobSchedule) -> Self {
        self.schedule = schedule;
        self
    }

    /// Replace any live job with this key; [`JobChange::Cancel`] removes it.
    pub fn unique(mut self, key: UniqueKey) -> Self {
        self.unique = UniquePolicy::OnePerKey(key);
        self
    }

    /// Submitting the same key again creates no second job while the first one's row
    /// exists. It only matters to [`JobQueue::enqueue`](super::JobQueue::enqueue): a job
    /// derived from an event or a state change is identified by its origin.
    pub fn idempotent(mut self, key: IdempotencyKey) -> Self {
        self.idempotency = Some(key);
        self
    }

    /// Retry by `policy` instead of by the queue's own.
    pub const fn retry(mut self, policy: RetryPolicy) -> Self {
        self.retry = Some(policy);
        self
    }
}

impl<Q: JobQueueSchema<Payload: fmt::Debug>> fmt::Debug for JobDraft<Q> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JobDraft")
            .field("queue", &Q::NAME)
            .field("payload", &self.payload)
            .field("schedule", &self.schedule)
            .field("unique", &self.unique)
            .field("idempotency", &self.idempotency)
            .field("retry", &self.retry)
            .finish()
    }
}

/// One change an event or a state change asks of a queue.
#[must_use = "a change does nothing until it is committed"]
pub enum JobChange<Q: JobQueueSchema> {
    Enqueue(JobDraft<Q>),
    /// Remove the live job with this unique key, if any.
    Cancel(UniqueKey),
}

impl<Q: JobQueueSchema<Payload: fmt::Debug>> fmt::Debug for JobChange<Q> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Enqueue(draft) => formatter.debug_tuple("Enqueue").field(draft).finish(),
            Self::Cancel(key) => formatter.debug_tuple("Cancel").field(key).finish(),
        }
    }
}

/// A [`JobDraft`] whose payload is encoded, without the type of its queue.
#[derive(Clone, Debug)]
pub(in crate::durable) struct PreparedJob {
    schedule: JobSchedule,
    unique: UniquePolicy,
    retry: RetryPolicy,
    payload: StoredPayload,
}

/// A [`JobChange`] without the type of its queue.
#[derive(Clone, Debug)]
pub(in crate::durable) enum PreparedChange {
    Enqueue(PreparedJob),
    Cancel(UniqueKey),
}

impl<Q: JobQueueSchema<Payload: Serialize>> JobDraft<Q> {
    pub(super) fn prepare(self, queue_policy: RetryPolicy) -> Result<PreparedJob, SharedError> {
        Ok(PreparedJob {
            schedule: self.schedule,
            unique: self.unique,
            retry: self.retry.unwrap_or(queue_policy),
            payload: StoredPayload {
                schema: Q::SCHEMA_VERSION,
                bytes: encode(&self.payload)?,
            },
        })
    }
}

impl<Q: JobQueueSchema<Payload: Serialize>> JobChange<Q> {
    pub(super) fn prepare(self, queue_policy: RetryPolicy) -> Result<PreparedChange, SharedError> {
        match self {
            Self::Enqueue(draft) => draft.prepare(queue_policy).map(PreparedChange::Enqueue),
            Self::Cancel(key) => Ok(PreparedChange::Cancel(key)),
        }
    }
}

/// A job with its identity, ready to be stored.
#[derive(Clone, Debug)]
pub(super) struct NewJob {
    pub(super) id: JobId,
    origin: JobOrigin,
    prepared: PreparedJob,
}

impl NewJob {
    pub(super) fn new(queue: &JobQueueName, origin: JobOrigin, prepared: PreparedJob) -> Self {
        Self {
            id: job_id(queue, &origin),
            origin,
            prepared,
        }
    }

    pub(super) const fn unique(&self) -> &UniquePolicy {
        &self.prepared.unique
    }

    /// The row to create at `now`. Each try of a write passes its own instant: a row stored
    /// with an old one could land behind the point from which a runner resumes its scan.
    pub(super) fn stored(&self, now: PersistentTimestamp) -> StoredJob {
        StoredJob {
            row: JobRow::scheduled(
                self.origin.clone(),
                self.prepared.schedule,
                self.prepared.retry,
                self.prepared.unique.clone(),
                now,
            ),
            payload: Some(self.prepared.payload.clone()),
        }
    }
}
