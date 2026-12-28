//! One atomic write to a queue's table, planned against the rows it depends on.
//!
//! Every writer of the table plans here, so every `j/` and `u/` write is conditioned on the
//! revision read, and a `u/` row exists exactly while the job it names is live.

use core::num::NonZeroU64;
use std::collections::BTreeMap;

use mnesis_store::bytes::Bytes;
use mnesis_store::table::{
    ExpectedEntry, ExpiryTick, TableBatch, TableBatchBuildError, TableKey, TableRejection,
};

use super::super::error_cause::SharedError;
use super::super::follow::Setback;
use super::super::projection::worker::ProjectionFailure;
use super::super::state_table::{StateTableError, StateTableReadError, TableRoute};
use super::codec::{
    JobRowError, StoredJob, decode_job, decode_owner, encode_job, encode_owner, expiry_of,
};
use super::draft::NewJob;
use super::keys::{job_key, unique_key};
use super::{Cancelled, Enqueued};
use crate::domain::durable::{
    JobId, JobStep, PayloadFate, PersistentTimestamp, UniqueFate, UniqueKey,
};

/// Why a plan was abandoned. Nothing was written.
#[derive(Debug)]
pub(in crate::durable) enum PlanStop {
    /// The store refused a read for a passing cause.
    NotApplied(SharedError),
    /// Storage failed a read.
    Store(SharedError),
    /// A stored row is not one this binary can read.
    Row(JobRowError),
    /// A new row could not be encoded.
    Encode(SharedError),
    /// One change needs more rows than any batch holds.
    Unbuildable(TableBatchBuildError),
    Rejected(TableRejection),
    /// The table no longer admits requests.
    Stopped,
}

impl From<StateTableReadError> for PlanStop {
    fn from(error: StateTableReadError) -> Self {
        match error {
            StateTableReadError::Rejected(rejection) => Self::Rejected(rejection),
            StateTableReadError::NotApplied(cause) => Self::NotApplied(cause),
            StateTableReadError::Store(cause) => Self::Store(cause),
            StateTableReadError::Stopped => Self::Stopped,
        }
    }
}

impl From<PlanStop> for Setback {
    fn from(stop: PlanStop) -> Self {
        Self::Failed(match stop {
            // A table that stopped answers no later than its application does.
            PlanStop::NotApplied(_) | PlanStop::Stopped => return Self::Refused,
            PlanStop::Store(cause) => ProjectionFailure::shared_store(cause),
            PlanStop::Encode(cause) => ProjectionFailure::shared_read_side(cause),
            // The queue alone writes these rows, so one it cannot read is damage in the store.
            PlanStop::Row(cause) => ProjectionFailure::store(cause),
            PlanStop::Unbuildable(cause) => ProjectionFailure::read_side(cause),
            PlanStop::Rejected(cause) => ProjectionFailure::read_side(cause),
        })
    }
}

/// How the commit of a plan ended when the store answered it.
#[must_use]
#[derive(Debug)]
pub(super) enum WriteRace {
    Won,
    /// Another writer changed these rows first. Nothing was written.
    Lost(TableRejection),
}

/// Whether the plan changes a row or only looked at it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RowUse {
    Read,
    Changed,
}

#[derive(Clone)]
struct PlannedRow<Content> {
    /// The revision the row was read at, or `None` when it did not exist.
    stored: Option<NonZeroU64>,
    content: Option<Content>,
    used: RowUse,
}

impl<Content> PlannedRow<Content> {
    /// Whether the batch has to name the row. One created and removed within the
    /// same plan was never seen by anyone.
    const fn is_written(&self) -> bool {
        matches!(self.used, RowUse::Changed) && (self.stored.is_some() || self.content.is_some())
    }
}

struct Overwritten<Content> {
    key: TableKey,
    before: PlannedRow<Content>,
}

/// The rows of one kind, as the plan will leave them.
struct PlannedRows<Content> {
    rows: BTreeMap<TableKey, PlannedRow<Content>>,
    /// What to put back when the current change does not fit, newest last.
    overwritten: Vec<Overwritten<Content>>,
}

impl<Content: Clone> PlannedRows<Content> {
    const fn new() -> Self {
        Self {
            rows: BTreeMap::new(),
            overwritten: Vec::new(),
        }
    }

    async fn load(
        &mut self,
        table: &TableRoute,
        key: &TableKey,
        decode: fn(&[u8]) -> Result<Content, JobRowError>,
    ) -> Result<Option<Content>, PlanStop> {
        if let Some(known) = self.rows.get(key) {
            return Ok(known.content.clone());
        }
        let (stored, content) = match table.get(key).await? {
            Some(entry) => {
                let content = decode(&entry.value).map_err(PlanStop::Row)?;
                (Some(entry.revision), Some(content))
            }
            None => (None, None),
        };
        self.rows.insert(
            key.clone(),
            PlannedRow {
                stored,
                content: content.clone(),
                used: RowUse::Read,
            },
        );
        Ok(content)
    }

    /// Give the loaded row at `key` new content, or remove it.
    fn write(&mut self, key: &TableKey, content: Option<Content>) {
        let Some(row) = self.rows.get_mut(key) else {
            unreachable!("a plan writes only rows it has read");
        };
        self.overwritten.push(Overwritten {
            key: key.clone(),
            before: row.clone(),
        });
        row.content = content;
        row.used = RowUse::Changed;
    }

    fn revert(&mut self) {
        for Overwritten { key, before } in self.overwritten.drain(..).rev() {
            self.rows.insert(key, before);
        }
    }

    fn written(&self) -> impl Iterator<Item = (&TableKey, &PlannedRow<Content>)> {
        self.rows.iter().filter(|(_, row)| row.is_written())
    }
}

/// A row as the batch stores it.
struct EncodedRow {
    value: Bytes,
    expires_at: Option<ExpiryTick>,
}

/// The rows one batch will write, and what each write depends on.
pub(super) struct ChangePlan {
    table: TableRoute,
    jobs: PlannedRows<StoredJob>,
    owners: PlannedRows<JobId>,
}

impl ChangePlan {
    pub(super) fn new(table: &TableRoute) -> Self {
        Self {
            table: table.clone(),
            jobs: PlannedRows::new(),
            owners: PlannedRows::new(),
        }
    }

    pub(super) const fn table(&self) -> &TableRoute {
        &self.table
    }

    /// Start a change that [`Self::revert`] undoes as a whole.
    pub(super) fn begin(&mut self) {
        self.jobs.overwritten.clear();
        self.owners.overwritten.clear();
    }

    pub(super) fn revert(&mut self) {
        self.jobs.revert();
        self.owners.revert();
    }

    /// How many distinct keys the batch touches.
    pub(super) fn keys(&self) -> usize {
        let jobs = self.jobs.written().map(|(key, _)| key);
        let owners = self.owners.written().map(|(key, _)| key);
        jobs.chain(owners).count()
    }

    /// Use a job row that a scan already returned.
    pub(super) fn know_job(&mut self, id: &JobId, revision: NonZeroU64, job: StoredJob) {
        self.jobs.rows.insert(
            job_key(id),
            PlannedRow {
                stored: Some(revision),
                content: Some(job),
                used: RowUse::Read,
            },
        );
    }

    pub(super) async fn job(&mut self, id: &JobId) -> Result<Option<StoredJob>, PlanStop> {
        self.jobs.load(&self.table, &job_key(id), decode_job).await
    }

    /// Replace the content of a job row that was read, or remove it.
    pub(super) fn write_job(&mut self, id: &JobId, job: Option<StoredJob>) {
        self.jobs.write(&job_key(id), job);
    }

    pub(super) async fn create(
        &mut self,
        job: &NewJob,
        now: PersistentTimestamp,
    ) -> Result<Enqueued, PlanStop> {
        if let Some(existing) = self.job(&job.id).await? {
            if existing.row.is_live() {
                return Ok(Enqueued::AlreadyQueued(job.id));
            }
            if now < existing.row.fields().attention {
                return Ok(Enqueued::AlreadySettled(job.id));
            }
        }
        let replaced = match job.unique().key() {
            Some(key) => {
                let replaced = self.take_ownership(key).await?;
                self.owners.write(&unique_key(key), Some(job.id));
                replaced
            }
            None => None,
        };
        self.write_job(&job.id, Some(job.stored(now)));
        Ok(
            replaced.map_or(Enqueued::Created(job.id), |replaced| Enqueued::Replaced {
                created: job.id,
                replaced,
            }),
        )
    }

    pub(super) async fn cancel(&mut self, key: &UniqueKey) -> Result<Cancelled, PlanStop> {
        Ok(self
            .take_ownership(key)
            .await?
            .map_or(Cancelled::NotQueued, Cancelled::Removed))
    }

    /// Free `key` and remove the live job that held it.
    async fn take_ownership(&mut self, key: &UniqueKey) -> Result<Option<JobId>, PlanStop> {
        let slot = unique_key(key);
        let Some(owner) = self.owners.load(&self.table, &slot, decode_owner).await? else {
            return Ok(None);
        };
        self.owners.write(&slot, None);
        // The two rows are read one after the other. If the job settled in between, its
        // unique row changed too and this plan loses the race for it.
        let held = self.job(&owner).await?.filter(|job| job.row.is_live());
        if held.is_none() {
            return Ok(None);
        }
        self.write_job(&owner, None);
        Ok(Some(owner))
    }

    /// Write what `step` asks for the job `id`, read as `job`.
    pub(super) async fn apply_step(
        &mut self,
        id: &JobId,
        job: &StoredJob,
        step: JobStep,
    ) -> Result<(), PlanStop> {
        let JobStep {
            row,
            payload,
            unique,
        } = step;
        if let (UniqueFate::Release, Some(key)) = (unique, job.row.fields().unique.key()) {
            let slot = unique_key(key);
            let owner = self.owners.load(&self.table, &slot, decode_owner).await?;
            if owner == Some(*id) {
                self.owners.write(&slot, None);
            }
        }
        let payload = match payload {
            PayloadFate::Keep => job.payload.clone(),
            PayloadFate::Drop => None,
        };
        self.write_job(id, Some(StoredJob { row, payload }));
        Ok(())
    }

    /// The planned batch, or `None` when nothing changes.
    pub(super) fn batch(&self) -> Result<Option<TableBatch>, PlanStop> {
        let mut rows = Vec::with_capacity(self.keys());
        for (key, row) in self.jobs.written() {
            let encoded = row.content.as_ref().map(encoded_job).transpose()?;
            rows.push(BatchRow {
                key,
                stored: row.stored,
                encoded,
            });
        }
        for (key, row) in self.owners.written() {
            let encoded = row.content.as_ref().map(encoded_owner).transpose()?;
            rows.push(BatchRow {
                key,
                stored: row.stored,
                encoded,
            });
        }
        if rows.is_empty() {
            return Ok(None);
        }
        let mut batch = TableBatch::builder();
        for BatchRow {
            key,
            stored,
            encoded,
        } in rows
        {
            let expected = stored.map_or(ExpectedEntry::Absent, ExpectedEntry::Revision);
            batch.expect(key.clone(), expected);
            match encoded {
                Some(EncodedRow { value, expires_at }) => {
                    batch.put(key.clone(), value, expires_at);
                }
                None => {
                    batch.delete(key.clone());
                }
            }
        }
        batch.build().map(Some).map_err(PlanStop::Unbuildable)
    }

    /// Commit the plan. An empty one is won without a write.
    pub(super) async fn commit(&self) -> Result<WriteRace, CommitStop> {
        let Some(batch) = self.batch()? else {
            return Ok(WriteRace::Won);
        };
        match self.table.commit(batch).await {
            Ok(_committed) => Ok(WriteRace::Won),
            Err(StateTableError::Rejected(lost @ TableRejection::Conflict { .. })) => {
                Ok(WriteRace::Lost(lost))
            }
            Err(StateTableError::Rejected(rejection)) => Err(PlanStop::Rejected(rejection).into()),
            Err(StateTableError::NotApplied(cause)) => Err(PlanStop::NotApplied(cause).into()),
            Err(StateTableError::Uncertain(cause)) => Err(CommitStop::Uncertain(cause)),
            Err(StateTableError::Stopped) => Err(PlanStop::Stopped.into()),
        }
    }
}

struct BatchRow<'plan> {
    key: &'plan TableKey,
    stored: Option<NonZeroU64>,
    encoded: Option<EncodedRow>,
}

fn encoded_job(job: &StoredJob) -> Result<EncodedRow, PlanStop> {
    Ok(EncodedRow {
        value: encode_job(job).map_err(PlanStop::Encode)?,
        expires_at: Some(expiry_of(job.row.fields().attention)),
    })
}

fn encoded_owner(owner: &JobId) -> Result<EncodedRow, PlanStop> {
    Ok(EncodedRow {
        value: encode_owner(owner).map_err(PlanStop::Encode)?,
        expires_at: None,
    })
}

/// Why the commit of a plan was not answered with a win or a loss.
#[derive(Debug)]
pub(super) enum CommitStop {
    /// Nothing was written.
    Plan(PlanStop),
    /// The batch may have been written.
    Uncertain(SharedError),
}

impl From<PlanStop> for CommitStop {
    fn from(stop: PlanStop) -> Self {
        Self::Plan(stop)
    }
}
