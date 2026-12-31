//! The rows a transaction declared, and what it decided to write to them.

use mnesis_store::StreamKey;
use mnesis_store::bytes::Bytes;
use mnesis_store::table::{
    ExpectedEntry, ExpiryTick, TableBatch, TableBatchBuildError, TableEntry, TableKey,
};

use super::super::error_cause::SharedError;
use super::super::job::PlanStop;
use super::super::job::codec::{VersionedError, expiry_of};
use super::super::job::queue::{StateChangeOrigin, StateJob, plan_state_jobs};
use super::super::job::{JobChange, JobQueue};
use super::super::state_table::{RoutedBatch, StateTableReadError, TableRoute};
use crate::ports::job::{JobQueueSchema, PersistentClock};
use core::cmp::Ordering;
use core::num::NonZeroU64;
use serde::Serialize;

/// Why a transaction's workspace refused a call. The call changed nothing.
#[derive(Debug, thiserror::Error)]
pub enum WorkspaceError {
    #[error("row {key:?} of table {table} was not declared by the transaction")]
    UndeclaredRow { table: StreamKey, key: TableKey },
    #[error("row {key:?} of table {table} was declared for reading only")]
    ReadOnlyRow { table: StreamKey, key: TableKey },
    #[error("job queue table {table} was not declared by the transaction")]
    UndeclaredQueue { table: StreamKey },
    #[error("a stored row could not be decoded: {0}")]
    Decode(#[source] SharedError),
    #[error("a row or job could not be encoded: {0}")]
    Encode(#[source] SharedError),
}

impl From<VersionedError> for WorkspaceError {
    fn from(error: VersionedError) -> Self {
        Self::Decode(SharedError::new(error))
    }
}

/// What a transaction may do with a row. Declared twice, a row gets the greater access.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum RowAccess {
    Read,
    Write,
}

/// Names one row of the store.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RowName {
    pub(crate) table: StreamKey,
    pub(crate) key: TableKey,
}

impl RowName {
    /// The one order in which every transaction takes its rows.
    pub(super) fn order(&self, other: &Self) -> Ordering {
        self.table
            .as_bytes()
            .cmp(other.table.as_bytes())
            .then_with(|| self.key.cmp(&other.key))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum RowChange {
    Keep,
    Put {
        value: Bytes,
        expires_at: Option<ExpiryTick>,
    },
    Delete,
}

pub(super) struct WorkspaceRow {
    pub(super) name: RowName,
    pub(super) route: TableRoute,
    pub(super) access: RowAccess,
    /// Judges expiry. Without one, expired rows are shown as well.
    pub(super) clock: Option<PersistentClock>,
    pub(super) stored: Option<TableEntry>,
    pub(super) change: RowChange,
}

/// A row as the transaction would leave it.
pub(super) struct RowContent<'row> {
    pub(super) value: &'row Bytes,
    pub(super) expires_at: Option<ExpiryTick>,
}

impl WorkspaceRow {
    fn content(&self) -> Option<RowContent<'_>> {
        match &self.change {
            RowChange::Keep => self.live().map(|entry| RowContent {
                value: &entry.value,
                expires_at: entry.expires_at,
            }),
            RowChange::Put { value, expires_at } => {
                (!self.has_passed(*expires_at)).then_some(RowContent {
                    value,
                    expires_at: *expires_at,
                })
            }
            RowChange::Delete => None,
        }
    }

    fn has_passed(&self, expires_at: Option<ExpiryTick>) -> bool {
        expires_at
            .zip(self.clock.as_ref())
            .is_some_and(|(expires_at, clock)| expires_at <= expiry_of(clock.now()))
    }

    fn live(&self) -> Option<&TableEntry> {
        self.stored
            .as_ref()
            .filter(|entry| !self.has_passed(entry.expires_at))
    }

    fn expected(&self) -> ExpectedEntry {
        let revision = self.stored.as_ref().map(|entry| entry.revision);
        revision.map_or(ExpectedEntry::Absent, ExpectedEntry::Revision)
    }
}

/// Every row of one transaction, in [`RowName::order`], and the jobs that commit with them.
pub(super) struct WorkspaceRows {
    rows: Vec<WorkspaceRow>,
    queues: Vec<StreamKey>,
    jobs: Vec<StateJob>,
}

impl WorkspaceRows {
    pub(super) fn new(mut rows: Vec<WorkspaceRow>, queues: Vec<StreamKey>) -> Self {
        rows.sort_by(|left, right| left.name.order(&right.name));
        Self {
            rows,
            queues,
            jobs: Vec::new(),
        }
    }

    /// Forget what the last try decided.
    pub(super) fn begin(&mut self) {
        self.jobs.clear();
        for row in &mut self.rows {
            row.change = RowChange::Keep;
        }
    }

    /// Read every row again after another writer changed one.
    pub(super) async fn reload(&mut self) -> Result<(), StateTableReadError> {
        for row in &mut self.rows {
            row.stored = row.route.get(&row.name.key).await?;
        }
        Ok(())
    }

    fn position(&self, name: &RowName) -> Result<usize, WorkspaceError> {
        self.rows
            .binary_search_by(|row| row.name.order(name))
            .map_err(|_insert_at| WorkspaceError::UndeclaredRow {
                table: name.table.clone(),
                key: name.key.clone(),
            })
    }

    pub(super) fn get(&self, name: &RowName) -> Result<Option<RowContent<'_>>, WorkspaceError> {
        let position = self.position(name)?;
        Ok(self.rows.get(position).and_then(WorkspaceRow::content))
    }

    pub(super) fn change(
        &mut self,
        name: &RowName,
        change: RowChange,
    ) -> Result<(), WorkspaceError> {
        let position = self.position(name)?;
        match self.rows.get_mut(position) {
            Some(row) if row.access == RowAccess::Write => {
                row.change = change;
                Ok(())
            }
            _ => Err(WorkspaceError::ReadOnlyRow {
                table: name.table.clone(),
                key: name.key.clone(),
            }),
        }
    }

    pub(super) fn attach<Q>(
        &mut self,
        queue: &JobQueue<Q>,
        change: JobChange<Q>,
    ) -> Result<(), WorkspaceError>
    where
        Q: JobQueueSchema<Payload: Serialize>,
    {
        let table = queue.table().table();
        if !self.queues.contains(table) {
            return Err(WorkspaceError::UndeclaredQueue {
                table: table.clone(),
            });
        }
        self.jobs
            .push(queue.attach(change).map_err(WorkspaceError::Encode)?);
        Ok(())
    }

    /// Turn every row put with an expiry that has passed into a deletion.
    ///
    /// It is decided once, so that the batches and [`Self::committed`] agree on it however
    /// the clock advances between them.
    pub(super) fn drop_expired(&mut self) {
        for row in &mut self.rows {
            if let RowChange::Put { expires_at, .. } = row.change
                && row.has_passed(expires_at)
            {
                row.change = RowChange::Delete;
            }
        }
    }

    /// One batch per table of the rows, in row order: each row is conditioned on the
    /// revision the transaction saw, also when it only read the row.
    pub(super) fn row_batches(&self) -> Result<Vec<RoutedBatch>, TableBatchBuildError> {
        self.rows
            .chunk_by(|left, right| left.name.table == right.name.table)
            .filter_map(|rows| rows.first().map(|first| (first, rows)))
            .map(|(first, rows)| {
                let mut batch = TableBatch::builder();
                for row in rows {
                    let key = &row.name.key;
                    batch.expect(key.clone(), row.expected());
                    match &row.change {
                        RowChange::Put { value, expires_at } => {
                            batch.put(key.clone(), value.clone(), *expires_at);
                        }
                        RowChange::Delete if row.stored.is_some() => {
                            batch.delete(key.clone());
                        }
                        RowChange::Keep | RowChange::Delete => {}
                    }
                }
                Ok(RoutedBatch {
                    route: first.route.clone(),
                    batch: batch.build()?,
                })
            })
            .collect()
    }

    /// The batches that change the queues of the attached jobs.
    pub(super) async fn job_batches(&self) -> Result<Vec<RoutedBatch>, PlanStop> {
        let Some(table) = self.queues.first().filter(|_table| !self.jobs.is_empty()) else {
            return Ok(Vec::new());
        };
        // Random numbers name this try. An uncertain one is never repeated, so no job can be
        // created twice under two names.
        let unnamed = |cause: getrandom::Error| PlanStop::NotApplied(SharedError::new(cause));
        let mut id = [0; 16];
        getrandom::fill(&mut id).map_err(unnamed)?;
        let revision = getrandom::u64().map_err(unnamed)?;
        let key = TableKey::try_from_slice(&id)
            .map_err(|cause| PlanStop::Encode(SharedError::new(cause)))?;
        let origin = StateChangeOrigin {
            table,
            key: &key,
            revision: NonZeroU64::new(revision).unwrap_or(NonZeroU64::MIN),
        };
        plan_state_jobs(&self.jobs, &origin).await
    }

    /// The rows after a commit whose tables reported `revisions`, in [`Self::row_batches`]
    /// order. The store names only the last put of each table.
    pub(super) fn committed(&self, revisions: &[Option<NonZeroU64>]) -> Vec<CommittedRow> {
        self.rows
            .chunk_by(|left, right| left.name.table == right.name.table)
            .zip(revisions)
            .flat_map(|(rows, revision)| {
                let last_put = rows
                    .iter()
                    .rposition(|row| matches!(row.change, RowChange::Put { .. }));
                rows.iter().enumerate().map(move |(position, row)| {
                    let revision = revision.filter(|_| Some(position) == last_put);
                    match (&row.change, revision) {
                        (RowChange::Keep, _) => CommittedRow::Unchanged(row.stored.clone()),
                        (RowChange::Delete, _) => CommittedRow::Known(None),
                        (RowChange::Put { value, expires_at }, Some(revision)) => {
                            CommittedRow::Known(Some(TableEntry {
                                key: row.name.key.clone(),
                                revision,
                                expires_at: *expires_at,
                                value: value.clone(),
                            }))
                        }
                        (RowChange::Put { .. }, None) => CommittedRow::RevisionUnknown,
                    }
                })
            })
            .collect()
    }
}

/// What a committed transaction knows about one of its rows.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum CommittedRow {
    Unchanged(Option<TableEntry>),
    Known(Option<TableEntry>),
    /// The row was written, and the store did not report at which revision.
    RevisionUnknown,
}
