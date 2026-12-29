//! Transactions over plain state tables.

use core::fmt;

use mnesis_store::StreamKey;
use mnesis_store::bytes::Bytes;
use mnesis_store::table::{ExpiryTick, TableKey};
use serde::Serialize;

use super::super::job::{JobChange, JobQueue};
use super::super::state_table::{StateTable, StateTableSchema, TableRoute};
use super::TransactionError;
use super::commit::{ConflictRetries, TransactionRows};
use super::rows::{RowAccess, RowChange, RowName, WorkspaceError, WorkspaceRow, WorkspaceRows};
use crate::ports::job::JobQueueSchema;

/// One atomic change of declared rows of several [`StateTable`]s and of job queues.
///
/// Every declared row is checked at commit: the transaction commits only while each row is
/// as it read it, also those it does not write. When another writer was faster, the rows are
/// read and the closure is run again.
#[must_use = "a transaction does nothing until it is run"]
pub struct TableTransaction {
    rows: Vec<WorkspaceRow>,
    queues: Vec<StreamKey>,
    retries: ConflictRetries,
}

impl TableTransaction {
    pub(crate) const fn new() -> Self {
        Self {
            rows: Vec::new(),
            queues: Vec::new(),
            retries: ConflictRetries::standard(),
        }
    }

    fn declare(mut self, route: &TableRoute, key: &TableKey, access: RowAccess) -> Self {
        let name = RowName {
            table: route.table().clone(),
            key: key.clone(),
        };
        let known = self.rows.iter().position(|row| row.name == name);
        match known.and_then(|position| self.rows.get_mut(position)) {
            Some(row) => row.access = row.access.max(access),
            None => self.rows.push(WorkspaceRow {
                name,
                route: route.clone(),
                access,
                clock: None,
                stored: None,
                change: RowChange::Keep,
            }),
        }
        self
    }

    /// Let the transaction read the row at `key`, and require at commit that it is unchanged.
    pub fn read<T: StateTableSchema, Access>(
        self,
        table: &StateTable<T, Access>,
        key: &TableKey,
    ) -> Self {
        self.declare(table.route(), key, RowAccess::Read)
    }

    /// Let the transaction read and write the row at `key`.
    pub fn write<T: StateTableSchema>(self, table: &StateTable<T>, key: &TableKey) -> Self {
        self.declare(table.route(), key, RowAccess::Write)
    }

    /// Let the transaction enqueue and cancel jobs of `queue`.
    pub fn with_job_queue<Q: JobQueueSchema>(mut self, queue: &JobQueue<Q>) -> Self {
        self.queues.push(queue.table().table().clone());
        self
    }

    /// Decide at most this many times again after losing a race for a row.
    pub const fn max_retries(mut self, retries: u32) -> Self {
        self.retries = ConflictRetries::new(retries);
        self
    }

    /// Decide with `decide` and commit what it wrote to the workspace.
    ///
    /// `decide` may run several times and must be pure.
    ///
    /// # Errors
    /// Only after [`TransactionError::Uncertain`] may anything have been written.
    pub async fn run<Out, E, Decide>(self, mut decide: Decide) -> Result<Out, TransactionError<E>>
    where
        E: core::error::Error + 'static,
        Decide: FnMut(&mut TableWorkspace<'_>) -> Result<Out, E>,
    {
        let mut rows = WorkspaceRows::new(self.rows, self.queues);
        rows.reload().await?;
        TransactionRows {
            rows,
            turns: Vec::new(),
        }
        .run(self.retries, |rows| decide(&mut TableWorkspace { rows }))
        .await
    }
}

impl fmt::Debug for TableTransaction {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TableTransaction")
            .field("rows", &self.rows.len())
            .field("queues", &self.queues.len())
            .finish_non_exhaustive()
    }
}

/// The rows of a [`TableTransaction`] while it decides. It sees its own writes.
pub struct TableWorkspace<'rows> {
    rows: &'rows mut WorkspaceRows,
}

/// A row as a [`TableWorkspace`] sees it. It is shown also after it expired.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TableRow<'row> {
    pub value: &'row Bytes,
    pub expires_at: Option<ExpiryTick>,
}

fn row_of<T: StateTableSchema, Access>(table: &StateTable<T, Access>, key: &TableKey) -> RowName {
    RowName {
        table: table.route().table().clone(),
        key: key.clone(),
    }
}

impl TableWorkspace<'_> {
    /// The row at `key`, or `None` when there is none.
    ///
    /// # Errors
    /// The transaction must have declared the row.
    pub fn get<T: StateTableSchema, Access>(
        &self,
        table: &StateTable<T, Access>,
        key: &TableKey,
    ) -> Result<Option<TableRow<'_>>, WorkspaceError> {
        let content = self.rows.get(&row_of(table, key))?;
        Ok(content.map(|row| TableRow {
            value: row.value,
            expires_at: row.expires_at,
        }))
    }

    /// Replace the row at `key`.
    ///
    /// # Errors
    /// The transaction must have declared the row for writing.
    pub fn put<T: StateTableSchema>(
        &mut self,
        table: &StateTable<T>,
        key: &TableKey,
        row: TableRow<'_>,
    ) -> Result<(), WorkspaceError> {
        self.rows.change(
            &row_of(table, key),
            RowChange::Put {
                value: row.value.clone(),
                expires_at: row.expires_at,
            },
        )
    }

    /// Remove the row at `key`.
    ///
    /// # Errors
    /// As [`Self::put`].
    pub fn delete<T: StateTableSchema>(
        &mut self,
        table: &StateTable<T>,
        key: &TableKey,
    ) -> Result<(), WorkspaceError> {
        self.rows.change(&row_of(table, key), RowChange::Delete)
    }

    /// Enqueue or cancel a job in the same commit.
    ///
    /// # Errors
    /// The transaction must have declared the queue, and the payload must encode.
    pub fn enqueue<Q>(
        &mut self,
        queue: &JobQueue<Q>,
        change: JobChange<Q>,
    ) -> Result<(), WorkspaceError>
    where
        Q: JobQueueSchema<Payload: Serialize>,
    {
        self.rows.attach(queue, change)
    }
}

impl fmt::Debug for TableWorkspace<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TableWorkspace")
            .finish_non_exhaustive()
    }
}
