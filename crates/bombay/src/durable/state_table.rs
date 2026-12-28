//! Driver-custodied, backend-erased operational state tables
//! ([`App::state_table`](crate::App::state_table)).
//!
//! Operational state that is inherently mutable, ephemeral, or range-indexed
//! (counters, leases, replay nonces, TTL queues, secondary indexes) shares the
//! application's single Mnesis store through [`StateTable`] without exposing
//! backend generics or database drivers to actors.

mod requests;

use core::any::type_name;
use core::fmt;
use core::marker::PhantomData;

use mnesis_store::StreamKey;
use mnesis_store::table::{
    CommittedBatch, ExpiredCursor, ExpiredPage, ExpiryTick, MAX_TABLE_ID_LEN, ScanLimit,
    TableBatch, TableEntry, TableKey, TablePage, TableRange, TableRejection,
};

use super::aggregate::{ReadOnly, ReadWrite};
use super::error_cause::SharedError;
use super::fault_escalation::StoreFaultEscalation;
use super::mnesis_port::Streams;
use super::namespace::Namespace;
use super::projection::{push_framed, store_scoped_key, store_scoped_key_with_namespace};
use crate::domain::auth::IdentityNameError;
use crate::local::mailbox::MailboxCapacity;
use crate::ports::identity::ProtocolName;

pub(crate) use requests::{
    ExecutedOperation, OpenedTable, PendingReply, RoutedBatch, StateTableRequest, TableCapacity,
    TableCapacityOverflow, TableRoute, TableSlots, commit_routed, execute,
};

pub(crate) const STATE_TABLE_KEY_PREFIX: &[u8] = b"bombay/durable/state_table/v1\0";

/// Static schema declaration for one operational state table hosted on the
/// application's store.
pub trait StateTableSchema: Send + Sync + 'static {
    /// Stable durable logical name of this state table (must satisfy [`ProtocolName`]).
    const NAME: &'static str;
}

/// Configuration for hosting operational state table `T` on the application's store.
pub struct StateTableHosting<T: StateTableSchema> {
    name_override: Option<ProtocolName>,
    namespace_override: Option<Namespace>,
    in_flight: Option<MailboxCapacity>,
    fault_escalation: Option<StoreFaultEscalation>,
    _schema: PhantomData<fn() -> T>,
}

impl<T: StateTableSchema> Default for StateTableHosting<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: StateTableSchema> StateTableHosting<T> {
    /// Host state table `T` using its [`StateTableSchema::NAME`] and the
    /// application's store scope and mailbox capacity.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            name_override: None,
            namespace_override: None,
            in_flight: None,
            fault_escalation: None,
            _schema: PhantomData,
        }
    }

    /// Override the durable table name instead of [`StateTableSchema::NAME`].
    #[must_use]
    pub fn with_name(mut self, name: ProtocolName) -> Self {
        self.name_override = Some(name);
        self
    }

    /// Scope this state table to `namespace` instead of the store's default scope.
    #[must_use]
    pub fn in_namespace(mut self, namespace: Namespace) -> Self {
        self.namespace_override = Some(namespace);
        self
    }

    /// Bound the maximum number of concurrent store operations and queued
    /// requests admitted by this table's custodian.
    #[must_use]
    pub const fn max_in_flight(mut self, in_flight: MailboxCapacity) -> Self {
        self.in_flight = Some(in_flight);
        self
    }

    /// React to a storage fault of this table by `policy` instead of by the
    /// store's own [`StoreConfig::fault_escalation`](super::StoreConfig::fault_escalation).
    ///
    /// A commit over several tables follows the strictest policy among them.
    #[must_use]
    pub const fn fault_escalation(mut self, policy: StoreFaultEscalation) -> Self {
        self.fault_escalation = Some(policy);
        self
    }

    pub(crate) const fn configured_in_flight(&self) -> Option<MailboxCapacity> {
        self.in_flight
    }

    pub(crate) const fn configured_fault_escalation(&self) -> Option<StoreFaultEscalation> {
        self.fault_escalation
    }

    pub(crate) fn resolve_table_key<Authority>(
        &self,
        streams: &Streams<Authority>,
    ) -> Result<StreamKey, InvalidStateTableKey> {
        let namespace = self.namespace_override.as_ref();
        self.name_override.as_ref().map_or_else(
            || scoped_table_key(T::NAME, streams, namespace),
            |name| unprojected_table_key(name, streams, namespace),
        )
    }
}

impl<T: StateTableSchema> fmt::Debug for StateTableHosting<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StateTableHosting")
            .field("schema", &type_name::<T>())
            .field("name_override", &self.name_override)
            .field("namespace_override", &self.namespace_override)
            .field("in_flight", &self.in_flight)
            .field("fault_escalation", &self.fault_escalation)
            .finish()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub(crate) enum InvalidStateTableKey {
    #[error("invalid state table name `{raw}`: {reason:?}")]
    Name {
        raw: &'static str,
        reason: IdentityNameError,
    },
    #[error("framed state table key length {actual} exceeds maximum {MAX_TABLE_ID_LEN}")]
    TooLong { actual: usize },
}

fn table_name(raw: &'static str) -> Result<ProtocolName, InvalidStateTableKey> {
    ProtocolName::try_from(Box::<str>::from(raw))
        .map_err(|reason| InvalidStateTableKey::Name { raw, reason })
}

/// The key of the operational table `raw_name`, in `namespace` instead of the store's own
/// scope when one is given.
pub(crate) fn scoped_table_key<Authority>(
    raw_name: &'static str,
    streams: &Streams<Authority>,
    namespace: Option<&Namespace>,
) -> Result<StreamKey, InvalidStateTableKey> {
    unprojected_table_key(&table_name(raw_name)?, streams, namespace)
}

/// As [`scoped_table_key`], for a name that is already valid.
pub(crate) fn unprojected_table_key<Authority>(
    name: &ProtocolName,
    streams: &Streams<Authority>,
    namespace: Option<&Namespace>,
) -> Result<StreamKey, InvalidStateTableKey> {
    let mut bytes = store_scoped_key_with_namespace(STATE_TABLE_KEY_PREFIX, streams, namespace);
    // Tag `0` marks an unprojected operational table (replica-scoped projected tables use
    // tag `1` + replica name).
    bytes.push(0);
    named_table_key(bytes, name)
}

fn named_table_key(
    mut scope: Vec<u8>,
    name: &ProtocolName,
) -> Result<StreamKey, InvalidStateTableKey> {
    push_framed(&mut scope, name.as_str().as_bytes());
    if scope.len() > MAX_TABLE_ID_LEN {
        return Err(InvalidStateTableKey::TooLong {
            actual: scope.len(),
        });
    }
    Ok(StreamKey::from_bytes(scope))
}

/// Build the durable [`StreamKey`] for a projected table named `raw_name`.
pub(crate) fn resolve_projected_table_key<Authority>(
    raw_name: &'static str,
    streams: &Streams<Authority>,
    replica: Option<&ProtocolName>,
) -> Result<StreamKey, InvalidStateTableKey> {
    let name = table_name(raw_name)?;
    let mut bytes = store_scoped_key(STATE_TABLE_KEY_PREFIX, streams);
    match replica {
        None => bytes.push(0),
        Some(replica_id) => {
            bytes.push(1);
            push_framed(&mut bytes, replica_id.as_str().as_bytes());
        }
    }
    named_table_key(bytes, &name)
}

/// Error returned by the read operations of [`StateTable`].
#[derive(Debug, thiserror::Error)]
pub enum StateTableReadError {
    /// The store refused the read (`InvalidTableId`, etc.).
    #[error(transparent)]
    Rejected(#[from] TableRejection),
    /// The store refused the call for a passing cause. The same read may be repeated.
    #[error("state table read was not applied: {0}")]
    NotApplied(#[source] SharedError),
    /// The backing store failed while reading.
    #[error("state table read failed: {0}")]
    Store(#[source] SharedError),
    /// The application stopped before the read completed.
    #[error("state table custodian has stopped")]
    Stopped,
}

/// Error returned by [`StateTable::commit`].
#[derive(Debug, thiserror::Error)]
pub enum StateTableError {
    /// Proven non-mutating rejection (`Conflict`, `EntryTooLarge`,
    /// `InvalidTableId`, `RevisionOverflow`).
    #[error(transparent)]
    Rejected(#[from] TableRejection),
    /// Nothing was written, for a passing cause. The same commit may be repeated.
    #[error("state table commit was not applied: {0}")]
    NotApplied(#[source] SharedError),
    /// The batch may have committed. Reload before another decision.
    #[error("state table commit outcome is uncertain: {0}")]
    Uncertain(#[source] SharedError),
    /// The application stopped before the commit was admitted; nothing ran.
    #[error("state table custodian stopped before admitting the commit")]
    Stopped,
}

impl From<CommitTablesError> for StateTableError {
    fn from(error: CommitTablesError) -> Self {
        match error {
            CommitTablesError::Rejected { rejection, .. } => Self::Rejected(rejection),
            CommitTablesError::NotApplied(cause) => Self::NotApplied(cause),
            CommitTablesError::Uncertain(cause) => Self::Uncertain(cause),
            CommitTablesError::Stopped => Self::Stopped,
            refused @ (CommitTablesError::DuplicateTable { .. }
            | CommitTablesError::DifferentStores) => Self::NotApplied(SharedError::new(refused)),
        }
    }
}

/// Error returned by a commit over several state tables.
#[derive(Debug, thiserror::Error)]
pub enum CommitTablesError {
    #[error("state table `{table}` appears twice in one atomic commit")]
    DuplicateTable { table: StreamKey },
    /// Proven non-mutating rejection by one table; no table changed.
    #[error("state table `{table}` rejected its batch: {rejection}")]
    Rejected {
        table: StreamKey,
        #[source]
        rejection: TableRejection,
    },
    #[error("the tables belong to different stores")]
    DifferentStores,
    /// Nothing was written, for a passing cause. The same commit may be repeated.
    #[error("atomic table commit was not applied: {0}")]
    NotApplied(#[source] SharedError),
    /// The commit may have happened. Reload before another decision.
    #[error("atomic table commit outcome is uncertain: {0}")]
    Uncertain(#[source] SharedError),
    #[error("the application stopped before the commit was admitted")]
    Stopped,
}

/// Batches for several state tables of one store, committed atomically.
#[derive(Default)]
#[must_use = "a set of table changes does nothing until it is committed"]
pub struct TableChanges {
    batches: Vec<RoutedBatch>,
}

impl TableChanges {
    pub const fn new() -> Self {
        Self {
            batches: Vec::new(),
        }
    }

    /// Add `batch` for `table`. A table added twice is refused at commit.
    pub fn with<T: StateTableSchema>(mut self, table: &StateTable<T>, batch: TableBatch) -> Self {
        self.batches.push(RoutedBatch {
            route: table.route.clone(),
            batch,
        });
        self
    }

    pub(crate) async fn commit(self) -> Result<Vec<CommittedBatch>, CommitTablesError> {
        commit_routed(self.batches).await
    }
}

impl fmt::Debug for TableChanges {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_list()
            .entries(self.batches.iter().map(|change| change.route.table()))
            .finish()
    }
}

/// Backend-erased, Driver-custodied handle to operational state table `T`.
pub struct StateTable<T: StateTableSchema, Access = ReadWrite> {
    route: TableRoute,
    _schema: PhantomData<fn() -> (T, Access)>,
}

/// Read-only view of operational state table `T` (cannot call [`StateTable::commit`]).
pub type ReadOnlyStateTable<T> = StateTable<T, ReadOnly>;

impl<T: StateTableSchema, Access> Clone for StateTable<T, Access> {
    fn clone(&self) -> Self {
        Self::new(self.route.clone())
    }
}

impl<T: StateTableSchema, Access> fmt::Debug for StateTable<T, Access> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StateTable")
            .field("schema", &type_name::<T>())
            .field("table_key", self.route.table())
            .finish_non_exhaustive()
    }
}

impl<T: StateTableSchema, Access> StateTable<T, Access> {
    pub(crate) const fn new(route: TableRoute) -> Self {
        Self {
            route,
            _schema: PhantomData,
        }
    }

    /// Downgrade this handle to a [`ReadOnlyStateTable`] without write authority.
    #[must_use]
    pub fn read_only(&self) -> ReadOnlyStateTable<T> {
        StateTable::new(self.route.clone())
    }

    /// Fetch the stored entry at `key`, if present. An expired row that was not
    /// swept yet is returned as well.
    ///
    /// # Errors
    /// Returns [`StateTableReadError`] if the store refuses or fails the read or
    /// the application has stopped.
    pub async fn get(&self, key: &TableKey) -> Result<Option<TableEntry>, StateTableReadError> {
        self.route.get(key).await
    }

    /// Fetch the entry at `key` unless it is expired at `as_of`.
    ///
    /// # Errors
    /// As [`Self::get`].
    pub async fn get_live(
        &self,
        key: &TableKey,
        as_of: ExpiryTick,
    ) -> Result<Option<TableEntry>, StateTableReadError> {
        let stored = self.route.get(key).await?;
        Ok(stored.filter(|entry| !entry.is_expired_at(as_of)))
    }

    /// Scan up to `limit` entries within `range` in unsigned lexicographic key order.
    ///
    /// # Errors
    /// As [`Self::get`].
    pub async fn scan(
        &self,
        range: TableRange,
        limit: ScanLimit,
    ) -> Result<TablePage, StateTableReadError> {
        self.route.scan(range, limit).await
    }

    /// As [`Self::scan`], omitting rows expired at `as_of`. A page may hold fewer
    /// rows than `limit` and still have a continuation.
    ///
    /// # Errors
    /// As [`Self::get`].
    pub async fn scan_live(
        &self,
        range: TableRange,
        limit: ScanLimit,
        as_of: ExpiryTick,
    ) -> Result<TablePage, StateTableReadError> {
        let mut page = self.route.scan(range, limit).await?;
        page.entries.retain(|entry| !entry.is_expired_at(as_of));
        Ok(page)
    }

    /// Scan up to `limit` entries whose `expires_at <= Some(as_of)`, ordered by
    /// `(expires_at, key)` after optional cursor `after`.
    ///
    /// # Errors
    /// As [`Self::get`].
    pub async fn scan_expired(
        &self,
        as_of: ExpiryTick,
        after: Option<ExpiredCursor>,
        limit: ScanLimit,
    ) -> Result<ExpiredPage, StateTableReadError> {
        self.route.scan_expired(as_of, after, limit).await
    }
}

impl<T: StateTableSchema> StateTable<T, ReadWrite> {
    /// Atomically evaluate `batch.conditions()` and apply `batch.mutations()`.
    ///
    /// # Errors
    /// Returns [`StateTableError::Rejected`] or [`StateTableError::NotApplied`]
    /// when nothing was written, [`StateTableError::Stopped`] if the application
    /// stopped before admitting the commit, or [`StateTableError::Uncertain`] if
    /// the batch may have committed.
    pub async fn commit(&self, batch: TableBatch) -> Result<CommittedBatch, StateTableError> {
        self.route.commit(batch).await
    }
}
