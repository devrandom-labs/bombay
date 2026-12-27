//! Driver-custodied, backend-erased operational state tables
//! ([`App::state_table`](crate::App::state_table)).
//!
//! Operational state that is inherently mutable, ephemeral, or range-indexed
//! (counters, leases, replay nonces, TTL queues, secondary indexes) shares the
//! application's single Mnesis store through [`StateTable`] without exposing
//! backend generics or database drivers to actors.

use core::any::type_name;
use core::fmt;
use core::marker::PhantomData;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use futures_util::FutureExt;
use mnesis_store::table::{
    CommittedBatch, ExpiredCursor, ExpiredPage, ExpiryTick, MAX_TABLE_ID_LEN, ScanLimit,
    StateTableStore, TableBatch, TableEntry, TableError, TableKey, TablePage, TableRange,
    TableRejection,
};
use mnesis_store::{Store, StreamKey};
use tokio::sync::{mpsc, oneshot};

use super::aggregate::{ReadOnly, ReadWrite};
use super::error_cause::SharedError;
use super::fault_escalation::StoreFaultMonitor;
use super::mnesis_port::Streams;
use super::namespace::Namespace;
use super::projection::worker::panic_detail;
use super::projection::{push_framed, store_scoped_key, store_scoped_key_with_namespace};
use crate::domain::auth::IdentityNameError;
use crate::local::mailbox::MailboxCapacity;
use crate::ports::identity::ProtocolName;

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

    pub(crate) const fn configured_in_flight(&self) -> Option<MailboxCapacity> {
        self.in_flight
    }

    pub(crate) fn resolve_table_key<Authority>(
        &self,
        streams: &Streams<Authority>,
    ) -> Result<StreamKey, InvalidStateTableKey> {
        let effective_name = match &self.name_override {
            Some(name) => name.clone(),
            None => ProtocolName::try_from(Box::<str>::from(T::NAME)).map_err(|reason| {
                InvalidStateTableKey::Name {
                    raw: T::NAME,
                    reason,
                }
            })?,
        };
        let mut bytes = store_scoped_key_with_namespace(
            STATE_TABLE_KEY_PREFIX,
            streams,
            self.namespace_override.as_ref(),
        );
        // Tag `0` marks an unprojected operational table (replica-scoped
        // projected tables use tag `1` + replica name).
        bytes.push(0);
        push_framed(&mut bytes, effective_name.as_str().as_bytes());
        if bytes.len() > MAX_TABLE_ID_LEN {
            return Err(InvalidStateTableKey::TooLong {
                actual: bytes.len(),
            });
        }
        Ok(StreamKey::from_bytes(bytes))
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

/// Build the durable [`StreamKey`] for a projected table named `raw_name`.
pub(crate) fn resolve_projected_table_key<Authority>(
    raw_name: &'static str,
    streams: &Streams<Authority>,
    replica: Option<&ProtocolName>,
) -> Result<StreamKey, InvalidStateTableKey> {
    let effective_name = ProtocolName::try_from(Box::<str>::from(raw_name)).map_err(|reason| {
        InvalidStateTableKey::Name {
            raw: raw_name,
            reason,
        }
    })?;
    let mut bytes = store_scoped_key(STATE_TABLE_KEY_PREFIX, streams);
    match replica {
        None => bytes.push(0),
        Some(replica_id) => {
            bytes.push(1);
            push_framed(&mut bytes, replica_id.as_str().as_bytes());
        }
    }
    push_framed(&mut bytes, effective_name.as_str().as_bytes());
    if bytes.len() > MAX_TABLE_ID_LEN {
        return Err(InvalidStateTableKey::TooLong {
            actual: bytes.len(),
        });
    }
    Ok(StreamKey::from_bytes(bytes))
}

/// Error returned by non-mutating [`StateTable`] read operations.
#[derive(Debug, thiserror::Error)]
pub enum StateTableReadError {
    /// Proven non-mutating rejection from the store (`InvalidTableId`, etc.).
    #[error(transparent)]
    Rejected(#[from] TableRejection),
    /// The backing store failed while reading.
    #[error("state table read failed: {0}")]
    Store(#[source] SharedError),
    /// The state table custodian stopped before completing the read.
    #[error("state table custodian has stopped")]
    Stopped,
}

/// Error returned by [`StateTable::commit`].
#[derive(Debug, thiserror::Error)]
pub enum StateTableError {
    /// Proven non-mutating rejection (`Conflict`, `EntryTooLarge`,
    /// `InvalidTableId`, `RevisionOverflow`). Never trips `StoreFaultMonitor`.
    #[error(transparent)]
    Rejected(#[from] TableRejection),
    /// Commit-path storage failure or custodian loss mid-commit; the batch may
    /// have committed (`Bombay Law 2`). Adapter storage faults escalate through
    /// `StoreFaultMonitor`; callers must reload before retrying.
    #[error("state table commit outcome is uncertain: {0}")]
    Uncertain(#[source] SharedError),
    /// The application stopped before the commit was admitted; nothing ran.
    #[error("state table custodian stopped before admitting the commit")]
    Stopped,
}

#[derive(Debug, thiserror::Error)]
#[error("state table custodian dropped an admitted read before replying")]
struct CustodianDroppedRead;

#[derive(Debug, thiserror::Error)]
#[error("state table custodian dropped an admitted commit before replying")]
struct CustodianDroppedCommit;

#[derive(Debug, thiserror::Error)]
pub(crate) struct StateTableStorePanicked(pub(crate) Option<Arc<str>>);

impl fmt::Display for StateTableStorePanicked {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Some(detail) => write!(formatter, "state table store panicked: {detail}"),
            None => formatter.write_str("state table store panicked"),
        }
    }
}

pub(crate) enum StateTableRequest {
    Get {
        key: TableKey,
        reply: oneshot::Sender<Result<Option<TableEntry>, StateTableReadError>>,
    },
    Scan {
        range: TableRange,
        limit: ScanLimit,
        reply: oneshot::Sender<Result<TablePage, StateTableReadError>>,
    },
    ScanExpired {
        as_of: ExpiryTick,
        after: Option<ExpiredCursor>,
        limit: ScanLimit,
        reply: oneshot::Sender<Result<ExpiredPage, StateTableReadError>>,
    },
    Commit {
        batch: TableBatch,
        reply: oneshot::Sender<Result<CommittedBatch, StateTableError>>,
    },
}

fn map_read_result<T, E>(
    result: Result<T, TableError<E>>,
    fault_monitor: &StoreFaultMonitor,
) -> Result<T, StateTableReadError>
where
    E: core::error::Error + Send + Sync + 'static,
{
    match result {
        Ok(value) => Ok(value),
        Err(TableError::Rejected(rejection)) => Err(StateTableReadError::Rejected(rejection)),
        Err(TableError::Store(cause)) => {
            fault_monitor.escalate_fatal_fault();
            Err(StateTableReadError::Store(SharedError::new(cause)))
        }
        Err(other) => {
            fault_monitor.escalate_fatal_fault();
            Err(StateTableReadError::Store(SharedError::new(other)))
        }
    }
}

pub(crate) async fn execute_state_table_request<Backend>(
    store: Store<Backend>,
    table_key: StreamKey,
    fault_monitor: Arc<StoreFaultMonitor>,
    request: StateTableRequest,
) -> Result<(), SharedError>
where
    Backend: StateTableStore + 'static,
{
    match request {
        StateTableRequest::Get { key, reply } => {
            match AssertUnwindSafe(store.get_entry(&table_key, &key))
                .catch_unwind()
                .await
            {
                Ok(res) => {
                    let _caller_gone = reply.send(map_read_result(res, &fault_monitor));
                    Ok(())
                }
                Err(payload) => {
                    fault_monitor.escalate_fatal_fault();
                    let cause = SharedError::new(StateTableStorePanicked(panic_detail(&*payload)));
                    let _caller_gone = reply.send(Err(StateTableReadError::Store(cause.clone())));
                    Err(cause)
                }
            }
        }
        StateTableRequest::Scan {
            range,
            limit,
            reply,
        } => {
            match AssertUnwindSafe(store.scan_entries(&table_key, &range, limit))
                .catch_unwind()
                .await
            {
                Ok(res) => {
                    let _caller_gone = reply.send(map_read_result(res, &fault_monitor));
                    Ok(())
                }
                Err(payload) => {
                    fault_monitor.escalate_fatal_fault();
                    let cause = SharedError::new(StateTableStorePanicked(panic_detail(&*payload)));
                    let _caller_gone = reply.send(Err(StateTableReadError::Store(cause.clone())));
                    Err(cause)
                }
            }
        }
        StateTableRequest::ScanExpired {
            as_of,
            after,
            limit,
            reply,
        } => {
            match AssertUnwindSafe(store.scan_expired_entries(
                &table_key,
                as_of,
                after.as_ref(),
                limit,
            ))
            .catch_unwind()
            .await
            {
                Ok(res) => {
                    let _caller_gone = reply.send(map_read_result(res, &fault_monitor));
                    Ok(())
                }
                Err(payload) => {
                    fault_monitor.escalate_fatal_fault();
                    let cause = SharedError::new(StateTableStorePanicked(panic_detail(&*payload)));
                    let _caller_gone = reply.send(Err(StateTableReadError::Store(cause.clone())));
                    Err(cause)
                }
            }
        }
        StateTableRequest::Commit { batch, reply } => {
            match AssertUnwindSafe(store.commit_table_batch(&table_key, &batch))
                .catch_unwind()
                .await
            {
                Ok(res) => {
                    let outcome = match res {
                        Ok(committed) => Ok(committed),
                        Err(TableError::Rejected(rejection)) => {
                            Err(StateTableError::Rejected(rejection))
                        }
                        Err(TableError::Store(cause)) => {
                            fault_monitor.escalate_fatal_fault();
                            Err(StateTableError::Uncertain(SharedError::new(cause)))
                        }
                        Err(other) => {
                            fault_monitor.escalate_fatal_fault();
                            Err(StateTableError::Uncertain(SharedError::new(other)))
                        }
                    };
                    let _caller_gone = reply.send(outcome);
                    Ok(())
                }
                Err(payload) => {
                    fault_monitor.escalate_fatal_fault();
                    let cause = SharedError::new(StateTableStorePanicked(panic_detail(&*payload)));
                    let _caller_gone = reply.send(Err(StateTableError::Uncertain(cause.clone())));
                    Err(cause)
                }
            }
        }
    }
}

/// Backend-erased, Driver-custodied handle to operational state table `T`.
pub struct StateTable<T: StateTableSchema, Access = ReadWrite> {
    requests: mpsc::Sender<StateTableRequest>,
    table_key: StreamKey,
    _schema: PhantomData<fn() -> (T, Access)>,
}

/// Read-only view of operational state table `T` (cannot call [`StateTable::commit`]).
pub type ReadOnlyStateTable<T> = StateTable<T, ReadOnly>;

impl<T: StateTableSchema, Access> Clone for StateTable<T, Access> {
    fn clone(&self) -> Self {
        Self {
            requests: self.requests.clone(),
            table_key: self.table_key.clone(),
            _schema: PhantomData,
        }
    }
}

impl<T: StateTableSchema, Access> fmt::Debug for StateTable<T, Access> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StateTable")
            .field("schema", &type_name::<T>())
            .field("table_key", &self.table_key)
            .finish_non_exhaustive()
    }
}

impl<T: StateTableSchema, Access> StateTable<T, Access> {
    pub(crate) const fn new(
        requests: mpsc::Sender<StateTableRequest>,
        table_key: StreamKey,
    ) -> Self {
        Self {
            requests,
            table_key,
            _schema: PhantomData,
        }
    }

    /// Downgrade this handle to a [`ReadOnlyStateTable`] without write authority.
    #[must_use]
    pub fn read_only(&self) -> ReadOnlyStateTable<T> {
        StateTable {
            requests: self.requests.clone(),
            table_key: self.table_key.clone(),
            _schema: PhantomData,
        }
    }

    /// Fetch the stored entry at `key`, if present.
    ///
    /// # Errors
    /// Returns [`StateTableReadError::Rejected`] on a store key/table rejection,
    /// [`StateTableReadError::Store`] on a storage fault, or
    /// [`StateTableReadError::Stopped`] if the custodian stopped.
    pub async fn get(&self, key: &TableKey) -> Result<Option<TableEntry>, StateTableReadError> {
        let (reply, rx) = oneshot::channel();
        self.requests
            .send(StateTableRequest::Get {
                key: key.clone(),
                reply,
            })
            .await
            .map_err(|_closed| StateTableReadError::Stopped)?;
        rx.await.unwrap_or_else(|_dropped| {
            Err(StateTableReadError::Store(SharedError::new(
                CustodianDroppedRead,
            )))
        })
    }

    /// Scan up to `limit` entries within `range` in unsigned lexicographic key order.
    ///
    /// # Errors
    /// Returns [`StateTableReadError`] if the store rejects or fails the scan or
    /// the custodian has stopped.
    pub async fn scan(
        &self,
        range: TableRange,
        limit: ScanLimit,
    ) -> Result<TablePage, StateTableReadError> {
        let (reply, rx) = oneshot::channel();
        self.requests
            .send(StateTableRequest::Scan {
                range,
                limit,
                reply,
            })
            .await
            .map_err(|_closed| StateTableReadError::Stopped)?;
        rx.await.unwrap_or_else(|_dropped| {
            Err(StateTableReadError::Store(SharedError::new(
                CustodianDroppedRead,
            )))
        })
    }

    /// Scan up to `limit` entries whose `expires_at <= Some(as_of)`, ordered by
    /// `(expires_at, key)` after optional cursor `after`.
    ///
    /// # Errors
    /// Returns [`StateTableReadError`] if the store rejects or fails the scan or
    /// the custodian has stopped.
    pub async fn scan_expired(
        &self,
        as_of: ExpiryTick,
        after: Option<ExpiredCursor>,
        limit: ScanLimit,
    ) -> Result<ExpiredPage, StateTableReadError> {
        let (reply, rx) = oneshot::channel();
        self.requests
            .send(StateTableRequest::ScanExpired {
                as_of,
                after,
                limit,
                reply,
            })
            .await
            .map_err(|_closed| StateTableReadError::Stopped)?;
        rx.await.unwrap_or_else(|_dropped| {
            Err(StateTableReadError::Store(SharedError::new(
                CustodianDroppedRead,
            )))
        })
    }
}

impl<T: StateTableSchema> StateTable<T, ReadWrite> {
    /// Atomically evaluate `batch.conditions()` and apply `batch.mutations()`.
    ///
    /// # Errors
    /// Returns [`StateTableError::Rejected`] on a proven non-mutating CAS or
    /// size rejection, [`StateTableError::Stopped`] if the custodian stopped
    /// before admitting the commit, or [`StateTableError::Uncertain`] if a
    /// storage fault or custodian failure occurred after admission.
    pub async fn commit(&self, batch: TableBatch) -> Result<CommittedBatch, StateTableError> {
        let (reply, rx) = oneshot::channel();
        self.requests
            .send(StateTableRequest::Commit { batch, reply })
            .await
            .map_err(|_closed| StateTableError::Stopped)?;
        rx.await.unwrap_or_else(|_dropped| {
            Err(StateTableError::Uncertain(SharedError::new(
                CustodianDroppedCommit,
            )))
        })
    }
}
