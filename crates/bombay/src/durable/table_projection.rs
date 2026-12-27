//! Zero-RAM-bloat, ACID checkpoint + state-table projections
//! ([`App::table_projection`](crate::App::table_projection)).

use core::any::{TypeId, type_name};
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::num::NonZeroU32;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

use mnesis::DomainEvent;
use mnesis_store::checkpoint::CheckpointStore;
use mnesis_store::inbox::PolicyInbox;
use mnesis_store::table::{
    AtomicProjectionStore, ScanLimit, StateTableStore, TableBatchBuilder, TableEntry, TableKey,
    TablePage, TableRange,
};
use mnesis_store::{AllWatermarkStore, OwningCodec, RawEventStore, StreamKey, WakeSource};
use tokio::sync::mpsc;

use super::aggregate::ReadOnly;
use super::error_cause::SharedError;
use super::mnesis_port::Streams;
use super::projection::{
    CheckpointId, ProjectionSchemaPolicy, ProjectionStreamFilter, StreamSelection,
    UnsupportedFilter, push_framed, store_scoped_key,
};
use super::projection_sink::ProjectedEvent;
use super::state_table::{
    InvalidStateTableKey, StateTable, StateTableReadError, StateTableRequest, StateTableSchema,
    resolve_projected_table_key,
};
use crate::ports::identity::ProtocolName;

pub(crate) mod worker;

const TABLE_PROJECTION_CHECKPOINT_PREFIX: &[u8] = b"bombay/durable/table_projection/v1\0";

/// Ownership and replica scoping for a [`TableProjectionHosting`].
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum TableProjectionOwner {
    /// One shared durable checkpoint and shared projected table(s), coordinated
    /// across writers via optimistic checkpoint compare-and-set.
    SharedSingleCheckpoint,
    /// Per-replica durable checkpoint AND per-replica projected table keys
    /// (`0` frames both the checkpoint key and every owned table key).
    ReplicaScoped(ProtocolName),
}

impl TableProjectionOwner {
    pub(crate) const fn replica_name(&self) -> Option<&ProtocolName> {
        match self {
            Self::SharedSingleCheckpoint => None,
            Self::ReplicaScoped(replica) => Some(replica),
        }
    }
}

/// Metadata for one resolved state table owned by a [`TableProjector`].
#[derive(Clone, Debug)]
pub(crate) struct DeclaredTableSpec {
    pub(crate) type_id: TypeId,
    pub(crate) schema_name: &'static str,
    pub(crate) key: StreamKey,
}

/// Live read channel for one declared table inside [`ProjectionTables`].
#[derive(Clone)]
pub(crate) struct DeclaredTableChannel {
    pub(crate) type_id: TypeId,
    pub(crate) schema_name: &'static str,
    pub(crate) key: StreamKey,
    pub(crate) requests: mpsc::Sender<StateTableRequest>,
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub(crate) enum InvalidDeclaredTables {
    #[error("duplicate state table schema `{schema}` in `TableProjector::Tables`")]
    DuplicateSchema { schema: &'static str },
    #[error(
        "duplicate state table `{first}` and `{second}` resolve to the same durable table key in `TableProjector::Tables`"
    )]
    DuplicateTable {
        first: &'static str,
        second: &'static str,
    },
    #[error("state table `{schema}` key is invalid: {cause}")]
    InvalidKey {
        schema: &'static str,
        #[source]
        cause: InvalidStateTableKey,
    },
}

/// Internal descriptor for one schema entry in [`DeclaredProjectionTables`].
#[doc(hidden)]
#[derive(Clone, Copy, Debug)]
pub struct RawTableDescriptor {
    pub(crate) type_id: TypeId,
    pub(crate) schema_name: &'static str,
    pub(crate) raw_table_name: &'static str,
}

mod sealed {
    use super::{RawTableDescriptor, StateTableSchema};
    use core::any::{TypeId, type_name};

    pub trait SealedDeclaredTables: Send + Sync + 'static {
        fn push_descriptors(out: &mut Vec<RawTableDescriptor>);
    }

    pub trait SealedTableSlot<T: StateTableSchema, Index> {}

    pub(super) fn push_one<T: StateTableSchema>(out: &mut Vec<RawTableDescriptor>) {
        out.push(RawTableDescriptor {
            type_id: TypeId::of::<T>(),
            schema_name: type_name::<T>(),
            raw_table_name: T::NAME,
        });
    }
}

/// Compile-time marker for a single-table `type Tables = MyTable;`.
pub enum SingleTable {}
/// Compile-time marker for slot 0 of a multi-table `type Tables = (T0, ...);`.
pub enum TableSlot0 {}
/// Compile-time marker for slot 1 of a multi-table `type Tables = (T0, T1, ...);`.
pub enum TableSlot1 {}
/// Compile-time marker for slot 2 of a multi-table `type Tables = (T0, T1, T2, ...);`.
pub enum TableSlot2 {}
/// Compile-time marker for slot 3 of a multi-table `type Tables = (T0, T1, T2, T3);`.
pub enum TableSlot3 {}

/// Sealed compile-time set of [`StateTableSchema`] types owned exclusively by a
/// [`TableProjector`] (`T`, `(T0,)`, `(T0, T1)`, `(T0, T1, T2)`, or `(T0, T1, T2, T3)`).
pub trait DeclaredProjectionTables: sealed::SealedDeclaredTables {}

/// Sealed compile-time membership witness proving `T` is declared inside `Self` at `Index`.
pub trait HasDeclaredTable<T: StateTableSchema, Index>:
    DeclaredProjectionTables + sealed::SealedTableSlot<T, Index>
{
}

impl<T: StateTableSchema> sealed::SealedDeclaredTables for T {
    fn push_descriptors(out: &mut Vec<RawTableDescriptor>) {
        sealed::push_one::<T>(out);
    }
}
impl<T: StateTableSchema> DeclaredProjectionTables for T {}
impl<T: StateTableSchema> sealed::SealedTableSlot<T, SingleTable> for T {}
impl<T: StateTableSchema> HasDeclaredTable<T, SingleTable> for T {}

impl<T0: StateTableSchema> sealed::SealedDeclaredTables for (T0,) {
    fn push_descriptors(out: &mut Vec<RawTableDescriptor>) {
        sealed::push_one::<T0>(out);
    }
}
impl<T0: StateTableSchema> DeclaredProjectionTables for (T0,) {}
impl<T0: StateTableSchema> sealed::SealedTableSlot<T0, TableSlot0> for (T0,) {}
impl<T0: StateTableSchema> HasDeclaredTable<T0, TableSlot0> for (T0,) {}

impl<T0: StateTableSchema, T1: StateTableSchema> sealed::SealedDeclaredTables for (T0, T1) {
    fn push_descriptors(out: &mut Vec<RawTableDescriptor>) {
        sealed::push_one::<T0>(out);
        sealed::push_one::<T1>(out);
    }
}
impl<T0: StateTableSchema, T1: StateTableSchema> DeclaredProjectionTables for (T0, T1) {}
impl<T0: StateTableSchema, T1: StateTableSchema> sealed::SealedTableSlot<T0, TableSlot0>
    for (T0, T1)
{
}
impl<T0: StateTableSchema, T1: StateTableSchema> HasDeclaredTable<T0, TableSlot0> for (T0, T1) {}
impl<T0: StateTableSchema, T1: StateTableSchema> sealed::SealedTableSlot<T1, TableSlot1>
    for (T0, T1)
{
}
impl<T0: StateTableSchema, T1: StateTableSchema> HasDeclaredTable<T1, TableSlot1> for (T0, T1) {}

impl<T0, T1, T2> sealed::SealedDeclaredTables for (T0, T1, T2)
where
    T0: StateTableSchema,
    T1: StateTableSchema,
    T2: StateTableSchema,
{
    fn push_descriptors(out: &mut Vec<RawTableDescriptor>) {
        sealed::push_one::<T0>(out);
        sealed::push_one::<T1>(out);
        sealed::push_one::<T2>(out);
    }
}
impl<T0, T1, T2> DeclaredProjectionTables for (T0, T1, T2)
where
    T0: StateTableSchema,
    T1: StateTableSchema,
    T2: StateTableSchema,
{
}
impl<T0, T1, T2> sealed::SealedTableSlot<T0, TableSlot0> for (T0, T1, T2)
where
    T0: StateTableSchema,
    T1: StateTableSchema,
    T2: StateTableSchema,
{
}
impl<T0, T1, T2> HasDeclaredTable<T0, TableSlot0> for (T0, T1, T2)
where
    T0: StateTableSchema,
    T1: StateTableSchema,
    T2: StateTableSchema,
{
}
impl<T0, T1, T2> sealed::SealedTableSlot<T1, TableSlot1> for (T0, T1, T2)
where
    T0: StateTableSchema,
    T1: StateTableSchema,
    T2: StateTableSchema,
{
}
impl<T0, T1, T2> HasDeclaredTable<T1, TableSlot1> for (T0, T1, T2)
where
    T0: StateTableSchema,
    T1: StateTableSchema,
    T2: StateTableSchema,
{
}
impl<T0, T1, T2> sealed::SealedTableSlot<T2, TableSlot2> for (T0, T1, T2)
where
    T0: StateTableSchema,
    T1: StateTableSchema,
    T2: StateTableSchema,
{
}
impl<T0, T1, T2> HasDeclaredTable<T2, TableSlot2> for (T0, T1, T2)
where
    T0: StateTableSchema,
    T1: StateTableSchema,
    T2: StateTableSchema,
{
}

impl<T0, T1, T2, T3> sealed::SealedDeclaredTables for (T0, T1, T2, T3)
where
    T0: StateTableSchema,
    T1: StateTableSchema,
    T2: StateTableSchema,
    T3: StateTableSchema,
{
    fn push_descriptors(out: &mut Vec<RawTableDescriptor>) {
        sealed::push_one::<T0>(out);
        sealed::push_one::<T1>(out);
        sealed::push_one::<T2>(out);
        sealed::push_one::<T3>(out);
    }
}
impl<T0, T1, T2, T3> DeclaredProjectionTables for (T0, T1, T2, T3)
where
    T0: StateTableSchema,
    T1: StateTableSchema,
    T2: StateTableSchema,
    T3: StateTableSchema,
{
}
impl<T0, T1, T2, T3> sealed::SealedTableSlot<T0, TableSlot0> for (T0, T1, T2, T3)
where
    T0: StateTableSchema,
    T1: StateTableSchema,
    T2: StateTableSchema,
    T3: StateTableSchema,
{
}
impl<T0, T1, T2, T3> HasDeclaredTable<T0, TableSlot0> for (T0, T1, T2, T3)
where
    T0: StateTableSchema,
    T1: StateTableSchema,
    T2: StateTableSchema,
    T3: StateTableSchema,
{
}
impl<T0, T1, T2, T3> sealed::SealedTableSlot<T1, TableSlot1> for (T0, T1, T2, T3)
where
    T0: StateTableSchema,
    T1: StateTableSchema,
    T2: StateTableSchema,
    T3: StateTableSchema,
{
}
impl<T0, T1, T2, T3> HasDeclaredTable<T1, TableSlot1> for (T0, T1, T2, T3)
where
    T0: StateTableSchema,
    T1: StateTableSchema,
    T2: StateTableSchema,
    T3: StateTableSchema,
{
}
impl<T0, T1, T2, T3> sealed::SealedTableSlot<T2, TableSlot2> for (T0, T1, T2, T3)
where
    T0: StateTableSchema,
    T1: StateTableSchema,
    T2: StateTableSchema,
    T3: StateTableSchema,
{
}
impl<T0, T1, T2, T3> HasDeclaredTable<T2, TableSlot2> for (T0, T1, T2, T3)
where
    T0: StateTableSchema,
    T1: StateTableSchema,
    T2: StateTableSchema,
    T3: StateTableSchema,
{
}
impl<T0, T1, T2, T3> sealed::SealedTableSlot<T3, TableSlot3> for (T0, T1, T2, T3)
where
    T0: StateTableSchema,
    T1: StateTableSchema,
    T2: StateTableSchema,
    T3: StateTableSchema,
{
}
impl<T0, T1, T2, T3> HasDeclaredTable<T3, TableSlot3> for (T0, T1, T2, T3)
where
    T0: StateTableSchema,
    T1: StateTableSchema,
    T2: StateTableSchema,
    T3: StateTableSchema,
{
}

pub(crate) fn resolve_declared_tables<Tables: DeclaredProjectionTables, Authority>(
    streams: &Streams<Authority>,
    owner: &TableProjectionOwner,
) -> Result<Vec<DeclaredTableSpec>, InvalidDeclaredTables> {
    let mut raw = Vec::new();
    Tables::push_descriptors(&mut raw);
    let mut seen_types = BTreeSet::new();
    let mut out: Vec<DeclaredTableSpec> = Vec::with_capacity(raw.len());
    for entry in raw {
        if !seen_types.insert(entry.type_id) {
            return Err(InvalidDeclaredTables::DuplicateSchema {
                schema: entry.schema_name,
            });
        }
        let key = resolve_projected_table_key(entry.raw_table_name, streams, owner.replica_name())
            .map_err(|cause| InvalidDeclaredTables::InvalidKey {
                schema: entry.schema_name,
                cause,
            })?;
        if let Some(earlier) = out.iter().find(|spec| spec.key == key) {
            return Err(InvalidDeclaredTables::DuplicateTable {
                first: earlier.schema_name,
                second: entry.schema_name,
            });
        }
        out.push(DeclaredTableSpec {
            type_id: entry.type_id,
            schema_name: entry.schema_name,
            key,
        });
    }
    Ok(out)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PreRebuildMask {
    /// A schema-mismatch rebuild has not yet executed its first atomic table-clear
    /// commit, so pre-rebuild rows are hidden from `plan_batch`.
    Masked,
    /// Storage reflects the current projection schema.
    Live,
}

/// Read-only view of a [`TableProjector`]'s declared state tables during
/// [`TableProjector::plan_batch`].
pub struct ProjectionTables<'a, Tables: DeclaredProjectionTables> {
    channels: &'a [DeclaredTableChannel],
    mask: PreRebuildMask,
    store_fault: OnceLock<SharedError>,
    _tables: PhantomData<fn() -> Tables>,
}

impl<'a, Tables: DeclaredProjectionTables> ProjectionTables<'a, Tables> {
    pub(crate) fn new(channels: &'a [DeclaredTableChannel], mask: PreRebuildMask) -> Self {
        Self {
            channels,
            mask,
            store_fault: OnceLock::new(),
            _tables: PhantomData,
        }
    }

    pub(crate) fn into_store_fault(self) -> Option<SharedError> {
        self.store_fault.into_inner()
    }

    fn channel_for<T: StateTableSchema>(&self) -> Option<&DeclaredTableChannel> {
        let wanted = TypeId::of::<T>();
        self.channels.iter().find(|entry| entry.type_id == wanted)
    }

    /// Read `key` from declared table `T`.
    ///
    /// Returns `Ok(None)` before the first commit of a schema-mismatch rebuild
    /// so stale pre-rebuild rows are never observed.
    ///
    /// # Errors
    /// Returns [`StateTableReadError`] if the store rejects or fails the read.
    pub async fn get<T, Index>(
        &self,
        key: &TableKey,
    ) -> Result<Option<TableEntry>, StateTableReadError>
    where
        Tables: HasDeclaredTable<T, Index>,
        T: StateTableSchema,
    {
        if self.mask == PreRebuildMask::Masked {
            return Ok(None);
        }
        let Some(channel) = self.channel_for::<T>() else {
            return Err(StateTableReadError::Stopped);
        };
        let reader = StateTable::<T, ReadOnly>::new(channel.requests.clone(), channel.key.clone());
        let outcome = reader.get(key).await;
        if let Err(StateTableReadError::Store(ref cause)) = outcome {
            let _first = self.store_fault.set(cause.clone());
        }
        outcome
    }

    /// Scan `range` up to `limit` in declared table `T`.
    ///
    /// Returns an empty [`TablePage`] before the first commit of a schema-mismatch
    /// rebuild so stale pre-rebuild rows are never observed.
    ///
    /// # Errors
    /// Returns [`StateTableReadError`] if the store rejects or fails the scan.
    pub async fn scan<T, Index>(
        &self,
        range: TableRange,
        limit: ScanLimit,
    ) -> Result<TablePage, StateTableReadError>
    where
        Tables: HasDeclaredTable<T, Index>,
        T: StateTableSchema,
    {
        if self.mask == PreRebuildMask::Masked {
            return Ok(TablePage {
                entries: Vec::new(),
                next_after: None,
            });
        }
        let Some(channel) = self.channel_for::<T>() else {
            return Err(StateTableReadError::Stopped);
        };
        let reader = StateTable::<T, ReadOnly>::new(channel.requests.clone(), channel.key.clone());
        let outcome = reader.scan(range, limit).await;
        if let Err(StateTableReadError::Store(ref cause)) = outcome {
            let _first = self.store_fault.set(cause.clone());
        }
        outcome
    }
}

/// Staged state-table preconditions and mutations produced by [`TableProjector::plan_batch`],
/// committed atomically alongside the projection checkpoint.
#[derive(Clone, Debug)]
pub struct TableChangeset<Tables: DeclaredProjectionTables> {
    pub(crate) batches: BTreeMap<TypeId, TableBatchBuilder>,
    _tables: PhantomData<fn() -> Tables>,
}

impl<Tables: DeclaredProjectionTables> Default for TableChangeset<Tables> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Tables: DeclaredProjectionTables> TableChangeset<Tables> {
    /// Create an empty changeset across `Tables`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            batches: BTreeMap::new(),
            _tables: PhantomData,
        }
    }

    /// Access the [`TableBatchBuilder`] for declared table `T`.
    pub fn on<T, Index>(&mut self) -> &mut TableBatchBuilder
    where
        Tables: HasDeclaredTable<T, Index>,
        T: StateTableSchema,
    {
        self.batches.entry(TypeId::of::<T>()).or_default()
    }
}

/// Disk-backed secondary-index projector whose table writes commit atomically
/// alongside its `$all` checkpoint (`Commanded.Projections.Ecto` pattern) with
/// `O(1)` in-memory watermark footprint.
pub trait TableProjector: Send + Sync + 'static {
    /// Decoded domain event type consumed from `$all`.
    type Event: DomainEvent;
    /// Declared state table(s) owned exclusively by this projector.
    type Tables: DeclaredProjectionTables;
    /// Projector-side planning failure type (never trips store-fault escalation).
    type Error: core::error::Error + Send + Sync + 'static;

    /// Default checkpoint schema version; override or configure via
    /// [`TableProjectionHosting::schema_version`].
    const SCHEMA_VERSION: NonZeroU32 = NonZeroU32::MIN;

    /// Fast pre-decode filter on `(stream, event_type)`.
    fn accepts(&self, _stream: &StreamKey, _event_type: &str) -> bool {
        true
    }

    /// Plan atomic state-table preconditions and mutations for `batch`.
    fn plan_batch<'a>(
        &'a self,
        tables: &'a ProjectionTables<'a, Self::Tables>,
        batch: &'a [ProjectedEvent<Self::Event>],
    ) -> impl Future<Output = Result<TableChangeset<Self::Tables>, Self::Error>> + Send + 'a;
}

/// Configuration of one [`TableProjector`] for [`App::table_projection`](crate::App::table_projection).
pub struct TableProjectionHosting<P: TableProjector> {
    pub(crate) name: ProtocolName,
    pub(crate) owner: TableProjectionOwner,
    pub(crate) projector: P,
    pub(crate) schema_version: NonZeroU32,
    pub(crate) schema_policy: ProjectionSchemaPolicy,
    pub(crate) stream_filter: ProjectionStreamFilter,
}

impl<P: TableProjector> TableProjectionHosting<P> {
    /// Host `projector` under durable checkpoint `name` and ownership `owner`.
    #[must_use]
    pub const fn new(name: ProtocolName, owner: TableProjectionOwner, projector: P) -> Self {
        Self {
            name,
            owner,
            projector,
            schema_version: P::SCHEMA_VERSION,
            schema_policy: ProjectionSchemaPolicy::FailClosed,
            stream_filter: ProjectionStreamFilter::StoreScope,
        }
    }

    /// Override the durable checkpoint schema version.
    #[must_use]
    pub const fn schema_version(mut self, version: NonZeroU32) -> Self {
        self.schema_version = version;
        self
    }

    /// Choose what startup does when a stored checkpoint has a different schema version.
    #[must_use]
    pub const fn on_schema_mismatch(mut self, policy: ProjectionSchemaPolicy) -> Self {
        self.schema_policy = policy;
        self
    }

    /// Select which streams of the store this projector reads.
    #[must_use]
    pub fn filter(mut self, filter: ProjectionStreamFilter) -> Self {
        self.stream_filter = filter;
        self
    }

    /// Durable checkpoint name.
    #[must_use]
    pub const fn name(&self) -> &ProtocolName {
        &self.name
    }

    /// Ownership and replica scoping.
    #[must_use]
    pub const fn owner(&self) -> &TableProjectionOwner {
        &self.owner
    }

    pub(crate) fn checkpoint_id<Authority>(&self, streams: &Streams<Authority>) -> CheckpointId {
        let mut key = store_scoped_key(TABLE_PROJECTION_CHECKPOINT_PREFIX, streams);
        match &self.owner {
            TableProjectionOwner::SharedSingleCheckpoint => key.push(0),
            TableProjectionOwner::ReplicaScoped(replica) => {
                key.push(1);
                push_framed(&mut key, replica.as_str().as_bytes());
            }
        }
        push_framed(&mut key, self.name.as_str().as_bytes());
        key.extend_from_slice(&self.stream_filter.fingerprint());
        CheckpointId::new(&self.name, key)
    }

    pub(crate) fn selection<Authority>(
        &self,
        streams: &Streams<Authority>,
    ) -> Result<StreamSelection, UnsupportedFilter> {
        self.stream_filter.resolve(streams)
    }
}

impl<P: TableProjector> fmt::Debug for TableProjectionHosting<P> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TableProjectionHosting")
            .field("projector", &type_name::<P>())
            .field("name", &self.name)
            .field("owner", &self.owner)
            .field("schema_version", &self.schema_version)
            .field("schema_policy", &self.schema_policy)
            .field("stream_filter", &self.stream_filter)
            .finish()
    }
}

/// A store backend capable of hosting a [`TableProjector`].
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot host table projections",
    label = "expected a `PolicyInbox` backend with `WakeSource`, `AllWatermarkStore` and `AtomicProjectionStore<AllPosition>`"
)]
pub trait TableProjectionBackend:
    PolicyInbox
    + RawEventStore<AllStream: Unpin>
    + AllWatermarkStore
    + WakeSource
    + StateTableStore<
        Error = <Self as CheckpointStore<Vec<u8>, <Self as RawEventStore>::AllPosition>>::Error,
    > + AtomicProjectionStore<<Self as RawEventStore>::AllPosition>
    + 'static
{
}

impl<Backend> TableProjectionBackend for Backend where
    Backend:
        PolicyInbox
            + RawEventStore<AllStream: Unpin>
            + AllWatermarkStore
            + WakeSource
            + StateTableStore<
                Error = <Backend as CheckpointStore<
                    Vec<u8>,
                    <Backend as RawEventStore>::AllPosition,
                >>::Error,
            > + AtomicProjectionStore<<Backend as RawEventStore>::AllPosition>
            + 'static
{
}

/// A codec capable of decoding events for [`TableProjector`] `P`.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot decode the events of table projector `{P}`"
)]
pub trait TableProjectionCodec<P: TableProjector>: OwningCodec<P::Event> {}

impl<P: TableProjector, Codec: OwningCodec<P::Event>> TableProjectionCodec<P> for Codec {}
