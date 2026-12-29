//! Zero-RAM-bloat, ACID checkpoint + state-table projections
//! ([`OpenApp::table_projection`](crate::OpenApp::table_projection)).

use core::any::type_name;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::num::NonZeroU32;
use core::time::Duration;
use std::sync::{Arc, OnceLock};

use mnesis::DomainEvent;
use mnesis_store::checkpoint::CheckpointStore;
use mnesis_store::inbox::PolicyInbox;
use mnesis_store::table::{
    AtomicProjectionStore, ScanLimit, StateTableStore, TableBatchBuilder, TableEntry, TableKey,
    TablePage, TableRange,
};
use mnesis_store::{AllWatermarkStore, OwningCodec, RawEventStore, StreamKey, WakeSource};

use super::follow::Setback;
use super::mnesis_port::Streams;
use super::projection::worker::ProjectionFailure;
use super::projection::{
    CheckpointId, ProjectionSchemaPolicy, ProjectionStreamFilter, StreamSelection,
    UnsupportedFilter, push_framed, store_scoped_key,
};
use super::projection_sink::{ProjectedEvent, SinkRef};
use super::sharding::SystemTable;
use super::state_table::{
    InvalidStateTableKey, ReadOnlyStateTable, StateTable, StateTableReadError, StateTableSchema,
    TableRoute, resolve_projected_table_key,
};
use crate::ports::identity::ProtocolName;

pub(crate) use lease::{ProjectionLeader, ProjectionLease, ProjectionLeaseError};

mod lease;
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
    /// Every replica shares one checkpoint and its tables, and one of them applies the
    /// projection at a time.
    ///
    /// The others stand by. When the replica that applies it stops, or stops renewing its
    /// lease for `lease_ttl`, another one goes on from the shared checkpoint. The checkpoint
    /// is the one of [`Self::SharedSingleCheckpoint`], so a projection can change between
    /// the two.
    ClusterLease { lease_ttl: Duration },
}

impl TableProjectionOwner {
    pub(crate) const fn replica_name(&self) -> Option<&ProtocolName> {
        match self {
            Self::SharedSingleCheckpoint | Self::ClusterLease { .. } => None,
            Self::ReplicaScoped(replica) => Some(replica),
        }
    }
}

/// Cloneable handle of a hosted [`TableProjector`] that writes `Tables`: its progress, and
/// a reader of each projected table.
pub struct TableProjectionRef<Tables> {
    follower: SinkRef<Tables>,
    channels: Arc<[DeclaredTableChannel]>,
}

impl<Tables> TableProjectionRef<Tables> {
    pub(crate) fn new(follower: SinkRef<Tables>, channels: Vec<DeclaredTableChannel>) -> Self {
        Self {
            follower,
            channels: channels.into(),
        }
    }

    /// Read projected table `T`. Only its projector writes it.
    #[must_use]
    pub fn table<T, Index>(&self) -> ReadOnlyStateTable<T>
    where
        T: StateTableSchema,
        Tables: HasDeclaredTable<T, Index>,
    {
        // The channels were opened from the declaration `POSITION` counts in.
        let channel = &self.channels[<Tables as HasDeclaredTable<T, Index>>::POSITION];
        StateTable::new(channel.route.clone())
    }

    /// The projection's progress and its causal
    /// [`catch_up`](SinkRef::catch_up).
    #[must_use]
    pub const fn follower(&self) -> &SinkRef<Tables> {
        &self.follower
    }
}

impl<Tables> Clone for TableProjectionRef<Tables> {
    fn clone(&self) -> Self {
        Self {
            follower: self.follower.clone(),
            channels: Arc::clone(&self.channels),
        }
    }
}

impl<Tables> fmt::Debug for TableProjectionRef<Tables> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TableProjectionRef")
            .field("follower", &self.follower)
            .finish_non_exhaustive()
    }
}

/// One resolved state table owned by a [`TableProjector`], at its slot of
/// `TableProjector::Tables`.
#[derive(Clone, Debug)]
pub(crate) struct DeclaredTableSpec {
    pub(crate) schema_name: &'static str,
    pub(crate) key: StreamKey,
}

/// How the reads of one declared table reach its custodian.
///
/// Every list of these is in the order of `TableProjector::Tables`, so
/// [`HasDeclaredTable::POSITION`] indexes it.
#[derive(Clone)]
pub(crate) struct DeclaredTableChannel {
    pub(crate) schema_name: &'static str,
    pub(crate) route: TableRoute,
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

/// Names one schema of a [`DeclaredProjectionTables`] set.
#[doc(hidden)]
#[derive(Clone, Copy, Debug)]
pub struct RawTableDescriptor {
    pub(crate) schema_name: &'static str,
    pub(crate) raw_table_name: &'static str,
}

impl RawTableDescriptor {
    fn of<T: StateTableSchema>() -> Self {
        Self {
            schema_name: type_name::<T>(),
            raw_table_name: T::NAME,
        }
    }
}

mod sealed {
    use super::{RawTableDescriptor, StateTableSchema};

    pub trait SealedDeclaredTables: Send + Sync + 'static {
        /// One descriptor per table, in slot order.
        fn descriptors() -> Vec<RawTableDescriptor>;
    }

    pub trait SealedTableSlot<T: StateTableSchema, Index> {}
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
    /// The slot of `T`, counted from 0 in the order the tables are declared.
    const POSITION: usize;
}

impl<T: StateTableSchema> sealed::SealedDeclaredTables for T {
    fn descriptors() -> Vec<RawTableDescriptor> {
        vec![RawTableDescriptor::of::<T>()]
    }
}
impl<T: StateTableSchema> DeclaredProjectionTables for T {}
impl<T: StateTableSchema> sealed::SealedTableSlot<T, SingleTable> for T {}
impl<T: StateTableSchema> HasDeclaredTable<T, SingleTable> for T {
    const POSITION: usize = 0;
}

macro_rules! declare_table_slot {
    ($tables:ty, [$($all:ident),+], $table:ident, $slot:ident, $position:literal) => {
        impl<$($all: StateTableSchema),+> sealed::SealedTableSlot<$table, $slot> for $tables {}
        impl<$($all: StateTableSchema),+> HasDeclaredTable<$table, $slot> for $tables {
            const POSITION: usize = $position;
        }
    };
}

macro_rules! declare_table_set {
    ($($table:ident),+) => {
        impl<$($table: StateTableSchema),+> sealed::SealedDeclaredTables for ($($table,)+) {
            fn descriptors() -> Vec<RawTableDescriptor> {
                vec![$(RawTableDescriptor::of::<$table>()),+]
            }
        }
        impl<$($table: StateTableSchema),+> DeclaredProjectionTables for ($($table,)+) {}
    };
}

declare_table_set!(T0);
declare_table_slot!((T0,), [T0], T0, TableSlot0, 0);

declare_table_set!(T0, T1);
declare_table_slot!((T0, T1), [T0, T1], T0, TableSlot0, 0);
declare_table_slot!((T0, T1), [T0, T1], T1, TableSlot1, 1);

declare_table_set!(T0, T1, T2);
declare_table_slot!((T0, T1, T2), [T0, T1, T2], T0, TableSlot0, 0);
declare_table_slot!((T0, T1, T2), [T0, T1, T2], T1, TableSlot1, 1);
declare_table_slot!((T0, T1, T2), [T0, T1, T2], T2, TableSlot2, 2);

declare_table_set!(T0, T1, T2, T3);
declare_table_slot!((T0, T1, T2, T3), [T0, T1, T2, T3], T0, TableSlot0, 0);
declare_table_slot!((T0, T1, T2, T3), [T0, T1, T2, T3], T1, TableSlot1, 1);
declare_table_slot!((T0, T1, T2, T3), [T0, T1, T2, T3], T2, TableSlot2, 2);
declare_table_slot!((T0, T1, T2, T3), [T0, T1, T2, T3], T3, TableSlot3, 3);

pub(crate) fn resolve_declared_tables<Tables: DeclaredProjectionTables, Authority>(
    streams: &Streams<Authority>,
    owner: &TableProjectionOwner,
) -> Result<Vec<DeclaredTableSpec>, InvalidDeclaredTables> {
    let mut resolved: Vec<DeclaredTableSpec> = Vec::new();
    for declared in Tables::descriptors() {
        let key =
            resolve_projected_table_key(declared.raw_table_name, streams, owner.replica_name())
                .map_err(|cause| InvalidDeclaredTables::InvalidKey {
                    schema: declared.schema_name,
                    cause,
                })?;
        if let Some(earlier) = resolved.iter().find(|spec| spec.key == key) {
            let (first, second) = (earlier.schema_name, declared.schema_name);
            return Err(if first == second {
                InvalidDeclaredTables::DuplicateSchema { schema: first }
            } else {
                InvalidDeclaredTables::DuplicateTable { first, second }
            });
        }
        resolved.push(DeclaredTableSpec {
            schema_name: declared.schema_name,
            key,
        });
    }
    Ok(resolved)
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
    interrupted: OnceLock<Setback>,
    _tables: PhantomData<fn() -> Tables>,
}

impl<'a, Tables: DeclaredProjectionTables> ProjectionTables<'a, Tables> {
    pub(crate) const fn new(channels: &'a [DeclaredTableChannel], mask: PreRebuildMask) -> Self {
        Self {
            channels,
            mask,
            interrupted: OnceLock::new(),
            _tables: PhantomData,
        }
    }

    /// The first store answer that makes this plan void, whatever the projector
    /// concluded from it.
    pub(crate) fn into_interruption(self) -> Option<Setback> {
        self.interrupted.into_inner()
    }

    fn reader<T, Index>(&self) -> Result<ReadOnlyStateTable<T>, StateTableReadError>
    where
        Tables: HasDeclaredTable<T, Index>,
        T: StateTableSchema,
    {
        self.channels
            .get(<Tables as HasDeclaredTable<T, Index>>::POSITION)
            .map(|channel| StateTable::new(channel.route.clone()))
            .ok_or(StateTableReadError::Stopped)
    }

    fn observe<Rows>(
        &self,
        outcome: Result<Rows, StateTableReadError>,
    ) -> Result<Rows, StateTableReadError> {
        let setback = match &outcome {
            Err(StateTableReadError::Store(cause)) => Some(Setback::Failed(
                ProjectionFailure::shared_store(cause.clone()),
            )),
            // The projector saw no rows, so no event it was given may count as applied.
            Err(StateTableReadError::NotApplied(_) | StateTableReadError::Stopped) => {
                Some(Setback::Refused)
            }
            Ok(_) | Err(StateTableReadError::Rejected(_)) => None,
        };
        if let Some(setback) = setback {
            let _first_stays = self.interrupted.set(setback);
        }
        outcome
    }

    /// Read `key` from declared table `T`.
    ///
    /// Returns `Ok(None)` before the first commit of a schema-mismatch rebuild
    /// so stale pre-rebuild rows are never observed.
    ///
    /// # Errors
    /// Returns [`StateTableReadError`] if the store refuses or fails the read.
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
        let table = self.reader::<T, Index>()?;
        self.observe(table.get(key).await)
    }

    /// Scan `range` up to `limit` in declared table `T`.
    ///
    /// Returns an empty [`TablePage`] before the first commit of a schema-mismatch
    /// rebuild so stale pre-rebuild rows are never observed.
    ///
    /// # Errors
    /// Returns [`StateTableReadError`] if the store refuses or fails the scan.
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
        let table = self.reader::<T, Index>()?;
        self.observe(table.scan(range, limit).await)
    }
}

/// Staged state-table preconditions and mutations produced by [`TableProjector::plan_batch`],
/// committed atomically alongside the projection checkpoint.
#[derive(Clone, Debug)]
pub struct TableChangeset<Tables: DeclaredProjectionTables> {
    /// One slot per table that was written, up to the highest such slot.
    slots: Vec<Option<TableBatchBuilder>>,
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
            slots: Vec::new(),
            _tables: PhantomData,
        }
    }

    /// Access the [`TableBatchBuilder`] for declared table `T`.
    pub fn on<T, Index>(&mut self) -> &mut TableBatchBuilder
    where
        Tables: HasDeclaredTable<T, Index>,
        T: StateTableSchema,
    {
        let position = <Tables as HasDeclaredTable<T, Index>>::POSITION;
        while self.slots.len() <= position {
            self.slots.push(None);
        }
        self.slots[position].get_or_insert_default()
    }

    /// The written tables, in the order the projector declared them.
    pub(crate) fn into_slots(self) -> impl Iterator<Item = Option<TableBatchBuilder>> {
        self.slots.into_iter()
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
    fn plan_batch(
        &self,
        tables: &ProjectionTables<'_, Self::Tables>,
        batch: &[ProjectedEvent<Self::Event>],
    ) -> impl Future<Output = Result<TableChangeset<Self::Tables>, Self::Error>> + Send;
}

/// Configuration of one [`TableProjector`] for [`OpenApp::table_projection`](crate::OpenApp::table_projection).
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
            TableProjectionOwner::SharedSingleCheckpoint
            | TableProjectionOwner::ClusterLease { .. } => key.push(0),
            TableProjectionOwner::ReplicaScoped(replica) => {
                key.push(1);
                push_framed(&mut key, replica.as_str().as_bytes());
            }
        }
        push_framed(&mut key, self.name.as_str().as_bytes());
        key.extend_from_slice(&self.stream_filter.fingerprint());
        CheckpointId::new(&self.name, key)
    }

    /// This replica's part in the election for `checkpoint`, when replicas elect one.
    pub(crate) fn lease<Authority>(
        &self,
        streams: &Streams<Authority>,
        checkpoint: &CheckpointId,
    ) -> Result<Option<ProjectionLease>, ProjectionLeaseError> {
        let TableProjectionOwner::ClusterLease { lease_ttl } = self.owner else {
            return Ok(None);
        };
        let table = SystemTable::ProjectionLeases.key(streams);
        ProjectionLease::new(table, checkpoint, lease_ttl).map(Some)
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

#[cfg(test)]
mod tests {
    use super::{
        HasDeclaredTable, SingleTable, StateTableSchema, TableChangeset, TableSlot0, TableSlot1,
        TableSlot2,
    };

    struct Orders;
    impl StateTableSchema for Orders {
        const NAME: &'static str = "orders";
    }
    struct Totals;
    impl StateTableSchema for Totals {
        const NAME: &'static str = "totals";
    }
    struct Owners;
    impl StateTableSchema for Owners {
        const NAME: &'static str = "owners";
    }

    type Three = (Orders, Totals, Owners);

    #[test]
    fn positions_follow_the_order_of_declaration() {
        assert_eq!(
            <Orders as HasDeclaredTable<Orders, SingleTable>>::POSITION,
            0
        );
        assert_eq!(<Three as HasDeclaredTable<Orders, TableSlot0>>::POSITION, 0);
        assert_eq!(<Three as HasDeclaredTable<Totals, TableSlot1>>::POSITION, 1);
        assert_eq!(<Three as HasDeclaredTable<Owners, TableSlot2>>::POSITION, 2);
    }

    #[test]
    fn a_changeset_keeps_each_batch_in_its_own_slot() {
        let mut changes = TableChangeset::<Three>::new();
        let _owners = changes.on::<Owners, _>();
        let _orders = changes.on::<Orders, _>();
        let written: Vec<bool> = changes.into_slots().map(|slot| slot.is_some()).collect();
        assert_eq!(written, [true, false, true]);
    }
}
