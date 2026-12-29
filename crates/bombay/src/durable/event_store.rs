//! The one event store an application hosts its aggregates on.

use core::convert::Infallible;
use core::fmt;
use core::marker::PhantomData;
use std::sync::Arc;

use mnesis_store::inbox::PolicyInbox;
use mnesis_store::{JsonCodec, Store};

use crate::domain::placement::ShardCount;
use crate::entity::{DirectoryConfig, EntityCapacity};
use crate::ports::placement::MigrationAuthorityPort;

use super::fault_escalation::StoreFaultEscalation;
use super::mnesis_port::{Assigned, FamilyPort, Streams};
use super::sharding::ShardLayout;
use super::{AssignedKeys, DurabilityMode, Namespace, NoMigration, WithMigration};

/// How an application's aggregates use one Mnesis store.
///
/// The defaults suit a store dedicated to one aggregate: JSON events,
/// dedicated stream keys (`Aggregate::Id` bytes), [`DirectoryConfig::default`]
/// and [`EntityCapacity::standard`]. Pass the store itself to
/// [`App::store`](crate::App::store) for those defaults.
///
/// When one application registers more than one aggregate on the same store,
/// give each aggregate its own family name via
/// [`Hosted::family`](crate::durable::Hosted::family) (or its own
/// [`Hosted::namespace`](crate::durable::Hosted::namespace)) so their stream
/// keys, writer epochs and placement scopes stay isolated.
///
/// ```
/// # use bombay_durable_drivers::memory as mnesis_inmemory;
/// use bombay::durable::StoreConfig;
/// use mnesis_inmemory::InMemoryStore;
/// use mnesis_store::Store;
///
/// let config = StoreConfig::new(Store::new(InMemoryStore::new()));
/// let _app = bombay::App::begin().store(config);
/// ```
pub struct StoreConfig<Backend, Codec = JsonCodec, Authority = Infallible, Mig = NoMigration> {
    store: Store<Backend>,
    codec: Codec,
    streams: Streams<Authority>,
    directory: DirectoryConfig,
    capacity: EntityCapacity,
    fault_escalation: StoreFaultEscalation,
    layout: ShardLayout,
    migration: PhantomData<fn() -> Mig>,
}

impl<Backend> StoreConfig<Backend> {
    /// Use `store` with JSON events, dedicated stream keys, and standard
    /// directory and resident capacity.
    #[must_use]
    pub fn new(store: Store<Backend>) -> Self {
        Self {
            store,
            codec: JsonCodec::default(),
            streams: Streams::Dedicated,
            directory: DirectoryConfig::default(),
            capacity: EntityCapacity::standard(),
            fault_escalation: StoreFaultEscalation::default(),
            layout: ShardLayout::default(),
            migration: PhantomData,
        }
    }
}

impl<Backend: Default> StoreConfig<Backend> {
    /// A new default backend with the settings of [`Self::new`]: 256 shards, so that a
    /// cluster can share the store later.
    #[must_use]
    pub fn standard() -> Self {
        Self::new(Store::new(Backend::default()))
    }
}

impl<Backend: Default> Default for StoreConfig<Backend> {
    fn default() -> Self {
        Self::standard()
    }
}

impl<Backend, Codec, Authority, Mig> StoreConfig<Backend, Codec, Authority, Mig> {
    /// Encode and decode events with `codec` instead of JSON.
    #[must_use]
    pub fn codec<Next>(self, codec: Next) -> StoreConfig<Backend, Next, Authority, Mig> {
        StoreConfig {
            store: self.store,
            codec,
            streams: self.streams,
            directory: self.directory,
            capacity: self.capacity,
            fault_escalation: self.fault_escalation,
            layout: self.layout,
            migration: PhantomData,
        }
    }

    /// Configure how the node reacts to fatal durability or persistence faults (`B5`).
    #[must_use]
    pub const fn fault_escalation(mut self, policy: StoreFaultEscalation) -> Self {
        self.fault_escalation = policy;
        self
    }

    /// Divide the store's entities into `count` virtual shards instead of 256.
    ///
    /// The store records the count with its first clustered family or transaction. A node
    /// configured for another one then refuses to host a clustered family, and its
    /// transactions end with [`TransactionError::Layout`](super::TransactionError::Layout).
    #[must_use]
    pub const fn shards(mut self, count: ShardCount) -> Self {
        self.layout = ShardLayout::Sharded(count);
        self
    }

    /// Declare that only one node will ever use this store.
    ///
    /// A transaction may then span entities of any shard keys, and no family can be
    /// [`cluster_sharded`](crate::durable::DurableStateHosting::cluster_sharded). Like a
    /// count, this is recorded in the store for good.
    #[must_use]
    pub const fn unsharded_singleton(mut self) -> Self {
        self.layout = ShardLayout::UnshardedSingleton;
        self
    }

    /// Set the default sharded directory configuration for aggregates on this store.
    #[must_use]
    pub const fn directory(mut self, directory: DirectoryConfig) -> Self {
        self.directory = directory;
        self
    }

    /// Set the default resident and concurrent-hydration capacity for aggregates on this store.
    #[must_use]
    pub const fn capacity(mut self, capacity: EntityCapacity) -> Self {
        self.capacity = capacity;
        self
    }
}

impl<Backend, Codec> StoreConfig<Backend, Codec> {
    /// Partition a shared store by deployment, tenant, family and controller.
    /// This host alone writes the namespace.
    ///
    /// When hosting multiple aggregates on this store, give each aggregate its
    /// own [`Hosted::family`](crate::durable::Hosted::family) name.
    #[must_use]
    pub fn namespace(self, namespace: Namespace) -> Self {
        Self {
            streams: Streams::Shared {
                namespace,
                mode: DurabilityMode::Local,
            },
            ..self
        }
    }

    /// Partition a shared store by `namespace` and let `authority` assign each
    /// Entity's writer. `keys` selects the stable native stream key format.
    ///
    /// The store starts without planned migration; add [`with_migration`](Self::with_migration)
    /// when `authority` also records migrations.
    #[must_use]
    pub fn assigned<Authority>(
        self,
        namespace: Namespace,
        authority: Authority,
        keys: AssignedKeys,
    ) -> StoreConfig<Backend, Codec, Authority> {
        StoreConfig {
            store: self.store,
            codec: self.codec,
            streams: Streams::Shared {
                namespace,
                mode: DurabilityMode::Assigned(Assigned::new(authority, keys)),
            },
            directory: self.directory,
            capacity: self.capacity,
            fault_escalation: self.fault_escalation,
            layout: self.layout,
            migration: PhantomData,
        }
    }
}

impl<Backend, Codec, Authority> StoreConfig<Backend, Codec, Authority>
where
    Authority: MigrationAuthorityPort,
{
    /// Let the assigned authority record planned migrations, so
    /// [`EntityRef::quiesce`](crate::durable::EntityRef::quiesce) can hand an Entity over.
    #[must_use]
    pub fn with_migration(self) -> StoreConfig<Backend, Codec, Authority, WithMigration> {
        StoreConfig {
            store: self.store,
            codec: self.codec,
            streams: self.streams,
            directory: self.directory,
            capacity: self.capacity,
            fault_escalation: self.fault_escalation,
            layout: self.layout,
            migration: PhantomData,
        }
    }
}

impl<Backend, Codec, Authority, Mig> fmt::Debug for StoreConfig<Backend, Codec, Authority, Mig> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StoreConfig")
            .finish_non_exhaustive()
    }
}

/// The store an [`App`](crate::App) hosts its aggregates on, after
/// [`App::store`](crate::App::store).
pub struct ConfiguredStore<Backend, Codec = JsonCodec, Authority = Infallible, Mig = NoMigration> {
    pub(crate) family: Arc<FamilyPort<Backend, Codec, Authority, Mig>>,
    pub(crate) directory: DirectoryConfig,
    pub(crate) capacity: EntityCapacity,
    pub(crate) layout: ShardLayout,
}

impl<Backend, Codec, Authority, Mig> Clone for ConfiguredStore<Backend, Codec, Authority, Mig> {
    fn clone(&self) -> Self {
        Self {
            family: Arc::clone(&self.family),
            directory: self.directory,
            capacity: self.capacity,
            layout: self.layout,
        }
    }
}

impl<Backend, Codec, Authority, Mig> fmt::Debug
    for ConfiguredStore<Backend, Codec, Authority, Mig>
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConfiguredStore")
            .finish_non_exhaustive()
    }
}

/// The [`ConfiguredStore`] that [`App::store`](crate::App::store) makes of `S`.
pub type StoreOf<S, Kind> = ConfiguredStore<
    <S as IntoEventStore<Kind>>::Backend,
    <S as IntoEventStore<Kind>>::Codec,
    <S as IntoEventStore<Kind>>::Authority,
    <S as IntoEventStore<Kind>>::Migration,
>;

/// A value [`App::store`](crate::App::store) accepts: a raw Mnesis backend, a
/// [`Store`], or a [`StoreConfig`].
///
/// `Kind` is always inferred.
#[allow(
    private_bounds,
    reason = "planned-migration dispatch is sealed to NoMigration and WithMigration"
)]
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a Mnesis event store",
    label = "expected a `PolicyInbox` backend, a `mnesis_store::Store` or a `StoreConfig`",
    note = "Bombay needs the guarded command inbox (`mnesis_store::inbox::PolicyInbox`) to fence writers"
)]
pub trait IntoEventStore<Kind> {
    /// The native backend.
    type Backend: PolicyInbox + 'static;
    /// The event codec.
    type Codec: Send + Sync + 'static;
    /// The writer authority.
    type Authority: Send + Sync + 'static;
    /// Whether the authority records planned migrations: [`NoMigration`] or [`WithMigration`].
    type Migration: super::migration::MigrationSupport<Self::Authority>;

    /// The complete configuration.
    fn into_config(
        self,
    ) -> StoreConfig<Self::Backend, Self::Codec, Self::Authority, Self::Migration>;
}

/// [`IntoEventStore`] kind of a raw backend such as `InMemoryStore`.
pub enum FromBackend {}
/// [`IntoEventStore`] kind of a [`Store`].
pub enum FromStore {}
/// [`IntoEventStore`] kind of a [`StoreConfig`].
pub enum FromConfig {}

impl<Backend: PolicyInbox + 'static> IntoEventStore<FromBackend> for Backend {
    type Backend = Backend;
    type Codec = JsonCodec;
    type Authority = Infallible;
    type Migration = NoMigration;

    fn into_config(self) -> StoreConfig<Backend> {
        StoreConfig::new(Store::new(self))
    }
}

impl<Backend: PolicyInbox + 'static> IntoEventStore<FromStore> for Store<Backend> {
    type Backend = Backend;
    type Codec = JsonCodec;
    type Authority = Infallible;
    type Migration = NoMigration;

    fn into_config(self) -> StoreConfig<Backend> {
        StoreConfig::new(self)
    }
}

#[allow(
    private_bounds,
    reason = "planned-migration dispatch is sealed to NoMigration and WithMigration"
)]
impl<Backend, Codec, Authority, Mig> IntoEventStore<FromConfig>
    for StoreConfig<Backend, Codec, Authority, Mig>
where
    Backend: PolicyInbox + 'static,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: super::migration::MigrationSupport<Authority>,
{
    type Backend = Backend;
    type Codec = Codec;
    type Authority = Authority;
    type Migration = Mig;

    fn into_config(self) -> Self {
        self
    }
}

impl<Backend, Codec, Authority, Mig> StoreConfig<Backend, Codec, Authority, Mig> {
    pub(crate) fn configure(self) -> ConfiguredStore<Backend, Codec, Authority, Mig> {
        ConfiguredStore {
            family: Arc::new(FamilyPort::new(
                self.store,
                self.codec,
                self.streams,
                self.fault_escalation,
            )),
            directory: self.directory,
            capacity: self.capacity,
            layout: self.layout,
        }
    }
}
