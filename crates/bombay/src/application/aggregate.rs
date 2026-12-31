//! `#[mnesis::aggregate]` types hosted on an application's store.

use core::any::type_name;
use core::fmt;
use core::num::NonZeroU64;
use core::time::Duration;
use std::sync::Arc;

use mnesis::Handle;
use mnesis_store::JsonCodec;

use super::custody::FamilyNode;
use super::durable_state::ShardGroupOpening;
use super::follower::{FaultReporting, start_follower};
use super::identity::{AppIdentity, ApplicationIdentity};
use super::inspect::EntityFamilyKind;
use super::registration::{EntryKey, Registration, StartEntry, StartupError, StartupRefusal};
use super::store_claim::StoreClaim;
use super::store_state::HasStore;
use super::{Custody, OpenApp};
use crate::domain::auth::ProtocolName;
use crate::durable::family_port::{FamilyHandle, HostedFamily};
use crate::durable::mnesis_port::{
    FamilyPort, IdOf, Mnesis, Streams, compute_stream_scope, resolve_aggregate_partition,
};
use crate::durable::replay::SnapshotPolicy;
pub use crate::durable::replay::{BackendSnapshots, CustomSnapshots, NoSnapshots};
use crate::durable::sharding::{
    ForwardServer, ForwardTerms, ForwardedCommands, OfferedFamily, ShardLayout, ShardPlacement,
};
use crate::durable::{
    ConfiguredStore, DurableStoreBackend, Entities, EventCodec, Hosted, Namespace, RoutedAggregate,
    RoutedCommand, ShardLeaseConfig, list_aggregate_command, wire_family,
};
use crate::entity::durable::DurableEntity;
use crate::entity::{DirectoryConfig, EntityCapacity, InstalledEntityFamily};
use crate::terminal::RetiredFamily;

/// Per-aggregate hosting overrides for [`OpenApp::entity`](crate::OpenApp::entity):
/// family isolation, namespace, resident capacity, directory shards, snapshot
/// cadence and idle passivation.
pub struct AggregateHosting<A: Hosted, Snap = NoSnapshots> {
    family: Option<ProtocolName>,
    namespace: Option<Namespace>,
    directory: Option<DirectoryConfig>,
    capacity: Option<EntityCapacity>,
    idle_passivate_after: Option<Duration>,
    snapshots: Snap,
    cluster: Option<ShardLeaseConfig>,
    routed: ForwardedCommands<Entities<A>>,
}

impl<A: Hosted> AggregateHosting<A> {
    /// Begin customizing aggregate `A` before passing it to
    /// [`OpenApp::entity`](crate::OpenApp::entity).
    #[must_use]
    pub fn new(_aggregate: A) -> Self {
        Self {
            family: None,
            namespace: None,
            directory: None,
            capacity: None,
            idle_passivate_after: None,
            cluster: None,
            snapshots: NoSnapshots,
            routed: ForwardedCommands::none(),
        }
    }
}

impl<A: Hosted, Snap> AggregateHosting<A, Snap> {
    /// Isolate this aggregate's stream keys and placement scope under `family`.
    #[must_use]
    pub fn family(mut self, family: ProtocolName) -> Self {
        self.family = Some(family);
        self
    }

    /// Override the full [`Namespace`] this aggregate uses on the store.
    #[must_use]
    pub fn namespace(mut self, namespace: Namespace) -> Self {
        self.namespace = Some(namespace);
        self
    }

    /// Override this aggregate's resident and concurrent-hydration capacity.
    #[must_use]
    pub const fn capacity(mut self, capacity: EntityCapacity) -> Self {
        self.capacity = Some(capacity);
        self
    }

    /// Override this aggregate's sharded directory configuration.
    #[must_use]
    pub const fn directory(mut self, directory: DirectoryConfig) -> Self {
        self.directory = Some(directory);
        self
    }

    /// Automatically passivate quiescent aggregate entities after `idle_after`
    /// when their mailbox and pending commits are completely empty (`B14`).
    #[must_use]
    pub const fn idle_passivate_after(mut self, idle_after: Duration) -> Self {
        self.idle_passivate_after = Some(idle_after);
        self
    }

    /// Serve each Entity on the one node of a cluster that holds its shard.
    ///
    /// A command on any other node is refused with
    /// [`AuthorityError::Shard`](crate::durable::AuthorityError::Shard), which names the
    /// owner, and [`EntityRef::handle_routed`](crate::durable::EntityRef::handle_routed)
    /// sends the command to it. When a shard moves, its new owner claims each stream before it
    /// writes, so a node that lost the shard cannot append to it.
    #[must_use]
    pub fn cluster_sharded(mut self, config: ShardLeaseConfig) -> Self {
        self.cluster = Some(config);
        self
    }

    /// Accept `Command`, and reads of the state, from the other nodes of the cluster.
    ///
    /// `EXTRA` is that of the aggregate's [`Handle<Command, EXTRA>`](mnesis::Handle), and
    /// may be written `_`. The nodes name the aggregate by its [`Self::family`], or else by
    /// the path of its type, which then must be the same in every node's binary.
    #[must_use]
    pub fn route<Command, const EXTRA: usize>(mut self) -> Self
    where
        A: RoutedAggregate + Handle<Command, EXTRA>,
        Command: RoutedCommand<A>,
    {
        list_aggregate_command::<A, Command, EXTRA>(&mut self.routed);
        self
    }

    /// Persist aggregate state snapshots every `cadence` events using the store
    /// backend's native [`SnapshotStore`](mnesis_store::SnapshotStore) (`B14`).
    #[must_use]
    pub fn snapshot_every(self, cadence: NonZeroU64) -> AggregateHosting<A, BackendSnapshots> {
        self.with_snapshot_policy(BackendSnapshots { cadence })
    }

    /// Persist aggregate state snapshots every `cadence` events into an explicit
    /// [`SnapshotStore`](mnesis_store::SnapshotStore) such as `InMemorySnapshotStore` (`B14`).
    #[must_use]
    pub fn snapshot_every_with<SS>(
        self,
        cadence: NonZeroU64,
        snapshot_store: SS,
    ) -> AggregateHosting<A, CustomSnapshots<SS>> {
        self.with_snapshot_policy(CustomSnapshots {
            cadence,
            store: Arc::new(snapshot_store),
        })
    }

    /// Replace the snapshot policy with one the caller already built.
    pub(super) fn with_snapshot_policy<NextSnap>(
        self,
        snapshots: NextSnap,
    ) -> AggregateHosting<A, NextSnap> {
        AggregateHosting {
            family: self.family,
            namespace: self.namespace,
            directory: self.directory,
            capacity: self.capacity,
            idle_passivate_after: self.idle_passivate_after,
            cluster: self.cluster,
            snapshots,
            routed: self.routed,
        }
    }

    /// This configuration resolved against `store`, whose directory and capacity it
    /// inherits where it sets none.
    pub(super) fn hosted_on<Backend, Codec>(
        self,
        store: &ConfiguredStore<Backend, Codec>,
    ) -> HostedAggregate<A, Backend, Codec, Snap> {
        HostedAggregate {
            store_family: Arc::clone(&store.family),
            family_override: self.family,
            namespace_override: self.namespace,
            directory: self.directory.unwrap_or(store.directory),
            capacity: self.capacity.unwrap_or(store.capacity),
            idle_passivate_after: self.idle_passivate_after,
            cluster: self.cluster,
            snapshots: self.snapshots,
            layout: store.layout,
            routed: self.routed,
        }
    }
}

impl<A: Hosted, Snap> fmt::Debug for AggregateHosting<A, Snap> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AggregateHosting")
            .field("aggregate", &type_name::<A>())
            .field("family", &self.family)
            .finish_non_exhaustive()
    }
}

/// The stream space the Entity family of `aggregate` claims on a store using `streams`.
pub(super) fn family_claim(
    streams: &Streams,
    aggregate: &'static str,
    family_override: Option<ProtocolName>,
    namespace_override: Option<Namespace>,
) -> StoreClaim {
    let (namespace, dedicated_family) =
        resolve_aggregate_partition(streams, family_override, namespace_override);
    StoreClaim::Streams {
        aggregate,
        scope: compute_stream_scope(namespace.as_ref(), dedicated_family.as_ref()),
    }
}

/// One aggregate registered on an application, hosted as one actor per ID.
pub(crate) struct HostedAggregate<A: Hosted, Backend, Codec = JsonCodec, Snap = NoSnapshots> {
    store_family: Arc<FamilyPort<Backend, Codec>>,
    family_override: Option<ProtocolName>,
    namespace_override: Option<Namespace>,
    directory: DirectoryConfig,
    capacity: EntityCapacity,
    idle_passivate_after: Option<Duration>,
    snapshots: Snap,
    cluster: Option<ShardLeaseConfig>,
    layout: ShardLayout,
    routed: ForwardedCommands<Entities<A>>,
}

impl<A, Backend, Codec, Snap, Identity> Registration<Identity>
    for HostedAggregate<A, Backend, Codec, Snap>
where
    A: Hosted,
    Backend: DurableStoreBackend,
    Codec: EventCodec<A>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
    Identity: AppIdentity,
{
    type Started = Entities<A>;
}

impl<A, Backend, Codec, Snap, Identity> StartEntry<Identity>
    for HostedAggregate<A, Backend, Codec, Snap>
where
    A: Hosted,
    Backend: DurableStoreBackend,
    Codec: EventCodec<A>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
    Identity: AppIdentity,
{
    fn keys() -> Vec<EntryKey> {
        vec![EntryKey::of::<A>()]
    }

    fn store_claims(&self) -> Vec<StoreClaim> {
        vec![family_claim(
            &self.store_family.streams,
            type_name::<A>(),
            self.family_override.clone(),
            self.namespace_override.clone(),
        )]
    }

    async fn start(
        self,
        custody: &mut Custody,
        _identity: &mut Identity::Opened,
    ) -> Result<Self::Started, StartupRefusal> {
        let label = type_name::<A>();
        custody.attach_store_fault_monitor(&self.store_family.fault_monitor);
        let placement = match &self.cluster {
            None => ShardPlacement::Local(self.layout),
            Some(config) => {
                let group = ShardGroupOpening {
                    label,
                    family: &self.store_family,
                    layout: self.layout,
                    config,
                };
                group.join(custody).await?
            }
        };
        let monitor = Arc::clone(&self.store_family.fault_monitor);
        let limit = self.cluster.as_ref().map(ShardLeaseConfig::forwards);
        let group = placement.clerk().map(|clerk| clerk.group().clone());
        let port = Mnesis::hosted_with(
            self.store_family,
            self.family_override,
            self.namespace_override,
        )
        .with_snapshots(self.snapshots)
        .placed_by(placement);

        let installed = InstalledEntityFamily::install(
            DurableEntity::new(port.clone()).with_idle_passivate_after(self.idle_passivate_after),
            self.directory,
            self.capacity,
            Arc::clone(&custody.host().spaces),
            custody.entities(),
        );
        let entities = installed.entities();
        let family = FamilyNode {
            name: type_name::<A>(),
            kind: EntityFamilyKind::DurableAggregate,
            metrics: entities.metric_state(),
        };
        custody.retire_family(
            family,
            Box::new(move |deadline| {
                Box::pin(async move {
                    RetiredFamily::new::<A, IdOf<A>>(
                        type_name::<A>(),
                        installed.retire(deadline).await,
                    )
                })
            }),
        );

        let hosted = Entities::new(FamilyHandle::new(HostedFamily::new(
            entities,
            port,
            custody.host().allocations.clone(),
        )));
        if let Some((group, limit)) = group.zip(limit) {
            let terms = ForwardTerms {
                group,
                family: wire_family::<A>(hosted.addressing()),
                limit,
            };
            if let Some(OfferedFamily { server, offer }) =
                ForwardServer::open(terms, hosted.clone(), self.routed)
            {
                custody.shard_groups.offer(offer);
                let faults = FaultReporting {
                    policy: monitor.default_policy(),
                    monitor,
                };
                start_follower(label, server, faults, custody).await?;
            }
        }
        Ok(hosted)
    }
}

/// What [`OpenApp::entity`](crate::OpenApp::entity) hosts: an `#[mnesis::aggregate]`, or
/// its [`AggregateHosting`].
pub trait IntoAggregateHosting {
    /// The aggregate, hosted as one actor per ID.
    type Aggregate: Hosted;
    /// Where its state snapshots go.
    type Snapshots;

    /// The complete configuration.
    fn into_hosting(self) -> AggregateHosting<Self::Aggregate, Self::Snapshots>;
}

impl<A: Hosted> IntoAggregateHosting for A {
    type Aggregate = Self;
    type Snapshots = NoSnapshots;

    fn into_hosting(self) -> AggregateHosting<Self> {
        AggregateHosting::new(self)
    }
}

impl<A: Hosted, Snap> IntoAggregateHosting for AggregateHosting<A, Snap> {
    type Aggregate = A;
    type Snapshots = Snap;

    fn into_hosting(self) -> Self {
        self
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens an application's identity and starts what is hosted"
)]
impl<Backend, Codec, IdentityState>
    OpenApp<HasStore<ConfiguredStore<Backend, Codec>>, IdentityState>
where
    Backend: DurableStoreBackend,
    Codec: Send + Sync + 'static,
    IdentityState: ApplicationIdentity,
{
    /// Host an event-sourced aggregate on this application's store, one serialized actor per
    /// ID, and return the handle of its family.
    ///
    /// Pass the aggregate itself, or its [`Hosted::hosting`] with a family name, capacity,
    /// idle passivation or snapshots of its own.
    ///
    /// # Errors
    /// As [`OpenApp::actor`].
    pub async fn entity<Host>(
        &mut self,
        aggregate: Host,
    ) -> Result<Entities<Host::Aggregate>, StartupError>
    where
        Host: IntoAggregateHosting,
        Host::Snapshots: SnapshotPolicy<Backend, Host::Aggregate, Codec>,
        Codec: EventCodec<Host::Aggregate>,
    {
        let hosted = aggregate.into_hosting().hosted_on(&self.store.configured);
        self.start(hosted).await
    }
}
