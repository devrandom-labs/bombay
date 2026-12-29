//! Configuration of one [`DurableState`] family.

use core::any::type_name;
use core::fmt;
use core::marker::PhantomData;
use core::time::Duration;

use mnesis_store::StreamKey;
use mnesis_store::table::{ScanLimit, ScanLimitError};
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::super::fault_escalation::StoreFaultEscalation;
use super::super::mnesis_port::Streams;
use super::super::namespace::Namespace;
use super::super::sharding::{
    ForwardServer, ForwardTerms, ForwardedCommands, LayoutRecord, OfferedFamily, ShardLeaseConfig,
    ShardPlacement,
};
use super::super::state_table::{InvalidStateTableKey, TableRoute, scoped_table_key};
use super::DurableState;
use super::entities::StateEntities;
use super::forward::{ForwardedAsk, ForwardedRead, RoutedStateCommand};
use super::port::StateTablePort;
use super::sweeper::StateSweeper;
use crate::domain::durable::KeyBudget;
use crate::entity::EntityCapacity;
use crate::local::mailbox::MailboxCapacity;
use crate::ports::job::PersistentClock;

/// Configuration of one family for [`OpenApp::durable_state`](crate::OpenApp::durable_state).
pub struct DurableStateHosting<M: DurableState> {
    namespace: Option<Namespace>,
    capacity: Option<EntityCapacity>,
    in_flight: Option<MailboxCapacity>,
    idle_passivate_after: Option<Duration>,
    clock: PersistentClock,
    fault_escalation: Option<StoreFaultEscalation>,
    clustered: Option<ShardLeaseConfig>,
    routed: ForwardedCommands<StateEntities<M>>,
    state: PhantomData<fn() -> M>,
}

impl<M: DurableState> Default for DurableStateHosting<M> {
    fn default() -> Self {
        Self::new()
    }
}

impl<M: DurableState> DurableStateHosting<M> {
    /// Host the entities of `M` under [`DurableState::NAME`] with the store's own capacity,
    /// scope and fault policy.
    #[must_use]
    pub fn new() -> Self {
        Self {
            namespace: None,
            capacity: None,
            in_flight: None,
            idle_passivate_after: None,
            clock: PersistentClock::system(),
            fault_escalation: None,
            clustered: None,
            routed: ForwardedCommands::none(),
            state: PhantomData,
        }
    }

    /// Scope the family's table to `namespace` instead of the store's default scope.
    #[must_use]
    pub fn in_namespace(mut self, namespace: Namespace) -> Self {
        self.namespace = Some(namespace);
        self
    }

    /// Override the family's resident and concurrent-hydration capacity.
    #[must_use]
    pub const fn capacity(mut self, capacity: EntityCapacity) -> Self {
        self.capacity = Some(capacity);
        self
    }

    /// Bound the store requests of this family that are in progress at once.
    #[must_use]
    pub const fn max_in_flight(mut self, in_flight: MailboxCapacity) -> Self {
        self.in_flight = Some(in_flight);
        self
    }

    /// Retire an entity's resident once it has been idle for `idle_after`.
    #[must_use]
    pub const fn idle_passivate_after(mut self, idle_after: Duration) -> Self {
        self.idle_passivate_after = Some(idle_after);
        self
    }

    /// Judge expiry by `clock` instead of by the operating system's.
    #[must_use]
    pub fn clock(mut self, clock: PersistentClock) -> Self {
        self.clock = clock;
        self
    }

    /// React to a storage fault of this family by `policy` instead of by the store's own.
    #[must_use]
    pub const fn fault_escalation(mut self, policy: StoreFaultEscalation) -> Self {
        self.fault_escalation = Some(policy);
        self
    }

    /// Share the entities with the other nodes of a cluster on the same store.
    ///
    /// Each entity is served by the node that holds its shard. Another node refuses
    /// [`StateEntityRef::ask`](super::StateEntityRef::ask) with
    /// [`DurableStateError::Shard`](super::DurableStateError::Shard), and
    /// [`StateEntityRef::ask_routed`](super::StateEntityRef::ask_routed) sends the command to
    /// the node that serves it. Every node answers
    /// [`StateEntityRef::read_linearizable_routed`](super::StateEntityRef::read_linearizable_routed)
    /// for the entities it serves. Without this call every entity is served here.
    #[must_use]
    pub fn cluster_sharded(mut self, config: ShardLeaseConfig) -> Self
    where
        M: DurableState<Id: Serialize + DeserializeOwned, Error: Serialize + DeserializeOwned>,
    {
        self.clustered = Some(config);
        self.routed.list::<ForwardedRead>();
        self
    }

    /// Accept `Command` from the other nodes of the cluster.
    #[must_use]
    pub fn routes<Command>(mut self) -> Self
    where
        M: DurableState<Id: Serialize + DeserializeOwned, Error: Serialize + DeserializeOwned>,
        Command: RoutedStateCommand<M>,
    {
        self.routed.list::<ForwardedAsk<Command>>();
        self
    }

    pub(crate) const fn configured_cluster(&self) -> Option<&ShardLeaseConfig> {
        self.clustered.as_ref()
    }

    pub(crate) const fn configured_capacity(&self) -> Option<EntityCapacity> {
        self.capacity
    }

    pub(crate) const fn configured_in_flight(&self) -> Option<MailboxCapacity> {
        self.in_flight
    }

    pub(crate) const fn configured_idle_passivation(&self) -> Option<Duration> {
        self.idle_passivate_after
    }

    pub(crate) const fn configured_fault_escalation(&self) -> Option<StoreFaultEscalation> {
        self.fault_escalation
    }

    /// The key of the family's table in a store addressed by `streams`.
    pub(crate) fn table_key<Authority>(
        &self,
        streams: &Streams<Authority>,
    ) -> Result<StreamKey, InvalidStateTableKey> {
        scoped_table_key(M::NAME, streams, self.namespace.as_ref())
    }

    /// The family's parts over `parts`.
    pub(crate) fn open(self, parts: StateParts) -> Result<OpenedDurableState<M>, ScanLimitError> {
        let StateParts {
            table,
            budget,
            placement,
            layout,
        } = parts;
        let page = ScanLimit::new(budget.get().get())?;
        Ok(OpenedDurableState {
            port: StateTablePort::new(table.clone(), self.clock.clone(), placement, layout),
            sweeper: StateSweeper::new(table, self.clock, page),
            routed: RoutedFamily {
                commands: self.routed,
                clustered: self.clustered,
            },
        })
    }
}

/// What a family needs of its store.
pub(crate) struct StateParts {
    pub(crate) table: TableRoute,
    /// How many keys the store allows per batch.
    pub(crate) budget: KeyBudget,
    pub(crate) placement: ShardPlacement,
    /// What the first transaction records, unless the placement recorded it.
    pub(crate) layout: Option<LayoutRecord>,
}

/// The requests of a family that other nodes may send it.
pub(crate) struct RoutedFamily<M: DurableState> {
    commands: ForwardedCommands<StateEntities<M>>,
    clustered: Option<ShardLeaseConfig>,
}

impl<M: DurableState> RoutedFamily<M> {
    /// Serve them, or `None` when the family is local.
    pub(crate) fn serve(self, family: StateEntities<M>) -> Option<OfferedFamily<StateEntities<M>>> {
        let terms = ForwardTerms {
            group: family.group()?.clone(),
            family: M::NAME.into(),
            limit: self.clustered?.forwards(),
        };
        ForwardServer::open(terms, family, self.commands)
    }
}

impl<M: DurableState> fmt::Debug for DurableStateHosting<M> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DurableStateHosting")
            .field("state", &type_name::<M>())
            .field("namespace", &self.namespace)
            .field("capacity", &self.capacity)
            .field("in_flight", &self.in_flight)
            .field("idle_passivate_after", &self.idle_passivate_after)
            .field("fault_escalation", &self.fault_escalation)
            .field("clustered", &self.clustered)
            .field("routed", &self.routed.names().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

/// The parts of a started family.
pub(crate) struct OpenedDurableState<M: DurableState> {
    pub(crate) port: StateTablePort<M>,
    pub(crate) sweeper: StateSweeper,
    pub(crate) routed: RoutedFamily<M>,
}
