//! Configuration of one [`DurableState`] family.

use core::any::type_name;
use core::fmt;
use core::marker::PhantomData;
use core::time::Duration;

use mnesis_store::StreamKey;
use mnesis_store::table::{ScanLimit, ScanLimitError};

use super::super::fault_escalation::StoreFaultEscalation;
use super::super::mnesis_port::Streams;
use super::super::namespace::Namespace;
use super::super::state_table::{InvalidStateTableKey, TableRoute, scoped_table_key};
use super::DurableState;
use super::port::StateTablePort;
use super::sweeper::StateSweeper;
use crate::domain::durable::KeyBudget;
use crate::entity::EntityCapacity;
use crate::local::mailbox::MailboxCapacity;
use crate::ports::job::PersistentClock;

/// Configuration of one family for [`App::durable_state`](crate::App::durable_state).
pub struct DurableStateHosting<M: DurableState> {
    namespace: Option<Namespace>,
    capacity: Option<EntityCapacity>,
    in_flight: Option<MailboxCapacity>,
    idle_passivate_after: Option<Duration>,
    clock: PersistentClock,
    fault_escalation: Option<StoreFaultEscalation>,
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

    /// The family's parts over `table`, for a store that allows `budget` keys per batch.
    pub(crate) fn open(
        self,
        table: TableRoute,
        budget: KeyBudget,
    ) -> Result<OpenedDurableState<M>, ScanLimitError> {
        let page = ScanLimit::new(budget.get().get())?;
        Ok(OpenedDurableState {
            port: StateTablePort::new(table.clone(), self.clock.clone()),
            sweeper: StateSweeper::new(table, self.clock, page),
        })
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
            .finish_non_exhaustive()
    }
}

/// The parts of a started family.
pub(crate) struct OpenedDurableState<M: DurableState> {
    pub(crate) port: StateTablePort<M>,
    pub(crate) sweeper: StateSweeper,
}
