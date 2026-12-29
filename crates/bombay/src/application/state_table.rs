//! Operational state tables hosted on an application's store.

mod custodian;

use core::any::type_name;
use core::convert::Infallible;
use core::marker::PhantomData;
use std::sync::Arc;

use mnesis_store::table::{ScanLimitError, StateTableStore};
use mnesis_store::{JsonCodec, StreamKey};

use super::identity::{AppIdentity, ApplicationIdentity};
use super::registration::{EntryKey, Registration, StartEntry, StartupError, StartupRefusal};
use super::store_claim::StoreClaim;
use super::store_state::HasStore;
use super::{Custody, OpenApp};
use crate::durable::mnesis_port::FamilyPort;
use crate::durable::sharding::JoinGroupError;
use crate::durable::state_table::{
    InvalidStateTableKey, StateTable, StateTableHosting, StateTableSchema, TableCapacity,
};
use crate::durable::{
    ConfiguredStore, DurableStoreBackend, NoMigration, ShardMetaError, SharedError,
    StoreFaultEscalation,
};
use crate::terminal::ShutdownReport;

pub(super) use custodian::{ServedTable, TableOpening};

/// What an application deduplicates by: the [`StateTable`] of schema `T`.
pub(crate) struct StateTableSlotKey<T>(PhantomData<fn() -> T>);

/// One operational state table, hosted on one store.
pub(crate) struct HostedStateTable<
    T: StateTableSchema,
    Backend,
    Codec = JsonCodec,
    Authority = Infallible,
    Mig = NoMigration,
> {
    store_family: Arc<FamilyPort<Backend, Codec, Authority, Mig>>,
    hosting: StateTableHosting<T>,
    resolved_key: Result<StreamKey, InvalidStateTableKey>,
}

impl<T, Backend, Codec, Authority, Mig> HostedStateTable<T, Backend, Codec, Authority, Mig>
where
    T: StateTableSchema,
{
    fn new(
        store: &ConfiguredStore<Backend, Codec, Authority, Mig>,
        hosting: StateTableHosting<T>,
    ) -> Self {
        let resolved_key = hosting.resolve_table_key(&store.family.streams);
        Self {
            store_family: Arc::clone(&store.family),
            hosting,
            resolved_key,
        }
    }

    fn policy(&self) -> StoreFaultEscalation {
        self.hosting
            .configured_fault_escalation()
            .unwrap_or_else(|| self.store_family.fault_monitor.default_policy())
    }

    fn valid_key(&self) -> Result<&StreamKey, StartupRefusal> {
        self.resolved_key.as_ref().map_err(|invalid| {
            StartupRefusal::StateTable(StateTableRefusal::InvalidKey {
                schema: type_name::<T>(),
                error: SharedError::new(invalid.clone()),
            })
        })
    }
}

pub(crate) enum StateTableRefusal {
    DuplicateTable {
        first: &'static str,
        second: &'static str,
    },
    InvalidKey {
        schema: &'static str,
        error: SharedError,
    },
    SweepPage {
        state: &'static str,
        error: ScanLimitError,
    },
    /// The store is laid out in other shards, or could not be asked.
    ShardMeta {
        state: &'static str,
        error: ShardMetaError,
    },
    /// The family cannot take part in the shard group it names.
    ShardGroup {
        state: &'static str,
        error: JoinGroupError,
    },
}

impl StateTableRefusal {
    pub(super) fn after_retiring(self, started: ShutdownReport) -> StartupError {
        match self {
            Self::DuplicateTable { first, second } => StartupError::DuplicateStateTable {
                first,
                second,
                started,
            },
            Self::InvalidKey { schema, error } => StartupError::InvalidStateTable {
                schema,
                error,
                started,
            },
            Self::SweepPage { state, error } => StartupError::DurableStateSweep {
                state,
                error,
                started,
            },
            Self::ShardMeta { state, error } => StartupError::ShardLayout {
                state,
                error,
                started,
            },
            Self::ShardGroup { state, error } => StartupError::ShardGroup {
                state,
                error: SharedError::new(error),
                started,
            },
        }
    }
}

impl<T, Backend, Codec, Authority, Mig, Identity> Registration<Identity>
    for HostedStateTable<T, Backend, Codec, Authority, Mig>
where
    T: StateTableSchema,
    Backend: StateTableStore + 'static,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: 'static,
    Identity: AppIdentity,
{
    type Started = StateTable<T>;
}

impl<T, Backend, Codec, Authority, Mig, Identity> StartEntry<Identity>
    for HostedStateTable<T, Backend, Codec, Authority, Mig>
where
    T: StateTableSchema,
    Backend: StateTableStore + 'static,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: 'static,
    Identity: AppIdentity,
{
    fn keys() -> Vec<EntryKey> {
        vec![EntryKey::of::<StateTableSlotKey<T>>()]
    }

    fn check(&self) -> Result<(), StartupRefusal> {
        self.valid_key().map(drop)
    }

    fn store_claims(&self) -> Vec<StoreClaim> {
        self.resolved_key
            .as_ref()
            .map(|key| StoreClaim::StateTable {
                schema: type_name::<T>(),
                key: key.clone(),
            })
            .into_iter()
            .collect()
    }

    async fn start(
        self,
        custody: &mut Custody,
        _identity: &mut Identity::Opened,
    ) -> Result<Self::Started, StartupRefusal> {
        let table = self.valid_key()?.clone();
        let monitor = Arc::clone(&self.store_family.fault_monitor);
        custody.attach_store_fault_monitor(&monitor);
        let in_flight = self
            .hosting
            .configured_in_flight()
            .unwrap_or(custody.host().mailbox_capacity);
        let served = TableOpening {
            label: type_name::<T>(),
            store: self.store_family.store.clone(),
            table,
            policy: self.policy(),
            monitor,
            capacity: TableCapacity::callers_only(in_flight),
        }
        .serve(custody)
        .await?;
        Ok(StateTable::new(served.callers))
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens an application's identity and starts what is hosted"
)]
impl<Backend, Codec, Authority, Mig, IdentityState>
    OpenApp<HasStore<ConfiguredStore<Backend, Codec, Authority, Mig>>, IdentityState>
where
    Backend: DurableStoreBackend,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: 'static,
    IdentityState: ApplicationIdentity,
{
    /// Host operational state table `T` on this application's store.
    ///
    /// # Errors
    /// As [`OpenApp::actor`].
    pub async fn state_table<T: StateTableSchema>(
        &mut self,
        hosting: StateTableHosting<T>,
    ) -> Result<StateTable<T>, StartupError> {
        let hosted = HostedStateTable::new(&self.store.configured, hosting);
        self.start(hosted).await
    }
}
