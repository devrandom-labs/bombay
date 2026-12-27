//! Operational state tables hosted on an application's store ([`App::state_table`]).

use core::any::type_name;
use core::convert::Infallible;
use core::fmt;
use core::marker::PhantomData;
use std::sync::Arc;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EventLayer, Here,
    InitializationTurn, Inside, InterpreterRequests, MessageProtocol, Never, NoBirths, User,
};
use behavior_actors::ShutdownRequested;
use communication::ControlSender;
use mnesis_store::table::StateTableStore;
use mnesis_store::{JsonCodec, Store, StreamKey};
use tokio::sync::{mpsc, watch};
use tokio::task::{JoinError, JoinSet};

use super::custody::StoreClaim;
use super::durable_drivers::wait_stopped;
use super::identity::{AppIdentity, ApplicationIdentity};
use super::registration::{
    RegistrationSlot, Registrations, Standalone, StartEntry, StartRegistrations, StartupRefusal,
};
use super::root::start_root;
use super::startup_context::{DeferredEntryApp, StartupContext};
use super::subsystem::StartupBuilder;
use super::{App, Custody, PreparedApp, RunningApp, StartupError};
use crate::address::MailAddr;
use crate::capabilities::interpreters::{CustodyRunnable, CustodyTask};
use crate::durable::fault_escalation::StoreFaultMonitor;
use crate::durable::mnesis_port::FamilyPort;
use crate::durable::state_table::{
    InvalidStateTableKey, ReadOnlyStateTable, StateTable, StateTableHosting, StateTableRequest,
    StateTableSchema, StateTableStorePanicked, execute_state_table_request,
};
use crate::durable::{ConfiguredStore, NoMigration, SharedError, StoreFaultEscalation};
use crate::launch::keep_unread;
use crate::local::mailbox::MailboxCapacity;
use crate::terminal::ShutdownReport;

/// Compile-time lookup key for a hosted [`StateTable`] of schema `T`.
pub struct StateTableSlotKey<T>(PhantomData<fn() -> T>);

/// One operational state table registered on an application by [`App::state_table`].
pub struct HostedStateTable<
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

    fn valid_key(&self) -> Result<&StreamKey, StartupRefusal> {
        self.resolved_key.as_ref().map_err(|invalid| {
            StartupRefusal::StateTable(StateTableRefusal::InvalidKey {
                schema: type_name::<T>(),
                error: SharedError::new(invalid.clone()),
            })
        })
    }
}

impl<T, Backend, Codec, Authority, Mig> fmt::Debug
    for HostedStateTable<T, Backend, Codec, Authority, Mig>
where
    T: StateTableSchema,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HostedStateTable")
            .field("hosting", &self.hosting)
            .finish_non_exhaustive()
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
        }
    }
}

impl<T, Backend, Codec, Authority, Mig> RegistrationSlot
    for HostedStateTable<T, Backend, Codec, Authority, Mig>
where
    T: StateTableSchema,
    Backend: StateTableStore + 'static,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: 'static,
{
    type Key = StateTableSlotKey<T>;
    type Started = StateTable<T>;
    type Start = Standalone;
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
    fn check(&self) -> Result<(), StartupRefusal> {
        self.valid_key().map(drop)
    }

    fn needs_fault_withdrawal(&self) -> bool {
        self.store_family.fault_monitor.policy() == StoreFaultEscalation::FailClosedShutdown
    }

    fn store_claim(&self) -> Option<StoreClaim> {
        self.resolved_key
            .as_ref()
            .ok()
            .map(|key| StoreClaim::StateTable {
                schema: type_name::<T>(),
                key: key.clone(),
            })
    }

    async fn start(
        self,
        custody: &mut Custody,
        _identity: &Identity::Running,
    ) -> Result<Self::Started, StartupRefusal> {
        let table_key = self.valid_key()?.clone();
        let fault_monitor = Arc::clone(&self.store_family.fault_monitor);
        custody.attach_store_fault_monitor(&fault_monitor);
        let in_flight = self
            .hosting
            .configured_in_flight()
            .unwrap_or(custody.host().mailbox_capacity);
        let sender = spawn_state_table_custodian(
            type_name::<T>(),
            self.store_family.store.clone(),
            table_key.clone(),
            fault_monitor,
            in_flight,
            custody,
        )
        .await?;
        Ok(StateTable::new(sender, table_key))
    }
}

/// Start an `internal_pre_family` custodian draining state-table requests up to
/// `in_flight` concurrency and completing all admitted requests before retirement.
pub(crate) async fn spawn_state_table_custodian<Backend>(
    label: &'static str,
    store: Store<Backend>,
    table_key: StreamKey,
    fault_monitor: Arc<StoreFaultMonitor>,
    in_flight: MailboxCapacity,
    custody: &mut Custody,
) -> Result<mpsc::Sender<StateTableRequest>, StartupRefusal>
where
    Backend: StateTableStore + 'static,
{
    let (tx, rx) = mpsc::channel(in_flight.get());
    let (stop_tx, stop_rx) = watch::channel(false);
    let custodian = StateTableCustodian {
        job: Some(StateTableJob {
            store,
            table_key,
            fault_monitor,
            in_flight,
            rx,
            stop_rx,
            failure: None,
        }),
        stop_tx,
    };
    let root = start_root(label, custodian, Box::new(keep_unread), custody)
        .await
        .map_err(|refusal| refusal.of(label))?;
    custody.track_internal_pre_family(root.running);
    Ok(tx)
}

struct StateTableDrained {
    failure: Option<SharedError>,
}

type StateTableCustodianEvent =
    EventLayer<ShutdownRequested, EventLayer<StateTableDrained, User<MailAddr, Never>>>;

struct StateTableJob<Backend> {
    store: Store<Backend>,
    table_key: StreamKey,
    fault_monitor: Arc<StoreFaultMonitor>,
    in_flight: MailboxCapacity,
    rx: mpsc::Receiver<StateTableRequest>,
    stop_rx: watch::Receiver<bool>,
    failure: Option<SharedError>,
}

impl<Backend> StateTableJob<Backend>
where
    Backend: StateTableStore + 'static,
{
    fn record_join_outcome(&mut self, completed: Result<Result<(), SharedError>, JoinError>) {
        let fault = match completed {
            Ok(Ok(())) => None,
            Ok(Err(cause)) => Some(cause),
            Err(join_err) => {
                self.fault_monitor.escalate_fatal_fault();
                Some(SharedError::new(StateTableStorePanicked(Some(Arc::from(
                    join_err.to_string(),
                )))))
            }
        };
        if self.failure.is_none() {
            self.failure = fault;
        }
    }

    fn spawn_one(&self, active: &mut JoinSet<Result<(), SharedError>>, req: StateTableRequest) {
        active.spawn(execute_state_table_request(
            self.store.clone(),
            self.table_key.clone(),
            Arc::clone(&self.fault_monitor),
            req,
        ));
    }

    async fn serve_live(&mut self, active: &mut JoinSet<Result<(), SharedError>>) {
        let max_active = self.in_flight.get();
        loop {
            if active.len() >= max_active {
                tokio::select! {
                    biased;
                    () = wait_stopped(&mut self.stop_rx) => return,
                    maybe_done = active.join_next() => match maybe_done {
                        Some(done) => self.record_join_outcome(done),
                        None => return,
                    },
                }
                continue;
            }
            if !self.step_live(active).await {
                return;
            }
        }
    }

    async fn step_live(&mut self, active: &mut JoinSet<Result<(), SharedError>>) -> bool {
        if active.is_empty() {
            tokio::select! {
                biased;
                () = wait_stopped(&mut self.stop_rx) => false,
                maybe_req = self.rx.recv() => match maybe_req {
                    Some(req) => {
                        self.spawn_one(active, req);
                        true
                    }
                    None => false,
                },
            }
        } else {
            tokio::select! {
                biased;
                () = wait_stopped(&mut self.stop_rx) => false,
                Some(done) = active.join_next() => {
                    self.record_join_outcome(done);
                    true
                }
                maybe_req = self.rx.recv() => match maybe_req {
                    Some(req) => {
                        self.spawn_one(active, req);
                        true
                    }
                    None => false,
                },
            }
        }
    }
}

impl<Backend> CustodyRunnable<StateTableCustodianEvent> for StateTableJob<Backend>
where
    Backend: StateTableStore + 'static,
{
    async fn run(mut self, control: ControlSender<StateTableCustodianEvent>) {
        let max_active = self.in_flight.get();
        let mut active = JoinSet::new();
        self.serve_live(&mut active).await;
        // Close admission immediately before draining every already-admitted
        // operation (including callers preempted between permit acquisition and
        // push) so late callers observe `Stopped` and backing stores never
        // close while an operation is in flight.
        self.rx.close();
        while let Some(req) = self.rx.recv().await {
            while active.len() >= max_active {
                if let Some(done) = active.join_next().await {
                    self.record_join_outcome(done);
                }
            }
            self.spawn_one(&mut active, req);
        }
        while let Some(done) = active.join_next().await {
            self.record_join_outcome(done);
        }
        let drained = StateTableDrained {
            failure: self.failure,
        };
        let _retired = control.send(EventLayer::Inner(EventLayer::Owned(drained)));
    }
}

struct StateTableCustodian<Backend> {
    job: Option<StateTableJob<Backend>>,
    stop_tx: watch::Sender<bool>,
}

impl<Backend> Drop for StateTableCustodian<Backend> {
    fn drop(&mut self) {
        self.stop_tx.send_replace(true);
    }
}

impl<Backend> BehaviorBase for StateTableCustodian<Backend> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Backend> Behavior for StateTableCustodian<Backend>
where
    Backend: StateTableStore + 'static,
{
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = StateTableCustodianEvent;
    type Sends = InterpreterRequests<CustodyTask<StateTableJob<Backend>>>;
    type Ph = Never;
    type Error = SharedError;
    type Birth = NoBirths;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(match self.job.take() {
            Some(job) => Actions::send(InterpreterRequests::one(CustodyTask::new(job))),
            None => Actions::cont(),
        })
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Owned(ShutdownRequested) => {
                self.stop_tx.send_replace(true);
                Ok(Actions::cont())
            }
            EventLayer::Inner(EventLayer::Owned(StateTableDrained { failure })) => match failure {
                Some(cause) => Err(cause),
                None => Ok(Actions::stop()),
            },
            EventLayer::Inner(EventLayer::Inner(user)) => match user.message {},
        }
    }
}

/// Registrations that host operational state table `T` at position `Index`.
#[diagnostic::on_unimplemented(
    message = "state table `{T}` was not registered on this `App`",
    label = "`{T}` is not among these registrations",
    note = "register it with `App::new().store(store).state_table(StateTableHosting::<T>::new())` before `start`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime reads a started state table out of the registration list"
)]
pub trait HasStateTable<T: StateTableSchema, Index>: SelectStateTable<T, Index> {}

impl<T: StateTableSchema, Index, Actors: SelectStateTable<T, Index>> HasStateTable<T, Index>
    for Actors
{
}

#[diagnostic::on_unimplemented(
    message = "state table `{T}` was not registered on this `App`",
    label = "`{T}` is not among these registrations",
    note = "register it with `App::new().store(store).state_table(StateTableHosting::<T>::new())` before `start`"
)]
pub(crate) trait SelectStateTable<T: StateTableSchema, Index>: StartRegistrations {
    fn state_table(running: &Self::Running) -> &StateTable<T>;
}

impl<T, Slot, Older> SelectStateTable<T, Here> for (Slot, Older)
where
    T: StateTableSchema,
    Slot: RegistrationSlot<Key = StateTableSlotKey<T>, Started = StateTable<T>>,
    Older: StartRegistrations,
{
    fn state_table(running: &Self::Running) -> &StateTable<T> {
        &running.0
    }
}

impl<T, Index, Slot, Older> SelectStateTable<T, Inside<Index>> for (Slot, Older)
where
    T: StateTableSchema,
    Slot: RegistrationSlot,
    Older: SelectStateTable<T, Index>,
{
    fn state_table(running: &Self::Running) -> &StateTable<T> {
        Older::state_table(&running.1)
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors, Store, Identity> RunningApp<Actors, Store, Identity>
where
    Actors: StartRegistrations,
    Identity: AppIdentity,
{
    /// Obtain the [`StateTable<T>`] handle for registered state table `T`.
    #[must_use]
    pub fn state_table<T, Index>(&self) -> StateTable<T>
    where
        T: StateTableSchema,
        Actors: HasStateTable<T, Index>,
    {
        Actors::state_table(&self.actors).clone()
    }

    /// Obtain a [`ReadOnlyStateTable<T>`] handle for registered state table `T`.
    #[must_use]
    pub fn state_table_read_only<T, Index>(&self) -> ReadOnlyStateTable<T>
    where
        T: StateTableSchema,
        Actors: HasStateTable<T, Index>,
    {
        self.state_table::<T, Index>().read_only()
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors, Store, Identity> PreparedApp<Actors, Store, Identity>
where
    Actors: StartRegistrations,
    Identity: AppIdentity,
{
    /// Obtain the [`StateTable<T>`] handle for registered state table `T`.
    #[must_use]
    pub fn state_table<T, Index>(&self) -> StateTable<T>
    where
        T: StateTableSchema,
        Actors: HasStateTable<T, Index>,
    {
        self.inner.state_table::<T, Index>()
    }

    /// Obtain a [`ReadOnlyStateTable<T>`] handle for registered state table `T`.
    #[must_use]
    pub fn state_table_read_only<T, Index>(&self) -> ReadOnlyStateTable<T>
    where
        T: StateTableSchema,
        Actors: HasStateTable<T, Index>,
    {
        self.inner.state_table_read_only::<T, Index>()
    }
}

impl<Actors: Registrations<Identity>, Store, Identity: ApplicationIdentity>
    StartupContext<'_, Actors, Store, Identity>
{
    /// Obtain the [`StateTable<T>`] handle of an earlier registered state table `T`.
    #[must_use]
    pub fn state_table<T, Index>(&self) -> StateTable<T>
    where
        T: StateTableSchema,
        Actors: HasStateTable<T, Index>,
    {
        Actors::state_table(self.actors).clone()
    }

    /// Obtain a [`ReadOnlyStateTable<T>`] handle of an earlier registered state table `T`.
    #[must_use]
    pub fn state_table_read_only<T, Index>(&self) -> ReadOnlyStateTable<T>
    where
        T: StateTableSchema,
        Actors: HasStateTable<T, Index>,
    {
        self.state_table::<T, Index>().read_only()
    }
}

/// Application builder extended with one deferred [`App::state_table_with`] or
/// [`App::state_table_built`] registration.
pub type DeferredStateTableApp<
    T,
    Backend,
    Codec,
    Actors,
    Store,
    Identity,
    Authority = Infallible,
    Mig = NoMigration,
> = DeferredEntryApp<HostedStateTable<T, Backend, Codec, Authority, Mig>, Actors, Store, Identity>;

type HostedTableOnStore<T, Backend, Codec, Authority, Mig, Actors, Identity> = App<
    (HostedStateTable<T, Backend, Codec, Authority, Mig>, Actors),
    ConfiguredStore<Backend, Codec, Authority, Mig>,
    Identity,
>;

type DeferredTableOnStore<T, Backend, Codec, Authority, Mig, Actors, Identity> =
    DeferredStateTableApp<
        T,
        Backend,
        Codec,
        Actors,
        ConfiguredStore<Backend, Codec, Authority, Mig>,
        Identity,
        Authority,
        Mig,
    >;

impl<Actors, Backend, Codec, Authority, Mig, Identity>
    App<Actors, ConfiguredStore<Backend, Codec, Authority, Mig>, Identity>
where
    Backend: StateTableStore + 'static,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: 'static,
{
    /// Host operational state table `T` on this application's store.
    pub fn state_table<T>(
        self,
        hosting: StateTableHosting<T>,
    ) -> HostedTableOnStore<T, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        T: StateTableSchema,
    {
        App {
            actors: (HostedStateTable::new(&self.store, hosting), self.actors),
            store: self.store,
            identity: self.identity,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
        }
    }

    /// [`Self::state_table`], built from a [`StartupContext`] over earlier registrations.
    pub fn state_table_with<T, Build>(
        self,
        build: Build,
    ) -> DeferredTableOnStore<T, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        T: StateTableSchema,
        Actors: Registrations<Identity>,
        Identity: ApplicationIdentity,
        Build: FnOnce(
                &StartupContext<
                    '_,
                    <Actors as Registrations<Identity>>::Entries,
                    ConfiguredStore<Backend, Codec, Authority, Mig>,
                    Identity,
                >,
            ) -> StateTableHosting<T>
            + Send
            + 'static,
    {
        let store = self.store.clone();
        self.deferred_entry(Box::new(move |older_running, custody, mesh| {
            let context: StartupContext<
                '_,
                <Actors as Registrations<Identity>>::Entries,
                ConfiguredStore<Backend, Codec, Authority, Mig>,
                Identity,
            > = StartupContext {
                actors: older_running,
                custody,
                mesh,
                store: &store,
            };
            HostedStateTable::new(&store, build(&context))
        }))
    }

    /// [`Self::state_table`], built by a named [`StartupBuilder`].
    pub fn state_table_built<T, Builder, Indices>(
        self,
        builder: Builder,
    ) -> DeferredTableOnStore<T, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        T: StateTableSchema,
        Actors: Registrations<Identity>,
        Identity: ApplicationIdentity,
        Builder: StartupBuilder<
                Actors,
                ConfiguredStore<Backend, Codec, Authority, Mig>,
                Identity,
                Indices,
                Registration = StateTableHosting<T>,
            >,
        Indices: 'static,
    {
        let store = self.store.clone();
        self.deferred_entry(Box::new(move |older_running, custody, mesh| {
            let context: StartupContext<
                '_,
                Actors,
                ConfiguredStore<Backend, Codec, Authority, Mig>,
                Identity,
            > = StartupContext {
                actors: older_running,
                custody,
                mesh,
                store: &store,
            };
            HostedStateTable::new(&store, builder.build(&context))
        }))
    }
}
