//! `#[mnesis::aggregate]` types hosted on an application's store.

use core::any::type_name;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use std::sync::Arc;

use behavior::{Here, Inside};
use mnesis_store::JsonCodec;
use mnesis_store::inbox::PolicyInbox;

#[cfg(feature = "durable")]
use super::registration::RegisteredStreamScope;
use super::registration::{
    Registration, RegistrationSlot, StartEntry, StartRegistrations, StartupRefusal,
};
use super::{AppIdentity, Custody, RunningApp};
use crate::domain::auth::ProtocolName;
use crate::durable::mnesis_port::{IdOf, Mnesis};
use crate::durable::placement::Assignments;
use crate::durable::{
    ConfiguredStore, Entities as HostedEntities, EntityRef, EventCodec, Hosted, MnesisOutbox,
    MnesisReminders, Namespace,
};
use crate::entity::durable::DurableEntity;
use crate::entity::{DirectoryConfig, Entities, EntityCapacity, InstalledEntityFamily};
use crate::terminal::RetiredFamily;

/// [`Registration`] kind of an `#[mnesis::aggregate]` on an application
/// with a store.
pub enum AggregateRegistration {}

type Family<Backend, A, Codec, Authority> = DurableEntity<Mnesis<Backend, A, Codec, Authority>>;

/// Per-aggregate hosting overrides for [`App::actor`](crate::App::actor):
/// family isolation, namespace, resident capacity and directory shards.
pub struct AggregateHosting<A> {
    family: Option<ProtocolName>,
    namespace: Option<Namespace>,
    directory: Option<DirectoryConfig>,
    capacity: Option<EntityCapacity>,
    aggregate: PhantomData<fn() -> A>,
}

impl<A> AggregateHosting<A> {
    /// Begin customizing aggregate `A` before passing it to [`App::actor`](crate::App::actor).
    #[must_use]
    pub fn new(_aggregate: A) -> Self {
        Self {
            family: None,
            namespace: None,
            directory: None,
            capacity: None,
            aggregate: PhantomData,
        }
    }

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
}

impl<A> fmt::Debug for AggregateHosting<A> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AggregateHosting")
            .field("aggregate", &type_name::<A>())
            .field("family", &self.family)
            .finish_non_exhaustive()
    }
}

/// One aggregate registered on an application, hosted as one actor per ID.
pub struct HostedAggregate<A, Backend, Codec = JsonCodec, Authority = Infallible> {
    port: Mnesis<Backend, A, Codec, Authority>,
    directory: DirectoryConfig,
    capacity: EntityCapacity,
}

impl<A, Backend, Codec, Authority, Identity>
    Registration<ConfiguredStore<Backend, Codec, Authority>, Identity, AggregateRegistration> for A
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
    type Entry = HostedAggregate<A, Backend, Codec, Authority>;

    fn entry(self, store: &ConfiguredStore<Backend, Codec, Authority>) -> Self::Entry {
        HostedAggregate {
            port: Mnesis::hosted(Arc::clone(&store.family)),
            directory: store.directory,
            capacity: store.capacity,
        }
    }
}

impl<A, Backend, Codec, Authority, Identity>
    Registration<ConfiguredStore<Backend, Codec, Authority>, Identity, AggregateRegistration>
    for AggregateHosting<A>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
    type Entry = HostedAggregate<A, Backend, Codec, Authority>;

    fn entry(self, store: &ConfiguredStore<Backend, Codec, Authority>) -> Self::Entry {
        HostedAggregate {
            port: Mnesis::hosted_with(Arc::clone(&store.family), self.family, self.namespace),
            directory: self.directory.unwrap_or(store.directory),
            capacity: self.capacity.unwrap_or(store.capacity),
        }
    }
}

/// The installed family of one hosted aggregate.
pub(crate) struct AggregateFamily<A, Backend, Codec, Authority>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
    pub(crate) entities: Entities<Family<Backend, A, Codec, Authority>>,
    pub(crate) port: Mnesis<Backend, A, Codec, Authority>,
}

impl<A, Backend, Codec, Authority> StartEntry for HostedAggregate<A, Backend, Codec, Authority>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
    type Key = A;
    type Started = AggregateFamily<A, Backend, Codec, Authority>;

    fn check(&self) -> Result<(), StartupRefusal> {
        Ok(())
    }

    fn stream_scope(&self) -> Option<RegisteredStreamScope> {
        self.port.stream_scope().map(|scope| RegisteredStreamScope {
            aggregate: type_name::<A>(),
            scope,
        })
    }

    fn start(
        self,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<Self::Started, StartupRefusal>> + Send + '_ {
        let installed = InstalledEntityFamily::install(
            DurableEntity::new(self.port.clone()),
            self.directory,
            self.capacity,
            Arc::clone(&custody.host().spaces),
            custody.entities(),
        );
        let entities = installed.entities();
        custody.retire_family(Box::new(move || {
            Box::pin(async move {
                RetiredFamily::new::<A, IdOf<A>>(type_name::<A>(), installed.retire().await)
            })
        }));
        core::future::ready(Ok(AggregateFamily {
            entities,
            port: self.port,
        }))
    }
}

/// Registrations that host aggregate `A` on store parts `Backend`, `Codec`
/// and `Authority`, at position `Index`.
///
/// The compiler infers `Index`; write `app.entity::<A, _>(id)`.
#[diagnostic::on_unimplemented(
    message = "aggregate `{A}` was not registered on this `App`",
    label = "`{A}` is not among these registrations",
    note = "register it with `App::new().store(store).actor(...)` before `start`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime reads an installed family out of the registration list"
)]
pub trait HasAggregate<A, Backend, Codec, Authority, Index>:
    SelectAggregate<A, Backend, Codec, Authority, Index>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
}

impl<A, Backend, Codec, Authority, Index, Actors> HasAggregate<A, Backend, Codec, Authority, Index>
    for Actors
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Actors: SelectAggregate<A, Backend, Codec, Authority, Index>,
{
}

#[diagnostic::on_unimplemented(
    message = "aggregate `{A}` was not registered on this `App`",
    label = "`{A}` is not among these registrations",
    note = "register it with `App::new().store(store).actor(...)` before `start`"
)]
pub(crate) trait SelectAggregate<A, Backend, Codec, Authority, Index>:
    StartRegistrations
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
    fn family(running: &Self::Running) -> &AggregateFamily<A, Backend, Codec, Authority>;
}

impl<A, Backend, Codec, Authority, Slot, Older> SelectAggregate<A, Backend, Codec, Authority, Here>
    for (Slot, Older)
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Slot: RegistrationSlot<Key = A, Started = AggregateFamily<A, Backend, Codec, Authority>>,
    Older: StartRegistrations,
{
    fn family(running: &Self::Running) -> &AggregateFamily<A, Backend, Codec, Authority> {
        &running.0
    }
}

impl<A, Backend, Codec, Authority, Index, Slot, Older>
    SelectAggregate<A, Backend, Codec, Authority, Inside<Index>> for (Slot, Older)
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Slot: RegistrationSlot,
    Older: SelectAggregate<A, Backend, Codec, Authority, Index>,
{
    fn family(running: &Self::Running) -> &AggregateFamily<A, Backend, Codec, Authority> {
        Older::family(&running.1)
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors, Backend, Codec, Authority, Identity>
    RunningApp<Actors, ConfiguredStore<Backend, Codec, Authority>, Identity>
where
    Actors: StartRegistrations,
    Identity: AppIdentity,
{
    /// Obtain the cloneable [`Entities`](crate::durable::Entities) family handle
    /// for registered aggregate `A` (`B1`).
    #[must_use]
    pub fn entities<A, Index>(&self) -> HostedEntities<A, Backend, Codec, Authority>
    where
        A: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<A>,
        Authority: Assignments<IdOf<A>>,
        Actors: HasAggregate<A, Backend, Codec, Authority, Index>,
    {
        let family =
            <Actors as SelectAggregate<A, Backend, Codec, Authority, Index>>::family(&self.actors);
        HostedEntities::new(
            family.entities.clone(),
            family.port.clone(),
            self.custody.host().allocations.clone(),
        )
    }

    /// The Entity of registered aggregate `A` with this ID.
    ///
    /// Name the aggregate and the compiler infers the rest:
    /// `app.entity::<Counter, _>("counter")`. Looking up an aggregate the
    /// application did not register does not compile.
    #[must_use]
    pub fn entity<A, Index>(&self, id: impl Into<A::Id>) -> EntityRef<A, Backend, Codec, Authority>
    where
        A: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<A>,
        Authority: Assignments<IdOf<A>>,
        Actors: HasAggregate<A, Backend, Codec, Authority, Index>,
    {
        self.entities::<A, Index>().get(id)
    }

    /// Obtain a [`MnesisOutbox`] bound to aggregate `A`'s exact store and stream addressing.
    #[must_use]
    pub fn outbox_for<A, Index>(&self) -> MnesisOutbox<Backend>
    where
        A: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<A>,
        Authority: Assignments<IdOf<A>>,
        Actors: HasAggregate<A, Backend, Codec, Authority, Index>,
    {
        let family =
            <Actors as SelectAggregate<A, Backend, Codec, Authority, Index>>::family(&self.actors);
        family.port.outbox()
    }

    /// Obtain a [`MnesisReminders`] bound to aggregate `A`'s exact store, stream addressing,
    /// and shared bounded scope cache.
    #[must_use]
    pub fn reminders_for<A, Index>(&self) -> MnesisReminders<Backend>
    where
        A: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<A>,
        Authority: Assignments<IdOf<A>>,
        Actors: HasAggregate<A, Backend, Codec, Authority, Index>,
    {
        let family =
            <Actors as SelectAggregate<A, Backend, Codec, Authority, Index>>::family(&self.actors);
        family.port.reminders()
    }
}
