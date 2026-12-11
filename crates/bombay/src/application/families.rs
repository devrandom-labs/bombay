//! Entity families an application installs at startup and retires at shutdown.

#[cfg(feature = "remote")]
use core::any::Any;
use core::any::{TypeId, type_name};
use core::future::Future;
use core::pin::Pin;
#[cfg(feature = "remote")]
use std::collections::HashMap;
use std::sync::Arc;

use behavior::{Here, Inside};

use super::registration::StartupRefusal;
use super::{Custody, Registrations, RunningApp};
#[cfg(feature = "durable")]
use crate::entity::AdmissionFailure;
#[cfg(feature = "durable")]
use crate::entity::durable::{DurableCall, DurableEntity, DurablePort, DurableTarget};
use crate::entity::{
    DirectoryConfig, Entities, EntityCapacity, EntityDefinition, EntityHost, EntityRef,
    InstalledEntityFamily,
};
use crate::interface::ExternalTarget;
use crate::local::reply::{ApplicationCallResult, Reply};
use crate::terminal::RetiredFamily;

pub(crate) type FamilyRetiring =
    Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = RetiredFamily> + Send>> + Send + Sync>;

/// One Entity family declared on an [`App`](crate::App) before it starts.
pub struct DeclaredFamily<D> {
    definition: D,
    directory: DirectoryConfig,
    capacity: EntityCapacity,
}

impl<D> DeclaredFamily<D> {
    pub(crate) const fn new(
        definition: D,
        directory: DirectoryConfig,
        capacity: EntityCapacity,
    ) -> Self {
        Self {
            definition,
            directory,
            capacity,
        }
    }
}

/// Every Entity family of one [`App`](crate::App), newest first: `()` when
/// empty, `(DeclaredFamily, FamilyDeclarations)` after each
/// [`App::entities`](crate::App::entities).
#[allow(
    private_bounds,
    reason = "only the runtime installs families; applications build the list through `App::entities`"
)]
pub trait FamilyDeclarations: InstallFamilies {}

impl<F: InstallFamilies> FamilyDeclarations for F {}

pub(crate) trait InstallFamilies: Send + 'static {
    /// The installed receptionists, in the same newest-first order.
    type Running: Send + Sync + 'static;

    /// Whether any of these declarations is the family `definition`.
    fn contains(definition: TypeId) -> bool;

    /// Refuse the first declaration, oldest first, that repeats a family,
    /// before anything starts.
    fn check() -> Result<(), StartupRefusal>;

    /// Install every family oldest first; `custody` owns each retirement.
    fn install(self, custody: &mut Custody, host: &EntityHost) -> Self::Running;

    /// Publish every receptionist under its definition type for Node exports.
    #[cfg(feature = "remote")]
    fn publish(running: &Self::Running, into: &mut HashMap<TypeId, Box<dyn Any + Send + Sync>>);
}

impl InstallFamilies for () {
    type Running = ();

    fn contains(_definition: TypeId) -> bool {
        false
    }

    fn check() -> Result<(), StartupRefusal> {
        Ok(())
    }

    fn install(self, _custody: &mut Custody, _host: &EntityHost) {}

    #[cfg(feature = "remote")]
    fn publish(_running: &(), _into: &mut HashMap<TypeId, Box<dyn Any + Send + Sync>>) {}
}

impl<D, Older> InstallFamilies for (DeclaredFamily<D>, Older)
where
    D: EntityDefinition,
    Older: InstallFamilies,
{
    type Running = (Entities<D>, Older::Running);

    fn contains(definition: TypeId) -> bool {
        definition == TypeId::of::<D>() || Older::contains(definition)
    }

    fn check() -> Result<(), StartupRefusal> {
        Older::check()?;
        if Older::contains(TypeId::of::<D>()) {
            return Err(StartupRefusal::DuplicateFamily {
                family: type_name::<D>(),
            });
        }
        Ok(())
    }

    fn install(self, custody: &mut Custody, host: &EntityHost) -> Self::Running {
        let (newest, older) = self;
        let older = older.install(custody, host);
        let DeclaredFamily {
            definition,
            directory,
            capacity,
        } = newest;
        let installed = InstalledEntityFamily::install(
            definition,
            directory,
            capacity,
            Arc::clone(&custody.host().spaces),
            host,
        );
        let entities = installed.entities();
        custody.retire_family(Box::new(move || {
            Box::pin(
                async move { RetiredFamily::new::<D>(type_name::<D>(), installed.retire().await) },
            )
        }));
        (entities, older)
    }

    #[cfg(feature = "remote")]
    fn publish(running: &Self::Running, into: &mut HashMap<TypeId, Box<dyn Any + Send + Sync>>) {
        into.insert(TypeId::of::<D>(), Box::new(running.0.clone()));
        Older::publish(&running.1, into);
    }
}

/// Family declarations that include Entity family `D` at position `Index`.
///
/// The compiler infers `Index`; write `app.entities::<D, _>()`.
#[diagnostic::on_unimplemented(
    message = "Entity family `{D}` was not declared on this `App`",
    label = "`{D}` is not among these families",
    note = "declare it with `App::new().entities(...)` before `start`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime reads a receptionist out of the family list"
)]
pub trait HasFamily<D: EntityDefinition, Index>: SelectFamily<D, Index> {}

impl<D, Index, Families> HasFamily<D, Index> for Families
where
    D: EntityDefinition,
    Families: SelectFamily<D, Index>,
{
}

#[diagnostic::on_unimplemented(
    message = "Entity family `{D}` was not declared on this `App`",
    label = "`{D}` is not among these families",
    note = "declare it with `App::new().entities(...)` before `start`"
)]
pub(crate) trait SelectFamily<D: EntityDefinition, Index>: InstallFamilies {
    fn entities(running: &Self::Running) -> &Entities<D>;
}

impl<D, Older> SelectFamily<D, Here> for (DeclaredFamily<D>, Older)
where
    D: EntityDefinition,
    Older: InstallFamilies,
{
    fn entities(running: &Self::Running) -> &Entities<D> {
        &running.0
    }
}

impl<D, Index, Newest, Older> SelectFamily<D, Inside<Index>> for (DeclaredFamily<Newest>, Older)
where
    D: EntityDefinition,
    Newest: EntityDefinition,
    Older: SelectFamily<D, Index>,
{
    fn entities(running: &Self::Running) -> &Entities<D> {
        Older::entities(&running.1)
    }
}

impl<D: EntityDefinition> EntityRef<D> {
    /// Call this Entity from outside the application's actors and wait for its
    /// correlated answer.
    ///
    /// The application's allocator supplies one fresh caller identity through
    /// the normal family admission path. Dropping the future while
    /// activation is pending may remove its still-linked waiter; after mailbox
    /// admission it surrenders only reply observation. The call stays pending
    /// while the incarnation retains, forwards or discards its token, including
    /// across retirement; select a deadline with `tokio::time::timeout`, whose
    /// expiry proves nothing about execution. Actor-originated one-way commands
    /// use [`Self::request`].
    ///
    /// # Errors
    /// Returns the uninvoked builder on allocation exhaustion, the native
    /// admission refusal with the complete original command, or
    /// [`crate::CallError::Declined`].
    pub fn call<'call, Actors, Families, Value, Build>(
        &'call self,
        application: &'call RunningApp<Actors, Families>,
        build: Build,
    ) -> impl Future<Output = ApplicationCallResult<Value, Build, <Self as ExternalTarget>::Error>>
    + Send
    + use<'call, D, Actors, Families, Value, Build>
    where
        Actors: Registrations,
        Families: FamilyDeclarations,
        Self: ExternalTarget + Sync,
        Value: Send,
        Build: FnOnce(Reply<Value>) -> <Self as ExternalTarget>::Message + Send,
    {
        application.call_to(self, build)
    }
}

#[cfg(feature = "durable")]
impl<Port: DurablePort> DurableTarget<DurableEntity<Port>> {
    /// Call the installed target using its immutable route and Entity ID.
    pub fn call<'call, Actors, Families, Value, Build>(
        &'call self,
        application: &'call RunningApp<Actors, Families>,
        build: Build,
    ) -> impl Future<
        Output = ApplicationCallResult<Value, Build, AdmissionFailure<DurableCall<Port>>>,
    > + Send
    + use<'call, Port, Actors, Families, Value, Build>
    where
        Actors: Registrations,
        Families: FamilyDeclarations,
        Value: Send,
        Build: FnOnce(Reply<Value>) -> DurableCall<Port> + Send,
    {
        application.call_to(self, build)
    }
}
