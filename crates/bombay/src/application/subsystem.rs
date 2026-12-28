//! Named startup builders and reusable groups of registrations
//! ([`App::actor_built`] and [`App::install`]).

use core::fmt;
use core::marker::PhantomData;

use super::identity::{AppIdentity, ApplicationIdentity};
use super::registration::{Registration, Registrations, StartRegistrations};
use super::startup_context::{BuildFrom, DeferredApp, StartupContext};
use super::{App, Custody};

/// A named type that builds one registration from every earlier registration.
///
/// [`App::actor_with`] takes a closure, whose type no signature can name. A
/// `StartupBuilder` is an ordinary type, so the application it extends has a
/// type another crate can write: implement it for a builder a library exports
/// and register it with [`App::actor_built`].
///
/// `Indices` carries the positions [`StartupContext`] lookups infer, one per
/// looked-up registration, so an implementation generic over the application
/// constrains them. It is `()` for a builder that looks nothing up:
///
/// ```
/// use bombay::prelude::*;
/// use bombay::{ApplicationIdentity, HasActor, Registrations, StartupBuilder, StartupContext};
///
/// #[derive(Default)]
/// struct Clock {
///     ticks: u64,
/// }
/// #[bombay::actor]
/// impl Clock {
///     fn tick(&mut self) -> u64 {
///         self.ticks += 1;
///         self.ticks
///     }
/// }
///
/// #[derive(Clone)]
/// struct Reporter {
///     clock: ActorRef<Clock>,
/// }
/// #[bombay::actor]
/// impl Reporter {
///     async fn report(&self) -> Option<u64> {
///         self.clock.tick().await.ok()
///     }
/// }
///
/// /// Builds a `Reporter` on any application that registered a `Clock`.
/// struct ReporterBuilder;
///
/// impl<Actors, Store, Identity, ClockIndex> StartupBuilder<Actors, Store, Identity, ClockIndex>
///     for ReporterBuilder
/// where
///     Actors: Registrations<Identity> + HasActor<Clock, ClockIndex>,
///     Identity: ApplicationIdentity,
/// {
///     type Registration = Reporter;
///
///     fn build(self, context: &StartupContext<'_, Actors, Store, Identity>) -> Reporter {
///         Reporter {
///             clock: context.actor::<Clock, ClockIndex>(),
///         }
///     }
/// }
///
/// #[bombay::main]
/// async fn main() {
///     let app = App::new()
///         .actor(Clock::default())
///         .actor_built(ReporterBuilder)
///         .start()
///         .await
///         .expect("the application starts");
///     let reporter = app.actor::<Reporter, _>();
///     let reported = reporter.report().await.ok();
///     assert_eq!(reported, Some(Some(1)));
///     app.shutdown().await.expect("the application retires");
/// }
/// ```
pub trait StartupBuilder<Actors, Store, Identity, Indices = ()>: Send + 'static
where
    Actors: Registrations<Identity>,
    Identity: ApplicationIdentity,
{
    /// The actor, pool, supervised actor, exposed actor or aggregate built.
    type Registration;

    /// Build the registration from handles to the earlier registrations.
    fn build(self, context: &StartupContext<'_, Actors, Store, Identity>) -> Self::Registration;
}

/// The build of a deferred registration made by a named [`StartupBuilder`].
///
/// The `Build` parameter of [`DeferredApp`] and of the other deferred application
/// types for every method whose name ends in `_built`.
pub struct BuiltBy<Builder, Indices> {
    builder: Builder,
    indices: PhantomData<fn() -> Indices>,
}

impl<Builder, Indices> BuiltBy<Builder, Indices> {
    pub(crate) const fn new(builder: Builder) -> Self {
        Self {
            builder,
            indices: PhantomData,
        }
    }
}

impl<Builder, Indices> fmt::Debug for BuiltBy<Builder, Indices> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BuiltBy")
            .field("builder", &core::any::type_name::<Builder>())
            .finish_non_exhaustive()
    }
}

impl<Builder, Indices, Older, Store, Identity> BuildFrom<Older, Store, Identity>
    for BuiltBy<Builder, Indices>
where
    Builder: StartupBuilder<Older, Store, Identity, Indices>,
    Indices: 'static,
    Older: Registrations<Identity>,
    Identity: ApplicationIdentity,
{
    type Product = Builder::Registration;

    fn build_from(
        self,
        older: &<Older as StartRegistrations>::Running,
        custody: &Custody,
        mesh: &<Identity as AppIdentity>::Running,
    ) -> Builder::Registration {
        self.builder
            .build(&StartupContext::new(older, custody, mesh))
    }
}

/// The application [`App::actor_built`] returns for `Builder`.
pub type BuiltApp<Builder, Indices, Kind, Actors, Store, Identity> = DeferredApp<
    BuiltBy<Builder, Indices>,
    <Builder as StartupBuilder<Actors, Store, Identity, Indices>>::Registration,
    Kind,
    Actors,
    Store,
    Identity,
>;

/// A reusable group of registrations one crate exports and another installs.
///
/// `install` receives the application built so far and returns it extended,
/// so a subsystem registers any number of actors, pools, aggregates and
/// [`StartupBuilder`]s in a fixed order, each reaching the ones before it.
/// `Indices` plays the role it plays on [`StartupBuilder`]: it carries the
/// positions of the earlier registrations the subsystem requires.
///
/// ```
/// use bombay::prelude::*;
/// use bombay::{AppSubsystem, ApplicationIdentity, Registrations};
///
/// #[derive(Default)]
/// struct Gauge {
///     value: u64,
/// }
/// #[bombay::actor]
/// impl Gauge {
///     fn raise(&mut self) -> u64 {
///         self.value += 1;
///         self.value
///     }
/// }
///
/// /// Adds a `Gauge` to any application.
/// struct Metrics;
///
/// impl<Actors, Store, Identity> AppSubsystem<Actors, Store, Identity> for Metrics
/// where
///     Actors: Registrations<Identity>,
///     Identity: ApplicationIdentity,
/// {
///     type Installed = App<(Gauge, Actors), Store, Identity>;
///
///     fn install(self, app: App<Actors, Store, Identity>) -> Self::Installed {
///         app.actor(Gauge::default())
///     }
/// }
///
/// #[bombay::main]
/// async fn main() {
///     let app = App::new()
///         .install(Metrics)
///         .start()
///         .await
///         .expect("the application starts");
///     let raised = app.actor::<Gauge, _>().raise().await.ok();
///     assert_eq!(raised, Some(1));
///     app.shutdown().await.expect("the application retires");
/// }
/// ```
pub trait AppSubsystem<Actors, Store, Identity, Indices = ()>
where
    Actors: Registrations<Identity>,
    Identity: ApplicationIdentity,
{
    /// The application with this subsystem's registrations added.
    type Installed;

    /// Add this subsystem's registrations to `app`.
    fn install(self, app: App<Actors, Store, Identity>) -> Self::Installed;
}

impl<Actors, Store, Identity> App<Actors, Store, Identity>
where
    Actors: Registrations<Identity>,
    Store: Clone + Send + 'static,
    Identity: ApplicationIdentity,
{
    /// Register what a named [`StartupBuilder`] builds from every earlier
    /// registration.
    ///
    /// The named counterpart of [`Self::actor_with`]: the returned
    /// application's type is one another crate can write. `Indices` and
    /// `Kind` are always inferred.
    pub fn actor_built<Builder, Indices, Kind>(
        self,
        builder: Builder,
    ) -> BuiltApp<Builder, Indices, Kind, Actors, Store, Identity>
    where
        Builder: StartupBuilder<Actors, Store, Identity, Indices>,
        Builder::Registration: Registration<Store, Identity, Kind> + 'static,
        Indices: 'static,
        Kind: 'static,
    {
        self.deferred_entry(BuiltBy::new(builder))
    }
}

impl<Actors, Store, Identity> App<Actors, Store, Identity>
where
    Actors: Registrations<Identity>,
    Identity: ApplicationIdentity,
{
    /// Add every registration of `subsystem`, in the order it declares them.
    ///
    /// `Indices` is always inferred.
    pub fn install<Subsystem, Indices>(self, subsystem: Subsystem) -> Subsystem::Installed
    where
        Subsystem: AppSubsystem<Actors, Store, Identity, Indices>,
    {
        subsystem.install(self)
    }
}
