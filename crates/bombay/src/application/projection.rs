//! Projections hosted on an application's store ([`App::projection`]).

use core::any::type_name;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::pin::pin;
use std::sync::Arc;

use behavior::{Here, Inside};
use mnesis_store::JsonCodec;
use mnesis_store::projection::Projector;

use super::custody::StoreClaim;
use super::follower::{FaultReporting, FollowerEnd, LogFollower, start_follower};
use super::identity::{AppIdentity, ApplicationIdentity};
use super::registration::{
    RegistrationSlot, Registrations, Standalone, StartEntry, StartRegistrations, StartupRefusal,
};
use super::startup_context::{DeferredEntryApp, HostedOn, StartupContext, StoreHosting};
use super::subsystem::{BuiltBy, StartupBuilder};
use super::{App, Custody, PreparedApp, RunningApp, StartupError};
use crate::durable::fault_escalation::needs_fault_withdrawal;
use crate::durable::mnesis_port::FamilyPort;
use crate::durable::projection::worker::{
    FollowEnd, FollowGoal, ProjectionSource, ProjectionWorker,
};
use crate::durable::projection::{CheckpointId, StreamSelection};
use crate::durable::{
    ConfiguredStore, NoMigration, ProjectionBackend, ProjectionCodec, ProjectionHosting,
    ProjectionRef, SharedError,
};
use crate::ports::identity::ProtocolName;
use crate::terminal::ShutdownReport;

/// The key a projection is looked up and deduplicated by: its projector type.
pub struct ProjectionSlotKey<P>(PhantomData<fn() -> P>);

/// One projection registered on an application by [`App::projection`].
pub struct HostedProjection<
    P,
    Backend,
    Codec = JsonCodec,
    Authority = Infallible,
    Mig = NoMigration,
> where
    P: Projector<State: Clone>,
{
    store_family: Arc<FamilyPort<Backend, Codec, Authority, Mig>>,
    hosting: ProjectionHosting<P>,
    checkpoint: CheckpointId,
}

impl<P, Backend, Codec, Authority, Mig> HostedProjection<P, Backend, Codec, Authority, Mig>
where
    P: Projector<State: Clone>,
{
    fn new(
        store: &ConfiguredStore<Backend, Codec, Authority, Mig>,
        hosting: ProjectionHosting<P>,
    ) -> Self {
        Self {
            checkpoint: hosting.checkpoint_id(&store.family.streams),
            store_family: Arc::clone(&store.family),
            hosting,
        }
    }

    fn selection(&self) -> Result<StreamSelection, StartupRefusal> {
        self.hosting
            .selection(&self.store_family.streams)
            .map_err(|unsupported| {
                StartupRefusal::Projection(ProjectionRefusal::FilterUnsupported {
                    projection: type_name::<P>(),
                    name: self.hosting.name().clone(),
                    reason: unsupported.reason(),
                })
            })
    }
}

impl<P, Backend, Codec, Authority, Mig> fmt::Debug
    for HostedProjection<P, Backend, Codec, Authority, Mig>
where
    P: Projector<State: Clone>,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HostedProjection")
            .field("hosting", &self.hosting)
            .finish_non_exhaustive()
    }
}

/// Why a projection did not start, before earlier registrations are retired.
pub(crate) enum ProjectionRefusal {
    DuplicateCheckpoint {
        projection: &'static str,
        name: ProtocolName,
    },
    FilterUnsupported {
        projection: &'static str,
        name: ProtocolName,
        reason: &'static str,
    },
    CatchUp {
        projection: &'static str,
        name: ProtocolName,
        error: SharedError,
    },
}

impl ProjectionRefusal {
    pub(super) fn after_retiring(self, started: ShutdownReport) -> StartupError {
        match self {
            Self::DuplicateCheckpoint { projection, name } => StartupError::DuplicateProjection {
                projection,
                name,
                started,
            },
            Self::FilterUnsupported {
                projection,
                name,
                reason,
            } => StartupError::ProjectionFilterUnsupported {
                projection,
                name,
                reason,
                started,
            },
            Self::CatchUp {
                projection,
                name,
                error,
            } => StartupError::Projection {
                projection,
                name,
                error,
                started,
            },
        }
    }
}

impl<P, Backend, Codec, Authority, Mig> RegistrationSlot
    for HostedProjection<P, Backend, Codec, Authority, Mig>
where
    P: Projector<State: Clone>,
    Backend: ProjectionBackend,
    Codec: ProjectionCodec<P>,
    Authority: Send + Sync + 'static,
    Mig: 'static,
{
    type Key = ProjectionSlotKey<P>;
    type Started = ProjectionRef<P>;
    type Start = Standalone;
}

impl<P, Backend, Codec, Authority, Mig, Identity> StartEntry<Identity>
    for HostedProjection<P, Backend, Codec, Authority, Mig>
where
    P: Projector<State: Clone>,
    Backend: ProjectionBackend,
    Codec: ProjectionCodec<P>,
    Authority: Send + Sync + 'static,
    Mig: 'static,
    Identity: AppIdentity,
{
    fn check(&self) -> Result<(), StartupRefusal> {
        self.selection().map(drop)
    }

    fn needs_fault_withdrawal(&self) -> bool {
        needs_fault_withdrawal(self.store_family.fault_monitor.default_policy())
    }

    fn store_claims(&self) -> Vec<StoreClaim> {
        vec![StoreClaim::Checkpoint {
            projection: type_name::<P>(),
            name: self.hosting.name().clone(),
            checkpoint: self.checkpoint.clone(),
        }]
    }

    /// Fold the whole backlog before any later registration starts, then hand
    /// the live log to a supervised custodian.
    async fn start(
        self,
        custody: &mut Custody,
        _identity: &Identity::Running,
    ) -> Result<Self::Started, StartupRefusal> {
        let streams = self.selection()?;
        let fault_monitor = Arc::clone(&self.store_family.fault_monitor);
        custody.attach_store_fault_monitor(&fault_monitor);
        let projection = type_name::<P>();
        let name = self.hosting.name().clone();
        let source = ProjectionSource::new(
            self.store_family.store.clone(),
            Arc::clone(&self.store_family.codec),
            self.hosting,
            self.checkpoint,
            streams,
        );
        let stop = pin!(custody.shutdown_signal().resolved());
        let mut stop = stop;
        let Some(mut worker) = ProjectionWorker::open(source, stop.as_mut())
            .await
            .map_err(|failure| {
                StartupRefusal::Projection(ProjectionRefusal::CatchUp {
                    projection,
                    name: name.clone(),
                    error: failure.cause,
                })
            })?
        else {
            return Err(StartupRefusal::Stopped { actor: projection });
        };
        match worker.follow(FollowGoal::LiveTail, stop.as_mut()).await {
            Ok(FollowEnd::ReachedLiveTail) => {}
            Ok(FollowEnd::StopRequested) => {
                return Err(StartupRefusal::Stopped { actor: projection });
            }
            Err(failure) => {
                return Err(StartupRefusal::Projection(ProjectionRefusal::CatchUp {
                    projection,
                    name,
                    error: failure.cause,
                }));
            }
        }
        let reader = worker.reader();
        let faults = FaultReporting {
            policy: fault_monitor.default_policy(),
            monitor: fault_monitor,
        };
        start_follower(projection, worker, faults, custody).await?;
        Ok(reader)
    }
}

impl<P, Backend, Codec> LogFollower for ProjectionWorker<P, Backend, Codec>
where
    P: Projector<State: Clone>,
    Backend: ProjectionBackend,
    Codec: ProjectionCodec<P>,
{
    async fn follow_until(mut self, stopped: impl Future<Output = ()> + Send) -> FollowerEnd {
        self.follow(FollowGoal::StopRequest, pin!(stopped))
            .await
            .into()
    }
}

/// Registrations that host the projection of `P`, at position `Index`, on any
/// store.
///
/// The compiler infers `Index`; write `app.projection::<P, _>()`.
#[diagnostic::on_unimplemented(
    message = "projection `{P}` was not registered on this `App`",
    label = "`{P}` is not among these registrations",
    note = "register it with `App::new().store(store).projection(...)` before `start`"
)]
#[allow(
    private_bounds,
    reason = "only the runtime reads a started projection out of the registration list"
)]
pub trait HasProjection<P: Projector, Index>: SelectProjection<P, Index> {}

impl<P: Projector, Index, Actors: SelectProjection<P, Index>> HasProjection<P, Index> for Actors {}

#[diagnostic::on_unimplemented(
    message = "projection `{P}` was not registered on this `App`",
    label = "`{P}` is not among these registrations",
    note = "register it with `App::new().store(store).projection(...)` before `start`"
)]
pub(crate) trait SelectProjection<P: Projector, Index>: StartRegistrations {
    fn projection(running: &Self::Running) -> &ProjectionRef<P>;
}

impl<P, Slot, Older> SelectProjection<P, Here> for (Slot, Older)
where
    P: Projector,
    Slot: RegistrationSlot<Key = ProjectionSlotKey<P>, Started = ProjectionRef<P>>,
    Older: StartRegistrations,
{
    fn projection(running: &Self::Running) -> &ProjectionRef<P> {
        &running.0
    }
}

impl<P, Index, Slot, Older> SelectProjection<P, Inside<Index>> for (Slot, Older)
where
    P: Projector,
    Slot: RegistrationSlot,
    Older: SelectProjection<P, Index>,
{
    fn projection(running: &Self::Running) -> &ProjectionRef<P> {
        Older::projection(&running.1)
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
    /// The [`ProjectionRef`] of registered projector `P`:
    /// `app.projection::<Balances, _>()`.
    #[must_use]
    pub fn projection<P, Index>(&self) -> ProjectionRef<P>
    where
        P: Projector,
        Actors: HasProjection<P, Index>,
    {
        Actors::projection(&self.actors).clone()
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
    /// The [`ProjectionRef`] of registered projector `P`, already caught up.
    #[must_use]
    pub fn projection<P, Index>(&self) -> ProjectionRef<P>
    where
        P: Projector,
        Actors: HasProjection<P, Index>,
    {
        self.inner.projection::<P, Index>()
    }
}

impl<Actors: Registrations<Identity>, Store, Identity: ApplicationIdentity>
    StartupContext<'_, Actors, Store, Identity>
{
    /// The [`ProjectionRef`] of an earlier registered projector `P`, already
    /// caught up.
    #[must_use]
    pub fn projection<P, Index>(&self) -> ProjectionRef<P>
    where
        P: Projector,
        Actors: HasProjection<P, Index>,
    {
        Actors::projection(self.actors).clone()
    }
}

impl<P, Backend, Codec, Authority, Mig>
    HostedOn<ConfiguredStore<Backend, Codec, Authority, Mig>, ProjectionHosting<P>>
    for HostedProjection<P, Backend, Codec, Authority, Mig>
where
    P: Projector<State: Clone>,
{
    fn hosted(
        store: &ConfiguredStore<Backend, Codec, Authority, Mig>,
        hosting: ProjectionHosting<P>,
    ) -> Self {
        Self::new(store, hosting)
    }
}

/// Application builder extended with one deferred [`App::projection_with`] or
/// [`App::projection_built`] registration.
pub type DeferredProjectionApp<
    Build,
    P,
    Backend,
    Codec,
    Actors,
    Store,
    Identity,
    Authority = Infallible,
    Mig = NoMigration,
> = DeferredEntryApp<
    Build,
    StoreHosting,
    HostedProjection<P, Backend, Codec, Authority, Mig>,
    Actors,
    Store,
    Identity,
>;

/// An application extended with one projection on the store it was configured with.
type HostedOnStore<P, Backend, Codec, Authority, Mig, Actors, Identity> = App<
    (HostedProjection<P, Backend, Codec, Authority, Mig>, Actors),
    ConfiguredStore<Backend, Codec, Authority, Mig>,
    Identity,
>;

/// A deferred projection on the store `App` was configured with.
type DeferredOnStore<Build, P, Backend, Codec, Authority, Mig, Actors, Identity> =
    DeferredProjectionApp<
        Build,
        P,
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
    Backend: ProjectionBackend,
    Authority: Send + Sync + 'static,
    Mig: 'static,
{
    /// Host a checkpointed read model folded from this application's store.
    ///
    /// Startup folds the whole backlog and checkpoints it before any later
    /// registration starts, so a later actor reads a caught-up state through
    /// [`StartupContext::projection`]. The projection then follows new commits
    /// until shutdown, which joins its final checkpoint.
    ///
    /// A projector or codec error after startup stops only the projection: it
    /// publishes [`ProjectionStatus::Failed`](crate::durable::ProjectionStatus::Failed),
    /// records the cause on [`ProjectionRef::failure`], keeps its last
    /// published state, and leaves application shutdown clean. A projector or
    /// codec panic also leaves writes unaffected and records the panic message
    /// on [`ProjectionRef::failure`], while reporting the crash as an internal
    /// failure at shutdown. A store error follows the store's
    /// [`StoreFaultEscalation`](crate::durable::StoreFaultEscalation) and makes shutdown unclean.
    pub fn projection<P>(
        self,
        hosting: ProjectionHosting<P>,
    ) -> HostedOnStore<P, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        P: Projector<State: Clone>,
        Codec: ProjectionCodec<P>,
    {
        App {
            actors: (HostedProjection::new(&self.store, hosting), self.actors),
            store: self.store,
            identity: self.identity,
            allocations: self.allocations,
            mailbox_capacity: self.mailbox_capacity,
            shutdown_budget: self.shutdown_budget,
        }
    }

    /// [`Self::projection`], built from a [`StartupContext`] over every earlier
    /// registration.
    pub fn projection_with<P, Build>(
        self,
        build: Build,
    ) -> DeferredOnStore<Build, P, Backend, Codec, Authority, Mig, Actors, Identity>
    where
        P: Projector<State: Clone>,
        Codec: ProjectionCodec<P>,
        Actors: Registrations<Identity>,
        Identity: ApplicationIdentity,
        Build: FnOnce(
                &StartupContext<
                    '_,
                    <Actors as Registrations<Identity>>::Entries,
                    ConfiguredStore<Backend, Codec, Authority, Mig>,
                    Identity,
                >,
            ) -> ProjectionHosting<P>
            + Send
            + 'static,
    {
        self.deferred_entry(build)
    }

    /// [`Self::projection`], built by a named [`StartupBuilder`].
    ///
    /// The named counterpart of [`Self::projection_with`]. `Indices` is always
    /// inferred.
    pub fn projection_built<P, Builder, Indices>(
        self,
        builder: Builder,
    ) -> DeferredOnStore<
        BuiltBy<Builder, Indices>,
        P,
        Backend,
        Codec,
        Authority,
        Mig,
        Actors,
        Identity,
    >
    where
        P: Projector<State: Clone>,
        Codec: ProjectionCodec<P>,
        Actors: Registrations<Identity>,
        Identity: ApplicationIdentity,
        Builder: StartupBuilder<
                Actors,
                ConfiguredStore<Backend, Codec, Authority, Mig>,
                Identity,
                Indices,
                Registration = ProjectionHosting<P>,
            >,
        Indices: 'static,
    {
        self.deferred_entry(BuiltBy::new(builder))
    }
}
