//! Nameable application lifecycle handles ([`AppLifecycle`]) and two-phase
//! unexposed startup ([`PreparedApp`]).

use core::fmt;
use core::future::{Future, IntoFuture, poll_fn};
use core::pin::Pin;
#[cfg(feature = "durable")]
use core::sync::atomic::Ordering as AtomicOrdering;
use core::task::Poll;
#[cfg(feature = "remote")]
use std::sync::Arc;

#[cfg(feature = "durable")]
use mnesis_store::inbox::PolicyInbox;
#[cfg(feature = "remote")]
use serde::Serialize;

use super::actor::{ActorRef, BehaviorOf, MethodCalls, ProtocolOf, RegisteredActor};
#[cfg(feature = "durable")]
use super::aggregate::{
    HasAggregate, RegisteredEntities, RegisteredEntityRef, RegisteredReadOnlyEntities,
    RegisteredReadOnlyEntityRef,
};
use super::dynamic_supervisor::{DynamicSupervisorRef, HasDynamicSupervisor};
use super::identity::{AppIdentity, exposure_refused};
use super::inspect::SupervisionTreeSnapshot;
use super::keyed_pool::{HasKeyedPool, KeyedPoolRef};
use super::registration::{HasActor, StartRegistrations, StartupError};
#[cfg(feature = "remote")]
use super::remote::Meshed;
#[cfg(feature = "remote")]
use super::remote_refs::{RemoteFanOutProtocol, RemoteFanOutRef, RemoteProtocol, RemoteRef};
#[cfg(feature = "remote")]
use super::remote_topic::HasTopicPublisher;
use super::virtual_actors::{HasVirtualActors, VirtualActors, VirtualEntityBehavior};
use super::{Custody, Retired, RunningApp, ShutdownError, StopHandle, Unjoined};
use crate::address::MailAddr;
#[cfg(feature = "durable")]
use crate::durable::mnesis_port::IdOf;
#[cfg(feature = "durable")]
use crate::durable::placement::Assignments;
#[cfg(feature = "durable")]
use crate::durable::{ConfiguredStore, EventCodec, Hosted, MnesisOutbox, MnesisReminders};
use crate::observe::Observation;
#[cfg(feature = "remote")]
use crate::ports::identity::NodeAid;
#[cfg(feature = "remote")]
use crate::remote_adapter::{MeshControl, RemoteRefusal, TopicPublisher};
use crate::terminal::ShutdownReport;
use crate::termination::{ActorFailureAssessment, RetirementAssessment, Termination};
use behavior::Protocol;
use behavior_actors::StopOnShutdown;
use tokio::sync::watch;

/// Nameable lifecycle handle for a running application, independent of its
/// registered `Actors` tuple type.
///
/// Obtained via [`RunningApp::into_lifecycle`] once all typed actor, entity,
/// and topic handles have been extracted. Dropping this value without calling
/// [`Self::shutdown`] cancels every actor without waiting for retirement.
#[must_use = "a running application retires its actors only through shutdown"]
#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
pub struct AppLifecycle<Identity: AppIdentity = ()> {
    pub(crate) custody: Custody,
    pub(crate) mesh: Identity::Running,
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Identity: AppIdentity> AppLifecycle<Identity> {
    /// A cloneable handle that requests this application's stop.
    #[must_use]
    pub fn stop_handle(&self) -> StopHandle {
        StopHandle {
            requested: self.custody.stop.clone(),
        }
    }

    /// Wait until a [`StopHandle`] requests a stop or any registered actor terminates.
    pub fn stopped(&self) -> impl Future<Output = ()> + Send + use<Identity> {
        self.custody.shutdown_signal().resolved()
    }

    /// Read every started actor and entity family as one point-in-time
    /// [`SupervisionTreeSnapshot`], like [`RunningApp::inspect`].
    #[must_use]
    pub fn inspect(&self) -> SupervisionTreeSnapshot {
        self.custody.inspect()
    }

    /// A cloneable [`ShutdownSignal`] that resolves like [`Self::stopped`].
    #[must_use]
    pub fn shutdown_signal(&self) -> ShutdownSignal {
        self.custody.shutdown_signal()
    }

    /// Obtain the runtime [`MeshControl`] handle for dynamic endpoint probing
    /// and immediate principal or topic-subscriber eviction (`B11`, `B18`).
    #[cfg(feature = "remote")]
    #[must_use]
    pub fn mesh_control(&self) -> MeshControl<<Identity as Meshed>::Id>
    where
        Identity: Meshed,
    {
        MeshControl::new(Arc::clone(Identity::mesh(&self.mesh)))
    }

    /// Request shutdown of every actor in reverse registration order and join
    /// each before requesting the next.
    ///
    /// With an identity, every exposed route is withdrawn and its accepted calls
    /// answered, and the mesh session closed, before any actor retires.
    ///
    /// # Errors
    /// Returns [`ShutdownError::Unjoined`] or [`ShutdownError::Unclean`].
    pub async fn shutdown(self) -> Result<(), ShutdownError> {
        shutdown_parts::<Identity>(self.custody, self.mesh).await
    }

    /// Shut down like [`Self::shutdown`] and return every actor's joined
    /// evidence, including failures, for the caller to judge.
    ///
    /// # Errors
    /// Returns [`ShutdownError::Unjoined`] or, with the `remote` feature,
    /// `ShutdownError::Mesh`.
    pub async fn shutdown_with_report(self) -> Result<ShutdownReport, ShutdownError> {
        shutdown_parts_with_report::<Identity>(self.custody, self.mesh).await
    }
}

impl<Identity: AppIdentity> fmt::Debug for AppLifecycle<Identity> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_list()
            .entries(self.custody.actor_names())
            .finish()
    }
}

/// An application whose local actors, durable entities, and declarative topic
/// publishers have started, but whose `.expose()` / `.expose_keyed()` remote
/// mesh routes have **not** yet been declared or advertised.
///
/// Returned by [`App::start_unexposed`](super::App::start_unexposed) so callers
/// can complete durable reconciliation, warm caches, or verify local state
/// before accepting inbound mesh RPCs via [`Self::expose_mesh`].
#[must_use = "call expose_mesh to advertise routes or shutdown to retire cleanly"]
#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
pub struct PreparedApp<Actors: StartRegistrations = (), Store = (), Identity: AppIdentity = ()> {
    pub(crate) inner: RunningApp<Actors, Store, Identity>,
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors: StartRegistrations, Store, Identity: AppIdentity>
    PreparedApp<Actors, Store, Identity>
{
    /// Declare every exposed registration's mesh routes and publish discovery
    /// advertisements, transitioning into a live [`RunningApp`].
    ///
    /// If a stop was already requested or a registered actor has already
    /// terminated before exposure, or if route declaration or discovery fails,
    /// the mesh is closed and all started actors are retired and joined before
    /// returning [`StartupError`].
    ///
    /// # Errors
    /// Returns [`StartupError::Stopped`] if the application was stopped or an
    /// actor terminated before exposure, or, with the `remote` feature,
    /// `StartupError::Mesh` if route exposure or discovery fails.
    pub async fn expose_mesh(
        mut self,
    ) -> Result<RunningApp<Actors, Store, Identity>, StartupError> {
        if *self.inner.custody.stop.borrow() {
            let RunningApp { custody, mesh, .. } = self.inner;
            let _closed = Identity::close(mesh).await;
            return Err(StartupError::Stopped {
                actor: "PreparedApp",
                started: custody.retire().await.into_report(),
            });
        }
        if let Some(terminated) = self.inner.custody.first_terminated() {
            let RunningApp { custody, mesh, .. } = self.inner;
            let _closed = Identity::close(mesh).await;
            return Err(StartupError::Stopped {
                actor: terminated,
                started: custody.retire().await.into_report(),
            });
        }
        if let Err(refusal) =
            Identity::expose::<Actors>(&mut self.inner.mesh, &self.inner.actors).await
        {
            let RunningApp { custody, mesh, .. } = self.inner;
            let _closed = Identity::close(mesh).await;
            return Err(exposure_refused(refusal, custody.retire().await));
        }
        Ok(self.inner)
    }

    /// Wait until a [`StopHandle`] requests a stop or any registered actor
    /// terminates while this application is still unexposed.
    pub fn stopped(&self) -> impl Future<Output = ()> + Send + use<Actors, Store, Identity> {
        self.inner.stopped()
    }

    /// Read every started actor and entity family as one point-in-time
    /// [`SupervisionTreeSnapshot`] while this application is still unexposed.
    #[must_use]
    pub fn inspect(&self) -> SupervisionTreeSnapshot {
        self.inner.inspect()
    }

    /// A cloneable [`ShutdownSignal`] that resolves like [`Self::stopped`] and stays
    /// valid once the routes are exposed.
    #[must_use]
    pub fn shutdown_signal(&self) -> ShutdownSignal {
        self.inner.shutdown_signal()
    }

    /// Obtain the typed [`ActorRef`] of registered actor `A`.
    #[must_use]
    pub fn actor<A, Index>(&self) -> ActorRef<A>
    where
        A: RegisteredActor,
        Actors: HasActor<A, Index>,
    {
        self.inner.actor::<A, Index>()
    }

    /// Obtain the typed [`KeyedPoolRef`] of a registered keyed pool.
    #[must_use]
    pub fn keyed_pool<A, Key, Index>(&self) -> KeyedPoolRef<A, Key>
    where
        A: MethodCalls + RegisteredActor,
        Key: Ord + core::hash::Hash + Clone + Send + Sync + 'static,
        Actors: HasKeyedPool<A, Key, Index>,
    {
        self.inner.keyed_pool::<A, Key, Index>()
    }

    /// Obtain the typed [`DynamicSupervisorRef`] of a registered dynamic supervisor.
    #[must_use]
    pub fn dynamic_supervisor<Child, Key, Index>(&self) -> DynamicSupervisorRef<Child, Key>
    where
        Child: RegisteredActor,
        ProtocolOf<Child>: Protocol<Addr = MailAddr>,
        Key: Clone + Ord + fmt::Debug + Send + Sync + 'static,
        Actors: HasDynamicSupervisor<Child, Key, Index>,
    {
        self.inner.dynamic_supervisor::<Child, Key, Index>()
    }

    /// Obtain the typed [`VirtualActors`] handle of a registered virtual-actor family.
    #[allow(
        private_bounds,
        reason = "virtual actor behaviors must be launchable on the application runtime"
    )]
    #[must_use]
    pub fn virtual_actors<A, Key, Index>(&self) -> VirtualActors<A, Key>
    where
        A: RegisteredActor,
        ProtocolOf<A>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
        Key: Clone + Eq + core::hash::Hash + Send + Sync + 'static,
        StopOnShutdown<BehaviorOf<A>>: VirtualEntityBehavior<ProtocolOf<A>>,
        Actors: HasVirtualActors<A, Key, Index>,
    {
        self.inner.virtual_actors::<A, Key, Index>()
    }

    /// Obtain the cloneable [`StopHandle`] for this prepared application.
    #[must_use]
    pub fn stop_handle(&self) -> StopHandle {
        self.inner.stop_handle()
    }

    /// Obtain the runtime [`MeshControl`] handle before remote routes are exposed.
    #[cfg(feature = "remote")]
    #[must_use]
    pub fn mesh_control(&self) -> MeshControl<<Identity as Meshed>::Id>
    where
        Identity: Meshed,
    {
        self.inner.mesh_control()
    }

    /// Obtain a typed [`RemoteRef`] to actor `A` on `peer` before local routes are exposed.
    #[cfg(feature = "remote")]
    #[must_use]
    pub fn remote<A: RemoteProtocol>(&self, peer: NodeAid) -> RemoteRef<A, <Identity as Meshed>::Id>
    where
        Identity: Meshed,
    {
        self.inner.remote::<A>(peer)
    }

    /// Obtain a typed [`RemoteFanOutRef`] across `peers` before local routes are exposed.
    ///
    /// # Errors
    /// Returns [`RemoteRefusal::Query`] if `peers` is empty, contains duplicates,
    /// or exceeds `max_fan_out_responders`.
    #[cfg(feature = "remote")]
    pub fn remote_fan_out<A: RemoteFanOutProtocol>(
        &self,
        peers: Vec<NodeAid>,
    ) -> Result<RemoteFanOutRef<A, <Identity as Meshed>::Id>, RemoteRefusal>
    where
        Identity: Meshed,
    {
        self.inner.remote_fan_out::<A>(peers)
    }

    /// Obtain a declaratively registered [`TopicPublisher`] opened before exposure.
    #[cfg(feature = "remote")]
    #[must_use]
    pub fn registered_topic_publisher<Payload, Index>(
        &self,
    ) -> Arc<TopicPublisher<Payload, <Identity as Meshed>::Id>>
    where
        Identity: Meshed,
        Payload: Serialize + Send + Sync + 'static,
        Actors: HasTopicPublisher<Payload, <Identity as Meshed>::Id, Index>,
    {
        self.inner.registered_topic_publisher::<Payload, Index>()
    }

    /// Shut down this prepared application without ever exposing remote mesh routes.
    ///
    /// # Errors
    /// Returns [`ShutdownError::Unjoined`] or [`ShutdownError::Unclean`].
    pub async fn shutdown(self) -> Result<(), ShutdownError> {
        self.inner.shutdown().await
    }

    /// Shut down like [`Self::shutdown`] and return the complete [`ShutdownReport`].
    ///
    /// # Errors
    /// Returns [`ShutdownError::Unjoined`] or, with the `remote` feature,
    /// `ShutdownError::Mesh`.
    pub async fn shutdown_with_report(self) -> Result<ShutdownReport, ShutdownError> {
        self.inner.shutdown_with_report().await
    }
}

#[cfg(feature = "durable")]
#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors, Backend, Codec, Authority, Identity>
    PreparedApp<Actors, ConfiguredStore<Backend, Codec, Authority>, Identity>
where
    Actors: StartRegistrations,
    Identity: AppIdentity,
{
    /// Obtain the writable [`Entities`](crate::durable::Entities) family handle for aggregate `A`.
    #[must_use]
    pub fn entities<A, Index>(
        &self,
    ) -> RegisteredEntities<Actors, A, Backend, Codec, Authority, Index>
    where
        A: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<A>,
        Authority: Assignments<IdOf<A>>,
        Actors: HasAggregate<A, Backend, Codec, Authority, Index>,
    {
        self.inner.entities::<A, Index>()
    }

    /// Obtain the [`ReadOnlyEntities`](crate::durable::ReadOnlyEntities) family handle for `Aggregate`.
    #[must_use]
    pub fn entities_read_only<Aggregate, Index>(
        &self,
    ) -> RegisteredReadOnlyEntities<Actors, Aggregate, Backend, Codec, Authority, Index>
    where
        Aggregate: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<Aggregate>,
        Authority: Assignments<IdOf<Aggregate>>,
        Actors: HasAggregate<Aggregate, Backend, Codec, Authority, Index>,
    {
        self.inner.entities_read_only::<Aggregate, Index>()
    }

    /// Obtain the writable [`EntityRef`](crate::durable::EntityRef) for `id`.
    #[must_use]
    pub fn entity<A, Index>(
        &self,
        id: impl Into<A::Id>,
    ) -> RegisteredEntityRef<Actors, A, Backend, Codec, Authority, Index>
    where
        A: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<A>,
        Authority: Assignments<IdOf<A>>,
        Actors: HasAggregate<A, Backend, Codec, Authority, Index>,
    {
        self.inner.entity::<A, Index>(id)
    }

    /// Obtain the [`ReadOnlyEntityRef`](crate::durable::ReadOnlyEntityRef) for `id`.
    #[must_use]
    pub fn entity_read_only<Aggregate, Index>(
        &self,
        id: impl Into<Aggregate::Id>,
    ) -> RegisteredReadOnlyEntityRef<Actors, Aggregate, Backend, Codec, Authority, Index>
    where
        Aggregate: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<Aggregate>,
        Authority: Assignments<IdOf<Aggregate>>,
        Actors: HasAggregate<Aggregate, Backend, Codec, Authority, Index>,
    {
        self.inner.entity_read_only::<Aggregate, Index>(id)
    }

    /// Obtain a [`MnesisOutbox`] bound to aggregate `A`.
    #[must_use]
    pub fn outbox_for<A, Index>(&self) -> MnesisOutbox<Backend>
    where
        A: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<A>,
        Authority: Assignments<IdOf<A>>,
        Actors: HasAggregate<A, Backend, Codec, Authority, Index>,
    {
        self.inner.outbox_for::<A, Index>()
    }

    /// Obtain a [`MnesisReminders`] bound to aggregate `A`.
    #[must_use]
    pub fn reminders_for<A, Index>(&self) -> MnesisReminders<Backend>
    where
        A: Hosted,
        Backend: PolicyInbox + 'static,
        Codec: EventCodec<A>,
        Authority: Assignments<IdOf<A>>,
        Actors: HasAggregate<A, Backend, Codec, Authority, Index>,
    {
        self.inner.reminders_for::<A, Index>()
    }
}

impl<Actors: StartRegistrations, Store, Identity: AppIdentity> fmt::Debug
    for PreparedApp<Actors, Store, Identity>
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_list()
            .entries(self.inner.custody.actor_names())
            .finish()
    }
}

/// A cloneable observer of the moment an application should shut down.
///
/// Resolves once a [`StopHandle`] requests a stop, any registered actor terminates, or
/// the application itself is gone. It keeps no actor alive and stops none; the owner of
/// the application still calls [`RunningApp::shutdown`]. A signal taken from a
/// [`StartupContext`](super::StartupContext) also observes the actors that start later.
#[derive(Clone)]
pub struct ShutdownSignal {
    requested: watch::Receiver<bool>,
    /// Every started actor so far. Closed when the application is gone.
    terminations: watch::Receiver<Vec<Observation<Termination<MailAddr>>>>,
}

impl ShutdownSignal {
    pub(crate) fn observing(
        requested: &watch::Sender<bool>,
        terminations: &watch::Sender<Vec<Observation<Termination<MailAddr>>>>,
    ) -> Self {
        Self {
            requested: requested.subscribe(),
            terminations: terminations.subscribe(),
        }
    }

    /// Whether [`Self::wait`] would resolve at once. Never reverts to `false`.
    #[must_use]
    pub fn is_triggered(&self) -> bool {
        *self.requested.borrow()
            || self.terminations.has_changed().is_err()
            || self
                .terminations
                .borrow()
                .iter()
                .any(|termination| termination.try_get().is_some())
    }

    /// Wait for the signal. Any number of waiters, early or late, all resolve.
    pub async fn wait(&self) {
        self.clone().resolved().await;
    }

    pub(crate) async fn resolved(mut self) {
        tokio::select! {
            _requested = self.requested.wait_for(|stopped| *stopped) => {}
            () = any_terminated(self.terminations) => {}
        }
    }
}

impl fmt::Debug for ShutdownSignal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ShutdownSignal")
            .field("triggered", &self.is_triggered())
            .finish()
    }
}

/// Resolves when any published actor terminates or the application is gone.
async fn any_terminated(mut published: watch::Receiver<Vec<Observation<Termination<MailAddr>>>>) {
    loop {
        let mut terminations: Vec<_> = published
            .borrow_and_update()
            .iter()
            .map(|termination| termination.clone().into_future())
            .collect();
        let terminated = poll_fn(|context| {
            if terminations
                .iter_mut()
                .any(|termination| Pin::new(termination).poll(context).is_ready())
            {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        });
        tokio::select! {
            () = terminated => return,
            started = published.changed() => if started.is_err() {
                return;
            }
        }
    }
}

pub(crate) async fn shutdown_parts<Identity: AppIdentity>(
    custody: Custody,
    mesh: Identity::Running,
) -> Result<(), ShutdownError> {
    #[cfg(feature = "durable")]
    let store_faulted = custody.store_faulted.load(AtomicOrdering::Acquire);
    #[cfg(not(feature = "durable"))]
    let store_faulted = false;
    let closed = Identity::close(mesh).await;
    let Retired {
        report,
        unjoined,
        internal_failures,
    } = custody.retire().await;
    if let Some(Unjoined { actor, error, .. }) = unjoined {
        return Err(ShutdownError::Unjoined {
            actor,
            error,
            report,
        });
    }
    if let Err(error) = closed {
        return Err(ShutdownError::mesh(error, report));
    }
    let assessment = report.assessment();
    if !store_faulted
        && internal_failures == ActorFailureAssessment::NoFailuresFound
        && assessment.retirement() == RetirementAssessment::Established
        && assessment.failures() == ActorFailureAssessment::NoFailuresFound
    {
        Ok(())
    } else {
        Err(ShutdownError::Unclean { report })
    }
}

pub(crate) async fn shutdown_parts_with_report<Identity: AppIdentity>(
    custody: Custody,
    mesh: Identity::Running,
) -> Result<ShutdownReport, ShutdownError> {
    let closed = Identity::close(mesh).await;
    let Retired {
        report,
        unjoined,
        internal_failures: _,
    } = custody.retire().await;
    match (unjoined, closed) {
        (Some(Unjoined { actor, error, .. }), _) => Err(ShutdownError::Unjoined {
            actor,
            error,
            report,
        }),
        (None, Err(error)) => Err(ShutdownError::mesh(error, report)),
        (None, Ok(())) => Ok(report),
    }
}
