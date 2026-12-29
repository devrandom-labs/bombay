//! An opened application: it starts actors and families one by one, and lets peers in last.

use core::any::type_name;
use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::mem;
use std::sync::Arc;

use behavior::{Here, Inside, Protocol};
use tokio::runtime::Handle;
use tokio::sync::oneshot;

use super::actor::{ActorRef, RegisteredActor};
use super::circuit_breaker::{BreakerHosting, BreakerRef, HostedBreaker};
use super::custody::{Custody, NodeVitalSigns};
use super::dynamic_supervisor::{
    DynamicSupervisorEntry, DynamicSupervisorPolicy, DynamicSupervisorRef,
};
use super::identity::{ApplicationIdentity, NoIdentity, exposure_refused};
use super::inspect::{ActorNodeKind, SupervisionTreeReader, SupervisionTreeSnapshot};
use super::lifecycle::{RetiredApplication, ShutdownError, ShutdownSignal, StartedApp, StopHandle};
use super::pubsub::{HostedPubSub, PubSubHosting, PubSubRef};
use super::registration::{
    Launch, Registration, StartEntry, StartedEntries, StartupError, StartupRefusal, start_entry,
};
use super::rollback::Rollbacks;
use super::root::{RootBehavior, RootHost};
use super::running_app::RunningApp;
use super::store_state::{ApplicationStore, NoStore};
use super::supervisor_group::{
    CyclicMembers, CyclicRoster, SupervisorGroup, SupervisorGroupRef, cyclic,
};
use super::{App, ExternalActor, ExternalActorError, MailboxCapacity, actor_name};
use crate::address::{ApplicationAddresses, MailAddr};
use crate::entity::EntityHost;
use crate::local::endpoint::ActorRef as Endpoint;
use crate::terminal::ShutdownReport;
use crate::topology::AppSpaces;

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's store and identity"
)]
impl<StoreState: ApplicationStore, IdentityState: ApplicationIdentity>
    App<StoreState, IdentityState>
{
    /// Open the store and, with an identity, the mesh session.
    ///
    /// Nothing can reach this node yet: its routes are declared by [`OpenApp::ready`], once
    /// everything behind them runs.
    ///
    /// # Errors
    /// Returns [`StartupError::NoRuntime`] outside a runtime, or why the store or the mesh
    /// session did not open.
    pub fn open(
        self,
    ) -> impl Future<Output = Result<OpenApp<StoreState, IdentityState>, StartupError>> + Send {
        // Opening a session is large and happens once; keep it out of the caller's future.
        Box::pin(self.open_parts())
    }

    async fn open_parts(self) -> Result<OpenApp<StoreState, IdentityState>, StartupError> {
        let Self {
            store,
            identity,
            allocations,
            mailbox_capacity,
            shutdown_budget,
        } = self;
        let executor = Handle::try_current().map_err(StartupError::NoRuntime)?;
        #[cfg(feature = "durable")]
        let tx_executor = executor.clone();
        let store = store.open().await?;
        let mut opened = identity.open().await?;
        let mut custody = Custody::new(
            RootHost {
                spaces: Arc::new(AppSpaces::default()),
                allocations: allocations.clone(),
                mailbox_capacity,
            },
            EntityHost {
                allocations: allocations.clone(),
                executor,
                mailbox_capacity,
                #[cfg(feature = "durable")]
                identity: IdentityState::host_identity(&opened),
            },
            shutdown_budget,
        );
        let mesh = match IdentityState::host(&mut opened, &mut custody).await {
            Ok(mesh) => mesh,
            Err(refusal) => return Err(refusal.after_retiring(custody.retire().await)),
        };
        let supervision_tree = custody.supervision_tree_reader();
        let (evidence, rolled_back) = oneshot::channel();
        Ok(OpenApp {
            store,
            opened,
            #[cfg(feature = "durable")]
            executor: tx_executor,
            allocations,
            mailbox_capacity,
            stop: StopHandle::latching(Arc::clone(&custody.stop_requested), custody.stop.clone()),
            stopped: custody.shutdown_signal(),
            supervision_tree,
            boot: BootSlot {
                held: Some(Box::new(Boot {
                    started: StartedApp { custody, mesh },
                    entries: StartedEntries::default(),
                })),
                rollbacks: Rollbacks::of_this_thread(),
                evidence: Some(evidence),
            },
            rolled_back,
        })
    }
}

/// An application whose store and mesh session are open, starting its actors.
///
/// Every registration runs at once and returns the typed handle of what it started, so a
/// later one can hold the handles of the earlier ones. Registrations retire in reverse
/// order. [`ready`](Self::ready) then declares the exposed routes and gives the
/// [`RunningApp`].
///
/// A refused registration retires everything that had started and closes the mesh session;
/// so does dropping this value, or the future of a registration, before it is ready.
#[must_use = "an open application serves no peer until `ready`, and retires when dropped"]
#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's store and identity"
)]
pub struct OpenApp<
    StoreState: ApplicationStore = NoStore,
    IdentityState: ApplicationIdentity = NoIdentity,
> {
    #[cfg_attr(
        not(feature = "durable"),
        expect(dead_code, reason = "only durable registrations read the store")
    )]
    pub(super) store: StoreState,
    pub(super) opened: IdentityState::Opened,
    #[cfg(feature = "durable")]
    pub(super) executor: Handle,
    allocations: ApplicationAddresses,
    mailbox_capacity: MailboxCapacity,
    stop: StopHandle,
    stopped: ShutdownSignal,
    supervision_tree: SupervisionTreeReader,
    /// Everything started so far; `None` once it retired or became the running application.
    boot: BootSlot,
    /// What a retirement left that the drop of a registration's future began.
    rolled_back: oneshot::Receiver<RetiredApplication>,
}

struct Boot {
    started: StartedApp,
    entries: StartedEntries,
}

/// Holds what has started, and retires it in reverse order when dropped: with the
/// application, or with the future of a registration that did not end.
///
/// A drop cannot wait, so the retirement runs on the application's runtime. Await
/// [`OpenApp::shutdown`] to see it end. A runtime Bombay built, as
/// [`#[bombay::main]`](macro@crate::main) does, joins it before it ends.
#[derive(Default)]
struct BootSlot {
    /// On the heap, so that it stays out of every future that holds the application.
    held: Option<Box<Boot>>,
    rollbacks: Rollbacks,
    /// Tells [`OpenApp::shutdown`] how the retirement a drop began ended.
    evidence: Option<oneshot::Sender<RetiredApplication>>,
}

impl BootSlot {
    fn take(&mut self) -> Option<Boot> {
        self.held.take().map(|boot| *boot)
    }
}

impl Drop for BootSlot {
    fn drop(&mut self) {
        if let Some(Boot { started, .. }) = self.take() {
            let runtime = started.custody.runtime();
            let evidence = self.evidence.take();
            self.rollbacks
                .retire(&runtime, started.retires_by(), async move {
                    let retired = started.retire().await;
                    if let Some(evidence) = evidence {
                        // The application is gone too: nobody reads how it retired.
                        let _unread = evidence.send(retired);
                    }
                });
        }
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's store and identity"
)]
impl<StoreState: ApplicationStore, IdentityState: ApplicationIdentity>
    OpenApp<StoreState, IdentityState>
{
    /// Start `registration` and return its handle: an [`ActorRef`] for an actor, a pool, a
    /// supervised or a periodic actor, and the family's own handle for a keyed pool or
    /// virtual actors.
    ///
    /// # Errors
    /// Returns why the registration did not start, with the joined evidence of everything
    /// that had started before it. The application is retired then, and every later
    /// registration returns [`StartupError::RolledBack`]; so it is when the returned
    /// future is dropped before it ends.
    #[allow(
        private_interfaces,
        private_bounds,
        reason = "the handle a registration gives is public; the trait that starts it is not"
    )]
    pub async fn actor<R>(&mut self, registration: R) -> Result<R::Started, StartupError>
    where
        R: Registration<IdentityState> + StartEntry<IdentityState>,
    {
        self.start(registration).await
    }

    /// Start several actors restarted together under one strategy, and return the
    /// references of its members.
    ///
    /// It returns once every member has a ready worker.
    ///
    /// # Errors
    /// As [`Self::actor`].
    #[allow(
        private_interfaces,
        private_bounds,
        reason = "the handle a registration gives is public; the trait that starts it is not"
    )]
    pub async fn supervisor<Members>(
        &mut self,
        group: SupervisorGroup<Members>,
    ) -> Result<<SupervisorGroup<Members> as Registration<IdentityState>>::Started, StartupError>
    where
        SupervisorGroup<Members>: StartEntry<IdentityState>,
    {
        self.start(group).await
    }

    /// Start two actors that each hold a reference to the other.
    ///
    /// `first` receives the reference to the second actor and `second` the reference to the
    /// first. Both run in one [`SupervisorGroup::one_for_one`]: an actor that panics is
    /// built anew behind the same reference, so either builder may run again. A call one
    /// builder's actor sends before its peer is ready waits for no one and fails as
    /// [`LocalCallError::Unanswered`](crate::LocalCallError::Unanswered).
    ///
    /// # Errors
    /// As [`Self::actor`].
    pub async fn actor_cyclic<First, Second, BuildFirst, BuildSecond>(
        &mut self,
        first: BuildFirst,
        second: BuildSecond,
    ) -> Result<CyclicActors<First, Second>, StartupError>
    where
        First: RegisteredActor,
        Second: RegisteredActor,
        BuildFirst: Fn(ActorRef<Second>) -> First + Send + 'static,
        BuildSecond: Fn(ActorRef<First>) -> Second + Send + 'static,
        SupervisorGroup<CyclicMembers<First, Second, BuildFirst, BuildSecond>>:
            StartEntry<IdentityState, Started = SupervisorGroupRef<CyclicRoster<First, Second>>>,
    {
        let group = self
            .start(cyclic::<First, Second, BuildFirst, BuildSecond>(
                first, second,
            ))
            .await?;
        Ok(CyclicActors {
            first: group.actor::<First, Inside<Here>>(),
            second: group.actor::<Second, Here>(),
        })
    }

    /// Start a keyed supervisor for children of type `Child` indexed by `Key`.
    ///
    /// # Errors
    /// As [`Self::actor`].
    pub async fn dynamic_supervisor<Child, Key>(
        &mut self,
        policy: DynamicSupervisorPolicy,
    ) -> Result<DynamicSupervisorRef<Child, Key>, StartupError>
    where
        Child: RegisteredActor,
        Key: Clone + Ord + Send + Sync + 'static,
        DynamicSupervisorEntry<Child, Key>:
            StartEntry<IdentityState, Started = DynamicSupervisorRef<Child, Key>>,
    {
        self.start(DynamicSupervisorEntry::new(policy)).await
    }

    /// Start a local topic for messages of type `Payload`, partitioned by `Key`.
    ///
    /// # Errors
    /// As [`Self::actor`].
    pub async fn pubsub<Key, Payload>(
        &mut self,
        hosting: PubSubHosting<Key, Payload>,
    ) -> Result<PubSubRef<Key, Payload>, StartupError>
    where
        Key: Clone + Eq + Hash + Send + Sync + 'static,
        Payload: Send + Sync + 'static,
        HostedPubSub<Key, Payload>: StartEntry<IdentityState, Started = PubSubRef<Key, Payload>>,
    {
        self.start(HostedPubSub::new(hosting)).await
    }

    /// Start a single-flight circuit breaker with `hosting` and return its cloneable
    /// [`BreakerRef`].
    ///
    /// # Errors
    /// As [`Self::actor`].
    pub async fn circuit_breaker(
        &mut self,
        hosting: BreakerHosting,
    ) -> Result<BreakerRef, StartupError> {
        self.start(HostedBreaker::new(hosting)).await
    }

    /// Start one raw behavior on the open application, without claiming its type for
    /// [`Self::actor`].
    ///
    /// For a behavior whose type is impractical to name for [`Self::actor`], or when several
    /// instances of one raw behavior run side by side. A behavior that sends external requests
    /// launches as `behavior.with_interpreter(factory)`. The returned endpoint is its only
    /// handle.
    ///
    /// # Errors
    /// As [`Self::actor`]: a failed launch retires everything started before it and rolls this
    /// application back.
    #[allow(
        private_bounds,
        reason = "the runtime alone decides which behaviors it can launch"
    )]
    pub async fn launch<Launched, B, Path>(
        &mut self,
        behavior: Launched,
    ) -> Result<Endpoint<B::Protocol>, StartupError>
    where
        Launched: Launch<B, Path>,
        B: RootBehavior,
    {
        let mut held = mem::take(&mut self.boot);
        let Some(Boot { started, .. }) = held.held.as_deref_mut() else {
            return Err(StartupError::RolledBack);
        };
        let outcome = Box::pin(behavior.start(&started.custody)).await;
        let refusal = match outcome {
            Ok(root) => {
                started.custody.track(
                    root.running
                        .reported_as(NodeVitalSigns::Plain(ActorNodeKind::Launched)),
                );
                self.boot = held;
                return Ok(root.endpoint);
            }
            Err(error) => error.of(actor_name::<B>()),
        };
        self.boot = held;
        Err(Box::pin(self.refuse(refusal)).await)
    }

    /// Check, claim and start `entry`, retiring the whole application when it is refused.
    pub(super) async fn start<Entry: StartEntry<IdentityState>>(
        &mut self,
        entry: Entry,
    ) -> Result<Entry::Started, StartupError> {
        // Held here until the entry has started, so a caller that drops this future leaves
        // no half-started entry behind.
        let mut held = mem::take(&mut self.boot);
        let Some(Boot { started, entries }) = held.held.as_deref_mut() else {
            return Err(StartupError::RolledBack);
        };
        // Starting and retiring are large and happen once; the heap keeps them out of the
        // caller's future, here and in the other methods.
        let starting = start_entry(entry, entries, &mut started.custody, &mut self.opened);
        let outcome = Box::pin(starting).await;
        self.boot = held;
        match outcome {
            Ok(handle) => Ok(handle),
            Err(refusal) => Err(Box::pin(self.refuse(refusal)).await),
        }
    }

    async fn refuse(&mut self, refusal: StartupRefusal) -> StartupError {
        match self.boot.take() {
            Some(Boot { started, .. }) => {
                // The error reports the refusal; a close failure after it changes nothing
                // the caller can act on.
                refusal.after_retiring(started.retire().await.retired)
            }
            None => StartupError::RolledBack,
        }
    }

    /// Declare every exposed route, publish this node to its peers, and return the running
    /// application.
    ///
    /// A node that shares shards with others first learns who serves them. It waits for that
    /// no longer than a command waits for a shard.
    ///
    /// # Errors
    /// Returns [`StartupError::Stopped`] when a stop was requested or an actor has already
    /// terminated, [`StartupError::RolledBack`] when an earlier registration was refused,
    /// or, with the `remote` feature, `StartupError::Mesh` when a route was refused.
    /// Everything that had started is retired then.
    pub async fn ready(mut self) -> Result<RunningApp, StartupError> {
        let Some(Boot { started, .. }) = self.boot.held.as_deref_mut() else {
            return Err(StartupError::RolledBack);
        };
        let ended = if *started.custody.stop.borrow() {
            Some("App")
        } else {
            started.custody.first_terminated()
        };
        if let Some(actor) = ended {
            let refusal = StartupRefusal::Stopped { actor };
            return Err(Box::pin(self.refuse(refusal)).await);
        }
        #[cfg(feature = "durable")]
        if let Err(refusal) =
            IdentityState::expose_shards(&mut self.opened, &started.custody.shard_groups)
        {
            return Err(Box::pin(self.refuse(refusal)).await);
        }
        let exposed = Box::pin(IdentityState::expose(
            &mut self.opened,
            started.mesh.as_mut(),
        ))
        .await;
        if let Err(refusal) = exposed {
            return Err(match self.boot.take() {
                Some(Boot { started, .. }) => {
                    exposure_refused(refusal, Box::pin(started.retire()).await.retired)
                }
                None => StartupError::RolledBack,
            });
        }
        #[cfg(feature = "durable")]
        if let Err(refusal) = started.custody.release_held_sinks().await {
            return Err(Box::pin(self.refuse(refusal)).await);
        }
        #[cfg(feature = "durable")]
        started.custody.shard_groups.informed().await;
        self.boot
            .take()
            .map(|Boot { started, .. }| RunningApp { started })
            .ok_or(StartupError::RolledBack)
    }

    /// Establish one external mailbox that receives protocol `P`, for example the reply
    /// address of a raw message protocol.
    ///
    /// # Errors
    /// Returns the application's address-allocation rejection.
    pub fn external<P>(&self) -> Result<ExternalActor<P>, ExternalActorError>
    where
        P: Protocol<Addr = MailAddr>,
        P::Msg: Send,
    {
        ExternalActor::establish(&self.allocations, self.mailbox_capacity)
    }

    /// A cloneable handle that requests this application's stop.
    #[must_use]
    pub fn stop_handle(&self) -> StopHandle {
        self.stop.clone()
    }

    /// A cloneable [`ShutdownSignal`] that stays valid once the application runs.
    #[must_use]
    pub fn shutdown_signal(&self) -> ShutdownSignal {
        self.stopped.clone()
    }

    /// Read every started actor and entity family as one point-in-time
    /// [`SupervisionTreeSnapshot`].
    #[must_use]
    pub fn supervision_tree(&self) -> SupervisionTreeSnapshot {
        self.boot.held.as_deref().map_or_else(
            SupervisionTreeSnapshot::retired,
            |Boot { started, .. }| started.custody.inspect(),
        )
    }

    /// A cloneable, lock-free [`SupervisionTreeReader`] that observes registrations added
    /// before or after it was cloned and stays valid once the application runs.
    #[must_use]
    pub fn supervision_tree_reader(&self) -> SupervisionTreeReader {
        self.supervision_tree.clone()
    }

    pub(super) const fn started(&self) -> Option<&StartedApp> {
        match &self.boot.held {
            Some(boot) => Some(&boot.started),
            None => None,
        }
    }

    /// Retire everything started so far, without ever serving a peer.
    ///
    /// Waits for a retirement that the drop of a registration's future has already begun.
    ///
    /// # Errors
    /// Returns [`ShutdownError::Unjoined`] or [`ShutdownError::Unclean`].
    pub async fn shutdown(mut self) -> Result<(), ShutdownError> {
        match self.boot.take() {
            Some(Boot { started, .. }) => Box::pin(started.shutdown()).await,
            None => match self.rolled_back().await {
                Some(retired) => retired.into_outcome(),
                None => Ok(()),
            },
        }
    }

    /// Shut down like [`shutdown`](Self::shutdown) and return every actor's joined
    /// evidence, including failures, for the caller to judge.
    ///
    /// # Errors
    /// Returns [`ShutdownError::Unjoined`] or, with the `remote` feature,
    /// `ShutdownError::Mesh`.
    pub async fn shutdown_with_report(mut self) -> Result<ShutdownReport, ShutdownError> {
        match self.boot.take() {
            Some(Boot { started, .. }) => Box::pin(started.shutdown_with_report()).await,
            None => match self.rolled_back().await {
                Some(retired) => retired.into_report(),
                None => Ok(ShutdownReport::new(Vec::new())),
            },
        }
    }

    /// What the retirement left that a drop began, or `None` when none did: a refused
    /// registration reported its own.
    async fn rolled_back(mut self) -> Option<RetiredApplication> {
        // Only a retirement under way still holds the other end.
        self.boot.evidence = None;
        self.rolled_back.await.ok()
    }
}

/// The two actors [`OpenApp::actor_cyclic`] started, each holding a reference to the other.
pub struct CyclicActors<First: RegisteredActor, Second: RegisteredActor> {
    /// The actor whose builder received the reference to `second`.
    pub first: ActorRef<First>,
    /// The actor whose builder received the reference to `first`.
    pub second: ActorRef<Second>,
}

impl<First: RegisteredActor, Second: RegisteredActor> Clone for CyclicActors<First, Second> {
    fn clone(&self) -> Self {
        Self {
            first: self.first.clone(),
            second: self.second.clone(),
        }
    }
}

impl<First: RegisteredActor, Second: RegisteredActor> fmt::Debug for CyclicActors<First, Second> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CyclicActors")
            .field("first", &self.first)
            .field("second", &self.second)
            .finish()
    }
}

impl<StoreState: ApplicationStore, IdentityState: ApplicationIdentity> fmt::Debug
    for OpenApp<StoreState, IdentityState>
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let started: Vec<_> = self
            .started()
            .map(|started| started.custody.actor_names().collect())
            .unwrap_or_default();
        formatter
            .debug_struct("OpenApp")
            .field("store", &type_name::<StoreState>())
            .field("identity", &type_name::<IdentityState>())
            .field("started", &started)
            .finish()
    }
}

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/application_whitebox/open_app.rs"]
mod tests;
