//! A running application: calls to peers, its supervision tree and its shutdown.

use core::fmt;
use core::future::Future;

use behavior::Protocol;

use super::custody::NodeVitalSigns;
use super::inspect::{ActorNodeKind, SupervisionTreeReader, SupervisionTreeSnapshot};
use super::lifecycle::{ShutdownError, ShutdownSignal, StartedApp, StopHandle};
use super::registration::Launch;
use super::root::{LaunchError, RootBehavior};
use super::{ExternalActor, ExternalActorError, ExternalTarget};
use crate::address::MailAddr;
use crate::interface::call_target;
use crate::local::endpoint::ActorRef as Endpoint;
use crate::local::reply::{ApplicationCallResult, Reply};
use crate::terminal::ShutdownReport;

/// A running application: its peers can call it, and it owns the shutdown of everything
/// [`OpenApp`](super::OpenApp) started.
///
/// The typed handles of its actors and families came from their registrations. Any number of
/// applications run side by side in one process and share nothing.
///
/// Dropping this value without [`shutdown`](Self::shutdown) cancels every
/// actor without waiting for retirement. Its job queues, projections and sagas
/// stop too; a job attempt that already runs still ends first.
#[must_use = "a running application retires its actors only through shutdown"]
pub struct RunningApp {
    pub(super) started: StartedApp,
}

impl RunningApp {
    /// Call one actor recipient and wait for its
    /// correlated answer.
    ///
    /// Polling allocates one fresh caller identity before `build` receives the
    /// attempt's [`Reply`]. The call stays pending while the responder retains
    /// the token; select a deadline with `bombay::time::timeout`, whose expiry
    /// proves nothing about execution.
    ///
    /// # Errors
    /// Returns the uninvoked builder on allocation exhaustion, the target's
    /// own admission refusal with the complete original command, or
    /// [`crate::CallError::Declined`].
    pub fn call_to<'call, Target, Value, Build>(
        &'call self,
        target: &'call Target,
        build: Build,
    ) -> impl Future<Output = ApplicationCallResult<Value, Build, Target::Error>>
    + Send
    + use<'call, Target, Value, Build>
    where
        Target: ExternalTarget + Sync,
        Value: Send,
        Build: FnOnce(Reply<Value>) -> Target::Message + Send,
    {
        call_target(&self.started.custody.host().allocations, target, build)
    }

    /// A cloneable handle that requests this application's stop.
    #[must_use]
    pub fn stop_handle(&self) -> StopHandle {
        StopHandle::latching(
            std::sync::Arc::clone(&self.started.custody.stop_requested),
            self.started.custody.stop.clone(),
        )
    }

    /// Wait until a [`StopHandle`] requests a stop or any registered actor
    /// terminates.
    ///
    /// The owner of this application then calls [`shutdown`](Self::shutdown).
    /// Any number of waiters, before or after the stop request, all resolve.
    pub fn stopped(&self) -> impl Future<Output = ()> + Send + use<> {
        self.shutdown_signal().resolved()
    }

    /// A cloneable [`ShutdownSignal`] that resolves like [`Self::stopped`].
    #[must_use]
    pub fn shutdown_signal(&self) -> ShutdownSignal {
        self.started.custody.shutdown_signal()
    }

    /// Read every started actor and entity family as one point-in-time
    /// [`SupervisionTreeSnapshot`].
    ///
    /// Each node carries its live mailbox depth and processed count, its
    /// supervision counters and, for a [`SupervisorGroup`](super::SupervisorGroup), one
    /// entry per member. Reading takes no application lock and stops no actor, so two
    /// nodes of one snapshot may be read a few turns apart.
    #[must_use]
    pub fn supervision_tree(&self) -> SupervisionTreeSnapshot {
        self.started.custody.inspect()
    }

    /// A cloneable, lock-free [`SupervisionTreeReader`] for watchdog actors and diagnostic
    /// endpoints that read [`SupervisionTreeSnapshot`]s while
    /// `RunningApp::run_until_shutdown_signal` or `RunningApp::serve` owns this application.
    #[must_use]
    pub fn supervision_tree_reader(&self) -> SupervisionTreeReader {
        self.started.custody.supervision_tree_reader()
    }

    /// Establish one external mailbox that receives protocol `P`.
    ///
    /// Use it as the reply or customer address of a raw message protocol.
    ///
    /// # Errors
    /// Returns the application's address-allocation rejection.
    pub fn external<P>(&self) -> Result<ExternalActor<P>, ExternalActorError>
    where
        P: Protocol<Addr = MailAddr>,
        P::Msg: Send,
    {
        let host = self.started.custody.host();
        ExternalActor::establish(&host.allocations, host.mailbox_capacity)
    }

    /// Request shutdown of every actor in reverse registration order and
    /// join each before requesting the next.
    ///
    /// With an identity, every exposed route is withdrawn and its accepted
    /// calls answered before any actor retires. The mesh session closes after
    /// the last one did, so an actor still reaches its peers while it retires.
    ///
    /// # Errors
    /// Returns [`ShutdownError::Unjoined`] when the runtime lost an actor's
    /// join before any retirement evidence existed, or
    /// [`ShutdownError::Unclean`] when any actor retired with failures or
    /// without established retirement, or the [`ShutdownBudget`](super::ShutdownBudget)
    /// ran out on an entry. Both carry the complete report.
    pub async fn shutdown(self) -> Result<(), ShutdownError> {
        // Retiring is large and happens once; keep it out of the caller's future.
        Box::pin(self.started.shutdown()).await
    }

    /// Shut down like [`shutdown`](Self::shutdown) and return every actor's
    /// joined evidence, including failures, for the caller to judge.
    ///
    /// # Errors
    /// Returns [`ShutdownError::Unjoined`] when the runtime lost an actor's
    /// join before any retirement evidence existed.
    pub async fn shutdown_with_report(self) -> Result<ShutdownReport, ShutdownError> {
        Box::pin(self.started.shutdown_with_report()).await
    }

    #[cfg(all(test, feature = "durable"))]
    pub(crate) const fn host(&self) -> &super::root::RootHost {
        self.started.custody.host()
    }

    /// Start one more behavior on the running application.
    ///
    /// For a behavior whose type is impractical to name for
    /// [`OpenApp::actor`](super::OpenApp::actor), such as a pool or supervisor template
    /// built from closures. A behavior that sends external requests launches as
    /// `behavior.with_interpreter(factory)`. The returned endpoint is its
    /// only handle. The actor retires with the application, before every
    /// actor started earlier.
    ///
    /// # Errors
    /// Returns [`LaunchError`] when the actor did not start. The application
    /// keeps running.
    #[allow(
        private_bounds,
        reason = "the runtime alone decides which behaviors it can launch"
    )]
    pub async fn launch<Launched, B, Path>(
        &mut self,
        behavior: Launched,
    ) -> Result<Endpoint<B::Protocol>, LaunchError>
    where
        Launched: Launch<B, Path>,
        B: RootBehavior,
    {
        // The behavior launches from the heap: inline, every layer of the
        // launch would hold it once more in the caller's future.
        let root = Box::pin(behavior.start(&self.started.custody)).await?;
        self.started.custody.track(
            root.running
                .reported_as(NodeVitalSigns::Plain(ActorNodeKind::Launched)),
        );
        Ok(root.endpoint)
    }
}

impl fmt::Debug for RunningApp {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_list()
            .entries(self.started.custody.actor_names())
            .finish()
    }
}
