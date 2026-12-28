//! Serve one Axum router beside a running application (`App::serve`, `B9` `serve_local_ipc`,
//! and `B13` `serve_client_ingress`).

#[cfg(not(any(target_os = "ios", target_os = "android")))]
use core::future::Future;
#[cfg(not(any(target_os = "ios", target_os = "android")))]
use core::pin::pin;
use std::io;
use std::net::SocketAddr;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

#[cfg(feature = "durable")]
use mnesis_store::projection::Projector;

#[cfg(feature = "durable")]
use super::aggregate::HostedAggregate;
#[cfg(feature = "durable")]
use super::durable_state::HostedDurableState;
use super::dynamic_supervisor::DynamicSupervisorEntry;
#[cfg(feature = "durable")]
use super::job_queue::HostedJobQueue;
use super::keyed_pool::KeyedPooled;
#[cfg(feature = "durable")]
use super::projection::HostedProjection;
#[cfg(feature = "durable")]
use super::projection_sink::HostedProjectionSink;
use super::pubsub::HostedPubSub;
use super::rate_limited::RateLimited;
use super::registration::StartRegistration;
#[cfg(feature = "remote")]
use super::remote::Meshed;
#[cfg(feature = "remote")]
use super::remote_topic::TopicPublisherRegistration;
#[cfg(feature = "remote")]
use super::remote_topic_actor::TopicActor;
#[cfg(feature = "durable")]
use super::saga::HostedSaga;
#[cfg(not(any(target_os = "ios", target_os = "android")))]
use super::signal::{OsSignalError, OsSignalListener, ShutdownTrigger};
use super::startup_context::DeferredRegistration;
#[cfg(feature = "durable")]
use super::state_table::HostedStateTable;
use super::supervisor_group::SupervisorGroup;
#[cfg(feature = "durable")]
use super::table_projection::HostedTableProjection;
use super::virtual_actors::VirtualActorsSpec;
use super::{App, AppIdentity, Registrations, RunningApp, ShutdownError, StartupError};
#[cfg(feature = "durable")]
use crate::durable::{DurableState, ProjectionSink, StateTableSchema, TableProjector};
use crate::http::{
    BoundLocalIpcAddr, LocalIpcBindError, LocalIpcEndpoint, LocalIpcServer, Router, bind_listener,
    serve_until_shutdown,
};
#[cfg(feature = "durable")]
use crate::ports::job::JobQueueSchema;
#[cfg(feature = "remote")]
use crate::ports::topic::TopicCheckpointPort;

/// Why [`App::serve`], [`App::serve_local_ipc`], or `App::serve_client_ingress` ended with an error.
#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    /// The TCP address could not be bound; no actor was started.
    #[error("the HTTP listener could not be bound")]
    Bind(#[source] io::Error),
    /// [`App::serve_local_ipc`]'s endpoint could not be bound; no actor was started.
    #[error("the local IPC endpoint could not be bound")]
    LocalIpcBind(#[source] LocalIpcBindError),
    /// The application did not start; the bound listener was closed.
    #[error("the application did not start")]
    Startup(#[from] StartupError),
    /// `App::serve_client_ingress` requires an outbound-only `NetworkLayout::Client` identity (`B13`).
    #[cfg(feature = "remote")]
    #[error("`App::serve_client_ingress` requires `NetworkLayout::Client`, observed `{observed}`")]
    RequiresClientLayout {
        /// The mesh network layout role configured on the identity (`Peer` or `Router`).
        observed: crate::remote::NetworkLayoutKind,
        /// The result of shutting the application down cleanly after refusing startup.
        shutdown: Result<(), ShutdownError>,
    },
    /// Serving failed; the application was shut down and joined afterwards.
    #[error("the HTTP server failed")]
    Serve {
        /// The server's original I/O failure.
        #[source]
        error: io::Error,
        /// The result of shutting the application down after the failure.
        shutdown: Result<(), ShutdownError>,
    },
    /// Serving ended normally but the application did not retire cleanly.
    #[error("the application did not shut down cleanly after serving")]
    Shutdown(#[from] ShutdownError),
}

/// Why serving until a shutdown signal, such as with
/// [`App::serve_until_shutdown_signal`], ended with an error.
#[cfg(not(any(target_os = "ios", target_os = "android")))]
#[derive(Debug, thiserror::Error)]
pub enum SignalServeError {
    /// The process cannot listen for shutdown signals; nothing was bound or started.
    #[error("the application cannot listen for shutdown signals")]
    Signal(#[from] OsSignalError),
    /// Binding, starting or serving failed before anything stopped the application.
    #[error("the application ended before anything stopped it")]
    Unprompted(#[from] ServeError),
    /// `trigger` stopped the application, which then did not drain and retire cleanly.
    #[error("the application did not end cleanly after {trigger:?}")]
    Stopped {
        /// What ended serving.
        trigger: ShutdownTrigger,
        /// The serving or shutdown failure that followed.
        #[source]
        error: ServeError,
    },
}

/// An application identity allowed to serve local HTTP with [`App::serve`]:
/// only the identity-less `()`.
#[diagnostic::on_unimplemented(
    message = "`App::serve` is for single-node local HTTP applications; mesh nodes interact through Zenoh messages",
    label = "this `App` is configured with a mesh identity",
    note = "remove `.identity(...)` to serve local HTTP with Axum, use `App::serve_local_ipc(...)` for strictly local UDS/loopback IPC, or use `App::serve_client_ingress(...)` on an outbound-only `Network::client` edge gateway with zero exposed actors"
)]
#[allow(
    private_bounds,
    reason = "the runtime alone decides which application identities serve local HTTP"
)]
pub trait LocalHttp: AppIdentity {}

impl LocalHttp for () {}

/// Compile-time proof that an [`App`]'s registration list contains zero
/// `.expose()`d or `.expose_keyed()` remote mesh actors (`B13`).
#[cfg_attr(
    feature = "remote",
    doc = r"
Attempting to combine `.expose()` / `.expose_keyed()` with
[`App::serve_client_ingress`] fails to compile:

```compile_fail,E0277
# fn reject_exposed_with_client_ingress<Id: bombay::remote::MeshIdentity>(id: Id) {
use bombay::prelude::*;

#[derive(Default)]
struct ExposedRpc;

#[bombay::actor(remote)]
impl ExposedRpc {
    pub fn ping(&self) -> u64 { 1 }
}

let _fut = App::new()
    .identity(id)
    .actor(ExposedRpc.expose())
    .serve_client_ingress(([127, 0, 0, 1], 0).into(), |_app| bombay::http::Router::new());
# }
```
"
)]
#[diagnostic::on_unimplemented(
    message = "`App::serve_client_ingress` forbids `.expose()`d or `.expose_keyed()` remote actors",
    label = "this `App` exposes at least one remote mesh actor",
    note = "remove `.expose()` / `.expose_keyed()` so this `Network::client` edge gateway remains outbound-only on the mesh"
)]
pub trait NoExposedActors {}

impl NoExposedActors for () {}

/// Marker implemented strictly for registration slots that do NOT expose remote mesh routes (`B13`).
pub(crate) trait NonExposedSlot {}

impl<R: StartRegistration> NonExposedSlot for R {}
impl<Actor, Key> NonExposedSlot for KeyedPooled<Actor, Key> {}
impl<Child, Key> NonExposedSlot for DynamicSupervisorEntry<Child, Key> {}
impl<Actor, Key, Factory> NonExposedSlot for VirtualActorsSpec<Actor, Key, Factory> {}
#[cfg(feature = "durable")]
impl<A, Backend, Codec, Authority, Snap, Mig> NonExposedSlot
    for HostedAggregate<A, Backend, Codec, Authority, Snap, Mig>
{
}
#[cfg(feature = "durable")]
impl<M: DurableState, Backend, Codec, Authority, Mig> NonExposedSlot
    for HostedDurableState<M, Backend, Codec, Authority, Mig>
{
}
#[cfg(feature = "durable")]
impl<Q: JobQueueSchema, Worker, Sources, Backend, Codec, Authority, Mig> NonExposedSlot
    for HostedJobQueue<Q, Worker, Sources, Backend, Codec, Authority, Mig>
{
}
#[cfg(feature = "durable")]
impl<P: Projector<State: Clone>, Backend, Codec, Authority, Mig> NonExposedSlot
    for HostedProjection<P, Backend, Codec, Authority, Mig>
{
}
#[cfg(feature = "durable")]
impl<Hosting, Backend, Codec, Authority, Mig> NonExposedSlot
    for HostedSaga<Hosting, Backend, Codec, Authority, Mig>
{
}
#[cfg(feature = "durable")]
impl<T: StateTableSchema, Backend, Codec, Authority, Mig> NonExposedSlot
    for HostedStateTable<T, Backend, Codec, Authority, Mig>
{
}
#[cfg(feature = "durable")]
impl<P: TableProjector, Backend, Codec, Authority, Mig> NonExposedSlot
    for HostedTableProjection<P, Backend, Codec, Authority, Mig>
{
}
#[cfg(feature = "durable")]
impl<S: ProjectionSink, Backend, Codec, Authority, Mig> NonExposedSlot
    for HostedProjectionSink<S, Backend, Codec, Authority, Mig>
{
}
#[cfg(feature = "remote")]
impl<Payload, Id: crate::remote_adapter::MeshIdentity> NonExposedSlot
    for TopicPublisherRegistration<Payload, Id>
{
}
#[cfg(feature = "remote")]
impl<A, Payload, OnMessage, Checkpoints: TopicCheckpointPort, OnNotice> NonExposedSlot
    for TopicActor<A, Payload, OnMessage, Checkpoints, OnNotice>
{
}
impl<Members> NonExposedSlot for SupervisorGroup<Members> {}
impl<K, P> NonExposedSlot for HostedPubSub<K, P> {}
impl<Actor, Key, Select> NonExposedSlot for RateLimited<KeyedPooled<Actor, Key>, Select> {}
impl<Build, Binding, Entry: NonExposedSlot, Store> NonExposedSlot
    for DeferredRegistration<Build, Binding, Entry, Store>
{
}

impl<Slot, Older> NoExposedActors for (Slot, Older)
where
    Slot: NonExposedSlot,
    Older: NoExposedActors,
{
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors, Store, Identity> App<Actors, Store, Identity>
where
    Actors: Registrations<Identity>,
    Store: Send + 'static,
    Identity: AppIdentity,
{
    /// Bind `address`, start the application, and serve the router built from
    /// the running application.
    ///
    /// `App::serve` is for single-node local HTTP applications; combining
    /// `.identity(...)` (or `.test_identity(...)`) with `.serve(...)` does not
    /// compile. Mesh nodes interact through Zenoh actor messages instead.
    ///
    /// The listener is bound before any actor starts. Serving drains and ends
    /// when [`RunningApp::stopped`] resolves: a [`StopHandle`](super::StopHandle)
    /// requested it, or a registered actor terminated. Every actor is then
    /// shut down and joined.
    ///
    /// # Errors
    /// Returns the bind, startup, serving or shutdown failure. A serving
    /// failure still shuts the application down and reports that result.
    ///
    /// # Panics
    /// Resumes a panic of `router` after shutting the application down.
    pub async fn serve(
        self,
        address: SocketAddr,
        router: impl FnOnce(&RunningApp<Actors, Store, Identity>) -> Router,
    ) -> Result<(), ServeError>
    where
        Identity: LocalHttp,
    {
        let listener = bind_listener(address).await.map_err(ServeError::Bind)?;
        let RoutedApp {
            app,
            listener,
            router,
        } = RoutedApp::start(self, listener, |app, _| router(app)).await?;
        let served = serve_until_shutdown(listener, router, app.stopped()).await;
        retire_after_serving(app, served).await
    }

    /// Bind a strictly local IPC endpoint (`0600` Unix Domain Socket or `127.0.0.1`
    /// loopback — non-loopback addresses are unrepresentable), start the application
    /// (including `.identity(..)` when configured), and serve the Axum router until
    /// [`RunningApp::stopped`] resolves (`B9`).
    ///
    /// Unlinks any Unix Domain Socket file and drains in-flight local IPC requests
    /// before retiring mesh routes and actors.
    ///
    /// # Errors
    /// Returns bind, startup, serving, or shutdown failures.
    ///
    /// # Panics
    /// Resumes a panic of `router` after shutting the application down.
    pub async fn serve_local_ipc(
        self,
        endpoint: LocalIpcEndpoint,
        router: impl FnOnce(&RunningApp<Actors, Store, Identity>, &BoundLocalIpcAddr) -> Router,
    ) -> Result<(), ServeError> {
        let ipc_server = LocalIpcServer::bind(endpoint)
            .await
            .map_err(ServeError::LocalIpcBind)?;
        let RoutedApp {
            app,
            listener,
            router,
        } = RoutedApp::start(self, ipc_server, |app, ipc_server| {
            router(app, &ipc_server.local_addr())
        })
        .await?;
        let served = listener.serve_until_shutdown(router, app.stopped()).await;
        retire_after_serving(app, served).await
    }

    /// Bind an HTTP ingress listener on an outbound-only `NetworkLayout::Client`
    /// meshed edge gateway with zero `.expose()`d remote actors (`B13`).
    ///
    /// Combining `.expose()` or `.expose_keyed()` with `serve_client_ingress` is
    /// rejected at compile time via [`NoExposedActors`]. Configuring a non-`Client`
    /// mesh layout (`NetworkLayout::Peer` or `NetworkLayout::Router`) is refused
    /// at startup with [`ServeError::RequiresClientLayout`].
    ///
    /// Drains inbound HTTP connections completely before closing the mesh session
    /// and retiring actors, with zero raw `tokio::spawn`.
    ///
    /// # Errors
    /// Returns bind, startup, layout refusal, serving, or shutdown failures.
    ///
    /// # Panics
    /// Resumes a panic of `router` after shutting the application down.
    #[cfg(feature = "remote")]
    pub async fn serve_client_ingress(
        self,
        address: SocketAddr,
        router: impl FnOnce(&RunningApp<Actors, Store, Identity>) -> Router,
    ) -> Result<(), ServeError>
    where
        Actors: NoExposedActors,
        Identity: Meshed,
    {
        self.require_client_layout()?;
        let listener = bind_listener(address).await.map_err(ServeError::Bind)?;
        let RoutedApp {
            app,
            listener,
            router,
        } = RoutedApp::start(self, listener, |app, _| router(app)).await?;
        let served = serve_until_shutdown(listener, router, app.stopped()).await;
        retire_after_serving(app, served).await
    }

    #[cfg(feature = "remote")]
    fn require_client_layout(&self) -> Result<(), ServeError>
    where
        Identity: Meshed,
    {
        let observed = self.identity.configured_layout_kind();
        if observed == crate::remote::NetworkLayoutKind::Client {
            Ok(())
        } else {
            Err(ServeError::RequiresClientLayout {
                observed,
                shutdown: Ok(()),
            })
        }
    }
}

#[cfg(not(any(target_os = "ios", target_os = "android")))]
#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Actors, Store, Identity> App<Actors, Store, Identity>
where
    Actors: Registrations<Identity>,
    Store: Send + 'static,
    Identity: AppIdentity,
{
    /// Serve like [`Self::serve`], and also drain and shut down when the
    /// operating system signals the process.
    ///
    /// The signal listener is bound first, so a signal during startup is not
    /// lost: it ends serving as soon as serving begins.
    ///
    /// Draining waits for every request in flight, for as long as each takes. A
    /// further signal does not end it, so a response that never ends, such as an
    /// event stream, keeps the application running unless the router's own
    /// middleware bounds it with a timeout.
    ///
    /// # Errors
    /// Returns [`SignalServeError`]: the process cannot listen for signals, or a
    /// failure of [`Self::serve`] with what had stopped the application, if anything.
    ///
    /// # Panics
    /// Resumes a panic of `router` after shutting the application down.
    pub async fn serve_until_shutdown_signal(
        self,
        address: SocketAddr,
        router: impl FnOnce(&RunningApp<Actors, Store, Identity>) -> Router,
    ) -> Result<ShutdownTrigger, SignalServeError>
    where
        Identity: LocalHttp,
    {
        let signals = OsSignalListener::bind()?;
        let listener = bind_listener(address).await.map_err(ServeError::Bind)?;
        let RoutedApp {
            app,
            listener,
            router,
        } = RoutedApp::start(self, listener, |app, _| router(app)).await?;
        let serving = serve_until_shutdown(listener, router, app.stopped());
        retire_after_signal(app, serving, signals).await
    }

    /// Serve like [`Self::serve_local_ipc`], and also drain and shut down when
    /// the operating system signals the process.
    ///
    /// Draining waits for every request in flight, for as long as each takes. A
    /// further signal does not end it, so a response that never ends, such as an
    /// event stream, keeps the application running unless the router's own
    /// middleware bounds it with a timeout.
    ///
    /// # Errors
    /// Returns [`SignalServeError`]: the process cannot listen for signals, or a
    /// failure of [`Self::serve_local_ipc`] with what had stopped the application, if anything.
    ///
    /// # Panics
    /// Resumes a panic of `router` after shutting the application down.
    pub async fn serve_local_ipc_until_shutdown_signal(
        self,
        endpoint: LocalIpcEndpoint,
        router: impl FnOnce(&RunningApp<Actors, Store, Identity>, &BoundLocalIpcAddr) -> Router,
    ) -> Result<ShutdownTrigger, SignalServeError> {
        let signals = OsSignalListener::bind()?;
        let ipc_server = LocalIpcServer::bind(endpoint)
            .await
            .map_err(ServeError::LocalIpcBind)?;
        let RoutedApp {
            app,
            listener,
            router,
        } = RoutedApp::start(self, ipc_server, |app, ipc_server| {
            router(app, &ipc_server.local_addr())
        })
        .await?;
        let serving = listener.serve_until_shutdown(router, app.stopped());
        retire_after_signal(app, serving, signals).await
    }

    /// Serve like [`Self::serve_client_ingress`], and also drain and shut down
    /// when the operating system signals the process.
    ///
    /// Draining waits for every request in flight, for as long as each takes. A
    /// further signal does not end it, so a response that never ends, such as an
    /// event stream, keeps the application running unless the router's own
    /// middleware bounds it with a timeout.
    ///
    /// # Errors
    /// Returns [`SignalServeError`]: the process cannot listen for signals, or a
    /// failure of [`Self::serve_client_ingress`] with what had stopped the application, if anything.
    ///
    /// # Panics
    /// Resumes a panic of `router` after shutting the application down.
    #[cfg(feature = "remote")]
    pub async fn serve_client_ingress_until_shutdown_signal(
        self,
        address: SocketAddr,
        router: impl FnOnce(&RunningApp<Actors, Store, Identity>) -> Router,
    ) -> Result<ShutdownTrigger, SignalServeError>
    where
        Actors: NoExposedActors,
        Identity: Meshed,
    {
        self.require_client_layout()?;
        let signals = OsSignalListener::bind()?;
        let listener = bind_listener(address).await.map_err(ServeError::Bind)?;
        let RoutedApp {
            app,
            listener,
            router,
        } = RoutedApp::start(self, listener, |app, _| router(app)).await?;
        let serving = serve_until_shutdown(listener, router, app.stopped());
        retire_after_signal(app, serving, signals).await
    }
}

/// A started application with the router built from it and its bound listener.
struct RoutedApp<Actors: Registrations<Identity>, Store, Identity: AppIdentity, Listener> {
    app: RunningApp<Actors, Store, Identity>,
    listener: Listener,
    router: Router,
}

impl<Actors, Store, Identity, Listener> RoutedApp<Actors, Store, Identity, Listener>
where
    Actors: Registrations<Identity>,
    Store: Send + 'static,
    Identity: AppIdentity,
{
    /// Start `app` and build its router, shutting the application down before
    /// a panic of `router` continues.
    async fn start(
        app: App<Actors, Store, Identity>,
        listener: Listener,
        router: impl FnOnce(&RunningApp<Actors, Store, Identity>, &Listener) -> Router,
    ) -> Result<Self, ServeError> {
        // Startup state is large and used once; keep it out of the serving future.
        let app = Box::pin(app.start()).await?;
        match catch_unwind(AssertUnwindSafe(|| router(&app, &listener))) {
            Ok(router) => Ok(Self {
                app,
                listener,
                router,
            }),
            Err(panic) => {
                drop(listener);
                drop(app.shutdown().await);
                resume_unwind(panic);
            }
        }
    }
}

/// Shut `app` down once serving ended, keeping both outcomes.
async fn retire_after_serving<Actors: Registrations<Identity>, Store, Identity: AppIdentity>(
    app: RunningApp<Actors, Store, Identity>,
    served: io::Result<()>,
) -> Result<(), ServeError> {
    let shutdown = app.shutdown().await;
    match served {
        Ok(()) => Ok(shutdown?),
        Err(error) => Err(ServeError::Serve { error, shutdown }),
    }
}

/// Serve until the application stops or the operating system signals the
/// process, then shut `app` down.
///
/// `serving` must drain when [`RunningApp::stopped`] resolves; a signal
/// requests exactly that stop.
#[cfg(not(any(target_os = "ios", target_os = "android")))]
async fn retire_after_signal<Actors: Registrations<Identity>, Store, Identity: AppIdentity>(
    app: RunningApp<Actors, Store, Identity>,
    serving: impl Future<Output = io::Result<()>>,
    mut signals: OsSignalListener,
) -> Result<ShutdownTrigger, SignalServeError> {
    let mut serving = pin!(serving);
    let (served, trigger) = tokio::select! {
        biased;
        trigger = signals.trigger(app.stopped()) => {
            app.stop_handle().stop();
            (serving.await, trigger)
        }
        served = &mut serving => {
            if let Err(error) = served {
                let shutdown = app.shutdown().await;
                return Err(ServeError::Serve { error, shutdown }.into());
            }
            // Serving ends in order only once the application stopped.
            (Ok(()), ShutdownTrigger::ApplicationStopped)
        }
    };
    match retire_after_serving(app, served).await {
        Ok(()) => Ok(trigger),
        Err(error) => Err(SignalServeError::Stopped { trigger, error }),
    }
}

#[cfg(all(test, not(any(target_os = "ios", target_os = "android"))))]
mod tests {
    use core::future::ready;

    use super::*;

    fn broken_pipe() -> io::Result<()> {
        Err(io::ErrorKind::BrokenPipe.into())
    }

    #[bombay::test]
    async fn a_server_failure_is_told_apart_from_one_after_a_stop() {
        let signals = OsSignalListener::bind().expect("the process listens for signals");
        let app = App::new().start().await.expect("start");
        let ended = retire_after_signal(app, ready(broken_pipe()), signals).await;
        let Err(SignalServeError::Unprompted(ServeError::Serve { error, shutdown })) = ended else {
            panic!("nothing stopped the application, got {ended:?}");
        };
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
        assert!(shutdown.is_ok(), "{shutdown:?}");

        let signals = OsSignalListener::bind().expect("the process listens for signals");
        let app = App::new().start().await.expect("start");
        app.stop_handle().stop();
        let ended = retire_after_signal(app, ready(broken_pipe()), signals).await;
        let Err(SignalServeError::Stopped {
            trigger,
            error: ServeError::Serve { error, shutdown },
        }) = ended
        else {
            panic!("the stop came before the failure, got {ended:?}");
        };
        assert_eq!(trigger, ShutdownTrigger::ApplicationStopped);
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
        assert!(shutdown.is_ok(), "{shutdown:?}");
    }

    #[derive(Clone, Default)]
    struct LocalFirst;

    #[crate::actor]
    impl LocalFirst {
        const fn ping(&self) -> u64 {
            1
        }
    }

    #[derive(Clone, Default)]
    struct LocalSecond;

    #[crate::actor]
    impl LocalSecond {
        const fn ping(&self) -> u64 {
            2
        }
    }

    fn assert_no_exposed<Actors: NoExposedActors, Store, Identity>(
        _app: &App<Actors, Store, Identity>,
    ) {
    }

    #[test]
    fn a_supervisor_group_direct_or_deferred_satisfies_no_exposed_actors() {
        let app = App::new()
            .supervisor(SupervisorGroup::one_for_one().actor(LocalFirst))
            .actor_with(|_ctx| SupervisorGroup::rest_for_one().actor(LocalSecond));
        assert_no_exposed(&app);
    }
}
