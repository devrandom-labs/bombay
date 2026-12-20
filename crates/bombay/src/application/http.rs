//! Serve one Axum router beside a running application (`App::serve`, `B9` `serve_local_ipc`,
//! and `B13` `serve_client_ingress`).

use std::io;
use std::net::SocketAddr;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

#[cfg(feature = "durable")]
use super::aggregate::HostedAggregate;
use super::dynamic_supervisor::DynamicSupervisorEntry;
use super::keyed_pool::KeyedPooled;
use super::registration::{Registration, StartRegistration};
#[cfg(feature = "remote")]
use super::remote::Meshed;
use super::startup_context::DeferredRegistration;
use super::virtual_actors::VirtualActorsSpec;
use super::{App, AppIdentity, Registrations, RunningApp, ShutdownError, StartupError};
use crate::http::{
    BoundLocalIpcAddr, LocalIpcEndpoint, LocalIpcServer, Router, bind_listener,
    serve_until_shutdown,
};
#[cfg(feature = "remote")]
use crate::remote_adapter::{MeshIdentity, NetworkLayout};

/// Why [`App::serve`], [`App::serve_local_ipc`], or [`App::serve_client_ingress`] ended with an error.
#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    /// The address or local IPC socket could not be bound; no actor was started.
    #[error("the HTTP listener could not be bound")]
    Bind(#[source] io::Error),
    /// The application did not start; the bound listener was closed.
    #[error("the application did not start")]
    Startup(#[from] StartupError),
    /// `App::serve_client_ingress` requires an outbound-only `NetworkLayout::Client` identity (`B13`).
    #[cfg(feature = "remote")]
    #[error("`App::serve_client_ingress` requires `NetworkLayout::Client`, observed `{observed}`")]
    RequiresClientLayout {
        /// The mesh network layout kind configured on the identity (`"peer"` or `"router"`).
        observed: &'static str,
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
///
/// Attempting to combine `.expose()` / `.expose_keyed()` with
/// [`App::serve_client_ingress`] fails to compile:
///
/// ```compile_fail,E0277
/// # #[cfg(all(feature = "axum", feature = "remote"))]
/// # fn reject_exposed_with_client_ingress<Id: bombay::remote::MeshIdentity>(id: Id) {
/// use bombay::prelude::*;
///
/// #[derive(Default)]
/// struct ExposedRpc;
///
/// #[bombay::actor(remote)]
/// impl ExposedRpc {
///     pub fn ping(&self) -> u64 { 1 }
/// }
///
/// let _fut = App::new()
///     .identity(id)
///     .actor(ExposedRpc.expose())
///     .serve_client_ingress(([127, 0, 0, 1], 0).into(), |_app| bombay::http::Router::new());
/// # }
/// ```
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
impl<A, Backend, Codec, Authority, Snap, OutboxDrv, ReminderDrv> NonExposedSlot
    for HostedAggregate<A, Backend, Codec, Authority, Snap, OutboxDrv, ReminderDrv>
{
}
impl<Build, Reg, Kind, Older, Store, Identity> NonExposedSlot
    for DeferredRegistration<Build, Reg, Kind, Older, Store, Identity>
where
    Reg: Registration<Store, Identity, Kind>,
    Reg::Entry: NonExposedSlot,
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
    Store: 'static,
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
        let app = self.start().await?;
        let router = match catch_unwind(AssertUnwindSafe(|| router(&app))) {
            Ok(router) => router,
            Err(panic) => {
                // Join every actor before the router's panic continues.
                drop(app.shutdown().await);
                resume_unwind(panic);
            }
        };
        let served = serve_until_shutdown(listener, router, app.stopped()).await;
        let shutdown = app.shutdown().await;
        match served {
            Ok(()) => Ok(shutdown?),
            Err(error) => Err(ServeError::Serve { error, shutdown }),
        }
    }

    /// Bind a strictly local IPC endpoint (`0600` Unix Domain Socket or `127.0.0.1`
    /// loopback — non-loopback addresses are unrepresentable), start the application
    /// (including `.identity(..)` when configured), and serve the Axum router until
    /// [`RunningApp::stopped`] resolves (`B9`).
    ///
    /// Drains in-flight local IPC requests and unlinks any Unix Domain Socket file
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
            .map_err(ServeError::Bind)?;
        let bound_addr = ipc_server.local_addr();
        let app = self.start().await?;
        let router = match catch_unwind(AssertUnwindSafe(|| router(&app, &bound_addr))) {
            Ok(router) => router,
            Err(panic) => {
                drop(ipc_server);
                drop(app.shutdown().await);
                resume_unwind(panic);
            }
        };
        let served = ipc_server.serve_until_shutdown(router, app.stopped()).await;
        let shutdown = app.shutdown().await;
        match served {
            Ok(()) => Ok(shutdown?),
            Err(error) => Err(ServeError::Serve { error, shutdown }),
        }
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
        let listener = bind_listener(address).await.map_err(ServeError::Bind)?;
        let app = self.start().await?;
        let layout_kind = app.mesh_network_layout_kind();
        if layout_kind != "client" {
            drop(listener);
            let shutdown = app.shutdown().await;
            return Err(ServeError::RequiresClientLayout {
                observed: layout_kind,
                shutdown,
            });
        }
        let router = match catch_unwind(AssertUnwindSafe(|| router(&app))) {
            Ok(router) => router,
            Err(panic) => {
                drop(app.shutdown().await);
                resume_unwind(panic);
            }
        };
        let served = serve_until_shutdown(listener, router, app.stopped()).await;
        let shutdown = app.shutdown().await;
        match served {
            Ok(()) => Ok(shutdown?),
            Err(error) => Err(ServeError::Serve { error, shutdown }),
        }
    }
}

#[cfg(feature = "remote")]
#[allow(
    private_bounds,
    reason = "the runtime alone inspects the running mesh's network layout"
)]
impl<Actors: super::registration::StartRegistrations, Store, Identity: Meshed>
    RunningApp<Actors, Store, Identity>
{
    pub(super) fn mesh_network_layout_kind(&self) -> &'static str {
        match Identity::mesh(&self.mesh).identity().network().layout {
            NetworkLayout::Client { .. } => "client",
            NetworkLayout::Peer { .. } => "peer",
            NetworkLayout::Router { .. } => "router",
        }
    }
}
