//! Serve one Axum router beside a running application.

use std::io;
use std::net::SocketAddr;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

use super::{App, AppIdentity, Registrations, RunningApp, ShutdownError, StartupError};
use crate::http::{Router, bind_listener, serve_until_shutdown};

/// Why [`App::serve`] ended with an error.
#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    /// The address could not be bound; no actor was started.
    #[error("the HTTP listener could not be bound")]
    Bind(#[source] io::Error),
    /// The application did not start; the bound listener was closed.
    #[error("the application did not start")]
    Startup(#[from] StartupError),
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
    note = "remove `.identity(...)` to serve local HTTP with Axum (leaving HTTP routing across instances to Kubernetes or a load balancer), or call `.start().await` on a mesh `App`"
)]
#[allow(
    private_bounds,
    reason = "the runtime alone decides which application identities serve local HTTP"
)]
pub trait LocalHttp: AppIdentity {}

impl LocalHttp for () {}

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
}
