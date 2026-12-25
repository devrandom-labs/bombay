//! Serve framed Unix IPC beside a running application (`App::serve_framed_unix_ipc`).

use core::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::Path;

use bytes::Bytes;

use super::{App, AppIdentity, Registrations, RunningApp, ShutdownError, StartupError};
use crate::local::ipc::{FramedIpcConfig, FramedUnixIpcServer, UnixSocketEndpoint};
use crate::local::ipc_types::LocalIpcBindError;

/// Why [`App::serve_framed_unix_ipc`] ended with an error.
#[derive(Debug, thiserror::Error)]
pub enum FramedIpcServeError {
    /// The socket could not be bound; no actor was started.
    #[error("the framed IPC endpoint could not be bound")]
    Bind(#[from] LocalIpcBindError),
    /// The application did not start; the bound socket was unlinked.
    #[error("the application did not start")]
    Startup(#[from] StartupError),
    /// Serving ended but the application did not retire cleanly.
    #[error("the application did not shut down cleanly after serving")]
    Shutdown(#[from] ShutdownError),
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
    /// Bind an owner-only Unix Domain Socket, start the application, and answer each
    /// framed request with the responder built from the running application.
    ///
    /// The socket is bound before any actor starts. Serving ends when
    /// [`RunningApp::stopped`] resolves: the socket is unlinked, the exchanges already
    /// accepted finish, and every actor is shut down and joined. See
    /// [`FramedUnixIpcServer::serve_until_shutdown`] for how exchanges run.
    ///
    /// # Errors
    /// Returns the bind, startup or shutdown failure.
    ///
    /// # Panics
    /// Resumes a panic of the `responder` closure itself, which runs once, after shutting
    /// the application down. A panic while answering one request stays inside that
    /// request: its connection closes without a reply, and serving continues.
    pub async fn serve_framed_unix_ipc<Responder, Exchange>(
        self,
        endpoint: UnixSocketEndpoint,
        config: FramedIpcConfig,
        responder: impl FnOnce(&RunningApp<Actors, Store, Identity>, &Path) -> Responder,
    ) -> Result<(), FramedIpcServeError>
    where
        Responder: Fn(Bytes) -> Exchange,
        Exchange: Future<Output = Bytes>,
    {
        let server = FramedUnixIpcServer::bind(endpoint, config)?;
        let app = self.start().await?;
        let responder =
            match catch_unwind(AssertUnwindSafe(|| responder(&app, server.socket_path()))) {
                Ok(responder) => responder,
                Err(panic) => {
                    drop(server);
                    // Join every actor before the panic continues.
                    drop(app.shutdown().await);
                    resume_unwind(panic);
                }
            };
        server.serve_until_shutdown(responder, app.stopped()).await;
        Ok(app.shutdown().await?)
    }
}
