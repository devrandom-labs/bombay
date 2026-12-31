//! Serve one Axum router beside a running application.

use core::future::{Future, pending};
#[cfg(not(any(target_os = "ios", target_os = "android")))]
use core::pin::pin;
use std::io;
use std::net::SocketAddr;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

#[cfg(not(any(target_os = "ios", target_os = "android")))]
use super::signal::{OsSignalError, OsSignalListener, ShutdownTrigger, SignalShutdown};
use super::{RunningApp, ShutdownError};
use crate::http::{
    BoundLocalIpcAddr, LocalIpcBindError, LocalIpcEndpoint, LocalIpcServer, Router, bind_listener,
    serve_until_shutdown,
};
#[cfg(feature = "remote")]
use crate::remote_adapter::NetworkLayoutKind;
use crate::terminal::ShutdownReport;

/// Why serving HTTP with a [`RunningApp`] ended with an error.
///
/// Every variant follows the shutdown of the application and carries its result. `Report`
/// is what that shutdown returns when it succeeds: nothing, or the [`ShutdownReport`] of an
/// entry point named `..._with_report`.
#[derive(Debug, thiserror::Error)]
pub enum ServeError<Report = ()> {
    /// The TCP address could not be bound.
    #[error("the HTTP listener could not be bound")]
    Bind {
        /// The operating system's refusal.
        #[source]
        error: io::Error,
        /// The result of shutting the application down after the refusal.
        shutdown: Result<Report, ShutdownError>,
    },
    /// The endpoint of [`RunningApp::serve_local_ipc`] could not be bound.
    #[error("the local IPC endpoint could not be bound")]
    LocalIpcBind {
        /// Why the endpoint was refused.
        #[source]
        error: LocalIpcBindError,
        /// The result of shutting the application down after the refusal.
        shutdown: Result<Report, ShutdownError>,
    },
    /// [`RunningApp::serve`] is for single-node applications, and this one joined a mesh.
    ///
    /// Mesh nodes interact through actor messages. Use [`RunningApp::serve_local_ipc`] for
    /// strictly local callers, or `RunningApp::serve_client_ingress` on an outbound-only edge
    /// gateway.
    #[cfg(feature = "remote")]
    #[error("`RunningApp::serve` requires an application without a mesh identity")]
    MeshIdentity {
        /// The result of shutting the application down after the refusal.
        shutdown: Result<Report, ShutdownError>,
    },
    /// `RunningApp::serve_client_ingress` requires a mesh identity.
    #[cfg(feature = "remote")]
    #[error("`RunningApp::serve_client_ingress` requires an application with a mesh identity")]
    RequiresMeshIdentity {
        /// The result of shutting the application down after the refusal.
        shutdown: Result<Report, ShutdownError>,
    },
    /// `RunningApp::serve_client_ingress` requires an outbound-only `NetworkLayout::Client`.
    #[cfg(feature = "remote")]
    #[error(
        "`RunningApp::serve_client_ingress` requires `NetworkLayout::Client`, observed `{observed}`"
    )]
    RequiresClientLayout {
        /// The mesh network layout the identity was configured with.
        observed: NetworkLayoutKind,
        /// The result of shutting the application down after the refusal.
        shutdown: Result<Report, ShutdownError>,
    },
    /// `RunningApp::serve_client_ingress` requires an application that exposes no actor.
    #[cfg(feature = "remote")]
    #[error("`RunningApp::serve_client_ingress` requires an application that exposes no actor")]
    ExposesActors {
        /// The result of shutting the application down after the refusal.
        shutdown: Result<Report, ShutdownError>,
    },
    /// Serving failed.
    #[error("the HTTP server failed")]
    Serve {
        /// The server's original I/O failure.
        #[source]
        error: io::Error,
        /// The result of shutting the application down after the failure.
        shutdown: Result<Report, ShutdownError>,
    },
    /// Serving ended normally but the application did not retire cleanly.
    #[error("the application did not shut down cleanly after serving")]
    Shutdown(#[from] ShutdownError),
}

impl ServeError<ShutdownReport> {
    /// Judge the shutdown this failure followed with `judge`, keeping the failure.
    fn judged<Judged>(
        self,
        judge: impl FnOnce(ShutdownReport) -> Result<Judged, ShutdownError>,
    ) -> ServeError<Judged> {
        match self {
            Self::Bind { error, shutdown } => ServeError::Bind {
                error,
                shutdown: shutdown.and_then(judge),
            },
            Self::LocalIpcBind { error, shutdown } => ServeError::LocalIpcBind {
                error,
                shutdown: shutdown.and_then(judge),
            },
            #[cfg(feature = "remote")]
            Self::MeshIdentity { shutdown } => ServeError::MeshIdentity {
                shutdown: shutdown.and_then(judge),
            },
            #[cfg(feature = "remote")]
            Self::RequiresMeshIdentity { shutdown } => ServeError::RequiresMeshIdentity {
                shutdown: shutdown.and_then(judge),
            },
            #[cfg(feature = "remote")]
            Self::RequiresClientLayout { observed, shutdown } => ServeError::RequiresClientLayout {
                observed,
                shutdown: shutdown.and_then(judge),
            },
            #[cfg(feature = "remote")]
            Self::ExposesActors { shutdown } => ServeError::ExposesActors {
                shutdown: shutdown.and_then(judge),
            },
            Self::Serve { error, shutdown } => ServeError::Serve {
                error,
                shutdown: shutdown.and_then(judge),
            },
            Self::Shutdown(error) => ServeError::Shutdown(error),
        }
    }
}

/// Accept a finished serving run only when its application retired cleanly.
fn unless_unclean(
    ended: Result<ShutdownReport, ServeError<ShutdownReport>>,
) -> Result<(), ServeError> {
    match ended {
        Ok(report) => Ok(ShutdownError::unless_clean(report)?),
        Err(error) => Err(error.judged(ShutdownError::unless_clean)),
    }
}

/// Why serving until a shutdown signal, such as with
/// [`RunningApp::serve_until_shutdown_signal`], ended with an error.
///
/// `Report` is what the shutdown that followed returns when it succeeds, as in
/// [`ServeError`].
#[cfg(not(any(target_os = "ios", target_os = "android")))]
#[derive(Debug, thiserror::Error)]
pub enum SignalServeError<Report = ()> {
    /// The process cannot listen for shutdown signals; nothing was bound.
    #[error("the application cannot listen for shutdown signals")]
    Signal {
        /// The operating system's refusal.
        #[source]
        error: OsSignalError,
        /// The result of shutting the application down after the refusal.
        shutdown: Result<Report, ShutdownError>,
    },
    /// Binding or serving failed before anything stopped the application.
    #[error("the application ended before anything stopped it")]
    Unprompted(#[from] ServeError<Report>),
    /// `trigger` stopped the application, which then did not drain and retire cleanly.
    #[error("the application did not end cleanly after {trigger:?}")]
    Stopped {
        /// What ended serving.
        trigger: ShutdownTrigger,
        /// The serving or shutdown failure that followed.
        #[source]
        error: ServeError<Report>,
    },
}

#[cfg(not(any(target_os = "ios", target_os = "android")))]
impl SignalServeError {
    /// Judge a finished signal-serving run by what stopped it, as
    /// [`RunningApp::run_until_shutdown_signal`] judges a shutdown.
    fn judge(
        ended: Result<SignalShutdown<ShutdownReport>, SignalServeError<ShutdownReport>>,
    ) -> Result<ShutdownTrigger, Self> {
        match ended {
            Ok(SignalShutdown { trigger, report }) => match trigger.accept(report) {
                Ok(()) => Ok(trigger),
                Err(error) => Err(Self::Stopped {
                    trigger,
                    error: ServeError::Shutdown(error),
                }),
            },
            Err(SignalServeError::Signal { error, shutdown }) => Err(Self::Signal {
                error,
                shutdown: shutdown.and_then(ShutdownError::unless_clean),
            }),
            Err(SignalServeError::Unprompted(error)) => {
                Err(Self::Unprompted(error.judged(ShutdownError::unless_clean)))
            }
            Err(SignalServeError::Stopped { trigger, error }) => Err(Self::Stopped {
                trigger,
                error: error.judged(|report| trigger.accept(report)),
            }),
        }
    }
}

/// Why this application may not serve what was asked of it.
#[cfg(feature = "remote")]
enum IngressRefusal {
    MeshIdentity,
    RequiresMeshIdentity,
    RequiresClientLayout(NetworkLayoutKind),
    ExposesActors,
}

#[cfg(feature = "remote")]
impl IngressRefusal {
    /// Retire `app`, which cannot serve, and report both.
    async fn after_retiring(self, app: RunningApp) -> ServeError<ShutdownReport> {
        let shutdown = app.shutdown_with_report().await;
        match self {
            Self::MeshIdentity => ServeError::MeshIdentity { shutdown },
            Self::RequiresMeshIdentity => ServeError::RequiresMeshIdentity { shutdown },
            Self::RequiresClientLayout(observed) => {
                ServeError::RequiresClientLayout { observed, shutdown }
            }
            Self::ExposesActors => ServeError::ExposesActors { shutdown },
        }
    }
}

impl RunningApp {
    /// Bind `address` and serve `router` until the application stops.
    ///
    /// Serving drains and ends when [`RunningApp::stopped`] resolves: a
    /// [`StopHandle`](super::StopHandle) requested it, or a registered actor terminated.
    /// Every actor is then shut down and joined.
    ///
    /// This is for single-node local HTTP applications. An application with a mesh identity
    /// is refused: its nodes interact through actor messages instead.
    ///
    /// # Errors
    /// Returns the refusal, or the bind, serving or shutdown failure. The application is shut
    /// down in every case.
    pub async fn serve(self, address: SocketAddr, router: Router) -> Result<(), ServeError> {
        self.serve_with_shutdown(address, router, pending()).await
    }

    /// Serve like [`Self::serve`], and also drain and shut down once `shutdown` resolves.
    ///
    /// # Errors
    /// As [`Self::serve`].
    pub async fn serve_with_shutdown(
        self,
        address: SocketAddr,
        router: Router,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), ServeError> {
        #[cfg(feature = "remote")]
        if self.started.mesh.is_some() {
            return unless_unclean(Err(IngressRefusal::MeshIdentity.after_retiring(self).await));
        }
        unless_unclean(self.serve_bound(address, router, shutdown).await)
    }

    async fn serve_bound(
        self,
        address: SocketAddr,
        router: Router,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<ShutdownReport, ServeError<ShutdownReport>> {
        let listener = match bind_listener(address).await {
            Ok(listener) => listener,
            Err(error) => {
                let shutdown = self.shutdown_with_report().await;
                return Err(ServeError::Bind { error, shutdown });
            }
        };
        let ended = either(self.stopped(), shutdown);
        let served = serve_until_shutdown(listener, router, ended).await;
        retire_after_serving(self, served).await
    }

    /// Bind a strictly local IPC endpoint (`0600` Unix Domain Socket or `127.0.0.1`
    /// loopback; a non-loopback address is unrepresentable) and serve the router until
    /// [`RunningApp::stopped`] resolves. An application with a mesh identity may serve it.
    ///
    /// `router` receives the bound address. Any Unix Domain Socket file is unlinked and the
    /// requests in flight are drained before mesh routes and actors retire.
    ///
    /// # Errors
    /// Returns the bind, serving or shutdown failure. The application is shut down in every
    /// case.
    ///
    /// # Panics
    /// Resumes a panic of `router` after shutting the application down.
    pub async fn serve_local_ipc(
        self,
        endpoint: LocalIpcEndpoint,
        router: impl FnOnce(&BoundLocalIpcAddr) -> Router,
    ) -> Result<(), ServeError> {
        let RoutedIpc {
            app,
            server,
            router,
        } = match RoutedIpc::bind(self, endpoint, router).await {
            Ok(bound) => bound,
            Err(error) => return unless_unclean(Err(error)),
        };
        let served = server.serve_until_shutdown(router, app.stopped()).await;
        unless_unclean(retire_after_serving(app, served).await)
    }

    /// Bind an HTTP ingress listener on an outbound-only `NetworkLayout::Client` edge
    /// gateway that exposes no actor, and serve `router` until the application stops.
    ///
    /// Inbound HTTP connections drain completely before the mesh session closes and actors
    /// retire.
    ///
    /// # Errors
    /// Returns the refusal, or the bind, serving or shutdown failure. The application is shut
    /// down in every case.
    #[cfg(feature = "remote")]
    pub async fn serve_client_ingress(
        self,
        address: SocketAddr,
        router: Router,
    ) -> Result<(), ServeError> {
        if let Err(refusal) = self.client_ingress() {
            return unless_unclean(Err(refusal.after_retiring(self).await));
        }
        unless_unclean(self.serve_bound(address, router, pending()).await)
    }

    #[cfg(feature = "remote")]
    fn client_ingress(&self) -> Result<(), IngressRefusal> {
        let mesh = self
            .started
            .mesh
            .as_ref()
            .ok_or(IngressRefusal::RequiresMeshIdentity)?;
        if mesh.layout() != NetworkLayoutKind::Client {
            return Err(IngressRefusal::RequiresClientLayout(mesh.layout()));
        }
        if mesh.exposes_actors() {
            return Err(IngressRefusal::ExposesActors);
        }
        Ok(())
    }
}

#[cfg(not(any(target_os = "ios", target_os = "android")))]
impl RunningApp {
    /// Serve like [`Self::serve`], and also drain and shut down when the
    /// operating system signals the process.
    ///
    /// The signal listener is bound first, so a signal is not lost: it ends serving as soon
    /// as serving begins.
    ///
    /// Draining waits for every request in flight, for as long as each takes. A
    /// further signal does not end it, so a response that never ends, such as an
    /// event stream, keeps the application running unless the router's own
    /// middleware bounds it with a timeout.
    ///
    /// The shutdown is judged as [`RunningApp::run_until_shutdown_signal`] judges it: after
    /// an operating-system signal, failures that supervision had recovered from are no error.
    ///
    /// # Errors
    /// Returns [`SignalServeError`]: the process cannot listen for signals, or a
    /// failure of [`Self::serve`] with what had stopped the application, if anything.
    pub async fn serve_until_shutdown_signal(
        self,
        address: SocketAddr,
        router: Router,
    ) -> Result<ShutdownTrigger, SignalServeError> {
        SignalServeError::judge(
            self.serve_until_shutdown_signal_with_report(address, router)
                .await,
        )
    }

    /// Serve like [`Self::serve_until_shutdown_signal`] and return every actor's joined
    /// evidence, whatever its [`ShutdownReport::standing`], for the caller to judge.
    ///
    /// # Errors
    /// Returns [`SignalServeError`]: the process cannot listen for signals, binding or
    /// serving failed, or an actor's join was lost. Each carries the report when the
    /// shutdown that followed produced one.
    pub async fn serve_until_shutdown_signal_with_report(
        self,
        address: SocketAddr,
        router: Router,
    ) -> Result<SignalShutdown<ShutdownReport>, SignalServeError<ShutdownReport>> {
        #[cfg(feature = "remote")]
        if self.started.mesh.is_some() {
            return Err(IngressRefusal::MeshIdentity
                .after_retiring(self)
                .await
                .into());
        }
        self.serve_bound_until_signal(address, router).await
    }

    async fn serve_bound_until_signal(
        self,
        address: SocketAddr,
        router: Router,
    ) -> Result<SignalShutdown<ShutdownReport>, SignalServeError<ShutdownReport>> {
        let signals = match OsSignalListener::bind() {
            Ok(signals) => signals,
            Err(error) => return Err(unsignalled(self, error).await),
        };
        let listener = match bind_listener(address).await {
            Ok(listener) => listener,
            Err(error) => {
                let shutdown = self.shutdown_with_report().await;
                return Err(ServeError::Bind { error, shutdown }.into());
            }
        };
        let serving = serve_until_shutdown(listener, router, self.stopped());
        retire_after_signal(self, serving, signals).await
    }

    /// Serve like [`Self::serve_local_ipc`], and also drain and shut down when
    /// the operating system signals the process.
    ///
    /// Draining waits for the requests in flight, and the shutdown is judged, as
    /// [`Self::serve_until_shutdown_signal`] does.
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
        router: impl FnOnce(&BoundLocalIpcAddr) -> Router,
    ) -> Result<ShutdownTrigger, SignalServeError> {
        SignalServeError::judge(
            self.serve_local_ipc_until_shutdown_signal_with_report(endpoint, router)
                .await,
        )
    }

    /// Serve like [`Self::serve_local_ipc_until_shutdown_signal`] and return every actor's
    /// joined evidence, whatever its [`ShutdownReport::standing`], for the caller to judge.
    ///
    /// # Errors
    /// As [`Self::serve_until_shutdown_signal_with_report`].
    ///
    /// # Panics
    /// Resumes a panic of `router` after shutting the application down.
    pub async fn serve_local_ipc_until_shutdown_signal_with_report(
        self,
        endpoint: LocalIpcEndpoint,
        router: impl FnOnce(&BoundLocalIpcAddr) -> Router,
    ) -> Result<SignalShutdown<ShutdownReport>, SignalServeError<ShutdownReport>> {
        let signals = match OsSignalListener::bind() {
            Ok(signals) => signals,
            Err(error) => return Err(unsignalled(self, error).await),
        };
        let RoutedIpc {
            app,
            server,
            router,
        } = RoutedIpc::bind(self, endpoint, router).await?;
        let serving = server.serve_until_shutdown(router, app.stopped());
        retire_after_signal(app, serving, signals).await
    }

    /// Serve like [`Self::serve_client_ingress`], and also drain and shut down
    /// when the operating system signals the process.
    ///
    /// Draining waits for the requests in flight, and the shutdown is judged, as
    /// [`Self::serve_until_shutdown_signal`] does.
    ///
    /// # Errors
    /// Returns [`SignalServeError`]: the process cannot listen for signals, or a
    /// failure of [`Self::serve_client_ingress`] with what had stopped the application, if anything.
    #[cfg(feature = "remote")]
    pub async fn serve_client_ingress_until_shutdown_signal(
        self,
        address: SocketAddr,
        router: Router,
    ) -> Result<ShutdownTrigger, SignalServeError> {
        SignalServeError::judge(
            self.serve_client_ingress_until_shutdown_signal_with_report(address, router)
                .await,
        )
    }

    /// Serve like [`Self::serve_client_ingress_until_shutdown_signal`] and return every
    /// actor's joined evidence, whatever its [`ShutdownReport::standing`], for the caller to
    /// judge.
    ///
    /// # Errors
    /// As [`Self::serve_until_shutdown_signal_with_report`].
    #[cfg(feature = "remote")]
    pub async fn serve_client_ingress_until_shutdown_signal_with_report(
        self,
        address: SocketAddr,
        router: Router,
    ) -> Result<SignalShutdown<ShutdownReport>, SignalServeError<ShutdownReport>> {
        if let Err(refusal) = self.client_ingress() {
            return Err(refusal.after_retiring(self).await.into());
        }
        self.serve_bound_until_signal(address, router).await
    }
}

/// Resolve with whichever of `stopped` and `shutdown` ends first.
async fn either(stopped: impl Future<Output = ()>, shutdown: impl Future<Output = ()>) {
    tokio::select! {
        () = stopped => {}
        () = shutdown => {}
    }
}

/// Retire `app` when its process cannot listen for signals.
#[cfg(not(any(target_os = "ios", target_os = "android")))]
async fn unsignalled(app: RunningApp, error: OsSignalError) -> SignalServeError<ShutdownReport> {
    let shutdown = app.shutdown_with_report().await;
    SignalServeError::Signal { error, shutdown }
}

/// A running application with its bound local endpoint and the router built for it.
struct RoutedIpc {
    app: RunningApp,
    server: LocalIpcServer,
    router: Router,
}

impl RoutedIpc {
    /// Bind `endpoint` and build its router, shutting `app` down before a panic of `router`
    /// continues.
    async fn bind(
        app: RunningApp,
        endpoint: LocalIpcEndpoint,
        router: impl FnOnce(&BoundLocalIpcAddr) -> Router,
    ) -> Result<Self, ServeError<ShutdownReport>> {
        let server = match LocalIpcServer::bind(endpoint).await {
            Ok(server) => server,
            Err(error) => {
                let shutdown = app.shutdown_with_report().await;
                return Err(ServeError::LocalIpcBind { error, shutdown });
            }
        };
        match catch_unwind(AssertUnwindSafe(|| router(&server.local_addr()))) {
            Ok(router) => Ok(Self {
                app,
                server,
                router,
            }),
            Err(panic) => {
                drop(server);
                drop(app.shutdown().await);
                resume_unwind(panic);
            }
        }
    }
}

/// Shut `app` down once serving ended, keeping both outcomes.
async fn retire_after_serving(
    app: RunningApp,
    served: io::Result<()>,
) -> Result<ShutdownReport, ServeError<ShutdownReport>> {
    let shutdown = app.shutdown_with_report().await;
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
async fn retire_after_signal(
    app: RunningApp,
    serving: impl Future<Output = io::Result<()>>,
    mut signals: OsSignalListener,
) -> Result<SignalShutdown<ShutdownReport>, SignalServeError<ShutdownReport>> {
    let mut serving = pin!(serving);
    let (served, trigger) = tokio::select! {
        biased;
        trigger = signals.trigger(app.stopped()) => {
            app.stop_handle().stop();
            (serving.await, trigger)
        }
        served = &mut serving => {
            if let Err(error) = served {
                let shutdown = app.shutdown_with_report().await;
                return Err(ServeError::Serve { error, shutdown }.into());
            }
            // Serving ends in order only once the application stopped.
            (Ok(()), ShutdownTrigger::ApplicationStopped)
        }
    };
    match retire_after_serving(app, served).await {
        Ok(report) => Ok(SignalShutdown { trigger, report }),
        Err(error) => Err(SignalServeError::Stopped { trigger, error }),
    }
}

#[cfg(all(test, not(any(target_os = "ios", target_os = "android"))))]
mod tests {
    use core::future::ready;

    use super::super::App;
    use super::*;

    async fn running() -> RunningApp {
        let app = App::begin().open().await.expect("the application opens");
        app.ready().await.expect("the application runs")
    }

    fn broken_pipe() -> io::Result<()> {
        Err(io::ErrorKind::BrokenPipe.into())
    }

    #[bombay::test]
    async fn a_server_failure_is_told_apart_from_one_after_a_stop() {
        let signals = OsSignalListener::bind().expect("the process listens for signals");
        let app = running().await;
        let ended = retire_after_signal(app, ready(broken_pipe()), signals).await;
        let Err(SignalServeError::Unprompted(ServeError::Serve { error, shutdown })) = ended else {
            panic!("nothing stopped the application, got {ended:?}");
        };
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
        assert!(shutdown.is_ok(), "{shutdown:?}");

        let signals = OsSignalListener::bind().expect("the process listens for signals");
        let app = running().await;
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
}
