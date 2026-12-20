//! Supervised strictly-local IPC server compatible with `App::identity(..)` (`B9`).
//!
//! Only `0600` Unix Domain Sockets (`LocalIpcEndpoint::UnixDomainSocket`) or
//! strictly IPv4 loopback (`LocalIpcEndpoint::LoopbackV4Only`) are representable;
//! non-loopback `IpAddr` bindings cannot be constructed.

#![allow(
    clippy::disallowed_methods,
    reason = "Layer 3 bombay::http owns local IPC UnixListener/TcpListener and axum::serve"
)]

use core::future::Future;
use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;

use axum::Router;
use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::UnixListener;

/// Strictly local IPC bind target (`B9`). Non-loopback IP addresses are unrepresentable.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LocalIpcEndpoint {
    /// Owner-only (`0600`) Unix Domain Socket unlinked cleanly on shutdown.
    #[cfg(unix)]
    UnixDomainSocket {
        /// Filesystem path of the Unix Domain Socket.
        path: PathBuf,
    },
    /// Strictly IPv4 loopback (`127.0.0.1:<port>`).
    LoopbackV4Only {
        /// Ephemeral (`0`) or explicit local port on `127.0.0.1`.
        port: u16,
    },
}

/// Active address of a bound [`LocalIpcServer`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BoundLocalIpcAddr {
    /// Bound Unix Domain Socket path (`0600` permissions applied).
    #[cfg(unix)]
    UnixDomainSocket(PathBuf),
    /// Bound IPv4 loopback socket address (`127.0.0.1:<port>`).
    LoopbackV4(SocketAddr),
}

#[cfg(unix)]
struct SocketCleanupGuard {
    path: PathBuf,
}

#[cfg(unix)]
impl Drop for SocketCleanupGuard {
    fn drop(&mut self) {
        let _removed = std::fs::remove_file(&self.path);
    }
}

enum BoundListener {
    #[cfg(unix)]
    Unix {
        listener: UnixListener,
        cleanup: SocketCleanupGuard,
    },
    Loopback {
        listener: TcpListener,
        addr: SocketAddr,
    },
}

/// Bound local IPC listener ready to serve an Axum [`Router`] until shutdown (`B9`).
pub struct LocalIpcServer {
    listener: BoundListener,
}

impl LocalIpcServer {
    /// Bind a strictly local IPC endpoint (`0600` UDS or `127.0.0.1` loopback).
    ///
    /// # Errors
    /// Returns the OS bind or permission error if the socket cannot be secured.
    pub async fn bind(endpoint: LocalIpcEndpoint) -> io::Result<Self> {
        match endpoint {
            #[cfg(unix)]
            LocalIpcEndpoint::UnixDomainSocket { path } => {
                if path.exists() {
                    let _removed = std::fs::remove_file(&path);
                }
                let listener = UnixListener::bind(&path)?;
                let cleanup = SocketCleanupGuard { path: path.clone() };
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
                Ok(Self {
                    listener: BoundListener::Unix { listener, cleanup },
                })
            }
            LocalIpcEndpoint::LoopbackV4Only { port } => {
                let bind_addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port));
                let listener = TcpListener::bind(bind_addr).await?;
                let addr = listener.local_addr()?;
                Ok(Self {
                    listener: BoundListener::Loopback { listener, addr },
                })
            }
        }
    }

    /// Inspect the bound local IPC address (including the OS-assigned port when `port == 0`).
    #[must_use]
    pub fn local_addr(&self) -> BoundLocalIpcAddr {
        match &self.listener {
            #[cfg(unix)]
            BoundListener::Unix { cleanup, .. } => {
                BoundLocalIpcAddr::UnixDomainSocket(cleanup.path.clone())
            }
            BoundListener::Loopback { addr, .. } => BoundLocalIpcAddr::LoopbackV4(*addr),
        }
    }

    /// Serve `router` until `shutdown` resolves, draining in-flight requests and
    /// unlinking any Unix Domain Socket file before returning.
    ///
    /// # Errors
    /// Returns any I/O error reported by Axum's server.
    pub async fn serve_until_shutdown<Shutdown>(
        self,
        router: Router,
        shutdown: Shutdown,
    ) -> io::Result<()>
    where
        Shutdown: Future<Output = ()> + Send + 'static,
    {
        match self.listener {
            #[cfg(unix)]
            BoundListener::Unix { listener, cleanup } => {
                let result = axum::serve(listener, router)
                    .with_graceful_shutdown(shutdown)
                    .await;
                drop(cleanup);
                result
            }
            BoundListener::Loopback { listener, .. } => {
                axum::serve(listener, router)
                    .with_graceful_shutdown(shutdown)
                    .await
            }
        }
    }
}
