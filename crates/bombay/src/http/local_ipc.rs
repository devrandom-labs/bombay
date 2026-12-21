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
#[cfg(unix)]
use core::sync::atomic::{AtomicU64, Ordering};
use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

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

#[cfg(unix)]
static STAGING_NONCE: AtomicU64 = AtomicU64::new(1);

#[cfg(unix)]
struct StagingDirGuard {
    dir: PathBuf,
    staged_socket: PathBuf,
}

#[cfg(unix)]
impl Drop for StagingDirGuard {
    fn drop(&mut self) {
        let _removed_sock = std::fs::remove_file(&self.staged_socket);
        let _removed_dir = std::fs::remove_dir(&self.dir);
    }
}

#[cfg(unix)]
fn bind_owner_only_unix_socket(path: &Path) -> io::Result<(UnixListener, SocketCleanupGuard)> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if !meta.file_type().is_socket() {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "refusing to unlink non-socket or symlink at UnixDomainSocket path",
                ));
            }
            std::fs::remove_file(path)?;
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err),
    }

    let parent = path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let nonce = STAGING_NONCE.fetch_add(1, Ordering::Relaxed);
    let staging_dir = parent.join(format!(".bipc-{}-{nonce:x}", std::process::id()));
    let staged_socket = staging_dir.join("s");

    // Stage inside an owner-only `0700` directory so the socket inode never
    // appears at `path` before `0600` permissions are applied (`M3`).
    if staged_socket.as_os_str().len() < 100 {
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&staging_dir)?;
        let _guard = StagingDirGuard {
            dir: staging_dir,
            staged_socket: staged_socket.clone(),
        };
        let listener = UnixListener::bind(&staged_socket)?;
        std::fs::set_permissions(&staged_socket, std::fs::Permissions::from_mode(0o600))?;
        std::fs::rename(&staged_socket, path)?;
        let cleanup = SocketCleanupGuard {
            path: path.to_path_buf(),
        };
        return Ok((listener, cleanup));
    }

    // Fallback for near-`SUN_LEN` paths: require the parent directory itself
    // to be owner-only (`mode & 0o077 == 0`) so no local TOCTOU window exists.
    let parent_mode = std::fs::metadata(parent)?.mode();
    if parent_mode & 0o077 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "UnixDomainSocket path is too long for 0700 staging and parent directory is group/world accessible",
        ));
    }
    let listener = UnixListener::bind(path)?;
    let cleanup = SocketCleanupGuard {
        path: path.to_path_buf(),
    };
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    Ok((listener, cleanup))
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
                let (listener, cleanup) = bind_owner_only_unix_socket(&path)?;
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
