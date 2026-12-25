//! Axum routing and listener operations for Bombay applications.

#![allow(
    clippy::disallowed_methods,
    reason = "Layer 3 bombay::http owns TcpListener::bind and axum::serve"
)]

use core::future::Future;
use std::io;
use std::net::SocketAddr;

mod local_ipc;

#[cfg(unix)]
pub use crate::local::ipc::{LocalIpcPolicy, PeerCredentialPolicy, UnixSocketEndpoint};
pub use crate::local::ipc_types::LocalIpcBindError;
pub use axum;
pub use axum::{Json, Router, extract, http as types, response, routing};
pub use local_ipc::{BoundLocalIpcAddr, LocalIpcEndpoint, LocalIpcServer, LoopbackIpcPolicy};
pub use tokio::net::TcpListener;

/// Bind a TCP listener for an HTTP server.
///
/// # Errors
///
/// Returns the socket error if the address cannot be bound.
pub async fn bind_listener(address: SocketAddr) -> io::Result<TcpListener> {
    TcpListener::bind(address).await
}

/// Serve requests until shutdown is signaled, then drain in-flight requests.
///
/// # Errors
///
/// Returns any I/O error reported by Axum's server.
pub async fn serve_until_shutdown<Shutdown>(
    listener: TcpListener,
    router: Router,
    shutdown: Shutdown,
) -> io::Result<()>
where
    Shutdown: Future<Output = ()> + Send + 'static,
{
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown)
        .await
}
