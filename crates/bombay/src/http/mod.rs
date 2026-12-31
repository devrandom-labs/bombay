//! Axum routing and listener operations for Bombay applications.

#![allow(
    clippy::disallowed_methods,
    reason = "Layer 3 bombay::http owns TcpListener::bind and axum::serve"
)]

use core::future::Future;
use core::time::Duration;
use std::io;
use std::net::SocketAddr;

mod local_ipc;

pub use axum;
pub use axum::{Json, Router, extract, http as types, response, routing};
pub use local_ipc::{
    BoundLocalIpcAddr, LocalIpcBindError, LocalIpcEndpoint, LocalIpcServer, LoopbackIpcPolicy,
};
#[cfg(unix)]
pub use local_ipc::{LocalIpcPolicy, PeerCredentialPolicy, UnixSocketEndpoint};
pub use tokio::net::TcpListener;

/// How long a connection may take to deliver a complete request head. Hyper's own default.
const REQUEST_HEAD_DEADLINE: Duration = Duration::from_secs(30);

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
/// A connection has 30 seconds to deliver each complete request head, counted from its
/// acceptance and again from the last response byte written to it, and is closed after that.
/// One that is still delivering a head when shutdown is signaled is closed shortly after.
/// A request being handled, a response body still being produced and an upgraded connection
/// have no deadline.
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
    local_ipc::serve_public(listener, router, REQUEST_HEAD_DEADLINE, shutdown).await
}
