//! Supervised strictly-local IPC server compatible with `App::identity(..)` (`B9`, `B17`).
//!
//! Only owner-only Unix Domain Sockets (`LocalIpcEndpoint::UnixDomainSocket`) or
//! strictly IPv4 loopback (`LocalIpcEndpoint::LoopbackV4Only`) are representable;
//! non-loopback `IpAddr` bindings cannot be constructed.

#![allow(
    clippy::disallowed_methods,
    reason = "Layer 3 bombay::http owns local IPC UnixListener/TcpListener and axum::serve"
)]

use core::future::Future;
use core::num::NonZeroUsize;
use core::pin::Pin;
use core::task::{Context, Poll};
use core::time::Duration;
use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
#[cfg(unix)]
use std::path::PathBuf;
use std::sync::{Arc, OnceLock, Weak};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::extract::connect_info::{ConnectInfo, Connected};
use axum::http::{Method, StatusCode};
use axum::middleware::{Next, from_fn};
use axum::response::Response;
use axum::serve::{IncomingStream, Listener};
use http_body::{Frame, SizeHint};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
#[cfg(unix)]
use tokio::net::{UnixStream, unix};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Sleep, sleep};

#[cfg(unix)]
use crate::local::ipc::{OwnerOnlyUnixListener, PeerCredentialPolicy, UnixSocketEndpoint};
use crate::local::ipc_types::{
    LocalIpcBindError, STANDARD_FIRST_FRAME_DEADLINE, STANDARD_MAX_CONCURRENT_CONNECTIONS,
};

/// How many slow clients a loopback listener tolerates.
///
/// TCP carries no peer identity: any local process can connect.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LoopbackIpcPolicy {
    /// Connections served at once. Further clients wait in the kernel's backlog.
    pub max_concurrent_connections: NonZeroUsize,
    /// How long a connection may take to deliver a complete request head, counted from
    /// its acceptance and again from the last response byte written to it. An idle
    /// keep-alive connection is closed after this time. A request being handled, a
    /// response body still being produced and an upgraded connection have no deadline.
    pub first_frame_deadline: Duration,
}

impl LoopbackIpcPolicy {
    /// 64 connections, and 5 seconds for each request head.
    #[must_use]
    pub const fn standard() -> Self {
        Self {
            max_concurrent_connections: STANDARD_MAX_CONCURRENT_CONNECTIONS,
            first_frame_deadline: STANDARD_FIRST_FRAME_DEADLINE,
        }
    }
}

impl Default for LoopbackIpcPolicy {
    fn default() -> Self {
        Self::standard()
    }
}

/// Strictly local IPC bind target (`B9`). Non-loopback IP addresses are unrepresentable.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LocalIpcEndpoint {
    /// Owner-only Unix Domain Socket, unlinked when serving ends.
    #[cfg(unix)]
    UnixDomainSocket(UnixSocketEndpoint),
    /// Strictly IPv4 loopback (`127.0.0.1:<port>`).
    LoopbackV4Only {
        /// Ephemeral (`0`) or explicit local port on `127.0.0.1`.
        port: u16,
        /// Connection bounds.
        policy: LoopbackIpcPolicy,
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

/// How much of the blank line that ends the awaited request head has arrived.
///
/// Line ends follow Hyper's parser: a bare `\n` counts, and blank lines before the
/// request line are skipped, so they must not disarm the deadline.
#[derive(Clone, Copy)]
enum RequestHeadProgress {
    BeforeRequestLine,
    WithinLine,
    AtLineStart,
}

impl RequestHeadProgress {
    /// `None` once the head is complete.
    fn advance(self, received: &[u8]) -> Option<Self> {
        received
            .iter()
            .try_fold(self, |progress, byte| match (progress, byte) {
                (Self::BeforeRequestLine, b'\r' | b'\n') => Some(Self::BeforeRequestLine),
                (Self::AtLineStart, b'\n') => None,
                (Self::AtLineStart, b'\r') | (_, b'\n') => Some(Self::AtLineStart),
                _ => Some(Self::WithinLine),
            })
    }
}

/// What the router still does with one connection, which its bytes cannot show: a silent
/// connection may be idle, or waiting for a slow handler or the next streamed event.
///
/// The connection owns it, and every open exchange borrows it.
#[derive(Default)]
struct RouterUse {
    upgraded: OnceLock<UpgradedConnection>,
}

/// The connection no longer carries plain HTTP requests, so it owes no request head.
struct UpgradedConnection;

/// How [`track_exchange`] finds the [`RouterUse`] of the connection it serves.
#[derive(Clone)]
struct ExchangeTracker(Weak<RouterUse>);

#[cfg(unix)]
impl Connected<IncomingStream<'_, GuardedUnixListener>> for ExchangeTracker {
    fn connect_info(stream: IncomingStream<'_, GuardedUnixListener>) -> Self {
        Self(Arc::downgrade(&stream.io().router_use))
    }
}

impl Connected<IncomingStream<'_, GuardedLoopbackListener>> for ExchangeTracker {
    fn connect_info(stream: IncomingStream<'_, GuardedLoopbackListener>) -> Self {
        Self(Arc::downgrade(&stream.io().router_use))
    }
}

/// Mark the connection as in use until the whole response body has been produced.
async fn track_exchange(
    ConnectInfo(tracker): ConnectInfo<ExchangeTracker>,
    request: Request,
    next: Next,
) -> Response {
    let Some(exchange) = tracker.0.upgrade() else {
        return next.run(request).await;
    };
    let tunnels = request.method() == Method::CONNECT;
    let response = next.run(request).await;
    if response.status() == StatusCode::SWITCHING_PROTOCOLS
        || (tunnels && response.status().is_success())
    {
        let _upgraded = exchange.upgraded.get_or_init(|| UpgradedConnection);
    }
    response.map(|body| {
        Body::new(TrackedBody {
            body,
            _exchange: exchange,
        })
    })
}

/// A response body that keeps its exchange open until Hyper has taken all of it.
struct TrackedBody {
    body: Body,
    _exchange: Arc<RouterUse>,
}

impl http_body::Body for TrackedBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        Pin::new(&mut self.body).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

/// An admitted connection that holds its slot until it closes.
///
/// Reads never pass a control buffer, so the kernel discards descriptors a peer
/// attaches with `SCM_RIGHTS`.
struct GuardedIpcStream<Stream> {
    stream: Stream,
    /// `None` between a complete request head and the first byte of its response, and
    /// once the connection is upgraded.
    awaited_head: Option<RequestHeadProgress>,
    deadline: Pin<Box<Sleep>>,
    first_frame_deadline: Duration,
    router_use: Arc<RouterUse>,
    _slot: OwnedSemaphorePermit,
}

impl<Stream> GuardedIpcStream<Stream> {
    /// Whether the client let the deadline pass. While the router still uses the
    /// connection the client owes nothing, so the deadline starts over. An upgraded
    /// connection has none.
    fn is_overdue(&mut self, cx: &mut Context<'_>) -> bool {
        if self.router_use.upgraded.get().is_some() {
            self.awaited_head = None;
            return false;
        }
        if self.deadline.as_mut().poll(cx).is_pending() {
            return false;
        }
        let in_use = Arc::strong_count(&self.router_use) > 1;
        if in_use {
            self.restart_deadline(cx);
        }
        !in_use
    }

    fn restart_deadline(&mut self, cx: &mut Context<'_>) {
        self.deadline.set(sleep(self.first_frame_deadline));
        // Hyper may not read again before the client acts, so the timer registers here.
        let _registered = self.deadline.as_mut().poll(cx);
    }

    /// Await the next request head once any part of a response has been written.
    fn after_write(&mut self, written: &Poll<io::Result<usize>>, cx: &mut Context<'_>) {
        if self.router_use.upgraded.get().is_some() {
            return;
        }
        if matches!(written, Poll::Ready(Ok(1..))) {
            self.awaited_head = Some(RequestHeadProgress::BeforeRequestLine);
            self.restart_deadline(cx);
        }
    }
}

impl<Stream: AsyncRead + Unpin> AsyncRead for GuardedIpcStream<Stream> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let filled_before = buf.filled().len();
        let read = Pin::new(&mut this.stream).poll_read(cx, buf);
        if let Some(progress) = this.awaited_head {
            this.awaited_head = progress.advance(&buf.filled()[filled_before..]);
            // The router now has one deadline to take the request. Unread body bytes can
            // look like a head that it never sees, so they must not end the deadline.
            if this.awaited_head.is_none() {
                this.restart_deadline(cx);
            }
        }
        // Checked after every read, so a client sending one byte at a time cannot
        // extend its deadline.
        if this.is_overdue(cx) {
            buf.set_filled(filled_before);
            return Poll::Ready(Err(io::ErrorKind::TimedOut.into()));
        }
        read
    }
}

impl<Stream: AsyncWrite + Unpin> AsyncWrite for GuardedIpcStream<Stream> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let written = Pin::new(&mut this.stream).poll_write(cx, buf);
        this.after_write(&written, cx);
        written
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let written = Pin::new(&mut this.stream).poll_write_vectored(cx, bufs);
        this.after_write(&written, cx);
        written
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }
}

/// Connection slots and the request-head deadline of one listener.
struct ConnectionAdmission {
    slots: Arc<Semaphore>,
    first_frame_deadline: Duration,
}

impl ConnectionAdmission {
    fn new(max_concurrent_connections: NonZeroUsize, first_frame_deadline: Duration) -> Self {
        // `Semaphore::new` panics above `MAX_PERMITS`, more connections than can exist.
        let slots = max_concurrent_connections.get().min(Semaphore::MAX_PERMITS);
        Self {
            slots: Arc::new(Semaphore::new(slots)),
            first_frame_deadline,
        }
    }

    async fn free_slot(&self) -> OwnedSemaphorePermit {
        Arc::clone(&self.slots)
            .acquire_owned()
            .await
            .expect("nothing closes the slot semaphore")
    }

    fn admit<Stream>(
        &self,
        slot: OwnedSemaphorePermit,
        stream: Stream,
    ) -> GuardedIpcStream<Stream> {
        GuardedIpcStream {
            stream,
            awaited_head: Some(RequestHeadProgress::BeforeRequestLine),
            deadline: Box::pin(sleep(self.first_frame_deadline)),
            first_frame_deadline: self.first_frame_deadline,
            router_use: Arc::default(),
            _slot: slot,
        }
    }
}

#[cfg(unix)]
struct GuardedUnixListener {
    socket: OwnerOnlyUnixListener,
    peer_policy: PeerCredentialPolicy,
    admission: ConnectionAdmission,
}

#[cfg(unix)]
impl Listener for GuardedUnixListener {
    type Io = GuardedIpcStream<UnixStream>;
    type Addr = unix::SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        let slot = self.admission.free_slot().await;
        loop {
            let (stream, peer) = Listener::accept(&mut self.socket.listener).await;
            if matches!(self.peer_policy.admits(&stream), Ok(true)) {
                return (self.admission.admit(slot, stream), peer);
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.socket.listener.local_addr()
    }
}

struct GuardedLoopbackListener {
    listener: TcpListener,
    admission: ConnectionAdmission,
}

impl Listener for GuardedLoopbackListener {
    type Io = GuardedIpcStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        let slot = self.admission.free_slot().await;
        let (stream, peer) = Listener::accept(&mut self.listener).await;
        (self.admission.admit(slot, stream), peer)
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.listener.local_addr()
    }
}

enum BoundListener {
    #[cfg(unix)]
    Unix(GuardedUnixListener),
    Loopback(GuardedLoopbackListener),
}

/// Bound local IPC listener ready to serve an Axum [`Router`] until shutdown (`B9`).
pub struct LocalIpcServer {
    listener: BoundListener,
    addr: BoundLocalIpcAddr,
}

impl LocalIpcServer {
    /// Bind a strictly local IPC endpoint (`0600` UDS or `127.0.0.1` loopback).
    ///
    /// A socket left behind by a server that no longer runs is replaced.
    ///
    /// # Errors
    /// Returns [`LocalIpcBindError`] if the endpoint is invalid, its directory is not
    /// private, its name is taken, or the operating system refuses it.
    pub async fn bind(endpoint: LocalIpcEndpoint) -> Result<Self, LocalIpcBindError> {
        match endpoint {
            #[cfg(unix)]
            LocalIpcEndpoint::UnixDomainSocket(endpoint) => Self::bind_unix(&endpoint),
            LocalIpcEndpoint::LoopbackV4Only { port, policy } => {
                let bind_addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port));
                let listener = TcpListener::bind(bind_addr).await?;
                let addr = BoundLocalIpcAddr::LoopbackV4(listener.local_addr()?);
                let admission = ConnectionAdmission::new(
                    policy.max_concurrent_connections,
                    policy.first_frame_deadline,
                );
                Ok(Self {
                    listener: BoundListener::Loopback(GuardedLoopbackListener {
                        listener,
                        admission,
                    }),
                    addr,
                })
            }
        }
    }

    #[cfg(unix)]
    fn bind_unix(endpoint: &UnixSocketEndpoint) -> Result<Self, LocalIpcBindError> {
        let socket = OwnerOnlyUnixListener::bind(&endpoint.parent_dir, &endpoint.socket_filename)?;
        let addr = BoundLocalIpcAddr::UnixDomainSocket(socket.path.clone());
        let policy = &endpoint.policy;
        Ok(Self {
            listener: BoundListener::Unix(GuardedUnixListener {
                socket,
                peer_policy: policy.peer_policy.clone(),
                admission: ConnectionAdmission::new(
                    policy.max_concurrent_connections,
                    policy.first_frame_deadline,
                ),
            }),
            addr,
        })
    }

    /// Inspect the bound local IPC address (including the OS-assigned port when `port == 0`).
    #[must_use]
    pub fn local_addr(&self) -> BoundLocalIpcAddr {
        self.addr.clone()
    }

    /// Serve `router` until `shutdown` resolves, then unlink any Unix Domain Socket
    /// file and drain in-flight requests before returning.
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
        let service = router
            .layer(from_fn(track_exchange))
            .into_make_service_with_connect_info::<ExchangeTracker>();
        match self.listener {
            #[cfg(unix)]
            BoundListener::Unix(listener) => {
                axum::serve(listener, service)
                    .with_graceful_shutdown(shutdown)
                    .await
            }
            BoundListener::Loopback(listener) => {
                axum::serve(listener, service)
                    .with_graceful_shutdown(shutdown)
                    .await
            }
        }
    }
}
