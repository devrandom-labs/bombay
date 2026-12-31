//! Supervised strictly-local IPC server compatible with `App::identity(..)` (`B9`, `B17`).
//!
//! Only owner-only Unix Domain Sockets (`LocalIpcEndpoint::UnixDomainSocket`) or
//! strictly IPv4 loopback (`LocalIpcEndpoint::LoopbackV4Only`) are representable;
//! non-loopback `IpAddr` bindings cannot be constructed.

#![allow(
    clippy::disallowed_methods,
    reason = "Layer 3 bombay::http owns local IPC UnixListener/TcpListener and axum::serve"
)]

use core::future::{Future, pending};
#[cfg(unix)]
use core::mem::MaybeUninit;
use core::num::NonZeroUsize;
use core::pin::Pin;
use core::task::{Context, Poll};
use core::time::Duration;
#[cfg(unix)]
use std::ffi::{CString, OsString};
#[cfg(unix)]
use std::fs::{File, Metadata, OpenOptions, TryLockError, symlink_metadata};
use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
#[cfg(unix)]
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, Weak};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::extract::connect_info::{ConnectInfo, Connected, IntoMakeServiceWithConnectInfo};
use axum::http::{Method, StatusCode};
use axum::middleware::{Next, from_fn};
use axum::response::Response;
use axum::serve::{IncomingStream, Listener};
use http_body::{Frame, SizeHint};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream, unix};
use tokio::sync::futures::OwnedNotified;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::time::{Sleep, sleep};

const STANDARD_MAX_CONCURRENT_CONNECTIONS: NonZeroUsize = NonZeroUsize::new(64).unwrap();
const STANDARD_FIRST_FRAME_DEADLINE: Duration = Duration::from_secs(5);

/// How long a request head that is still arriving when serving stops may take to complete.
const DRAINING_HEAD_DEADLINE: Duration = Duration::from_millis(250);

/// Socket paths must stay below this length, so they fit `sun_path` on every
/// supported system (104 bytes on macOS, 108 on Linux).
#[cfg(unix)]
const SOCKET_PATH_LIMIT_BYTES: usize = 100;

/// Which connecting processes a Unix Domain Socket serves, by the effective user
/// ID the kernel reports for the peer.
///
/// The socket stays `0600` in a `0700` directory, so in practice an explicit list
/// can only add the superuser or narrow access.
#[cfg(unix)]
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum PeerCredentialPolicy {
    /// Only processes running as this server's own effective user.
    #[default]
    SameEffectiveUid,
    /// Only processes running as one of these users. The server's own user is
    /// refused unless it is listed.
    AllowExplicitUids(Arc<[u32]>),
}

#[cfg(unix)]
impl PeerCredentialPolicy {
    fn admits(&self, stream: &UnixStream) -> bool {
        stream.peer_cred().is_ok_and(|peer| match self {
            Self::SameEffectiveUid => peer.uid() == effective_uid(),
            Self::AllowExplicitUids(uids) => uids.contains(&peer.uid()),
        })
    }
}

/// Who may connect to a Unix Domain Socket, and how many slow clients it tolerates.
#[cfg(unix)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LocalIpcPolicy {
    /// Peers refused here are disconnected before any byte is read.
    pub peer_policy: PeerCredentialPolicy,
    /// Connections served at once. Further clients wait in the kernel's backlog.
    pub max_concurrent_connections: NonZeroUsize,
    /// How long a connection may take to deliver a complete request head, counted from
    /// its acceptance and again from the last response byte written to it. An idle
    /// keep-alive connection is closed after this time. A request being handled, a
    /// response body still being produced and an upgraded connection have no deadline.
    pub first_frame_deadline: Duration,
}

#[cfg(unix)]
impl LocalIpcPolicy {
    /// The server's own user, 64 connections, and 5 seconds for each request head.
    #[must_use]
    pub fn standard() -> Self {
        Self {
            peer_policy: PeerCredentialPolicy::SameEffectiveUid,
            max_concurrent_connections: STANDARD_MAX_CONCURRENT_CONNECTIONS,
            first_frame_deadline: STANDARD_FIRST_FRAME_DEADLINE,
        }
    }
}

#[cfg(unix)]
impl Default for LocalIpcPolicy {
    fn default() -> Self {
        Self::standard()
    }
}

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

/// An owner-only (`0600`) Unix Domain Socket inside a private directory.
///
/// Each `parent_dir` hosts at most one [`LocalIpcServer`] at a time: the server holds
/// an exclusive advisory lock on the directory, so whatever socket it finds there under
/// its name belongs to nobody alive. Do not put another program's socket under that name.
///
/// The directories above `parent_dir` should not be writable by untrusted users, who
/// could otherwise swap it for another one while the socket is being bound.
#[cfg(unix)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UnixSocketEndpoint {
    /// Existing directory owned by the server's effective user with no group or
    /// other permissions (`0700`), used by no other running server. A symlink is refused.
    pub parent_dir: PathBuf,
    /// Single path component naming the socket in `parent_dir`.
    pub socket_filename: OsString,
    /// Peer admission and connection bounds.
    pub policy: LocalIpcPolicy,
}

#[cfg(unix)]
impl UnixSocketEndpoint {
    /// Name a socket in `parent_dir` under [`LocalIpcPolicy::standard`].
    pub fn new(parent_dir: impl Into<PathBuf>, socket_filename: impl Into<OsString>) -> Self {
        Self {
            parent_dir: parent_dir.into(),
            socket_filename: socket_filename.into(),
            policy: LocalIpcPolicy::standard(),
        }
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

/// Why a [`LocalIpcServer`] could not be bound.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum LocalIpcBindError {
    /// The joined socket path has 100 bytes or more, so it may not fit `sun_path`.
    #[error("the socket path is {observed_bytes} bytes long; it must be shorter than 100")]
    SocketPathTooLong {
        /// Length of the joined path.
        observed_bytes: usize,
    },
    /// The parent is not a directory that only the server's effective user can use.
    #[error(
        "the socket's parent must be a 0700 directory owned by the server's user, observed mode {observed_mode:o} and owner {observed_uid}"
    )]
    InsecureParentDirectory {
        /// The parent's complete `st_mode`; its file type bits tell a symlink from a directory.
        observed_mode: u32,
        /// The parent's owner.
        observed_uid: u32,
    },
    /// The filename is empty, `.`, `..`, or contains `/` or NUL.
    #[error("the socket filename must be a single path component")]
    InvalidSocketFilename,
    /// Another server holds the parent directory, or the path holds something other than
    /// a socket. Both were left untouched.
    #[error("the socket path is already in use")]
    Occupied,
    /// The operating system refused an operation.
    #[error("the local IPC endpoint could not be secured")]
    Io(#[from] io::Error),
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
fn effective_uid() -> u32 {
    // SAFETY: `geteuid` takes no arguments and always succeeds.
    unsafe { libc::geteuid() }
}

#[cfg(unix)]
fn check(result: libc::c_int) -> io::Result<()> {
    if result == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(unix)]
const fn is_socket(status: &libc::stat) -> bool {
    status.st_mode & libc::S_IFMT == libc::S_IFSOCK
}

/// Open `parent_dir` itself, never a symlink's target, and prove it is private.
#[cfg(unix)]
fn open_private_directory(parent_dir: &Path) -> Result<File, LocalIpcBindError> {
    let insecure = |found: &Metadata| LocalIpcBindError::InsecureParentDirectory {
        observed_mode: found.mode(),
        observed_uid: found.uid(),
    };
    // The standard library adds `O_CLOEXEC`.
    let directory = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(parent_dir)
    {
        Ok(directory) => directory,
        Err(error) => {
            return Err(match symlink_metadata(parent_dir) {
                Ok(found) if !found.is_dir() => insecure(&found),
                _ => error.into(),
            });
        }
    };
    let found = directory.metadata()?;
    if found.mode() & 0o077 != 0 || found.uid() != effective_uid() {
        return Err(insecure(&found));
    }
    Ok(directory)
}

/// One name inside an opened directory, unaffected by renames of the path to it.
#[cfg(unix)]
struct SocketEntry {
    directory: File,
    filename: CString,
}

#[cfg(unix)]
impl SocketEntry {
    /// The entry's own status, never a symlink target's.
    fn status(&self) -> io::Result<libc::stat> {
        let mut status = MaybeUninit::<libc::stat>::zeroed();
        // SAFETY: `self` owns the open directory and the NUL-terminated name, `status`
        // is writable, and all-zero bytes are a valid `stat`.
        unsafe {
            check(libc::fstatat(
                self.directory.as_raw_fd(),
                self.filename.as_ptr(),
                status.as_mut_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            ))?;
            Ok(status.assume_init())
        }
    }

    fn restrict_to_owner(&self) -> io::Result<()> {
        // SAFETY: `self` owns the open directory and the NUL-terminated name.
        check(unsafe {
            libc::fchmodat(self.directory.as_raw_fd(), self.filename.as_ptr(), 0o600, 0)
        })
    }

    fn unlink(&self) -> io::Result<()> {
        // SAFETY: `self` owns the open directory and the NUL-terminated name.
        check(unsafe { libc::unlinkat(self.directory.as_raw_fd(), self.filename.as_ptr(), 0) })
    }
}

/// Unlinks the bound socket on drop, unless another file has taken its name. Closing
/// `entry` afterwards releases the directory's lock.
#[cfg(unix)]
struct SocketCleanupGuard {
    entry: SocketEntry,
    device: libc::dev_t,
    inode: libc::ino_t,
}

#[cfg(unix)]
impl SocketCleanupGuard {
    fn claim(entry: SocketEntry) -> io::Result<Self> {
        let bound = entry.status()?;
        Ok(Self {
            entry,
            device: bound.st_dev,
            inode: bound.st_ino,
        })
    }
}

#[cfg(unix)]
impl Drop for SocketCleanupGuard {
    fn drop(&mut self) {
        let still_ours = self.entry.status().is_ok_and(|found| {
            is_socket(&found) && found.st_dev == self.device && found.st_ino == self.inode
        });
        if still_ours {
            let _removed = self.entry.unlink();
        }
    }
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

impl Connected<IncomingStream<'_, GuardedTcpListener>> for ExchangeTracker {
    fn connect_info(stream: IncomingStream<'_, GuardedTcpListener>) -> Self {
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
    /// Resolves once serving stops; `None` after it did.
    draining: Option<Pin<Box<OwnedNotified>>>,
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
        if let Some(draining) = &mut self.draining
            && draining.as_mut().poll(cx).is_ready()
        {
            self.draining = None;
            self.first_frame_deadline = self.first_frame_deadline.min(DRAINING_HEAD_DEADLINE);
            self.restart_deadline(cx);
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
    /// Closed once serving stops, before `draining` tells the open connections.
    slots: Arc<Semaphore>,
    first_frame_deadline: Duration,
    draining: Arc<Notify>,
}

impl ConnectionAdmission {
    fn new(max_concurrent_connections: NonZeroUsize, first_frame_deadline: Duration) -> Self {
        // `Semaphore::new` panics above `MAX_PERMITS`, more connections than can exist.
        let slots = max_concurrent_connections.get().min(Semaphore::MAX_PERMITS);
        Self {
            slots: Arc::new(Semaphore::new(slots)),
            first_frame_deadline,
            draining: Arc::default(),
        }
    }

    /// Resolve with `shutdown`, once the open connections know that serving stops.
    fn drain_after<Shutdown>(&self, shutdown: Shutdown) -> impl Future<Output = ()> + Send + 'static
    where
        Shutdown: Future<Output = ()> + Send + 'static,
    {
        let slots = Arc::clone(&self.slots);
        let draining = Arc::clone(&self.draining);
        async move {
            shutdown.await;
            slots.close();
            draining.notify_waiters();
        }
    }

    async fn free_slot(&self) -> OwnedSemaphorePermit {
        match Arc::clone(&self.slots).acquire_owned().await {
            Ok(slot) => slot,
            // Serving stopped, so the server drops this accept.
            Err(_closed) => pending().await,
        }
    }

    fn admit<Stream>(
        &self,
        slot: OwnedSemaphorePermit,
        stream: Stream,
    ) -> GuardedIpcStream<Stream> {
        // Created before the check, so a stop that the check misses still wakes it.
        let draining = Arc::clone(&self.draining).notified_owned();
        let (draining, first_frame_deadline) = if self.slots.is_closed() {
            let shortened = self.first_frame_deadline.min(DRAINING_HEAD_DEADLINE);
            (None, shortened)
        } else {
            (Some(Box::pin(draining)), self.first_frame_deadline)
        };
        GuardedIpcStream {
            stream,
            awaited_head: Some(RequestHeadProgress::BeforeRequestLine),
            deadline: Box::pin(sleep(first_frame_deadline)),
            first_frame_deadline,
            draining,
            router_use: Arc::default(),
            _slot: slot,
        }
    }
}

#[cfg(unix)]
struct GuardedUnixListener {
    // Dropped before `listener`: while that still holds the socket's inode, no
    // successor's socket can reuse the number the guard compares.
    _cleanup: SocketCleanupGuard,
    listener: UnixListener,
    peer_policy: PeerCredentialPolicy,
    admission: ConnectionAdmission,
}

#[cfg(unix)]
impl GuardedUnixListener {
    fn bind(
        path: &Path,
        entry: SocketEntry,
        policy: LocalIpcPolicy,
    ) -> Result<Self, LocalIpcBindError> {
        match entry.directory.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Err(LocalIpcBindError::Occupied),
            Err(TryLockError::Error(error)) => return Err(error.into()),
        }
        match entry.status() {
            // Every server holds the lock, so this socket's server is gone.
            Ok(found) if is_socket(&found) => entry.unlink()?,
            Ok(_) => return Err(LocalIpcBindError::Occupied),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let listener = UnixListener::bind(path)?;
        // The private parent hides the socket until its own permissions are set.
        let cleanup = SocketCleanupGuard::claim(entry)?;
        cleanup.entry.restrict_to_owner()?;
        Ok(Self {
            _cleanup: cleanup,
            listener,
            peer_policy: policy.peer_policy,
            admission: ConnectionAdmission::new(
                policy.max_concurrent_connections,
                policy.first_frame_deadline,
            ),
        })
    }
}

#[cfg(unix)]
impl Listener for GuardedUnixListener {
    type Io = GuardedIpcStream<UnixStream>;
    type Addr = unix::SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        let slot = self.admission.free_slot().await;
        loop {
            let (stream, peer) = Listener::accept(&mut self.listener).await;
            if self.peer_policy.admits(&stream) {
                return (self.admission.admit(slot, stream), peer);
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.listener.local_addr()
    }
}

struct GuardedTcpListener {
    listener: TcpListener,
    admission: ConnectionAdmission,
}

impl Listener for GuardedTcpListener {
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
    Loopback(GuardedTcpListener),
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
            LocalIpcEndpoint::UnixDomainSocket(endpoint) => Self::bind_unix(endpoint),
            LocalIpcEndpoint::LoopbackV4Only { port, policy } => {
                let bind_addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port));
                let listener = TcpListener::bind(bind_addr).await?;
                let addr = BoundLocalIpcAddr::LoopbackV4(listener.local_addr()?);
                let admission = ConnectionAdmission::new(
                    policy.max_concurrent_connections,
                    policy.first_frame_deadline,
                );
                Ok(Self {
                    listener: BoundListener::Loopback(GuardedTcpListener {
                        listener,
                        admission,
                    }),
                    addr,
                })
            }
        }
    }

    #[cfg(unix)]
    fn bind_unix(endpoint: UnixSocketEndpoint) -> Result<Self, LocalIpcBindError> {
        let name = endpoint.socket_filename.as_encoded_bytes();
        if matches!(name, b"" | b"." | b"..") || name.contains(&b'/') {
            return Err(LocalIpcBindError::InvalidSocketFilename);
        }
        let Ok(filename) = CString::new(name) else {
            return Err(LocalIpcBindError::InvalidSocketFilename);
        };
        // Rebuilding drops a trailing `/` or `/.`, which would make `O_NOFOLLOW`
        // follow a symlink.
        let parent_dir: PathBuf = endpoint.parent_dir.components().collect();
        let path = parent_dir.join(&endpoint.socket_filename);
        let observed_bytes = path.as_os_str().len();
        if observed_bytes >= SOCKET_PATH_LIMIT_BYTES {
            return Err(LocalIpcBindError::SocketPathTooLong { observed_bytes });
        }
        let entry = SocketEntry {
            directory: open_private_directory(&parent_dir)?,
            filename,
        };
        let listener = GuardedUnixListener::bind(&path, entry, endpoint.policy)?;
        Ok(Self {
            listener: BoundListener::Unix(listener),
            addr: BoundLocalIpcAddr::UnixDomainSocket(path),
        })
    }

    /// Inspect the bound local IPC address (including the OS-assigned port when `port == 0`).
    #[must_use]
    pub fn local_addr(&self) -> BoundLocalIpcAddr {
        self.addr.clone()
    }

    /// Serve `router` until `shutdown` resolves, then unlink any Unix Domain Socket
    /// file and drain in-flight requests before returning. A connection that has not
    /// delivered a complete request head shortly after that is closed.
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
            BoundListener::Unix(listener) => {
                let shutdown = listener.admission.drain_after(shutdown);
                axum::serve(listener, tracked(router))
                    .with_graceful_shutdown(shutdown)
                    .await
            }
            BoundListener::Loopback(listener) => serve_guarded(listener, router, shutdown).await,
        }
    }
}

fn tracked(router: Router) -> IntoMakeServiceWithConnectInfo<Router, ExchangeTracker> {
    router
        .layer(from_fn(track_exchange))
        .into_make_service_with_connect_info::<ExchangeTracker>()
}

async fn serve_guarded<Shutdown>(
    listener: GuardedTcpListener,
    router: Router,
    shutdown: Shutdown,
) -> io::Result<()>
where
    Shutdown: Future<Output = ()> + Send + 'static,
{
    let shutdown = listener.admission.drain_after(shutdown);
    axum::serve(listener, tracked(router))
        .with_graceful_shutdown(shutdown)
        .await
}

/// Serve `router` to any number of connections, each of which has `head_deadline` to deliver
/// a complete request head.
pub(super) async fn serve_public<Shutdown>(
    listener: TcpListener,
    router: Router,
    head_deadline: Duration,
    shutdown: Shutdown,
) -> io::Result<()>
where
    Shutdown: Future<Output = ()> + Send + 'static,
{
    let listener = GuardedTcpListener {
        listener,
        admission: ConnectionAdmission::new(NonZeroUsize::MAX, head_deadline),
    };
    serve_guarded(listener, router, shutdown).await
}
