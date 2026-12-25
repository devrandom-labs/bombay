//! One length-prefixed request and reply per Unix Domain Socket connection.

use core::future::Future;
use core::num::NonZeroUsize;
use core::panic::AssertUnwindSafe;
use core::pin::pin;
use core::time::Duration;
use std::io;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::time::{sleep, timeout};

use super::{LocalIpcPolicy, OwnerOnlyUnixListener, PeerCredentialPolicy, UnixSocketEndpoint};
use crate::local::ipc_types::LocalIpcBindError;

const STANDARD_MAX_FRAME_BYTES: NonZeroUsize = NonZeroUsize::new(1 << 20).unwrap();
const STANDARD_EXCHANGE_DEADLINE: Duration = Duration::from_secs(5);
/// How long accepting pauses when the system refuses a connection for lack of resources.
const ACCEPT_RETRY_DELAY: Duration = Duration::from_secs(1);

/// Bounds of one framed exchange. Both ends enforce their own.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FramedIpcConfig {
    /// Largest request or reply, excluding its 4-byte length. The length field itself
    /// carries at most `u32::MAX`.
    pub max_frame_bytes: NonZeroUsize,
    /// How long one whole exchange may take. The client counts from connecting, the
    /// server from accepting, and it covers producing the reply.
    pub exchange_deadline: Duration,
}

impl FramedIpcConfig {
    /// Frames of up to 1 MiB, and 5 seconds for each exchange.
    #[must_use]
    pub const fn standard() -> Self {
        Self {
            max_frame_bytes: STANDARD_MAX_FRAME_BYTES,
            exchange_deadline: STANDARD_EXCHANGE_DEADLINE,
        }
    }

    /// The length field for a frame of `observed_bytes`, unless that exceeds the limit.
    fn declare(self, observed_bytes: usize) -> Result<u32, FramedIpcError> {
        let max_bytes = self.max_frame_bytes.get();
        match u32::try_from(observed_bytes) {
            Ok(declared) if observed_bytes <= max_bytes => Ok(declared),
            _ => Err(FramedIpcError::FrameTooLarge {
                observed_bytes,
                max_bytes: max_bytes.min(u32::MAX as usize),
            }),
        }
    }

    async fn read_frame(self, stream: &mut UnixStream) -> Result<Bytes, FramedIpcError> {
        // Every Unix target has pointers of at least 32 bits.
        let observed_bytes = stream.read_u32().await? as usize;
        self.declare(observed_bytes)?;
        let mut frame = vec![0; observed_bytes];
        stream.read_exact(&mut frame).await?;
        Ok(frame.into())
    }

    async fn write_frame(
        self,
        stream: &mut UnixStream,
        frame: &[u8],
    ) -> Result<(), FramedIpcError> {
        stream.write_u32(self.declare(frame.len())?).await?;
        stream.write_all(frame).await?;
        Ok(())
    }
}

impl Default for FramedIpcConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// What ended a framed exchange without a reply.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum FramedIpcError {
    /// The process at the other end runs as a user the policy refuses.
    #[error("the peer runs as a user that the policy refuses")]
    PeerRejected,
    /// A frame exceeds the limit. An oversized request is refused before connecting, an
    /// oversized reply before its buffer is allocated.
    #[error("the frame has {observed_bytes} bytes; the limit is {max_bytes}")]
    FrameTooLarge {
        /// Length of the request, or the length the peer declared.
        observed_bytes: usize,
        /// The effective limit.
        max_bytes: usize,
    },
    /// The exchange passed its deadline.
    #[error("the exchange passed its deadline")]
    TimedOut,
    /// The peer closed the connection before a complete frame arrived.
    #[error("the peer closed the connection before a complete frame arrived")]
    UnexpectedEof,
    /// The operating system refused an operation.
    #[error("the exchange failed")]
    Io(#[source] io::Error),
}

impl From<io::Error> for FramedIpcError {
    fn from(error: io::Error) -> Self {
        match error.kind() {
            io::ErrorKind::UnexpectedEof => Self::UnexpectedEof,
            _ => Self::Io(error),
        }
    }
}

async fn within<Value>(
    deadline: Duration,
    step: impl Future<Output = Result<Value, FramedIpcError>>,
) -> Result<Value, FramedIpcError> {
    timeout(deadline, step)
        .await
        .unwrap_or(Err(FramedIpcError::TimedOut))
}

/// A bound owner-only socket that answers one framed request per connection.
pub struct FramedUnixIpcServer {
    socket: OwnerOnlyUnixListener,
    policy: LocalIpcPolicy,
    config: FramedIpcConfig,
}

impl FramedUnixIpcServer {
    /// Bind an owner-only (`0600`) socket in a private (`0700`) directory.
    ///
    /// A socket left behind by a server that no longer runs is replaced. Must be called
    /// inside a Tokio runtime with I/O enabled.
    ///
    /// # Errors
    /// Returns [`LocalIpcBindError`] if the endpoint is invalid, its directory is not
    /// private, its name is taken, or the operating system refuses it.
    pub fn bind(
        endpoint: UnixSocketEndpoint,
        config: FramedIpcConfig,
    ) -> Result<Self, LocalIpcBindError> {
        let UnixSocketEndpoint {
            parent_dir,
            socket_filename,
            policy,
        } = endpoint;
        Ok(Self {
            socket: OwnerOnlyUnixListener::bind(&parent_dir, &socket_filename)?,
            policy,
            config,
        })
    }

    /// The bound socket's path.
    #[must_use]
    pub fn socket_path(&self) -> &Path {
        &self.socket.path
    }

    /// Answer requests with `responder` until `shutdown` resolves, then unlink the
    /// socket and finish the exchanges already accepted.
    ///
    /// Up to [`LocalIpcPolicy::max_concurrent_connections`] exchanges run at once, all
    /// on the calling task, so `responder` must not block. A connection whose exchange
    /// fails, passes its deadline, or whose `responder` panics is closed without a reply
    /// and the others continue.
    pub async fn serve_until_shutdown<Responder, Exchange>(
        self,
        responder: Responder,
        shutdown: impl Future<Output = ()>,
    ) where
        Responder: Fn(Bytes) -> Exchange,
        Exchange: Future<Output = Bytes>,
    {
        let Self {
            socket,
            policy,
            config,
        } = self;
        let answer = |stream| {
            AssertUnwindSafe(within(
                config.exchange_deadline,
                answer_one(stream, &policy, config, &responder),
            ))
            .catch_unwind()
        };
        let mut shutdown = pin!(shutdown);
        let mut exchanges = FuturesUnordered::new();
        loop {
            tokio::select! {
                biased;
                () = &mut shutdown => break,
                // The peer already saw how its own exchange ended.
                Some(_ended) = exchanges.next() => {}
                stream = accept_admitted(&socket.listener, &policy.peer_policy),
                    if exchanges.len() < policy.max_concurrent_connections.get() =>
                {
                    exchanges.push(answer(stream));
                }
            }
        }
        drop(socket);
        while exchanges.next().await.is_some() {}
    }
}

async fn answer_one<Responder, Exchange>(
    mut stream: UnixStream,
    policy: &LocalIpcPolicy,
    config: FramedIpcConfig,
    responder: &Responder,
) -> Result<(), FramedIpcError>
where
    Responder: Fn(Bytes) -> Exchange,
    Exchange: Future<Output = Bytes>,
{
    let request = within(policy.first_frame_deadline, config.read_frame(&mut stream)).await?;
    let reply = responder(request).await;
    config.write_frame(&mut stream, &reply).await
}

/// The next connection from an admitted peer. Refused peers are closed unread.
async fn accept_admitted(
    listener: &UnixListener,
    peer_policy: &PeerCredentialPolicy,
) -> UnixStream {
    loop {
        match listener.accept().await {
            Ok((stream, _peer)) if matches!(peer_policy.admits(&stream), Ok(true)) => {
                return stream;
            }
            Ok(_refused) => {}
            // Only that one connection failed.
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::ConnectionRefused
                        | io::ErrorKind::ConnectionAborted
                        | io::ErrorKind::ConnectionReset
                ) => {}
            // Likely out of file descriptors: retrying at once would spin.
            Err(_exhausted) => sleep(ACCEPT_RETRY_DELAY).await,
        }
    }
}

/// Why a call returned no reply, and whether the server may still have acted on it.
#[derive(Debug, thiserror::Error)]
pub enum FramedIpcCallError {
    /// No request byte was sent; the server definitely did not act on the request.
    #[error("the framed IPC request was rejected before any byte was sent")]
    Rejected(#[source] FramedIpcError),
    /// Sending had begun before the exchange failed; the server may have acted on the request.
    #[error("the framed IPC exchange failed after sending began; outcome is uncertain")]
    Uncertain(#[source] FramedIpcError),
}

/// Calls one [`FramedUnixIpcServer`], connecting anew for each request.
#[derive(Clone, Debug)]
pub struct FramedUnixIpcClient {
    socket_path: PathBuf,
    peer_policy: PeerCredentialPolicy,
    config: FramedIpcConfig,
}

impl FramedUnixIpcClient {
    /// Call the server at `socket_path`, provided it runs as a user `peer_policy` admits.
    pub fn new(
        socket_path: impl Into<PathBuf>,
        peer_policy: PeerCredentialPolicy,
        config: FramedIpcConfig,
    ) -> Self {
        Self {
            socket_path: socket_path.into(),
            peer_policy,
            config,
        }
    }

    /// Call a server of this process's own user under [`FramedIpcConfig::standard`].
    pub fn standard(socket_path: impl Into<PathBuf>) -> Self {
        Self::new(
            socket_path,
            PeerCredentialPolicy::SameEffectiveUid,
            FramedIpcConfig::standard(),
        )
    }

    /// Send `request` and wait for its reply.
    ///
    /// The server's user is checked after connecting, before any byte is sent.
    ///
    /// # Errors
    /// Returns [`FramedIpcCallError::Rejected`] when no request byte was sent, and
    /// [`FramedIpcCallError::Uncertain`] when the server may have acted on the request.
    pub async fn call(&self, request: Bytes) -> Result<Bytes, FramedIpcCallError> {
        self.config
            .declare(request.len())
            .map_err(FramedIpcCallError::Rejected)?;
        let mut failed: fn(FramedIpcError) -> FramedIpcCallError = FramedIpcCallError::Rejected;
        let replied = within(self.config.exchange_deadline, async {
            let mut stream = UnixStream::connect(&self.socket_path).await?;
            if !self.peer_policy.admits(&stream)? {
                return Err(FramedIpcError::PeerRejected);
            }
            failed = FramedIpcCallError::Uncertain;
            self.config.write_frame(&mut stream, &request).await?;
            self.config.read_frame(&mut stream).await
        })
        .await;
        replied.map_err(failed)
    }
}
