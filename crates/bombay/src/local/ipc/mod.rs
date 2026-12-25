//! Layer 2b Unix Domain Socket custody and the length-prefixed IPC built on it.

mod framed;
mod socket;

pub use framed::{
    FramedIpcCallError, FramedIpcConfig, FramedIpcError, FramedUnixIpcClient, FramedUnixIpcServer,
};
pub(crate) use socket::OwnerOnlyUnixListener;
pub use socket::{LocalIpcPolicy, PeerCredentialPolicy, UnixSocketEndpoint};
