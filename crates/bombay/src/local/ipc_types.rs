//! Local IPC contracts that every platform shares.

use core::num::NonZeroUsize;
use core::time::Duration;
use std::io;

pub(crate) const STANDARD_MAX_CONCURRENT_CONNECTIONS: NonZeroUsize = NonZeroUsize::new(64).unwrap();
pub(crate) const STANDARD_FIRST_FRAME_DEADLINE: Duration = Duration::from_secs(5);

/// Why a local IPC server could not be bound.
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
