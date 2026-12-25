//! Owner-only Unix Domain Sockets in private directories, and who may connect to them.

use core::mem::MaybeUninit;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::ffi::{CString, OsStr, OsString};
use std::fs::{File, Metadata, OpenOptions, TryLockError, symlink_metadata};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tokio::net::{UnixListener, UnixStream};

use crate::local::ipc_types::{
    LocalIpcBindError, STANDARD_FIRST_FRAME_DEADLINE, STANDARD_MAX_CONCURRENT_CONNECTIONS,
};

/// Socket paths must stay below this length, so they fit `sun_path` on every
/// supported system (104 bytes on macOS, 108 on Linux).
const SOCKET_PATH_LIMIT_BYTES: usize = 100;

/// Which connecting processes a Unix Domain Socket serves, by the effective user
/// ID the kernel reports for the peer.
///
/// The socket stays `0600` in a `0700` directory, so in practice an explicit list
/// can only add the superuser or narrow access.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum PeerCredentialPolicy {
    /// Only processes running as this server's own effective user.
    #[default]
    SameEffectiveUid,
    /// Only processes running as one of these users. The server's own user is
    /// refused unless it is listed.
    AllowExplicitUids(Arc<[u32]>),
}

impl PeerCredentialPolicy {
    /// Fails when the kernel no longer knows the peer, as on macOS once it has closed.
    pub(crate) fn admits(&self, stream: &UnixStream) -> io::Result<bool> {
        let uid = stream.peer_cred()?.uid();
        Ok(match self {
            Self::SameEffectiveUid => uid == effective_uid(),
            Self::AllowExplicitUids(uids) => uids.contains(&uid),
        })
    }
}

/// Who may connect to a Unix Domain Socket, and how many slow clients it tolerates.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LocalIpcPolicy {
    /// Peers refused here are disconnected before any byte is read.
    pub peer_policy: PeerCredentialPolicy,
    /// Connections served at once. Further clients wait in the kernel's backlog.
    pub max_concurrent_connections: NonZeroUsize,
    /// How long a connection may take to deliver its request. A framed connection carries
    /// one, counted from its acceptance until the whole frame arrived. For HTTP this
    /// bounds a complete request head, counted from acceptance and again from the last response byte written to it. An idle
    /// keep-alive connection is closed after this time. A request being handled, a
    /// response body still being produced and an upgraded connection have no deadline.
    pub first_frame_deadline: Duration,
}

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

impl Default for LocalIpcPolicy {
    fn default() -> Self {
        Self::standard()
    }
}

/// An owner-only (`0600`) Unix Domain Socket inside a private directory.
///
/// Each `parent_dir` hosts at most one local IPC server at a time: the server holds
/// an exclusive advisory lock on the directory, so whatever socket it finds there under
/// its name belongs to nobody alive. Do not put another program's socket under that name.
///
/// The directories above `parent_dir` should not be writable by untrusted users, who
/// could otherwise swap it for another one while the socket is being bound.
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

fn effective_uid() -> u32 {
    // SAFETY: `geteuid` takes no arguments and always succeeds.
    unsafe { libc::geteuid() }
}

fn check(result: libc::c_int) -> io::Result<()> {
    if result == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

const fn is_socket(status: &libc::stat) -> bool {
    status.st_mode & libc::S_IFMT == libc::S_IFSOCK
}

/// Open `parent_dir` itself, never a symlink's target, and prove it is private.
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
struct SocketEntry {
    directory: File,
    filename: CString,
}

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
struct SocketCleanupGuard {
    entry: SocketEntry,
    device: libc::dev_t,
    inode: libc::ino_t,
}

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

/// A bound owner-only socket that is unlinked when this value drops.
pub(crate) struct OwnerOnlyUnixListener {
    // Dropped before `listener`: while that still holds the socket's inode, no
    // successor's socket can reuse the number the guard compares.
    _cleanup: SocketCleanupGuard,
    pub(crate) listener: UnixListener,
    pub(crate) path: PathBuf,
}

impl OwnerOnlyUnixListener {
    /// Bind the named socket, replacing one left behind by a server that no longer runs.
    pub(crate) fn bind(
        parent_dir: &Path,
        socket_filename: &OsStr,
    ) -> Result<Self, LocalIpcBindError> {
        let name = socket_filename.as_encoded_bytes();
        if matches!(name, b"" | b"." | b"..") || name.contains(&b'/') {
            return Err(LocalIpcBindError::InvalidSocketFilename);
        }
        let Ok(filename) = CString::new(name) else {
            return Err(LocalIpcBindError::InvalidSocketFilename);
        };
        // Rebuilding drops a trailing `/` or `/.`, which would make `O_NOFOLLOW`
        // follow a symlink.
        let parent_dir: PathBuf = parent_dir.components().collect();
        let path = parent_dir.join(socket_filename);
        let observed_bytes = path.as_os_str().len();
        if observed_bytes >= SOCKET_PATH_LIMIT_BYTES {
            return Err(LocalIpcBindError::SocketPathTooLong { observed_bytes });
        }
        let entry = SocketEntry {
            directory: open_private_directory(&parent_dir)?,
            filename,
        };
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
        let listener = UnixListener::bind(&path)?;
        // The private parent hides the socket until its own permissions are set.
        let cleanup = SocketCleanupGuard::claim(entry)?;
        cleanup.entry.restrict_to_owner()?;
        Ok(Self {
            _cleanup: cleanup,
            listener,
            path,
        })
    }
}
