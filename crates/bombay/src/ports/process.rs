//! Thin value contracts for Erlang-Port-style OS child process group custody (`B7`).
//!
//! `src/ports/process.rs` defines only pure value objects, commands, and events;
//! OS spawning, credit-paced framing, and `-pgid` `D-RETIRE-1` reaping live in
//! `src/local/process_port/`.

use core::num::{NonZeroU32, NonZeroUsize};
use core::time::Duration;
use std::ffi::OsString;
#[cfg(unix)]
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::path::PathBuf;
#[cfg(unix)]
use std::sync::Arc;

use behavior::{Here, InterpreterRequest, Never, NoBirthProtocols, OwnedItem, ReturnsToEmitter};
use bytes::Bytes;

/// Single environment variable override applied after `env_clear()` (`B7`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EnvOverride {
    /// Environment variable name.
    pub key: OsString,
    /// Environment variable value.
    pub value: OsString,
}

impl EnvOverride {
    /// Construct a validated `(key, value)` environment override.
    #[must_use]
    pub fn new(key: impl Into<OsString>, value: impl Into<OsString>) -> Self {
        Self {
            key: key.into(),
            value: value.into(),
        }
    }
}

/// Optional OS sandbox wrapper command composition (e.g. `sandbox-exec` or `bwrap`, `B7`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SandboxProfile {
    /// Sandbox wrapper executable path.
    pub wrapper_program: PathBuf,
    /// Wrapper arguments inserted ahead of the target `program` and `args`.
    pub wrapper_args: Vec<OsString>,
}

/// Framing codec enforced on a child's `stdin` and `stdout` streams (`B7`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FrameCodecKind {
    /// Newline-delimited (`\n`, stripping optional `\r`) frames bounded by `max_frame_bytes`.
    LineDelimited {
        /// Hard upper bound per line frame before emitting `FrameTooLarge`.
        max_frame_bytes: NonZeroUsize,
    },
    /// 4-byte big-endian unsigned length prefix followed by exact payload bytes.
    LengthPrefixed {
        /// Hard upper bound validated BEFORE allocating payload memory.
        max_frame_bytes: NonZeroUsize,
    },
}

/// OS session isolation and retirement policy of one child process group (`B16`).
///
/// Both policies retire with `SIGTERM` -> `grace_period` -> `SIGKILL` to the
/// whole process group (`-pgid`) plus `waitpid` before `D-RETIRE-1` completes.
/// A descendant that starts its own session leaves the group and its custody.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProcessIsolationSession {
    /// Start the child in a new session (`setsid()`), so `SID == PGID == PID`
    /// and it has no controlling terminal: opening `/dev/tty` fails with `ENXIO`.
    NewSessionKillOnRetire {
        /// Maximum wait after `SIGTERM` before escalating to `SIGKILL` on `-pgid`.
        grace_period: Duration,
    },
    /// Start the child in a new process group (`setpgid(0, 0)`) of the host's
    /// session; it keeps the host's controlling terminal.
    NewProcessGroupKillOnRetire {
        /// Maximum wait after `SIGTERM` before escalating to `SIGKILL` on `-pgid`.
        grace_period: Duration,
    },
}

impl ProcessIsolationSession {
    /// Standard policy: a new session, `SIGTERM`, up to `250ms`, then `SIGKILL` on `-pgid`.
    #[must_use]
    pub const fn standard() -> Self {
        Self::NewSessionKillOnRetire {
            grace_period: Duration::from_millis(250),
        }
    }

    /// Maximum wait between `SIGTERM` and `SIGKILL`.
    #[must_use]
    pub const fn grace_period(self) -> Duration {
        match self {
            Self::NewSessionKillOnRetire { grace_period }
            | Self::NewProcessGroupKillOnRetire { grace_period } => grace_period,
        }
    }
}

impl Default for ProcessIsolationSession {
    fn default() -> Self {
        Self::standard()
    }
}

/// What the kernel does to the child leader when the host dies without retiring it (`B16`).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ParentDeathSignal {
    /// Linux only: `prctl(PR_SET_PDEATHSIG, SIGKILL)`. Other platforms refuse the
    /// spawn with [`ProcessCommandRejection::IsolationUnsupported`].
    ///
    /// The kernel sends the signal when the *thread* that forked the child ends,
    /// and only to the leader. Bombay forks on a Tokio worker thread, so avoid
    /// blocking a worker in place in that runtime: it can retire the worker's
    /// thread early.
    SigKillOnHostExit,
    /// The child outlives a host that dies without running its retirement.
    #[default]
    Detached,
}

/// Refusal of an inherited descriptor or descriptor set (`B16`).
#[cfg(unix)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum InvalidDescriptorError {
    /// Child descriptors `0..=2` carry the port's own framed pipes.
    #[error("child descriptor {0} is reserved for standard I/O")]
    ReservedTarget(u32),
    /// The child replaces descriptors `0..=2` before it can inherit them.
    #[error("parent descriptor {0} is a standard stream; duplicate it first")]
    StandardStreamSource(RawFd),
    /// Child descriptors must be exactly `3, 4, ..` without a repeat or a gap.
    #[error("child descriptors must be unique and contiguous from 3")]
    NonContiguousTargets,
}

/// One parent descriptor passed to the child at a fixed number (`B16`).
///
/// Shared ownership keeps the parent descriptor open until the child is forked.
#[cfg(unix)]
#[derive(Clone, Debug)]
pub struct InheritedDescriptor {
    pub(crate) parent_fd: Arc<OwnedFd>,
    pub(crate) child_target_fd: u32,
}

#[cfg(unix)]
impl InheritedDescriptor {
    /// Pass `parent_fd` to the child as descriptor `child_target_fd`.
    ///
    /// # Errors
    ///
    /// Refuses a target below 3 and a parent descriptor numbered below 3.
    pub fn new(
        parent_fd: Arc<OwnedFd>,
        child_target_fd: u32,
    ) -> Result<Self, InvalidDescriptorError> {
        if child_target_fd < 3 {
            return Err(InvalidDescriptorError::ReservedTarget(child_target_fd));
        }
        if parent_fd.as_raw_fd() < 3 {
            return Err(InvalidDescriptorError::StandardStreamSource(
                parent_fd.as_raw_fd(),
            ));
        }
        Ok(Self {
            parent_fd,
            child_target_fd,
        })
    }
}

#[cfg(unix)]
impl PartialEq for InheritedDescriptor {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.parent_fd, &other.parent_fd)
            && self.child_target_fd == other.child_target_fd
    }
}

#[cfg(unix)]
impl Eq for InheritedDescriptor {}

/// Descriptors a child inherits beyond its framed pipes; all others are closed (`B16`).
#[cfg(unix)]
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct InheritedDescriptors(pub(crate) Vec<InheritedDescriptor>);

#[cfg(unix)]
impl InheritedDescriptors {
    /// Validate that the targets are exactly `3, 4, ..`, in any order.
    ///
    /// # Errors
    ///
    /// Refuses a repeated target and a gap.
    pub fn new(descriptors: Vec<InheritedDescriptor>) -> Result<Self, InvalidDescriptorError> {
        let mut targets: Vec<u32> = descriptors.iter().map(|d| d.child_target_fd).collect();
        targets.sort_unstable();
        if !targets.into_iter().eq((3..).take(descriptors.len())) {
            return Err(InvalidDescriptorError::NonContiguousTargets);
        }
        Ok(Self(descriptors))
    }
}

/// Explicit termination signal issued via [`ProcessPortCommand::Terminate`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TerminationSignal {
    /// Send `SIGTERM` to `-pgid`, escalating to `SIGKILL` after `grace_period`.
    Graceful,
    /// Send `SIGKILL` immediately to `-pgid`.
    ForceKill,
}

/// Authoritative exit status observed when a child exits and is reaped.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProcessExitDisposition {
    /// Exited normally with exit code.
    Code(i32),
    /// Terminated by OS signal number (Unix).
    Signal(i32),
    /// Exited without an OS code or Unix signal classification.
    Unknown,
}

/// Conserved OS I/O error surfaced by [`ProcessPortEvent::SpawnFailed`].
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error("process port I/O failed: {message}")]
pub struct ProcessIoError {
    /// Conserved error detail.
    pub message: Box<str>,
}

impl ProcessIoError {
    /// Wrap an `std::io::Error` into a cloneable `ProcessIoError`.
    #[must_use]
    pub fn from_io(error: &std::io::Error) -> Self {
        Self {
            message: error.to_string().into_boxed_str(),
        }
    }
}

/// What the port does with a child's `stderr`.
///
/// Every spawn states it: a child whose `stderr` is piped but never credited
/// blocks on its own write once the operating system's pipe is full.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChildStderr {
    /// Piped, and read only under credit: `initial_stderr_credit`, then
    /// [`ProcessPortCommand::GrantStderrCredit`].
    Credited,
    /// Connected to the null device. The child never blocks on it, and no
    /// [`ProcessPortEvent::StderrChunk`] is sent. Stderr credit has no effect.
    Discarded,
}

/// Spawn specification for one OS child process group (`env_clear()` enforced by default, `B7`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProcessSpawnSpec {
    /// Target executable path.
    pub program: PathBuf,
    /// Arguments passed to `program`.
    pub args: Vec<OsString>,
    /// Working directory of the spawned child.
    pub working_dir: PathBuf,
    /// Explicit environment entries applied after `Command::env_clear()`.
    pub cleared_env_overrides: Vec<EnvOverride>,
    /// Framing codec for `stdin` writes and `stdout` reads.
    pub framing: FrameCodecKind,
    /// Whether the child's `stderr` is read under credit or discarded.
    pub stderr: ChildStderr,
    /// Session isolation and `-pgid` retirement policy.
    pub group_termination: ProcessIsolationSession,
    /// Kernel action on the child when the host dies.
    pub parent_death: ParentDeathSignal,
    /// Optional OS sandbox wrapper composition.
    pub sandbox_wrapper: Option<SandboxProfile>,
    /// Descriptors the child inherits beyond `stdin`, `stdout` and `stderr`.
    #[cfg(unix)]
    pub inherited_descriptors: InheritedDescriptors,
}

/// Commands emitted by a pure actor into `FramedProcessPort` (`B7`).
#[derive(Clone, Debug)]
pub enum ProcessPortCommand<Id> {
    /// Spawn a new child process group under `id` with bounded initial output credit.
    Spawn {
        /// Actor-chosen logical child identifier.
        id: Id,
        /// Spawn configuration (`env_clear()` default + process-group isolation).
        spec: ProcessSpawnSpec,
        /// Initial number of `stdout` frames the custodian may read and inject.
        initial_read_credit: NonZeroU32,
        /// Initial number of `stderr` chunks the custodian may read and inject.
        initial_stderr_credit: u32,
    },
    /// Write one framed message to the child's `stdin`.
    WriteFrame {
        /// Target child identifier.
        id: Id,
        /// Frame payload bytes.
        bytes: Bytes,
    },
    /// Grant additional `stdout` frame read credit (`GenStage` backpressure).
    GrantReadCredit {
        /// Target child identifier.
        id: Id,
        /// Additional frames permitted to be read and injected.
        frames: NonZeroU32,
    },
    /// Allow `chunks` more [`ProcessPortEvent::StderrChunk`] events for child `id`.
    GrantStderrCredit {
        /// Target child identifier.
        id: Id,
        /// Additional chunks permitted to be read and injected.
        chunks: u32,
    },
    /// Close the child's `stdin` pipe (sending EOF) after every accepted `WriteFrame`.
    CloseStdin {
        /// Target child identifier.
        id: Id,
    },
    /// Terminate the child's entire OS process group (`-pgid`).
    ///
    /// Its `stdin` accepts nothing more, and its `id` stays taken until
    /// [`ProcessPortEvent::Exited`].
    Terminate {
        /// Target child identifier.
        id: Id,
        /// Graceful (`SIGTERM` -> `grace_period` -> `SIGKILL`) or immediate `SIGKILL`.
        signal: TerminationSignal,
    },
}

/// Events injected back into the owning actor's `Behavior::Event` lane by `FramedProcessPort` (`B7`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProcessPortEvent<Id> {
    /// The child process group spawned and is running under `os_pid`.
    Spawned {
        /// Logical child identifier.
        id: Id,
        /// OS PID (and PGID on Unix) of the spawned child leader.
        os_pid: u32,
    },
    /// One framed `stdout` payload delivered under actor-granted read credit.
    StdoutFrame {
        /// Logical child identifier.
        id: Id,
        /// Decoded frame bytes.
        bytes: Bytes,
    },
    /// One `stderr` chunk of at most 4,096 bytes, delivered under actor-granted
    /// stderr credit.
    StderrChunk {
        /// Logical child identifier.
        id: Id,
        /// Raw `stderr` bytes chunk.
        bytes: Bytes,
    },
    /// Inbound `stdout` frame exceeded `max_frame_bytes` before allocation.
    FrameTooLarge {
        /// Logical child identifier.
        id: Id,
        /// Observed frame byte length.
        observed_len: usize,
    },
    /// Child process exited and has been reaped (`waitpid`), and its group was killed.
    ///
    /// Output the group wrote arrives first: complete frames as read credit allows,
    /// then an unfinished last line, which costs no credit. Unread `stderr` waits
    /// for credit only briefly, so an actor that grants none still gets this event;
    /// what is left after that is dropped. A descendant
    /// that left the group and still holds the pipes silently does not delay this.
    Exited {
        /// Logical child identifier.
        id: Id,
        /// Authoritative OS exit disposition.
        status: ProcessExitDisposition,
    },
    /// Spawning the child failed before execution.
    SpawnFailed {
        /// Logical child identifier.
        id: Id,
        /// Conserved OS error.
        error: ProcessIoError,
    },
}

/// Rejection when a [`ProcessPortCommand`] cannot be admitted by `FramedProcessPort`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProcessCommandRejection {
    /// A child with this `Id` is running or terminating in this port.
    DuplicateId,
    /// No active child exists under this `Id`.
    UnknownId,
    /// The child's bounded `stdin` queue is full, or `CloseStdin` closed it.
    StdinUnavailable,
    /// The actor's active child task capacity is full.
    CapacityFull,
    /// This platform cannot enforce the requested isolation.
    IsolationUnsupported,
}

impl<Id: Send + 'static> OwnedItem for ProcessPortCommand<Id> {
    type Accepted = ();
    type Rejection = ProcessCommandRejection;
    type Prerequisite = Never;
}

impl<Id: Send + 'static> InterpreterRequest for ProcessPortCommand<Id> {
    type ReturnToEmitter = ReturnsToEmitter<ProcessPortEvent<Id>, Here>;
    type LogicalProtocols = NoBirthProtocols;
}
