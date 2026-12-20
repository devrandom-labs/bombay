//! Thin value contracts for Erlang-Port-style OS child process group custody (`B7`).
//!
//! `src/ports/process.rs` defines only pure value objects, commands, and events;
//! OS spawning, credit-paced framing, and `-pgid` `D-RETIRE-1` reaping live in
//! `src/local/process_port.rs`.

use core::num::{NonZeroU32, NonZeroUsize};
use core::time::Duration;
use std::ffi::OsString;
use std::path::PathBuf;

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

/// OS process-group lifecycle and retirement policy (`B7`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProcessGroupPolicy {
    /// Spawn the child in its own OS process group (`setpgid(0, 0)`) and send
    /// `SIGTERM` -> `grace_period` -> `SIGKILL` to the entire process group
    /// (`-pgid`) plus `waitpid` before `D-RETIRE-1` retirement completes.
    NewProcessGroupKillOnRetire {
        /// Maximum wait after `SIGTERM` before escalating to `SIGKILL` on `-pgid`.
        grace_period: Duration,
    },
}

impl ProcessGroupPolicy {
    /// Standard group policy: `SIGTERM`, wait up to `250ms`, then `SIGKILL` on `-pgid`.
    #[must_use]
    pub const fn standard() -> Self {
        Self::NewProcessGroupKillOnRetire {
            grace_period: Duration::from_millis(250),
        }
    }
}

impl Default for ProcessGroupPolicy {
    fn default() -> Self {
        Self::standard()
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
    /// Process-group retirement policy (`setpgid(0, 0)` + `-pgid` kill).
    pub group_termination: ProcessGroupPolicy,
    /// Optional OS sandbox wrapper composition.
    pub pre_exec_sandbox: Option<SandboxProfile>,
}

/// Commands emitted by a pure actor into [`FramedProcessPort`](crate::FramedProcessPort) (`B7`).
#[derive(Clone, Debug)]
pub enum ProcessPortCommand<Id> {
    /// Spawn a new child process group under `id` with bounded initial `stdout` read credit.
    Spawn {
        /// Actor-chosen logical child identifier.
        id: Id,
        /// Spawn configuration (`env_clear()` default + `setpgid(0, 0)`).
        spec: ProcessSpawnSpec,
        /// Initial number of `stdout` frames the custodian may read and inject.
        initial_read_credit: NonZeroU32,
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
    /// Close the child's `stdin` pipe (sending EOF).
    CloseStdin {
        /// Target child identifier.
        id: Id,
    },
    /// Terminate the child's entire OS process group (`-pgid`).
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
    /// One bounded `stderr` chunk read from the child.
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
    /// Child process exited and has been reaped (`waitpid`).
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
    /// A child with this `Id` is already active in this port.
    DuplicateId,
    /// No active child exists under this `Id`.
    UnknownId,
    /// The child's bounded `stdin` queue is full or closed.
    StdinUnavailable,
    /// The actor's active child task capacity is full.
    CapacityFull,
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
