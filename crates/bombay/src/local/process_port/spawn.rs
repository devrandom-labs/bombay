//! Isolated spawn and exit custody of one child process group leader (`B16`).
//!
//! [`ForkedChildIsolation::enter`] runs between `fork()` and `exec()` in a copy of
//! a multithreaded host, where another thread may have held the allocator lock.
//! It and everything it calls use only stack memory and direct system calls.

use core::time::Duration;
use std::io;
#[cfg(unix)]
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
use std::process::{ExitStatus, Stdio};
#[cfg(unix)]
use std::thread::yield_now;

#[cfg(unix)]
use core::{future::pending, mem::MaybeUninit};
#[cfg(unix)]
use tokio::signal::unix::{Signal, SignalKind, signal};

use tokio::process::{Child, ChildStderr as StderrPipe, ChildStdin, ChildStdout, Command};
use tokio::time::timeout;

#[cfg(target_os = "linux")]
use crate::ports::process::ParentDeathSignal;
use crate::ports::process::{
    ChildStderr, ProcessExitDisposition, ProcessSpawnSpec, TerminationSignal,
};
#[cfg(unix)]
use crate::ports::process::{InheritedDescriptor, ProcessIsolationSession};

/// Forks tried while other threads keep reopening a target descriptor number.
#[cfg(unix)]
const SPAWN_ATTEMPTS: usize = 16;
/// Searches for free target numbers before another fork. One search takes only what is
/// free at that instant and costs microseconds, where a fork costs milliseconds.
#[cfg(unix)]
const HOLD_PASSES_PER_RETRY: usize = 128;

/// A running child with the parent ends of its framed pipes.
pub(super) struct SpawnedProcess {
    pub(super) leader: ProcessGroupLeader,
    pub(super) os_pid: u32,
    pub(super) stdin: Option<ChildStdin>,
    pub(super) stdout: Option<ChildStdout>,
    /// `None` when the spec discards it.
    pub(super) stderr: Option<StderrPipe>,
}

impl SpawnedProcess {
    #[cfg(unix)]
    pub(super) fn spawn(spec: &ProcessSpawnSpec) -> io::Result<Self> {
        // Held across attempts, so every number another thread gives up stays taken.
        let mut held_targets = Vec::new();
        for _ in 1..SPAWN_ATTEMPTS {
            match Self::attempt(spec, &mut held_targets) {
                Err(error) if error.kind() == io::ErrorKind::ResourceBusy => {
                    for _ in 0..HOLD_PASSES_PER_RETRY {
                        hold_free_targets(
                            spec.inherited_descriptors.0.as_slice(),
                            &mut held_targets,
                        )?;
                        yield_now();
                    }
                }
                outcome => return outcome,
            }
        }
        Self::attempt(spec, &mut held_targets)
    }

    #[cfg(unix)]
    fn attempt(spec: &ProcessSpawnSpec, held_targets: &mut Vec<OwnedFd>) -> io::Result<Self> {
        let mut command = build_command(spec);
        let child_signals = signal(SignalKind::child())?;
        isolate(&mut command, spec, held_targets)?;
        let child = command.spawn()?;
        Self::from_leader(ProcessGroupLeader {
            child,
            child_signals,
        })
    }

    #[cfg(not(unix))]
    pub(super) fn spawn(spec: &ProcessSpawnSpec) -> io::Result<Self> {
        let child = build_command(spec).spawn()?;
        Self::from_leader(ProcessGroupLeader { child })
    }

    fn from_leader(mut leader: ProcessGroupLeader) -> io::Result<Self> {
        let child = &mut leader.child;
        let stdin = child.stdin.take();
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let os_pid = child
            .id()
            .ok_or_else(|| io::Error::other("the spawned child has no process ID"))?;
        Ok(Self {
            leader,
            os_pid,
            stdin,
            stdout,
            stderr,
        })
    }
}

fn build_command(spec: &ProcessSpawnSpec) -> Command {
    let mut command = if let Some(sandbox) = &spec.sandbox_wrapper {
        let mut wrapper = Command::new(&sandbox.wrapper_program);
        wrapper.args(&sandbox.wrapper_args).arg(&spec.program);
        wrapper
    } else {
        Command::new(&spec.program)
    };
    command
        .args(&spec.args)
        .env_clear()
        .current_dir(&spec.working_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(match spec.stderr {
            ChildStderr::Credited => Stdio::piped(),
            ChildStderr::Discarded => Stdio::null(),
        })
        .kill_on_drop(true);
    for entry in &spec.cleared_env_overrides {
        command.env(&entry.key, &entry.value);
    }
    command
}

/// The unreaped leader of one child process group.
///
/// Tokio forgets the process ID when it reaps the child, so a group signal can
/// only go out while the leader still holds its ID against reuse.
pub(super) struct ProcessGroupLeader {
    child: Child,
    /// Subscribed before the fork, so it sees this child's exit.
    #[cfg(unix)]
    child_signals: Signal,
}

impl ProcessGroupLeader {
    /// Wait until the leader exits, without reaping it. Cancel safe.
    #[cfg(unix)]
    pub(super) async fn exited(&mut self) {
        while !self.is_waitable() {
            if self.child_signals.recv().await.is_none() {
                pending::<()>().await;
            }
        }
    }

    #[cfg(not(unix))]
    pub(super) async fn exited(&mut self) {
        let _status = self.child.wait().await;
    }

    #[cfg(unix)]
    fn is_waitable(&self) -> bool {
        let Some(pid) = self.child.id() else {
            return true;
        };
        loop {
            let mut info = MaybeUninit::<libc::siginfo_t>::zeroed();
            // SAFETY: `info` is writable.
            let outcome = check(unsafe {
                libc::waitid(
                    libc::P_PID,
                    pid,
                    info.as_mut_ptr(),
                    libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
                )
            });
            match outcome {
                // SAFETY: all-zero bytes are a valid `siginfo_t`. `waitid` leaves
                // `si_pid` zero while the child runs.
                Ok(_success) => return unsafe { info.assume_init().si_pid() } != 0,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                // Someone else already reaped the child.
                Err(error) => return error.raw_os_error() == Some(libc::ECHILD),
            }
        }
    }

    /// Stop the whole group, escalating to `SIGKILL` after `grace_period`, and reap the leader.
    pub(super) async fn terminate(
        &mut self,
        signal: TerminationSignal,
        grace_period: Duration,
    ) -> ProcessExitDisposition {
        #[cfg(unix)]
        if signal == TerminationSignal::Graceful {
            self.signal_group(libc::SIGTERM);
            let _exited_or_elapsed = timeout(grace_period, self.exited()).await;
        }
        #[cfg(not(unix))]
        let _ = (signal, grace_period);
        self.kill_group_and_reap().await
    }

    /// Kill what is left of the group while the leader's ID still names it, then reap.
    pub(super) async fn kill_group_and_reap(&mut self) -> ProcessExitDisposition {
        #[cfg(unix)]
        self.signal_group(libc::SIGKILL);
        let _already_exited = self.child.start_kill();
        self.child
            .wait()
            .await
            .map_or(ProcessExitDisposition::Unknown, classify_exit_status)
    }

    #[cfg(unix)]
    fn signal_group(&self, signal: libc::c_int) {
        if let Some(pgid) = self
            .child
            .id()
            .and_then(|pid| libc::pid_t::try_from(pid).ok())
        {
            // SAFETY: the leader is unreaped, so `-pgid` names only the group it leads.
            unsafe { libc::kill(-pgid, signal) };
        }
    }
}

/// Covers a custodian dropped before retirement, such as on runtime shutdown.
#[cfg(unix)]
impl Drop for ProcessGroupLeader {
    fn drop(&mut self) {
        self.signal_group(libc::SIGKILL);
    }
}

fn classify_exit_status(status: ExitStatus) -> ProcessExitDisposition {
    if let Some(code) = status.code() {
        return ProcessExitDisposition::Code(code);
    }
    #[cfg(unix)]
    if let Some(signal) = status.signal() {
        return ProcessExitDisposition::Signal(signal);
    }
    ProcessExitDisposition::Unknown
}

/// Install the isolation of `spec`, holding free target numbers in `held_targets`.
///
/// Until the fork, the standard library's own exec error pipe must not open on a
/// target number, where `dup2` would overwrite it. Numbers that other threads
/// hold can still change hands; [`ForkedChildIsolation::relocate_inherited`]
/// refuses that case.
#[cfg(unix)]
fn isolate(
    command: &mut Command,
    spec: &ProcessSpawnSpec,
    held_targets: &mut Vec<OwnedFd>,
) -> io::Result<()> {
    if matches!(
        spec.group_termination,
        ProcessIsolationSession::NewProcessGroupKillOnRetire { .. }
    ) {
        command.process_group(0);
    }
    hold_free_targets(spec.inherited_descriptors.0.as_slice(), held_targets)?;
    let mut isolation = ForkedChildIsolation::prepare(spec)?;
    #[cfg(target_os = "macos")]
    finish_notify_setup();
    // SAFETY: `enter` neither allocates, locks nor panics; see the module contract.
    unsafe { command.pre_exec(move || isolation.enter()) };
    Ok(())
}

/// Take every free number up to the last target; targets are contiguous from 3.
#[cfg(unix)]
fn hold_free_targets(
    descriptors: &[InheritedDescriptor],
    held_targets: &mut Vec<OwnedFd>,
) -> io::Result<()> {
    let Some(source) = descriptors.first() else {
        return Ok(());
    };
    loop {
        // `try_clone` takes the lowest free number from 3.
        let clone = source.parent_fd.try_clone()?;
        let number = u32::try_from(clone.as_raw_fd()).map_err(io::Error::other)?;
        if descriptors
            .iter()
            .all(|descriptor| descriptor.child_target_fd < number)
        {
            return Ok(());
        }
        held_targets.push(clone);
    }
}

/// Complete libnotify's one-time setup before `fork()`.
///
/// libSystem's own fork hook (`_notify_fork_child`) needs that setup and kills the
/// child when another thread was halfway through it at the fork. Any call into the
/// library completes it for the life of the process.
#[cfg(target_os = "macos")]
fn finish_notify_setup() {
    unsafe extern "C" {
        safe fn notify_is_valid_token(token: libc::c_int) -> bool;
    }
    let _valid = notify_is_valid_token(0);
}

/// Which file a descriptor number refers to.
#[cfg(unix)]
#[derive(Debug, Eq, PartialEq)]
pub(super) struct OpenFileIdentity {
    device: libc::dev_t,
    inode: libc::ino_t,
    mode: libc::mode_t,
}

#[cfg(unix)]
impl OpenFileIdentity {
    /// Async-signal-safe. `None` when the number is closed.
    pub(super) fn of(descriptor: RawFd) -> Option<Self> {
        let mut status = MaybeUninit::<libc::stat>::zeroed();
        // SAFETY: `status` is writable, and all-zero bytes are a valid `stat`.
        let status = unsafe {
            if libc::fstat(descriptor, status.as_mut_ptr()) == -1 {
                return None;
            }
            status.assume_init()
        };
        Some(Self {
            device: status.st_dev,
            inode: status.st_ino,
            mode: status.st_mode,
        })
    }
}

/// The file at a target number just before the fork.
///
/// A pipe's inode number is a hash of its kernel address on macOS, and the next
/// pipe can get the address of a closed one (XNU `bsd/kern/sys_pipe.c`,
/// `pipe_stat`). The duplicate keeps the pipe open, so the exec error pipe never
/// has the same identity. Only pipes are held: closing a duplicate of a regular
/// file would drop the host's POSIX record locks on it.
#[cfg(unix)]
pub(super) struct TargetOccupant {
    pub(super) identity: OpenFileIdentity,
    _held_pipe: Option<OwnedFd>,
}

#[cfg(unix)]
impl TargetOccupant {
    /// `None` when the number is closed. The duplicate gets a number from
    /// `first_untargeted`, so it takes no other target.
    pub(super) fn hold(target: RawFd, first_untargeted: RawFd) -> io::Result<Option<Self>> {
        let Some(identity) = OpenFileIdentity::of(target) else {
            return Ok(None);
        };
        if identity.mode & libc::S_IFMT != libc::S_IFIFO {
            return Ok(Some(Self {
                identity,
                _held_pipe: None,
            }));
        }
        // SAFETY: `fcntl` accepts any descriptor number.
        match check(unsafe { libc::fcntl(target, libc::F_DUPFD_CLOEXEC, first_untargeted) }) {
            Ok(duplicate) => {
                // SAFETY: `fcntl` just opened `duplicate`, so nothing else owns it.
                let held = unsafe { OwnedFd::from_raw_fd(duplicate) };
                Ok(OpenFileIdentity::of(held.as_raw_fd()).map(|identity| Self {
                    identity,
                    _held_pipe: Some(held),
                }))
            }
            Err(error) if error.raw_os_error() == Some(libc::EBADF) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

#[cfg(unix)]
struct DescriptorRelocation {
    source: RawFd,
    target: RawFd,
    occupant: Option<TargetOccupant>,
}

/// Everything the forked child needs, computed before the fork.
#[cfg(unix)]
struct ForkedChildIsolation {
    session: ProcessIsolationSession,
    relocations: Vec<DescriptorRelocation>,
    /// The lowest descriptor the child does not keep.
    first_scrubbed: RawFd,
    #[cfg(target_os = "linux")]
    parent_death: ParentDeathSignal,
    #[cfg(target_os = "linux")]
    host_pid: libc::pid_t,
}

#[cfg(unix)]
impl ForkedChildIsolation {
    fn prepare(spec: &ProcessSpawnSpec) -> io::Result<Self> {
        let descriptors = spec.inherited_descriptors.0.as_slice();
        // Targets are contiguous from 3.
        let first_scrubbed = RawFd::try_from(descriptors.len())
            .ok()
            .and_then(|count| count.checked_add(3))
            .ok_or(io::ErrorKind::InvalidInput)?;
        let relocations = descriptors
            .iter()
            .map(|descriptor| DescriptorRelocation::prepare(descriptor, first_scrubbed))
            .collect::<io::Result<Vec<_>>>()?;
        Ok(Self {
            session: spec.group_termination,
            relocations,
            first_scrubbed,
            #[cfg(target_os = "linux")]
            parent_death: spec.parent_death,
            // SAFETY: `getpid` has no preconditions.
            #[cfg(target_os = "linux")]
            host_pid: unsafe { libc::getpid() },
        })
    }

    fn enter(&mut self) -> io::Result<()> {
        if matches!(
            self.session,
            ProcessIsolationSession::NewSessionKillOnRetire { .. }
        ) {
            // SAFETY: `setsid` has no preconditions.
            check(unsafe { libc::setsid() })?;
        }
        #[cfg(target_os = "linux")]
        if self.parent_death == ParentDeathSignal::SigKillOnHostExit {
            die_with_host(self.host_pid)?;
        }
        self.relocate_inherited()?;
        scrub_descriptors_from(self.first_scrubbed)
    }

    /// Move every inherited descriptor to its target, even when they swap numbers.
    ///
    /// Fails with `EBUSY`, before it changes anything, when a target number was
    /// reopened since [`Self::prepare`]: it could be the pipe that reports this error.
    fn relocate_inherited(&mut self) -> io::Result<()> {
        for relocation in &self.relocations {
            let current = OpenFileIdentity::of(relocation.target);
            let expected = relocation.occupant.as_ref().map(|held| &held.identity);
            if current.is_some() && current.as_ref() != expected {
                return Err(io::Error::from_raw_os_error(libc::EBUSY));
            }
        }
        for relocation in &mut self.relocations {
            if relocation.source != relocation.target && relocation.source < self.first_scrubbed {
                // SAFETY: `fcntl` accepts any descriptor number.
                relocation.source = check(unsafe {
                    libc::fcntl(
                        relocation.source,
                        libc::F_DUPFD_CLOEXEC,
                        self.first_scrubbed,
                    )
                })?;
            }
        }
        for relocation in &self.relocations {
            if relocation.source == relocation.target {
                // `dup2(x, x)` would keep `FD_CLOEXEC` set.
                // SAFETY: `fcntl` accepts any descriptor number.
                check(unsafe { libc::fcntl(relocation.target, libc::F_SETFD, 0) })?;
            } else {
                duplicate_onto(relocation)?;
            }
        }
        Ok(())
    }
}

#[cfg(unix)]
impl DescriptorRelocation {
    fn prepare(descriptor: &InheritedDescriptor, first_untargeted: RawFd) -> io::Result<Self> {
        let target = RawFd::try_from(descriptor.child_target_fd)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        Ok(Self {
            source: descriptor.parent_fd.as_raw_fd(),
            target,
            occupant: TargetOccupant::hold(target, first_untargeted)?,
        })
    }
}

#[cfg(unix)]
fn check(result: libc::c_int) -> io::Result<libc::c_int> {
    if result == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(result)
    }
}

#[cfg(unix)]
fn duplicate_onto(relocation: &DescriptorRelocation) -> io::Result<()> {
    loop {
        // SAFETY: `dup2` accepts any descriptor numbers; the forked child owns its table.
        match check(unsafe { libc::dup2(relocation.source, relocation.target) }) {
            Ok(_target) => return Ok(()),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
}

#[cfg(target_os = "linux")]
fn die_with_host(host_pid: libc::pid_t) -> io::Result<()> {
    // SAFETY: these calls take no pointers; `_exit` runs no host destructors.
    unsafe {
        // `prctl` is variadic and reads every argument as `unsigned long`.
        let unused: libc::c_ulong = 0;
        check(libc::prctl(
            libc::PR_SET_PDEATHSIG,
            libc::SIGKILL as libc::c_ulong,
            unused,
            unused,
            unused,
        ))?;
        // A host that died before `prctl` sends no signal.
        if libc::getppid() != host_pid {
            libc::_exit(126);
        }
    }
    Ok(())
}

/// Mark every descriptor from `first` close-on-exec.
///
/// Closing them here instead would close the standard library's exec error pipe.
#[cfg(target_os = "linux")]
fn scrub_descriptors_from(first: RawFd) -> io::Result<()> {
    // SAFETY: `close_range` takes no pointers.
    let result = unsafe {
        libc::syscall(
            libc::SYS_close_range,
            first,
            libc::c_uint::MAX,
            libc::CLOSE_RANGE_CLOEXEC,
        )
    };
    if result == 0 {
        return Ok(());
    }
    // ENOSYS before Linux 5.9, EINVAL before 5.11, EPERM under some seccomp filters.
    scrub_listed_descriptors_from(first)
}

#[cfg(target_os = "linux")]
pub(super) fn scrub_listed_descriptors_from(first: RawFd) -> io::Result<()> {
    // `struct linux_dirent64`: `d_reclen` at 16..18, `d_type` at 18, then `d_name`.
    const NAME_OFFSET: usize = 19;
    let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC;
    // SAFETY: the path is a NUL-terminated literal, and the new descriptor gets one owner.
    let directory =
        unsafe { OwnedFd::from_raw_fd(check(libc::open(c"/proc/self/fd".as_ptr(), flags))?) };
    let mut buffer = [0_u8; 4_096];
    loop {
        // SAFETY: the kernel writes at most `buffer.len()` bytes into `buffer`.
        let filled = unsafe {
            libc::syscall(
                libc::SYS_getdents64,
                directory.as_raw_fd(),
                buffer.as_mut_ptr(),
                buffer.len(),
            )
        };
        let mut entries = match usize::try_from(filled) {
            Ok(0) => return Ok(()),
            Ok(filled) => buffer.get(..filled).unwrap_or_default(),
            Err(_negative) => return Err(io::Error::last_os_error()),
        };
        while let [
            _,
            _,
            _,
            _,
            _,
            _,
            _,
            _,
            _,
            _,
            _,
            _,
            _,
            _,
            _,
            _,
            low,
            high,
            ..,
        ] = entries
        {
            let length = usize::from(u16::from_ne_bytes([*low, *high]));
            let Some(name) = entries.get(NAME_OFFSET..length) else {
                return Err(io::Error::from_raw_os_error(libc::EIO));
            };
            if let Some(descriptor) = descriptor_number(name).filter(|number| *number >= first) {
                // SAFETY: `fcntl` accepts any descriptor number.
                check(unsafe { libc::fcntl(descriptor, libc::F_SETFD, libc::FD_CLOEXEC) })?;
            }
            entries = entries.get(length..).unwrap_or_default();
        }
    }
}

/// Parse a NUL-padded directory entry name; `.` and `..` are not numbers.
#[cfg(target_os = "linux")]
fn descriptor_number(name: &[u8]) -> Option<RawFd> {
    name.iter()
        .take_while(|byte| **byte != 0)
        .try_fold(0, |number: RawFd, byte| {
            let digit = byte.checked_sub(b'0').filter(|digit| *digit < 10)?;
            number.checked_mul(10)?.checked_add(RawFd::from(digit))
        })
}

/// Mark every descriptor from `first` close-on-exec.
///
/// Closing them here instead would close the standard library's exec error pipe.
#[cfg(all(unix, not(target_os = "linux")))]
fn scrub_descriptors_from(first: RawFd) -> io::Result<()> {
    for descriptor in first..descriptor_limit()? {
        // A closed number fails with EBADF and needs no flag.
        // SAFETY: `fcntl` accepts any descriptor number.
        unsafe { libc::fcntl(descriptor, libc::F_SETFD, libc::FD_CLOEXEC) };
    }
    Ok(())
}

/// One above the highest number that can be open.
///
/// Without a buffer the kernel answers the size of the process's descriptor table
/// plus a margin (XNU `bsd/kern/proc_info.c`, `proc_pidfdlist`). Unlike the
/// resource limit, it covers descriptors opened before the limit was lowered,
/// and it stays small when the limit is a million.
#[cfg(target_os = "macos")]
fn descriptor_limit() -> io::Result<RawFd> {
    // SAFETY: a null buffer of size zero asks only for the table size.
    let bytes = unsafe {
        libc::proc_pidinfo(
            libc::getpid(),
            libc::PROC_PIDLISTFDS,
            0,
            core::ptr::null_mut(),
            0,
        )
    };
    if bytes <= 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(bytes / libc::PROC_PIDLISTFD_SIZE)
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
fn descriptor_limit() -> io::Result<RawFd> {
    // SAFETY: `sysconf` has no preconditions.
    RawFd::try_from(unsafe { libc::sysconf(libc::_SC_OPEN_MAX) })
        .ok()
        .filter(|limit| *limit > 0)
        .ok_or_else(|| io::Error::from_raw_os_error(libc::EMFILE))
}
