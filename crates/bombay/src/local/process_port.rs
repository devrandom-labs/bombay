//! Layer 2b Erlang-Port-style OS child process group custodian (`FramedProcessPort`, Gap B7).
//!
//! Runs every child inside the owning actor's `ActivationTasks` (zero raw
//! `tokio::spawn`, zero `Box<dyn>`, zero `Mutex`). On `D-RETIRE-1` retirement —
//! including when the owning actor panics in its pure fold — dropping
//! `FramedProcessPort` latches `retire_tx`, sending `SIGTERM` -> `grace_period`
//! -> `SIGKILL` to the entire OS process group (`-pgid`) and reaping `child.wait()`
//! BEFORE `ActivationTasks::receive_settlement` reports `RetirementAssessment::Established`.

use core::hash::Hash;
use core::num::NonZeroU32;
use core::sync::atomic::{AtomicU32, Ordering};
use core::time::Duration;
use std::collections::HashMap;
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
use std::process::{ExitStatus, Stdio};
use std::sync::Arc;

use behavior::{InjectEvent, ItemSettlement};
use bytes::{Bytes, BytesMut};
use communication::ControlSender;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{Notify, mpsc, watch};

use crate::capabilities::interpreters::InterpreterFactory;
use crate::local::execution::ActivationTasks;
use crate::local::mailbox::MailboxCapacity;
use crate::ports::process::{
    FrameCodecKind, ProcessCommandRejection, ProcessExitDisposition, ProcessGroupPolicy,
    ProcessIoError, ProcessPortCommand, ProcessPortEvent, ProcessSpawnSpec, TerminationSignal,
};

const STDIN_QUEUE_CAPACITY: usize = 64;
const STDERR_CHUNK_BYTES: usize = 4_096;

enum StdinControl {
    Write(Bytes),
    Close,
}

struct ChildControlHandle {
    stdin_tx: mpsc::Sender<StdinControl>,
    credit: Arc<AtomicU32>,
    credit_notify: Arc<Notify>,
    terminate_tx: watch::Sender<Option<TerminationSignal>>,
}

/// Actor-local OS child process group custodian (`B7`).
///
/// Pair with an actor via `actor.with_interpreter(FramedProcessPort::factory())`
/// (or `|| FramedProcessPort::new()`). Dropping `FramedProcessPort` during
/// `D-RETIRE-1` retirement signals every spawned process group to terminate and
/// reap before `RetirementAssessment::Established` is published.
pub struct FramedProcessPort<Id> {
    children: HashMap<Id, ChildControlHandle>,
    retire_tx: watch::Sender<bool>,
}

impl<Id> Default for FramedProcessPort<Id> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Id> FramedProcessPort<Id> {
    /// Construct a fresh actor-local [`FramedProcessPort`].
    #[must_use]
    pub fn new() -> Self {
        let (retire_tx, _rx) = watch::channel(false);
        Self {
            children: HashMap::new(),
            retire_tx,
        }
    }

    /// Return a stateless [`InterpreterFactory`] constructing one [`FramedProcessPort`]
    /// per actor activation.
    #[must_use]
    pub const fn factory() -> FramedProcessPortFactory<Id> {
        FramedProcessPortFactory(core::marker::PhantomData)
    }
}

impl<Id> Drop for FramedProcessPort<Id> {
    fn drop(&mut self) {
        self.retire_tx.send_replace(true);
    }
}

/// Zero-size [`InterpreterFactory`] producing one [`FramedProcessPort<Id>`] per actor (`B7`).
pub struct FramedProcessPortFactory<Id>(core::marker::PhantomData<fn() -> Id>);

impl<Id> Clone for FramedProcessPortFactory<Id> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<Id> Copy for FramedProcessPortFactory<Id> {}

impl<Id: Send + 'static> InterpreterFactory for FramedProcessPortFactory<Id> {
    type Interpreter = FramedProcessPort<Id>;

    fn create(&self) -> Self::Interpreter {
        FramedProcessPort::new()
    }
}

impl<Id> FramedProcessPort<Id>
where
    Id: Clone + Eq + Hash + Send + 'static,
{
    pub(crate) fn interpret_command<Event, Path>(
        &mut self,
        command: ProcessPortCommand<Id>,
        control: &ControlSender<Event>,
        tasks: &mut ActivationTasks<Event>,
        mailbox_capacity: MailboxCapacity,
    ) -> ItemSettlement<ProcessPortCommand<Id>, (), ProcessCommandRejection, behavior::Never>
    where
        Event: InjectEvent<ProcessPortEvent<Id>, Path> + Send + 'static,
    {
        match command {
            ProcessPortCommand::Spawn {
                id,
                spec,
                initial_read_credit,
            } => {
                if self.children.contains_key(&id) {
                    return ItemSettlement::Rejected {
                        item: ProcessPortCommand::Spawn {
                            id,
                            spec,
                            initial_read_credit,
                        },
                        reason: ProcessCommandRejection::DuplicateId,
                    };
                }
                if tasks.len() >= mailbox_capacity.get() {
                    return ItemSettlement::Rejected {
                        item: ProcessPortCommand::Spawn {
                            id,
                            spec,
                            initial_read_credit,
                        },
                        reason: ProcessCommandRejection::CapacityFull,
                    };
                }
                let (stdin_tx, stdin_rx) = mpsc::channel(STDIN_QUEUE_CAPACITY);
                let credit = Arc::new(AtomicU32::new(initial_read_credit.get()));
                let credit_notify = Arc::new(Notify::new());
                let (terminate_tx, terminate_rx) = watch::channel(None);
                let retire_rx = self.retire_tx.subscribe();
                self.children.insert(
                    id.clone(),
                    ChildControlHandle {
                        stdin_tx,
                        credit: Arc::clone(&credit),
                        credit_notify: Arc::clone(&credit_notify),
                        terminate_tx,
                    },
                );
                let control = control.clone();
                tasks.spawn(async move {
                    run_child_custodian::<Id, Event, Path>(ChildCustodianInputs {
                        id,
                        spec,
                        stdin_rx,
                        credit,
                        credit_notify,
                        terminate_rx,
                        retire_rx,
                        control,
                    })
                    .await;
                    Ok(())
                });
                ItemSettlement::Accepted(())
            }
            ProcessPortCommand::WriteFrame { id, bytes } => {
                let Some(child) = self.children.get(&id) else {
                    return ItemSettlement::Rejected {
                        item: ProcessPortCommand::WriteFrame { id, bytes },
                        reason: ProcessCommandRejection::UnknownId,
                    };
                };
                match child.stdin_tx.try_send(StdinControl::Write(bytes)) {
                    Ok(()) => ItemSettlement::Accepted(()),
                    Err(
                        mpsc::error::TrySendError::Full(StdinControl::Write(bytes))
                        | mpsc::error::TrySendError::Closed(StdinControl::Write(bytes)),
                    ) => ItemSettlement::Rejected {
                        item: ProcessPortCommand::WriteFrame { id, bytes },
                        reason: ProcessCommandRejection::StdinUnavailable,
                    },
                    Err(_) => unreachable!("only StdinControl::Write was sent"),
                }
            }
            ProcessPortCommand::GrantReadCredit { id, frames } => {
                let Some(child) = self.children.get(&id) else {
                    return ItemSettlement::Rejected {
                        item: ProcessPortCommand::GrantReadCredit { id, frames },
                        reason: ProcessCommandRejection::UnknownId,
                    };
                };
                add_credit(&child.credit, frames);
                child.credit_notify.notify_one();
                ItemSettlement::Accepted(())
            }
            ProcessPortCommand::CloseStdin { id } => {
                let Some(child) = self.children.get(&id) else {
                    return ItemSettlement::Rejected {
                        item: ProcessPortCommand::CloseStdin { id },
                        reason: ProcessCommandRejection::UnknownId,
                    };
                };
                let _closed_or_full = child.stdin_tx.try_send(StdinControl::Close);
                ItemSettlement::Accepted(())
            }
            ProcessPortCommand::Terminate { id, signal } => {
                let Some(child) = self.children.remove(&id) else {
                    return ItemSettlement::Rejected {
                        item: ProcessPortCommand::Terminate { id, signal },
                        reason: ProcessCommandRejection::UnknownId,
                    };
                };
                child.terminate_tx.send_replace(Some(signal));
                ItemSettlement::Accepted(())
            }
        }
    }
}

fn add_credit(counter: &AtomicU32, delta: NonZeroU32) {
    let mut current = counter.load(Ordering::Acquire);
    loop {
        let next = current.saturating_add(delta.get());
        match counter.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return,
            Err(observed) => current = observed,
        }
    }
}

fn try_consume_credit(counter: &AtomicU32) -> bool {
    let mut current = counter.load(Ordering::Acquire);
    while current > 0 {
        match counter.compare_exchange_weak(
            current,
            current - 1,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => return true,
            Err(observed) => current = observed,
        }
    }
    false
}

async fn acquire_credit(counter: &AtomicU32, notify: &Notify) {
    loop {
        if try_consume_credit(counter) {
            return;
        }
        let notified = notify.notified();
        if try_consume_credit(counter) {
            return;
        }
        notified.await;
    }
}

fn build_command(spec: &ProcessSpawnSpec) -> Command {
    let mut command = match &spec.pre_exec_sandbox {
        Some(sandbox) => {
            let mut cmd = Command::new(&sandbox.wrapper_program);
            cmd.args(&sandbox.wrapper_args);
            cmd.arg(&spec.program);
            cmd.args(&spec.args);
            cmd
        }
        None => {
            let mut cmd = Command::new(&spec.program);
            cmd.args(&spec.args);
            cmd
        }
    };
    command
        .env_clear()
        .current_dir(&spec.working_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    for entry in &spec.cleared_env_overrides {
        command.env(&entry.key, &entry.value);
    }
    #[cfg(unix)]
    {
        // Place the child (and all descendants it spawns) in its own process group
        // so `-pgid` signals terminate the entire process tree cleanly.
        let ProcessGroupPolicy::NewProcessGroupKillOnRetire { .. } = spec.group_termination;
        command.process_group(0);
    }
    command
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

#[cfg(unix)]
fn signal_process_group(pgid: u32, signal: TerminationSignal) {
    let Ok(pgid_i32) = libc::pid_t::try_from(pgid) else {
        return;
    };
    if pgid_i32 <= 0 {
        return;
    }
    let sig = match signal {
        TerminationSignal::Graceful => libc::SIGTERM,
        TerminationSignal::ForceKill => libc::SIGKILL,
    };
    // SAFETY: `pgid_i32 > 0` targets strictly the dedicated process group
    // created via `Command::process_group(0)` (`setpgid(0, 0)`).
    #[allow(unsafe_code, reason = "POSIX kill(-pgid, sig) requires libc::kill")]
    let _rc = unsafe { libc::kill(-pgid_i32, sig) };
}

async fn terminate_and_reap(
    child: &mut Child,
    os_pid: u32,
    signal: TerminationSignal,
    grace_period: Duration,
) -> ProcessExitDisposition {
    #[cfg(unix)]
    {
        match signal {
            TerminationSignal::ForceKill => {
                signal_process_group(os_pid, TerminationSignal::ForceKill);
                let _kill = child.start_kill();
                match child.wait().await {
                    Ok(status) => classify_exit_status(status),
                    Err(_) => ProcessExitDisposition::Signal(libc::SIGKILL),
                }
            }
            TerminationSignal::Graceful => {
                signal_process_group(os_pid, TerminationSignal::Graceful);
                match tokio::time::timeout(grace_period, child.wait()).await {
                    Ok(Ok(status)) => {
                        // Also sweep any lingering grandchildren still in `-pgid`.
                        signal_process_group(os_pid, TerminationSignal::ForceKill);
                        classify_exit_status(status)
                    }
                    Ok(Err(_)) | Err(_) => {
                        signal_process_group(os_pid, TerminationSignal::ForceKill);
                        let _kill = child.start_kill();
                        match child.wait().await {
                            Ok(status) => classify_exit_status(status),
                            Err(_) => ProcessExitDisposition::Signal(libc::SIGKILL),
                        }
                    }
                }
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (os_pid, signal, grace_period);
        let _kill = child.start_kill();
        match child.wait().await {
            Ok(status) => classify_exit_status(status),
            Err(_) => ProcessExitDisposition::Unknown,
        }
    }
}

enum StdoutReadOutcome {
    Frame(Bytes),
    TooLarge(usize),
    Eof,
}

async fn read_next_stdout_frame<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
    framing: FrameCodecKind,
) -> StdoutReadOutcome {
    match framing {
        FrameCodecKind::LineDelimited { max_frame_bytes } => {
            let max = max_frame_bytes.get();
            let mut buf = Vec::new();
            loop {
                let available = match reader.fill_buf().await {
                    Ok(chunk) if chunk.is_empty() => {
                        return if buf.is_empty() {
                            StdoutReadOutcome::Eof
                        } else {
                            if buf.last() == Some(&b'\r') {
                                buf.pop();
                            }
                            StdoutReadOutcome::Frame(Bytes::from(buf))
                        };
                    }
                    Ok(chunk) => chunk,
                    Err(_) => return StdoutReadOutcome::Eof,
                };
                if let Some(newline_pos) = available.iter().position(|&b| b == b'\n') {
                    let take = newline_pos;
                    let observed = buf.len().saturating_add(take);
                    if observed > max {
                        reader.consume(newline_pos + 1);
                        return StdoutReadOutcome::TooLarge(observed);
                    }
                    buf.extend_from_slice(&available[..take]);
                    reader.consume(newline_pos + 1);
                    if buf.last() == Some(&b'\r') {
                        buf.pop();
                    }
                    return StdoutReadOutcome::Frame(Bytes::from(buf));
                }
                let chunk_len = available.len();
                let observed = buf.len().saturating_add(chunk_len);
                if observed > max {
                    reader.consume(chunk_len);
                    // Discard remainder of oversized line up to newline or EOF.
                    let mut total = observed;
                    loop {
                        match reader.fill_buf().await {
                            Ok([]) | Err(_) => return StdoutReadOutcome::TooLarge(total),
                            Ok(rest) => {
                                if let Some(pos) = rest.iter().position(|&b| b == b'\n') {
                                    total = total.saturating_add(pos);
                                    reader.consume(pos + 1);
                                    return StdoutReadOutcome::TooLarge(total);
                                }
                                let len = rest.len();
                                total = total.saturating_add(len);
                                reader.consume(len);
                            }
                        }
                    }
                }
                buf.extend_from_slice(available);
                reader.consume(chunk_len);
            }
        }
        FrameCodecKind::LengthPrefixed { max_frame_bytes } => {
            let mut header = [0u8; 4];
            if reader.read_exact(&mut header).await.is_err() {
                return StdoutReadOutcome::Eof;
            }
            let len = u32::from_be_bytes(header) as usize;
            if len > max_frame_bytes.get() {
                return StdoutReadOutcome::TooLarge(len);
            }
            let mut payload = BytesMut::zeroed(len);
            if reader.read_exact(&mut payload).await.is_err() {
                return StdoutReadOutcome::Eof;
            }
            StdoutReadOutcome::Frame(payload.freeze())
        }
    }
}

async fn write_framed_stdin(
    stdin: &mut tokio::process::ChildStdin,
    framing: FrameCodecKind,
    bytes: Bytes,
) -> std::io::Result<()> {
    match framing {
        FrameCodecKind::LineDelimited { .. } => {
            stdin.write_all(&bytes).await?;
            stdin.write_all(b"\n").await?;
            stdin.flush().await
        }
        FrameCodecKind::LengthPrefixed { .. } => {
            let len = u32::try_from(bytes.len()).map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "length-prefixed frame exceeds u32::MAX",
                )
            })?;
            stdin.write_all(&len.to_be_bytes()).await?;
            stdin.write_all(&bytes).await?;
            stdin.flush().await
        }
    }
}

async fn wait_retire(retire_rx: &mut watch::Receiver<bool>) {
    while !*retire_rx.borrow_and_update() {
        if retire_rx.changed().await.is_err() {
            break;
        }
    }
}

async fn wait_terminate(
    terminate_rx: &mut watch::Receiver<Option<TerminationSignal>>,
) -> TerminationSignal {
    loop {
        if let Some(sig) = *terminate_rx.borrow_and_update() {
            return sig;
        }
        if terminate_rx.changed().await.is_err() {
            return TerminationSignal::Graceful;
        }
    }
}

struct ChildCustodianInputs<Id, Event> {
    id: Id,
    spec: ProcessSpawnSpec,
    stdin_rx: mpsc::Receiver<StdinControl>,
    credit: Arc<AtomicU32>,
    credit_notify: Arc<Notify>,
    terminate_rx: watch::Receiver<Option<TerminationSignal>>,
    retire_rx: watch::Receiver<bool>,
    control: ControlSender<Event>,
}

async fn run_child_custodian<Id, Event, Path>(inputs: ChildCustodianInputs<Id, Event>)
where
    Id: Clone + Send + 'static,
    Event: InjectEvent<ProcessPortEvent<Id>, Path> + Send + 'static,
{
    let ChildCustodianInputs {
        id,
        spec,
        mut stdin_rx,
        credit,
        credit_notify,
        mut terminate_rx,
        mut retire_rx,
        control,
    } = inputs;
    let ProcessGroupPolicy::NewProcessGroupKillOnRetire { grace_period } = spec.group_termination;
    let framing = spec.framing;
    let mut child = match build_command(&spec).spawn() {
        Ok(child) => child,
        Err(error) => {
            let _closed = control.send(Event::inject_at(ProcessPortEvent::SpawnFailed {
                id,
                error: ProcessIoError::from_io(&error),
            }));
            return;
        }
    };
    let os_pid = child.id().unwrap_or(0);
    let _closed = control.send(Event::inject_at(ProcessPortEvent::Spawned {
        id: id.clone(),
        os_pid,
    }));

    let mut stdin = child.stdin.take();
    let mut stdout = child.stdout.take().map(BufReader::new);
    let mut stderr = child.stderr.take();
    let mut stderr_buf = vec![0u8; STDERR_CHUNK_BYTES];
    let mut stdout_eof = stdout.is_none();
    let mut stderr_eof = stderr.is_none();

    let exit_disposition = loop {
        tokio::select! {
            biased;
            () = wait_retire(&mut retire_rx) => {
                drop(stdin.take());
                break terminate_and_reap(&mut child, os_pid, TerminationSignal::Graceful, grace_period).await;
            }
            signal = wait_terminate(&mut terminate_rx) => {
                drop(stdin.take());
                break terminate_and_reap(&mut child, os_pid, signal, grace_period).await;
            }
            status = child.wait(), if stdout_eof && stderr_eof => {
                let disposition = match status {
                    Ok(exit) => classify_exit_status(exit),
                    Err(_) => ProcessExitDisposition::Unknown,
                };
                #[cfg(unix)]
                signal_process_group(os_pid, TerminationSignal::ForceKill);
                break disposition;
            }
            ctrl = stdin_rx.recv(), if stdin.is_some() => {
                match ctrl {
                    Some(StdinControl::Write(bytes)) => {
                        if let Some(writer) = stdin.as_mut()
                            && write_framed_stdin(writer, framing, bytes).await.is_err()
                        {
                            drop(stdin.take());
                        }
                    }
                    Some(StdinControl::Close) | None => {
                        drop(stdin.take());
                    }
                }
            }
            outcome = async {
                acquire_credit(&credit, &credit_notify).await;
                match stdout.as_mut() {
                    Some(reader) => read_next_stdout_frame(reader, framing).await,
                    None => StdoutReadOutcome::Eof,
                }
            }, if !stdout_eof => {
                match outcome {
                    StdoutReadOutcome::Frame(bytes) => {
                        let _closed = control.send(Event::inject_at(ProcessPortEvent::StdoutFrame {
                            id: id.clone(),
                            bytes,
                        }));
                    }
                    StdoutReadOutcome::TooLarge(observed_len) => {
                        let _closed = control.send(Event::inject_at(ProcessPortEvent::FrameTooLarge {
                            id: id.clone(),
                            observed_len,
                        }));
                        stdout_eof = true;
                        stdout = None;
                    }
                    StdoutReadOutcome::Eof => {
                        stdout_eof = true;
                        stdout = None;
                    }
                }
            }
            read_res = async {
                match stderr.as_mut() {
                    Some(reader) => reader.read(&mut stderr_buf).await,
                    None => Ok(0),
                }
            }, if !stderr_eof => {
                match read_res {
                    Ok(0) | Err(_) => {
                        stderr_eof = true;
                        stderr = None;
                    }
                    Ok(n) => {
                        let bytes = Bytes::copy_from_slice(&stderr_buf[..n]);
                        let _closed = control.send(Event::inject_at(ProcessPortEvent::StderrChunk {
                            id: id.clone(),
                            bytes,
                        }));
                    }
                }
            }
        }
    };

    let _closed = control.send(Event::inject_at(ProcessPortEvent::Exited {
        id,
        status: exit_disposition,
    }));
}
