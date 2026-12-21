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
use core::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use core::time::Duration;
use std::collections::HashMap;
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
use std::process::{ExitStatus, Stdio};
use std::sync::Arc;

use behavior::{InjectEvent, ItemSettlement};
use bytes::{BufMut, Bytes, BytesMut};
use communication::ControlSender;
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::{Notify, mpsc, watch};
use tokio_util::codec::{Decoder, Encoder, FramedRead, FramedWrite};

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
    finished: Arc<AtomicBool>,
}

impl ChildControlHandle {
    fn is_finished(&self) -> bool {
        self.finished.load(Ordering::Acquire)
    }
}

struct ChildFinishGuard(Arc<AtomicBool>);

impl Drop for ChildFinishGuard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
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
        self.children.retain(|_, handle| !handle.is_finished());
        match command {
            ProcessPortCommand::Spawn {
                id,
                spec,
                initial_read_credit,
            } => self.spawn_child::<Event, Path>(
                id,
                spec,
                initial_read_credit,
                control,
                tasks,
                mailbox_capacity,
            ),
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

    fn spawn_child<Event, Path>(
        &mut self,
        id: Id,
        spec: ProcessSpawnSpec,
        initial_read_credit: NonZeroU32,
        control: &ControlSender<Event>,
        tasks: &mut ActivationTasks<Event>,
        mailbox_capacity: MailboxCapacity,
    ) -> ItemSettlement<ProcessPortCommand<Id>, (), ProcessCommandRejection, behavior::Never>
    where
        Event: InjectEvent<ProcessPortEvent<Id>, Path> + Send + 'static,
    {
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
        let finished = Arc::new(AtomicBool::new(false));
        let retire_rx = self.retire_tx.subscribe();
        self.children.insert(
            id.clone(),
            ChildControlHandle {
                stdin_tx,
                credit: Arc::clone(&credit),
                credit_notify: Arc::clone(&credit_notify),
                terminate_tx,
                finished: Arc::clone(&finished),
            },
        );
        let control = control.clone();
        let finished_for_task = Arc::clone(&finished);
        tasks.spawn(async move {
            let _finish_guard = ChildFinishGuard(Arc::clone(&finished_for_task));
            run_child_custodian::<Id, Event, Path>(ChildCustodianInputs {
                id,
                spec,
                stdin_rx,
                credit,
                credit_notify,
                terminate_rx,
                retire_rx,
                control,
                finished: finished_for_task,
            })
            .await;
            Ok(())
        });
        ItemSettlement::Accepted(())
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
    let mut command = if let Some(sandbox) = &spec.pre_exec_sandbox {
        let mut cmd = Command::new(&sandbox.wrapper_program);
        cmd.args(&sandbox.wrapper_args);
        cmd.arg(&spec.program);
        cmd.args(&spec.args);
        cmd
    } else {
        let mut cmd = Command::new(&spec.program);
        cmd.args(&spec.args);
        cmd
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
                if let Ok(Ok(status)) = tokio::time::timeout(grace_period, child.wait()).await {
                    // Also sweep any lingering grandchildren still in `-pgid`.
                    signal_process_group(os_pid, TerminationSignal::ForceKill);
                    classify_exit_status(status)
                } else {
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

enum FrameDecodeError {
    TooLarge(usize),
    Io,
}

impl From<std::io::Error> for FrameDecodeError {
    fn from(_error: std::io::Error) -> Self {
        Self::Io
    }
}

#[derive(Clone, Copy)]
struct ProcessFrameCodec {
    framing: FrameCodecKind,
    discarding_line: Option<usize>,
}

impl ProcessFrameCodec {
    const fn new(framing: FrameCodecKind) -> Self {
        Self {
            framing,
            discarding_line: None,
        }
    }
}

impl Decoder for ProcessFrameCodec {
    type Item = Bytes;
    type Error = FrameDecodeError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        match self.framing {
            FrameCodecKind::LineDelimited { max_frame_bytes } => {
                let max = max_frame_bytes.get();
                if let Some(discarded) = self.discarding_line {
                    if let Some(pos) = src.iter().position(|&b| b == b'\n') {
                        let total = discarded.saturating_add(pos);
                        let _dropped = src.split_to(pos + 1);
                        self.discarding_line = None;
                        return Err(FrameDecodeError::TooLarge(total));
                    }
                    let total = discarded.saturating_add(src.len());
                    src.clear();
                    self.discarding_line = Some(total);
                    return Ok(None);
                }
                if let Some(pos) = src.iter().position(|&b| b == b'\n') {
                    let mut line = src.split_to(pos + 1);
                    line.truncate(pos);
                    if line.len() > max {
                        return Err(FrameDecodeError::TooLarge(line.len()));
                    }
                    if line.last() == Some(&b'\r') {
                        line.truncate(line.len() - 1);
                    }
                    return Ok(Some(line.freeze()));
                }
                if src.len() > max {
                    let seen = src.len();
                    src.clear();
                    self.discarding_line = Some(seen);
                }
                Ok(None)
            }
            FrameCodecKind::LengthPrefixed { max_frame_bytes } => {
                if src.len() < 4 {
                    return Ok(None);
                }
                let len = u32::from_be_bytes([src[0], src[1], src[2], src[3]]) as usize;
                if len > max_frame_bytes.get() {
                    src.clear();
                    return Err(FrameDecodeError::TooLarge(len));
                }
                if src.len() < 4 + len {
                    src.reserve(4 + len - src.len());
                    return Ok(None);
                }
                let _header = src.split_to(4);
                Ok(Some(src.split_to(len).freeze()))
            }
        }
    }

    fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if let Some(discarded) = self.discarding_line.take() {
            let total = discarded.saturating_add(buf.len());
            buf.clear();
            return Err(FrameDecodeError::TooLarge(total));
        }
        if let Some(frame) = self.decode(buf)? {
            return Ok(Some(frame));
        }
        match self.framing {
            FrameCodecKind::LineDelimited { max_frame_bytes } if !buf.is_empty() => {
                let mut tail = buf.split();
                if tail.len() > max_frame_bytes.get() {
                    return Err(FrameDecodeError::TooLarge(tail.len()));
                }
                if tail.last() == Some(&b'\r') {
                    tail.truncate(tail.len() - 1);
                }
                Ok(Some(tail.freeze()))
            }
            FrameCodecKind::LineDelimited { .. } | FrameCodecKind::LengthPrefixed { .. } => {
                buf.clear();
                Ok(None)
            }
        }
    }
}

impl Encoder<Bytes> for ProcessFrameCodec {
    type Error = std::io::Error;

    fn encode(&mut self, item: Bytes, dst: &mut BytesMut) -> Result<(), Self::Error> {
        match self.framing {
            FrameCodecKind::LineDelimited { .. } => {
                dst.reserve(item.len().saturating_add(1));
                dst.put(item);
                dst.put_u8(b'\n');
                Ok(())
            }
            FrameCodecKind::LengthPrefixed { .. } => {
                let Ok(len) = u32::try_from(item.len()) else {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "length-prefixed frame exceeds u32::MAX",
                    ));
                };
                dst.reserve(item.len().saturating_add(4));
                dst.put_u32(len);
                dst.put(item);
                Ok(())
            }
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
        let value = *terminate_rx.borrow_and_update();
        if let Some(sig) = value {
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
    finished: Arc<AtomicBool>,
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
        finished,
    } = inputs;
    let ProcessGroupPolicy::NewProcessGroupKillOnRetire { grace_period } = spec.group_termination;
    let framing = spec.framing;
    let mut child = match build_command(&spec).spawn() {
        Ok(child) => child,
        Err(error) => {
            // Release finished state before emitting SpawnFailed so immediate ID reuse succeeds.
            finished.store(true, Ordering::Release);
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

    let mut stdin = child
        .stdin
        .take()
        .map(|writer| FramedWrite::new(writer, ProcessFrameCodec::new(framing)));
    let mut stdout = child
        .stdout
        .take()
        .map(|reader| FramedRead::new(BufReader::new(reader), ProcessFrameCodec::new(framing)));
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
                let disposition = status.map_or(ProcessExitDisposition::Unknown, classify_exit_status);
                #[cfg(unix)]
                signal_process_group(os_pid, TerminationSignal::ForceKill);
                break disposition;
            }
            ctrl = stdin_rx.recv(), if stdin.is_some() => {
                apply_stdin_control(&mut stdin, ctrl).await;
            }
            outcome = read_credited_stdout(&credit, &credit_notify, &mut stdout), if !stdout_eof => {
                apply_stdout_outcome(&id, &control, outcome, &mut stdout_eof, &mut stdout);
            }
            read_res = read_stderr_chunk(&mut stderr, &mut stderr_buf), if !stderr_eof => {
                apply_stderr_read(&id, &control, &stderr_buf, &read_res, &mut stderr_eof, &mut stderr);
            }
        }
    };

    // Release finished state before emitting Exited so immediate ID reuse succeeds.
    finished.store(true, Ordering::Release);
    let _closed = control.send(Event::inject_at(ProcessPortEvent::Exited {
        id,
        status: exit_disposition,
    }));
}

async fn apply_stdin_control(
    stdin: &mut Option<FramedWrite<ChildStdin, ProcessFrameCodec>>,
    ctrl: Option<StdinControl>,
) {
    match ctrl {
        Some(StdinControl::Write(bytes)) => {
            if let Some(writer) = stdin.as_mut()
                && writer.send(bytes).await.is_err()
            {
                drop(stdin.take());
            }
        }
        Some(StdinControl::Close) | None => drop(stdin.take()),
    }
}

async fn read_credited_stdout(
    credit: &AtomicU32,
    credit_notify: &Notify,
    stdout: &mut Option<FramedRead<BufReader<ChildStdout>, ProcessFrameCodec>>,
) -> StdoutReadOutcome {
    let Some(reader) = stdout.as_mut() else {
        return StdoutReadOutcome::Eof;
    };
    // Detect clean pipe EOF even when `credit == 0` so an exited child reaps
    // and delivers `Exited` immediately without requiring spare read credit (`M4`).
    if reader.read_buffer().is_empty() {
        match reader.get_mut().fill_buf().await {
            Ok([]) | Err(_) => return StdoutReadOutcome::Eof,
            Ok(_buffered) => {}
        }
    }
    acquire_credit(credit, credit_notify).await;
    let Some(reader) = stdout.as_mut() else {
        return StdoutReadOutcome::Eof;
    };
    match reader.next().await {
        Some(Ok(bytes)) => StdoutReadOutcome::Frame(bytes),
        Some(Err(FrameDecodeError::TooLarge(observed_len))) => {
            StdoutReadOutcome::TooLarge(observed_len)
        }
        Some(Err(FrameDecodeError::Io)) | None => StdoutReadOutcome::Eof,
    }
}

fn apply_stdout_outcome<Id, Event, Path>(
    id: &Id,
    control: &ControlSender<Event>,
    outcome: StdoutReadOutcome,
    stdout_eof: &mut bool,
    stdout: &mut Option<FramedRead<BufReader<ChildStdout>, ProcessFrameCodec>>,
) where
    Id: Clone + Send + 'static,
    Event: InjectEvent<ProcessPortEvent<Id>, Path> + Send + 'static,
{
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
            *stdout_eof = true;
            *stdout = None;
        }
        StdoutReadOutcome::Eof => {
            *stdout_eof = true;
            *stdout = None;
        }
    }
}

async fn read_stderr_chunk(
    stderr: &mut Option<tokio::process::ChildStderr>,
    buf: &mut [u8],
) -> std::io::Result<usize> {
    match stderr.as_mut() {
        Some(reader) => reader.read(buf).await,
        None => Ok(0),
    }
}

fn apply_stderr_read<Id, Event, Path>(
    id: &Id,
    control: &ControlSender<Event>,
    stderr_buf: &[u8],
    read_res: &std::io::Result<usize>,
    stderr_eof: &mut bool,
    stderr: &mut Option<tokio::process::ChildStderr>,
) where
    Id: Clone + Send + 'static,
    Event: InjectEvent<ProcessPortEvent<Id>, Path> + Send + 'static,
{
    match read_res {
        Ok(0) | Err(_) => {
            *stderr_eof = true;
            *stderr = None;
        }
        Ok(n) => {
            let bytes = Bytes::copy_from_slice(&stderr_buf[..*n]);
            let _closed = control.send(Event::inject_at(ProcessPortEvent::StderrChunk {
                id: id.clone(),
                bytes,
            }));
        }
    }
}
