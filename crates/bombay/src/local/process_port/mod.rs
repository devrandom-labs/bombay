//! Layer 2b Erlang-Port-style OS child process group custodian (`FramedProcessPort`, Gap B7).
//!
//! Runs every child inside the owning actor's `ActivationTasks` (zero raw
//! `tokio::spawn`, zero `Box<dyn>`, zero `Mutex`). On `D-RETIRE-1` retirement —
//! including when the owning actor panics in its pure fold — dropping
//! `FramedProcessPort` latches `retire_tx`, sending `SIGTERM` -> `grace_period`
//! -> `SIGKILL` to the entire OS process group (`-pgid`) and reaping the leader
//! BEFORE `ActivationTasks::receive_settlement` reports `RetirementAssessment::Established`.

mod codec;
mod spawn;
#[cfg(all(test, unix))]
mod tests;

use core::hash::Hash;
use core::num::NonZeroU32;
use core::ops::ControlFlow;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;
use std::collections::HashMap;
use std::sync::Arc;

use behavior::{InjectEvent, ItemSettlement};
use bytes::Bytes;
use communication::ControlSender;
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{ChildStderr as StderrPipe, ChildStdin, ChildStdout};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::time::timeout;
use tokio_util::codec::{Decoder, FramedRead, FramedWrite};

use crate::capabilities::interpreters::InterpreterFactory;
use crate::local::execution::ActivationTasks;
use crate::local::mailbox::MailboxCapacity;
use crate::ports::process::{
    ParentDeathSignal, ProcessCommandRejection, ProcessIoError, ProcessPortCommand,
    ProcessPortEvent, ProcessSpawnSpec, TerminationSignal,
};

use codec::{FrameDecodeError, ProcessFrameCodec};
use spawn::SpawnedProcess;

const STDIN_QUEUE_CAPACITY: usize = 64;
const STDERR_CHUNK_BYTES: usize = 4_096;
/// Silence on a pipe after which a dead group's output counts as complete. Only a
/// descendant that left the group can still hold the pipe open by then.
const EXITED_OUTPUT_SILENCE: Duration = Duration::from_millis(250);

struct ChildControlHandle {
    /// Dropped by `CloseStdin`: the custodian then drains the queue and sends EOF.
    stdin_tx: Option<mpsc::Sender<Bytes>>,
    credit: Arc<Semaphore>,
    stderr_credit: Arc<Semaphore>,
    terminate_tx: watch::Sender<Option<TerminationSignal>>,
    finished: Arc<AtomicBool>,
}

impl ChildControlHandle {
    fn is_finished(&self) -> bool {
        self.finished.load(Ordering::Acquire)
    }
}

/// The parts of one [`ProcessPortCommand::Spawn`], kept whole so a refusal returns them.
struct SpawnRequest<Id> {
    id: Id,
    spec: ProcessSpawnSpec,
    initial_read_credit: NonZeroU32,
    initial_stderr_credit: u32,
}

impl<Id> SpawnRequest<Id> {
    fn into_command(self) -> ProcessPortCommand<Id> {
        ProcessPortCommand::Spawn {
            id: self.id,
            spec: self.spec,
            initial_read_credit: self.initial_read_credit,
            initial_stderr_credit: self.initial_stderr_credit,
        }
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
                initial_stderr_credit,
            } => self.spawn_child::<Event, Path>(
                SpawnRequest {
                    id,
                    spec,
                    initial_read_credit,
                    initial_stderr_credit,
                },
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
                let refused = match &child.stdin_tx {
                    Some(stdin_tx) => stdin_tx.try_send(bytes).err().map(|error| match error {
                        mpsc::error::TrySendError::Full(bytes)
                        | mpsc::error::TrySendError::Closed(bytes) => bytes,
                    }),
                    None => Some(bytes),
                };
                match refused {
                    None => ItemSettlement::Accepted(()),
                    Some(bytes) => ItemSettlement::Rejected {
                        item: ProcessPortCommand::WriteFrame { id, bytes },
                        reason: ProcessCommandRejection::StdinUnavailable,
                    },
                }
            }
            ProcessPortCommand::GrantReadCredit { id, frames } => {
                let Some(child) = self.children.get(&id) else {
                    return ItemSettlement::Rejected {
                        item: ProcessPortCommand::GrantReadCredit { id, frames },
                        reason: ProcessCommandRejection::UnknownId,
                    };
                };
                grant_credit(&child.credit, frames.get());
                ItemSettlement::Accepted(())
            }
            ProcessPortCommand::GrantStderrCredit { id, chunks } => {
                let Some(child) = self.children.get(&id) else {
                    return ItemSettlement::Rejected {
                        item: ProcessPortCommand::GrantStderrCredit { id, chunks },
                        reason: ProcessCommandRejection::UnknownId,
                    };
                };
                grant_credit(&child.stderr_credit, chunks);
                ItemSettlement::Accepted(())
            }
            ProcessPortCommand::CloseStdin { id } => {
                let Some(child) = self.children.get_mut(&id) else {
                    return ItemSettlement::Rejected {
                        item: ProcessPortCommand::CloseStdin { id },
                        reason: ProcessCommandRejection::UnknownId,
                    };
                };
                child.stdin_tx = None;
                ItemSettlement::Accepted(())
            }
            ProcessPortCommand::Terminate { id, signal } => {
                let Some(child) = self.children.get_mut(&id) else {
                    return ItemSettlement::Rejected {
                        item: ProcessPortCommand::Terminate { id, signal },
                        reason: ProcessCommandRejection::UnknownId,
                    };
                };
                // The entry stays until the child is reaped, so its ID names one child.
                child.stdin_tx = None;
                child.terminate_tx.send_replace(Some(signal));
                ItemSettlement::Accepted(())
            }
        }
    }

    fn spawn_child<Event, Path>(
        &mut self,
        request: SpawnRequest<Id>,
        control: &ControlSender<Event>,
        tasks: &mut ActivationTasks<Event>,
        mailbox_capacity: MailboxCapacity,
    ) -> ItemSettlement<ProcessPortCommand<Id>, (), ProcessCommandRejection, behavior::Never>
    where
        Event: InjectEvent<ProcessPortEvent<Id>, Path> + Send + 'static,
    {
        let refusal = if self.children.contains_key(&request.id) {
            Some(ProcessCommandRejection::DuplicateId)
        } else if cfg!(not(target_os = "linux"))
            && request.spec.parent_death == ParentDeathSignal::SigKillOnHostExit
        {
            Some(ProcessCommandRejection::IsolationUnsupported)
        } else if tasks.len() >= mailbox_capacity.get() {
            Some(ProcessCommandRejection::CapacityFull)
        } else {
            None
        };
        if let Some(reason) = refusal {
            return ItemSettlement::Rejected {
                item: request.into_command(),
                reason,
            };
        }
        let SpawnRequest {
            id,
            spec,
            initial_read_credit,
            initial_stderr_credit,
        } = request;
        let (stdin_tx, stdin_rx) = mpsc::channel(STDIN_QUEUE_CAPACITY);
        let credit = Arc::new(Semaphore::new(0));
        grant_credit(&credit, initial_read_credit.get());
        let stderr_credit = Arc::new(Semaphore::new(0));
        grant_credit(&stderr_credit, initial_stderr_credit);
        let (terminate_tx, terminate_rx) = watch::channel(None);
        let finished = Arc::new(AtomicBool::new(false));
        let retire_rx = self.retire_tx.subscribe();
        self.children.insert(
            id.clone(),
            ChildControlHandle {
                stdin_tx: Some(stdin_tx),
                credit: Arc::clone(&credit),
                stderr_credit: Arc::clone(&stderr_credit),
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
                stderr_credit,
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

/// Add credit up to the semaphore's limit, leaving room for one permit in flight.
fn grant_credit(credit: &Semaphore, items: u32) {
    let room = (Semaphore::MAX_PERMITS - 1).saturating_sub(credit.available_permits());
    credit.add_permits(room.min(items as usize));
}

enum StdoutReadOutcome {
    Frame(Bytes),
    TooLarge(usize),
    Eof,
}

impl From<Result<Option<Bytes>, FrameDecodeError>> for StdoutReadOutcome {
    fn from(decoded: Result<Option<Bytes>, FrameDecodeError>) -> Self {
        match decoded {
            Ok(Some(bytes)) => Self::Frame(bytes),
            Err(FrameDecodeError::TooLarge(observed_len)) => Self::TooLarge(observed_len),
            Err(FrameDecodeError::Io) | Ok(None) => Self::Eof,
        }
    }
}

enum StderrReadOutcome {
    Chunk(Bytes),
    Eof,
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

/// Wait until the port retires or the actor terminates this child.
async fn stop_requested(
    retire_rx: &mut watch::Receiver<bool>,
    terminate_rx: &mut watch::Receiver<Option<TerminationSignal>>,
) -> TerminationSignal {
    tokio::select! {
        biased;
        () = wait_retire(retire_rx) => TerminationSignal::Graceful,
        signal = wait_terminate(terminate_rx) => signal,
    }
}

type FramedStdin = FramedWrite<ChildStdin, ProcessFrameCodec>;
type BufferedStderr = BufReader<StderrPipe>;
type FramedStdout = FramedRead<BufReader<ChildStdout>, ProcessFrameCodec>;

struct ChildCustodianInputs<Id, Event> {
    id: Id,
    spec: ProcessSpawnSpec,
    stdin_rx: mpsc::Receiver<Bytes>,
    credit: Arc<Semaphore>,
    stderr_credit: Arc<Semaphore>,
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
        stderr_credit,
        mut terminate_rx,
        mut retire_rx,
        control,
        finished,
    } = inputs;
    let grace_period = spec.group_termination.grace_period();
    let codec = ProcessFrameCodec::new(spec.framing);
    let spawned = SpawnedProcess::spawn(&spec);
    // The child has its own copies; a parent copy would hold back EOF on inherited pipes.
    drop(spec);
    let SpawnedProcess {
        mut leader,
        os_pid,
        stdin,
        stdout,
        stderr,
    } = match spawned {
        Ok(spawned) => spawned,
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
    let _closed = control.send(Event::inject_at(ProcessPortEvent::Spawned {
        id: id.clone(),
        os_pid,
    }));

    let mut stdin = stdin.map(|writer| FramedWrite::new(writer, codec));
    let mut stdout = stdout.map(|reader| FramedRead::new(BufReader::new(reader), codec));
    let mut stderr = stderr.map(|reader| BufReader::with_capacity(STDERR_CHUNK_BYTES, reader));
    let mut exited = None;
    // Set once the leader is dead.
    let mut silence = None;

    let status = loop {
        if let Some(status) = exited
            && stdout.is_none()
            && stderr.is_none()
        {
            break status;
        }
        tokio::select! {
            biased;
            signal = stop_requested(&mut retire_rx, &mut terminate_rx) => {
                drop(stdin.take());
                break match exited {
                    Some(status) => status,
                    None => leader.terminate(signal, grace_period).await,
                };
            }
            () = leader.exited(), if exited.is_none() => {
                drop(stdin.take());
                exited = Some(leader.kill_group_and_reap().await);
                silence = Some(EXITED_OUTPUT_SILENCE);
            }
            progress = pump_stdin(&mut stdin_rx, &mut stdin), if stdin.is_some() => {
                if progress.is_break() {
                    drop(stdin.take());
                }
            }
            outcome = read_stdout(&credit, &mut stdout, silence), if stdout.is_some() => {
                apply_stdout_outcome(&id, &control, outcome, &mut stdout);
            }
            outcome = read_stderr(&stderr_credit, &mut stderr, silence), if stderr.is_some() => {
                apply_stderr_outcome(&id, &control, outcome, &mut stderr);
            }
        }
    };

    // Release finished state before emitting Exited so immediate ID reuse succeeds.
    finished.store(true, Ordering::Release);
    let _closed = control.send(Event::inject_at(ProcessPortEvent::Exited { id, status }));
}

/// Move one queued frame toward the child; breaks when `stdin` must close.
///
/// Cancel safe: an unfinished frame stays in the writer's buffer for the next call,
/// so a child that stops reading blocks neither its output nor its termination.
async fn pump_stdin(
    stdin_rx: &mut mpsc::Receiver<Bytes>,
    stdin: &mut Option<FramedStdin>,
) -> ControlFlow<()> {
    let Some(writer) = stdin.as_mut() else {
        return ControlFlow::Break(());
    };
    if writer.write_buffer().is_empty() {
        let Some(bytes) = stdin_rx.recv().await else {
            return ControlFlow::Break(());
        };
        // An empty buffer accepts the frame without waiting.
        if writer.feed(bytes).await.is_err() {
            return ControlFlow::Break(());
        }
    }
    match SinkExt::<Bytes>::flush(writer).await {
        Ok(()) => ControlFlow::Continue(()),
        Err(_broken_pipe) => ControlFlow::Break(()),
    }
}

/// Read the next frame, under the rules for a running or for a dead child.
async fn read_stdout(
    credit: &Semaphore,
    stdout: &mut Option<FramedStdout>,
    silence: Option<Duration>,
) -> StdoutReadOutcome {
    match (stdout, silence) {
        (None, _) => StdoutReadOutcome::Eof,
        (Some(reader), None) => read_credited_stdout(credit, reader).await,
        (Some(reader), Some(silence)) => read_remaining_stdout(credit, reader, silence).await,
    }
}

/// Read one frame of a running child under one credit.
///
/// Cancel safe: the credit is spent only with a decoded frame.
async fn read_credited_stdout(credit: &Semaphore, reader: &mut FramedStdout) -> StdoutReadOutcome {
    // Detect clean pipe EOF even when `credit == 0` so an exited child
    // delivers `Exited` immediately without requiring spare read credit (`M4`).
    if reader.read_buffer().is_empty() {
        match reader.get_mut().fill_buf().await {
            Ok([]) | Err(_) => return StdoutReadOutcome::Eof,
            Ok(_buffered) => {}
        }
    }
    let Ok(permit) = credit.acquire().await else {
        return StdoutReadOutcome::Eof;
    };
    let outcome = StdoutReadOutcome::from(reader.next().await.transpose());
    if matches!(outcome, StdoutReadOutcome::Frame(_)) {
        permit.forget();
    }
    outcome
}

/// Read one frame that a dead child left behind, giving up after `silence`
/// without pipe progress.
///
/// A complete frame still waits for a credit. The unfinished rest does not: the
/// child can no longer complete it, so waiting would only hold back `Exited`.
///
/// Cancel safe: a decoded frame leaves the buffer only with its credit.
async fn read_remaining_stdout(
    credit: &Semaphore,
    reader: &mut FramedStdout,
    silence: Duration,
) -> StdoutReadOutcome {
    loop {
        let mut codec = *reader.decoder();
        let mut rest = reader.read_buffer().clone();
        let decoded = codec.decode(&mut rest);
        if matches!(decoded, Ok(Some(_))) {
            let Ok(permit) = credit.acquire().await else {
                return StdoutReadOutcome::Eof;
            };
            permit.forget();
        }
        *reader.decoder_mut() = codec;
        *reader.read_buffer_mut() = rest;
        if !matches!(decoded, Ok(None)) {
            return decoded.into();
        }
        let chunk = match timeout(silence, reader.get_mut().fill_buf()).await {
            Ok(Ok(chunk)) => Bytes::copy_from_slice(chunk),
            Ok(Err(_)) | Err(_) => Bytes::new(),
        };
        if chunk.is_empty() {
            let mut tail = reader.read_buffer_mut().split();
            return reader.decoder_mut().decode_eof(&mut tail).into();
        }
        reader.get_mut().consume(chunk.len());
        reader.read_buffer_mut().extend_from_slice(&chunk);
    }
}

fn apply_stdout_outcome<Id, Event, Path>(
    id: &Id,
    control: &ControlSender<Event>,
    outcome: StdoutReadOutcome,
    stdout: &mut Option<FramedStdout>,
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
            *stdout = None;
        }
        StdoutReadOutcome::Eof => *stdout = None,
    }
}

/// Read the next chunk, under the rules for a running or for a dead child.
///
/// A dead child's pipe that yields nothing within `silence`, for want of bytes
/// or of credit, counts as ended: `Exited` never waits for stderr credit.
async fn read_stderr(
    credit: &Semaphore,
    stderr: &mut Option<BufferedStderr>,
    silence: Option<Duration>,
) -> StderrReadOutcome {
    match (stderr, silence) {
        (None, _) => StderrReadOutcome::Eof,
        (Some(reader), None) => read_credited_stderr(credit, reader).await,
        (Some(reader), Some(silence)) => timeout(silence, read_credited_stderr(credit, reader))
            .await
            .unwrap_or(StderrReadOutcome::Eof),
    }
}

/// Read one chunk under one credit. The end of the pipe costs none.
///
/// Cancel safe: read bytes stay in `reader` until their credit is spent, and
/// nothing waits after that.
async fn read_credited_stderr(
    credit: &Semaphore,
    reader: &mut BufferedStderr,
) -> StderrReadOutcome {
    match reader.fill_buf().await {
        Ok([]) | Err(_) => return StderrReadOutcome::Eof,
        Ok(_buffered) => {}
    }
    let Ok(permit) = credit.acquire().await else {
        return StderrReadOutcome::Eof;
    };
    permit.forget();
    let chunk = Bytes::copy_from_slice(reader.buffer());
    reader.consume(chunk.len());
    StderrReadOutcome::Chunk(chunk)
}

fn apply_stderr_outcome<Id, Event, Path>(
    id: &Id,
    control: &ControlSender<Event>,
    outcome: StderrReadOutcome,
    stderr: &mut Option<BufferedStderr>,
) where
    Id: Clone + Send + 'static,
    Event: InjectEvent<ProcessPortEvent<Id>, Path> + Send + 'static,
{
    match outcome {
        StderrReadOutcome::Chunk(bytes) => {
            let _closed = control.send(Event::inject_at(ProcessPortEvent::StderrChunk {
                id: id.clone(),
                bytes,
            }));
        }
        StderrReadOutcome::Eof => *stderr = None,
    }
}
