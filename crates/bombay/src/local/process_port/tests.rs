//! Admission refusals and leader custody that no actor event can show.

use core::num::{NonZeroU32, NonZeroUsize};
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;
use std::ffi::OsString;
use std::fs::File;
use std::io;
#[cfg(target_os = "linux")]
use std::io::{Read, Write};
use std::os::fd::{AsRawFd, OwnedFd};
#[cfg(target_os = "linux")]
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
#[cfg(target_os = "linux")]
use std::process::Command;
use std::sync::Arc;
use std::thread;

use behavior::{EventLayer, Here, ItemSettlement, Never};
use bytes::Bytes;
use communication::{Channel, Config, Consumer, ControlSender, channel};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::time::{sleep, timeout};

use super::FramedProcessPort;
#[cfg(target_os = "linux")]
use super::spawn::scrub_listed_descriptors_from;
use super::spawn::{OpenFileIdentity, SpawnedProcess, TargetOccupant};
use crate::local::execution::ActivationTasks;
use crate::local::mailbox::MailboxCapacity;
use crate::ports::process::{
    ChildStderr, FrameCodecKind, InheritedDescriptor, InheritedDescriptors, ParentDeathSignal,
    ProcessCommandRejection, ProcessExitDisposition, ProcessIsolationSession, ProcessPortCommand,
    ProcessPortEvent, ProcessSpawnSpec, TerminationSignal,
};

type PortEvent = EventLayer<ProcessPortEvent<u64>, Never>;

fn shell(script: &str, parent_death: ParentDeathSignal) -> ProcessSpawnSpec {
    ProcessSpawnSpec {
        program: PathBuf::from("/bin/sh"),
        args: vec![OsString::from("-c"), OsString::from(script)],
        working_dir: std::env::temp_dir(),
        cleared_env_overrides: Vec::new(),
        framing: FrameCodecKind::LineDelimited {
            max_frame_bytes: NonZeroUsize::MIN,
        },
        stderr: ChildStderr::Credited,
        group_termination: ProcessIsolationSession::standard(),
        parent_death,
        sandbox_wrapper: None,
        inherited_descriptors: InheritedDescriptors::default(),
    }
}

#[tokio::test]
async fn parent_death_signal_is_admitted_only_where_the_kernel_enforces_it() {
    let Channel {
        control,
        user: _users,
        consumer: _consumer,
    } = channel::<PortEvent, ()>(Config::new(1));
    let mut tasks = ActivationTasks::new();
    let mut port = FramedProcessPort::<u64>::new();
    let spec = shell(":", ParentDeathSignal::SigKillOnHostExit);

    let settlement = port.interpret_command::<PortEvent, Here>(
        ProcessPortCommand::Spawn {
            id: 7,
            spec: spec.clone(),
            initial_read_credit: NonZeroU32::MIN,
            initial_stderr_credit: 0,
        },
        &control,
        &mut tasks,
        MailboxCapacity::new(1).expect("capacity"),
    );

    if cfg!(target_os = "linux") {
        assert!(matches!(settlement, ItemSettlement::Accepted(())));
        assert_eq!(tasks.len(), 1);
    } else {
        let ItemSettlement::Rejected {
            item: ProcessPortCommand::Spawn {
                id, spec: returned, ..
            },
            reason,
        } = settlement
        else {
            panic!("expected a refused spawn");
        };
        assert_eq!(reason, ProcessCommandRejection::IsolationUnsupported);
        assert_eq!(id, 7);
        assert_eq!(returned, spec);
        assert!(tasks.is_empty(), "a refused spawn starts nothing");
    }
}

/// One port with the control lane and tasks its actor would own.
struct PortUnderTest {
    port: FramedProcessPort<u64>,
    tasks: ActivationTasks<PortEvent>,
    control: ControlSender<PortEvent>,
    events: Consumer<PortEvent, ()>,
}

impl PortUnderTest {
    fn new() -> Self {
        let Channel {
            control,
            user: _users,
            consumer: events,
        } = channel(Config::new(1));
        Self {
            port: FramedProcessPort::new(),
            tasks: ActivationTasks::new(),
            control,
            events,
        }
    }

    fn command(
        &mut self,
        command: ProcessPortCommand<u64>,
    ) -> ItemSettlement<ProcessPortCommand<u64>, (), ProcessCommandRejection, Never> {
        self.port.interpret_command::<PortEvent, Here>(
            command,
            &self.control,
            &mut self.tasks,
            MailboxCapacity::new(8).expect("capacity"),
        )
    }

    fn spawn(
        &mut self,
        spec: &ProcessSpawnSpec,
    ) -> ItemSettlement<ProcessPortCommand<u64>, (), ProcessCommandRejection, Never> {
        self.command(ProcessPortCommand::Spawn {
            id: 7,
            spec: spec.clone(),
            initial_read_credit: NonZeroU32::MIN,
            initial_stderr_credit: 0,
        })
    }

    async fn next_event(&mut self) -> ProcessPortEvent<u64> {
        let received = timeout(Duration::from_secs(5), self.events.recv_control()).await;
        let Some(EventLayer::Owned(event)) = received.expect("an event in time") else {
            panic!("expected a port event");
        };
        event
    }
}

fn frame(text: &'static str) -> ProcessPortEvent<u64> {
    ProcessPortEvent::StdoutFrame {
        id: 7,
        bytes: Bytes::from_static(text.as_bytes()),
    }
}

const CLEAN_EXIT: ProcessPortEvent<u64> = ProcessPortEvent::Exited {
    id: 7,
    status: ProcessExitDisposition::Code(0),
};

#[tokio::test]
async fn a_terminating_child_keeps_its_id_until_it_exits() {
    let mut port = PortUnderTest::new();
    let mut spec = shell(
        "trap '' TERM; echo r; while :; do /bin/sleep 0.01; done",
        ParentDeathSignal::Detached,
    );
    spec.group_termination = ProcessIsolationSession::NewSessionKillOnRetire {
        grace_period: Duration::from_millis(400),
    };
    assert!(matches!(port.spawn(&spec), ItemSettlement::Accepted(())));
    assert!(matches!(
        port.next_event().await,
        ProcessPortEvent::Spawned { id: 7, .. }
    ));
    assert_eq!(port.next_event().await, frame("r"));

    let terminating = port.command(ProcessPortCommand::Terminate {
        id: 7,
        signal: TerminationSignal::Graceful,
    });
    assert!(matches!(terminating, ItemSettlement::Accepted(())));
    let written = port.command(ProcessPortCommand::WriteFrame {
        id: 7,
        bytes: Bytes::from_static(b"late"),
    });
    assert!(matches!(
        written,
        ItemSettlement::Rejected {
            reason: ProcessCommandRejection::StdinUnavailable,
            ..
        }
    ));
    for _ in 0..2 {
        assert!(matches!(
            port.spawn(&spec),
            ItemSettlement::Rejected {
                reason: ProcessCommandRejection::DuplicateId,
                ..
            }
        ));
        // Well inside the grace period, with the child still ignoring SIGTERM.
        sleep(Duration::from_millis(50)).await;
    }

    assert_eq!(
        port.next_event().await,
        ProcessPortEvent::Exited {
            id: 7,
            status: ProcessExitDisposition::Signal(libc::SIGKILL),
        }
    );
    assert!(matches!(port.spawn(&spec), ItemSettlement::Accepted(())));
}

/// The child's last bytes can never become a complete frame, so no credit is due for them.
#[tokio::test]
async fn an_exit_is_reported_without_credit_for_an_unfinished_frame() {
    let mut port = PortUnderTest::new();
    let mut spec = shell(r"printf 'one\ntail'", ParentDeathSignal::Detached);
    spec.framing = FrameCodecKind::LineDelimited {
        max_frame_bytes: NonZeroUsize::new(16).expect("16"),
    };
    assert!(matches!(port.spawn(&spec), ItemSettlement::Accepted(())));
    let _spawned = port.next_event().await;
    for expected in [frame("one"), frame("tail"), CLEAN_EXIT] {
        assert_eq!(port.next_event().await, expected);
    }

    spec.args[1] = OsString::from(r"printf '\000\000\000\003one\000\000\000\004ta'");
    spec.framing = FrameCodecKind::LengthPrefixed {
        max_frame_bytes: NonZeroUsize::new(16).expect("16"),
    };
    assert!(matches!(port.spawn(&spec), ItemSettlement::Accepted(())));
    let _spawned = port.next_event().await;
    for expected in [frame("one"), CLEAN_EXIT] {
        assert_eq!(port.next_event().await, expected);
    }
}

#[tokio::test]
async fn a_dead_childs_complete_frames_still_wait_for_credit() {
    let mut port = PortUnderTest::new();
    let mut spec = shell(r"printf 'one\ntwo\nthree\n'", ParentDeathSignal::Detached);
    spec.framing = FrameCodecKind::LineDelimited {
        max_frame_bytes: NonZeroUsize::new(16).expect("16"),
    };
    assert!(matches!(port.spawn(&spec), ItemSettlement::Accepted(())));
    let _spawned = port.next_event().await;
    assert_eq!(port.next_event().await, frame("one"));
    for expected in [frame("two"), frame("three")] {
        // Longer than the silence after which a dead child's output counts as complete.
        let unpaid = timeout(Duration::from_millis(400), port.events.recv_control()).await;
        assert!(unpaid.is_err(), "nothing arrives without credit");
        let granted = port.command(ProcessPortCommand::GrantReadCredit {
            id: 7,
            frames: NonZeroU32::MIN,
        });
        assert!(matches!(granted, ItemSettlement::Accepted(())));
        assert_eq!(port.next_event().await, expected);
    }
    assert_eq!(port.next_event().await, CLEAN_EXIT);
}

/// Writes 4 MiB to stderr with the shell's `printf`: more than an unprivileged pipe can hold
/// (Linux `fs.pipe-max-size` defaults to 1 MiB), and independent of how `head` fills or resizes a pipe.
const FLOOD_STDERR: &str = concat!(
    "s=0123456789abcdef; ",
    "i=0; while [ \"$i\" -lt 12 ]; do s=\"$s$s\"; i=$((i + 1)); done; ",
    "j=0; while [ \"$j\" -lt 64 ]; do printf '%s' \"$s\" >&2 || exit 1; j=$((j + 1)); done",
);

fn spawn_with_stderr_credit(
    port: &mut PortUnderTest,
    spec: &ProcessSpawnSpec,
    initial_stderr_credit: u32,
) {
    let settlement = port.command(ProcessPortCommand::Spawn {
        id: 7,
        spec: spec.clone(),
        initial_read_credit: NonZeroU32::MIN,
        initial_stderr_credit,
    });
    assert!(matches!(settlement, ItemSettlement::Accepted(())));
}

/// Receive exactly `count` chunks, then prove that no further event is due.
async fn expect_stderr_chunks(port: &mut PortUnderTest, count: usize) {
    for _ in 0..count {
        let ProcessPortEvent::StderrChunk { id: 7, bytes } = port.next_event().await else {
            panic!("expected a stderr chunk");
        };
        assert!(!bytes.is_empty() && bytes.len() <= 4_096);
    }
    let unpaid = timeout(Duration::from_millis(400), port.events.recv_control()).await;
    assert!(unpaid.is_err(), "nothing arrives without credit");
}

#[tokio::test]
async fn stderr_chunks_never_exceed_granted_credit() {
    let mut port = PortUnderTest::new();
    let spec = shell(FLOOD_STDERR, ParentDeathSignal::Detached);
    spawn_with_stderr_credit(&mut port, &spec, 4);
    assert!(matches!(
        port.next_event().await,
        ProcessPortEvent::Spawned { id: 7, .. }
    ));
    expect_stderr_chunks(&mut port, 4).await;

    let granted = port.command(ProcessPortCommand::GrantStderrCredit { id: 7, chunks: 2 });
    assert!(matches!(granted, ItemSettlement::Accepted(())));
    expect_stderr_chunks(&mut port, 2).await;
}

#[tokio::test]
async fn stderr_end_is_reported_without_credit() {
    for script in [":", "echo unread >&2"] {
        let mut port = PortUnderTest::new();
        let spec = shell(script, ParentDeathSignal::Detached);
        spawn_with_stderr_credit(&mut port, &spec, 0);
        let _spawned = port.next_event().await;
        assert_eq!(port.next_event().await, CLEAN_EXIT, "{script}");
    }
}

#[tokio::test]
async fn stdout_credit_is_unchanged_by_stderr_credit() {
    for stderr_credit in [0, u32::MAX] {
        let mut port = PortUnderTest::new();
        let mut spec = shell(r"printf 'one\ntwo\n'", ParentDeathSignal::Detached);
        spec.framing = FrameCodecKind::LineDelimited {
            max_frame_bytes: NonZeroUsize::new(16).expect("16"),
        };
        spawn_with_stderr_credit(&mut port, &spec, stderr_credit);
        let _spawned = port.next_event().await;
        assert_eq!(port.next_event().await, frame("one"));
        let unpaid = timeout(Duration::from_millis(400), port.events.recv_control()).await;
        assert!(unpaid.is_err(), "stderr credit buys no stdout frame");
        let granted = port.command(ProcessPortCommand::GrantReadCredit {
            id: 7,
            frames: NonZeroU32::MIN,
        });
        assert!(matches!(granted, ItemSettlement::Accepted(())));
        assert_eq!(port.next_event().await, frame("two"));
        assert_eq!(port.next_event().await, CLEAN_EXIT);
    }
}

#[tokio::test]
async fn discarded_stderr_never_blocks_the_child() {
    let mut credited = PortUnderTest::new();
    let mut spec = shell(FLOOD_STDERR, ParentDeathSignal::Detached);
    spawn_with_stderr_credit(&mut credited, &spec, 0);
    assert!(matches!(
        credited.next_event().await,
        ProcessPortEvent::Spawned { id: 7, .. }
    ));
    let blocked = timeout(Duration::from_millis(400), credited.events.recv_control()).await;
    assert!(
        blocked.is_err(),
        "piped stderr without credit blocks the 4 MiB flood"
    );
    drop(credited);

    let mut port = PortUnderTest::new();
    spec.stderr = ChildStderr::Discarded;
    spawn_with_stderr_credit(&mut port, &spec, 0);
    assert!(matches!(
        port.next_event().await,
        ProcessPortEvent::Spawned { id: 7, .. }
    ));
    assert_eq!(port.next_event().await, CLEAN_EXIT);
}

/// Its only signal may be consumed before the wait starts.
#[tokio::test]
async fn an_exit_whose_signal_was_already_consumed_is_still_seen() {
    let spec = shell(":", ParentDeathSignal::Detached);
    let mut leader = SpawnedProcess::spawn(&spec).expect("spawn shell").leader;
    for _ in 0..2 {
        timeout(Duration::from_secs(5), leader.exited())
            .await
            .expect("the exit stays visible until the leader is reaped");
    }
    assert_eq!(
        leader.kill_group_and_reap().await,
        ProcessExitDisposition::Code(0)
    );
}

#[tokio::test]
async fn dropping_an_unretired_leader_kills_its_grandchild() {
    let spec = shell(
        "/bin/sleep 60 & echo ready; wait",
        ParentDeathSignal::Detached,
    );
    let spawned = SpawnedProcess::spawn(&spec).expect("spawn shell");
    let group = libc::pid_t::try_from(spawned.os_pid).expect("pid");
    let mut line = String::new();
    BufReader::new(spawned.stdout.expect("stdout pipe"))
        .read_line(&mut line)
        .await
        .expect("read stdout");
    assert_eq!(line, "ready\n");

    drop(spawned.leader);

    timeout(Duration::from_secs(5), async {
        // SAFETY: signal 0 only checks whether the group exists.
        while unsafe { libc::kill(-group, 0) } == 0
            || io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
        {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the whole group is gone");
}

/// The exec error pipe must never be mistaken for a free target number.
#[tokio::test]
async fn missing_program_is_reported_while_other_threads_churn_low_descriptors() {
    let (source, _writer) = io::pipe().expect("pipe");
    let source = Arc::new(OwnedFd::from(source));
    let descriptors = (3..67)
        .map(|target| InheritedDescriptor::new(Arc::clone(&source), target))
        .collect::<Result<_, _>>()
        .expect("valid descriptors");
    let spec = ProcessSpawnSpec {
        program: PathBuf::from("/nonexistent/b16"),
        inherited_descriptors: InheritedDescriptors::new(descriptors).expect("contiguous"),
        ..shell("", ParentDeathSignal::Detached)
    };
    let stop = AtomicBool::new(false);
    let churn = |reopen: fn()| {
        while !stop.load(Ordering::Acquire) {
            reopen();
        }
    };

    let outcomes: Vec<_> = thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| churn(|| drop([(); 8].map(|()| File::open("/dev/null")))));
        }
        scope.spawn(|| churn(|| drop([(); 4].map(|()| io::pipe()))));
        let outcomes = (0..200)
            .map(|_| SpawnedProcess::spawn(&spec).err().map(|error| error.kind()))
            .collect();
        stop.store(true, Ordering::Release);
        outcomes
    });

    assert_eq!(outcomes, vec![Some(io::ErrorKind::NotFound); 200]);
}

/// XNU numbers a pipe by its address, and a new pipe can take over a closed one's.
#[test]
fn a_pipe_at_a_target_is_never_mistaken_for_a_later_one() {
    for _ in 0..64 {
        let (target, writer) = io::pipe().expect("pipe");
        let occupant = TargetOccupant::hold(target.as_raw_fd(), 3)
            .expect("hold the pipe")
            .expect("the target is open");
        assert_eq!(
            OpenFileIdentity::of(target.as_raw_fd()).as_ref(),
            Some(&occupant.identity)
        );
        drop((target, writer));

        let later: Vec<_> = (0..32).map(|_| io::pipe().expect("pipe")).collect();
        for (reader, writer) in &later {
            for number in [reader.as_raw_fd(), writer.as_raw_fd()] {
                assert_ne!(
                    OpenFileIdentity::of(number).as_ref(),
                    Some(&occupant.identity)
                );
            }
        }
    }
}

/// Kernels without `close_range(CLOSE_RANGE_CLOEXEC)` take this path in the forked child.
///
/// The scrub runs in a forked child here too: in this process, another test's thread
/// could close a listed descriptor before the scrub marks it.
#[cfg(target_os = "linux")]
#[test]
fn descriptor_listing_marks_every_open_descriptor_close_on_exec() {
    // More entries than one 4096-byte listing buffer holds.
    const INHERITABLE: usize = 300;

    let source = File::open("/dev/null").expect("open");
    let (mut report, reporter) = io::pipe().expect("pipe");
    let scrub_and_report = move || {
        let duplicate = |lowest: libc::c_int| {
            // SAFETY: `fcntl` accepts any descriptor number, and `F_DUPFD` reads one `int`.
            match unsafe { libc::fcntl(source.as_raw_fd(), libc::F_DUPFD, lowest) } {
                -1 => Err(io::Error::last_os_error()),
                number => Ok(number),
            }
        };
        let flags = |number| {
            // SAFETY: `fcntl` accepts any descriptor number, and `F_GETFD` reads no argument.
            u8::try_from(unsafe { libc::fcntl(number, libc::F_GETFD) }).unwrap_or(u8::MAX)
        };
        let mut inheritable = [0; INHERITABLE];
        for number in &mut inheritable {
            *number = duplicate(64)?;
        }
        let lowest_free = duplicate(0)?;
        // SAFETY: nothing owns this duplicate.
        unsafe { libc::close(lowest_free) };

        scrub_listed_descriptors_from(inheritable[1])?;

        let scrubbed = inheritable.map(flags);
        // A listing descriptor left open would occupy the lowest free number.
        let listing_left_open = duplicate(0)? != lowest_free;
        (&reporter).write_all(&[u8::from(listing_left_open)])?;
        (&reporter).write_all(&scrubbed)
    };
    let mut child = Command::new("/bin/sh");
    child
        .args(["-c", ":"])
        .env("LLVM_PROFILE_FILE", "/dev/null");
    // SAFETY: the closure neither allocates, locks nor panics.
    unsafe { child.pre_exec(scrub_and_report) };
    // A child killed before `exec` reports no spawn error and may leave the pipe empty.
    let status = child.status().expect("scrub in the forked child");
    assert!(status.success(), "the forked child failed: {status}");

    let mut received = [0; INHERITABLE + 1];
    report.read_exact(&mut received).expect("report");
    let [listing_left_open, below, from_first @ ..] = received;
    assert_eq!(listing_left_open, 0, "the listing descriptor is closed");
    assert_eq!(below, 0, "a descriptor below the range stays");
    assert!(
        from_first
            .iter()
            .all(|flags| libc::c_int::from(*flags) == libc::FD_CLOEXEC)
    );
}
