//! Integration and defect-inversion tests for Wave 2A:
//! - `B7`: `FramedProcessPort` (credit-paced framing, `env_clear()`, length-prefixed overflow
//!   protection, and OS `-pgid` grandchild kill-on-panic `D-RETIRE-1` custody).
//! - `B16`: child isolation (own session, descriptor inheritance and scrubbing, parent-death
//!   signal) and exit custody that no pipe holder or full `stdin` queue can stall.
//! - `B9`: `LocalIpcServer` / `App::serve_local_ipc` (`0600` Unix Domain Socket + unlink on
//!   shutdown, compatible with `App::identity(..)`).
//! - `B17`: hardened local IPC (private parent directory, path bounds, inode-matched cleanup,
//!   peer credentials, connection cap, and first-request deadline).
//! - `B13`: `App::serve_client_ingress` (outbound-only `NetworkLayout::Client` HTTP ingress
//!   draining before mesh/actor shutdown + runtime layout refusal on `Peer`).

mod application_support;
#[cfg(all(feature = "axum", feature = "remote"))]
mod network_support;

use core::num::{NonZeroU32, NonZeroUsize};
use core::time::Duration;
use std::ffi::OsString;
#[cfg(unix)]
use std::io::{BufRead, Read, Write};
#[cfg(unix)]
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
#[cfg(unix)]
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
#[cfg(unix)]
use std::sync::Arc;

use application_support::within;
use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EventLayer, InterpreterRequests,
    MessageProtocol, Never, NoBirths, User,
};
use bombay::ports::process::{
    ChildStderr, EnvOverride, FrameCodecKind, InheritedDescriptor, InheritedDescriptors,
    InvalidDescriptorError, ParentDeathSignal, ProcessExitDisposition, ProcessIsolationSession,
    ProcessPortCommand, ProcessPortEvent, ProcessSpawnSpec, TerminationSignal,
};
use bombay::prelude::*;
use tokio::sync::mpsc;

// =============================================================================
// B7 Test Actor Hosting FramedProcessPort
// =============================================================================

enum PortActorCommand {
    Spawn {
        id: u64,
        spec: ProcessSpawnSpec,
        credit: NonZeroU32,
    },
    Write {
        id: u64,
        bytes: Bytes,
    },
    GrantCredit {
        id: u64,
        frames: NonZeroU32,
    },
    CloseStdin {
        id: u64,
    },
    Terminate {
        id: u64,
        signal: TerminationSignal,
    },
    PanicNow,
}

struct ProcessHarnessActor {
    observed: mpsc::Sender<ProcessPortEvent<u64>>,
}

impl BehaviorBase for ProcessHarnessActor {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for ProcessHarnessActor {
    type Protocol = MessageProtocol<MailAddr, PortActorCommand>;
    type Event = EventLayer<ProcessPortEvent<u64>, User<MailAddr, PortActorCommand>>;
    type Sends = InterpreterRequests<ProcessPortCommand<u64>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Owned(port_event) => {
                let _full = self.observed.try_send(port_event);
                Ok(Actions::cont())
            }
            EventLayer::Inner(User { message, .. }) => match message {
                PortActorCommand::Spawn { id, spec, credit } => Ok(Actions::send(
                    InterpreterRequests::one(ProcessPortCommand::Spawn {
                        id,
                        spec,
                        initial_read_credit: credit,
                        initial_stderr_credit: u32::MAX,
                    }),
                )),
                PortActorCommand::Write { id, bytes } => Ok(Actions::send(
                    InterpreterRequests::one(ProcessPortCommand::WriteFrame { id, bytes }),
                )),
                PortActorCommand::GrantCredit { id, frames } => Ok(Actions::send(
                    InterpreterRequests::one(ProcessPortCommand::GrantReadCredit { id, frames }),
                )),
                PortActorCommand::CloseStdin { id } => Ok(Actions::send(InterpreterRequests::one(
                    ProcessPortCommand::CloseStdin { id },
                ))),
                PortActorCommand::Terminate { id, signal } => Ok(Actions::send(
                    InterpreterRequests::one(ProcessPortCommand::Terminate { id, signal }),
                )),
                PortActorCommand::PanicNow => {
                    panic!("intentional actor fold panic to verify D-RETIRE-1 -pgid cleanup")
                }
            },
        }
    }
}

/// A shell that prints its environment, then answers the two lines it reads.
#[cfg(unix)]
fn line_reader() -> ProcessSpawnSpec {
    ProcessSpawnSpec {
        program: PathBuf::from("/bin/sh"),
        args: vec![
            OsString::from("-c"),
            OsString::from(
                r#"printf '%s:%s\n' "$ALLOWED" "$HOME"; read l1; printf 'r1:%s\n' "$l1"; read l2; printf 'r2:%s\n' "$l2""#,
            ),
        ],
        working_dir: std::env::temp_dir(),
        cleared_env_overrides: vec![EnvOverride::new("ALLOWED", "yes")],
        framing: FrameCodecKind::LineDelimited {
            max_frame_bytes: NonZeroUsize::new(128).expect("max"),
        },
        stderr: ChildStderr::Credited,
        group_termination: ProcessIsolationSession::standard(),
        parent_death: ParentDeathSignal::Detached,
        sandbox_wrapper: None,
        inherited_descriptors: InheritedDescriptors::default(),
    }
}

#[cfg(unix)]
#[tokio::test]
async fn b7_framed_process_port_credit_pacing_env_clear_and_oversize_rejection() {
    let (tx, mut rx) = mpsc::channel(32);
    let actor = ProcessHarnessActor { observed: tx }
        .stop_on_shutdown()
        .with_interpreter(FramedProcessPort::<u64>::factory());

    let mut app = within(App::begin().open()).await.expect("app starts");
    let port_actor = within(app.actor(actor)).await.expect("app starts");
    let app = within(app.ready()).await.expect("app starts");
    let local = calls::local(&port_actor);

    // 1. Spawn `sh -c 'echo "$ALLOWED:$HOST_SECRET"; read l1; echo "got:$l1"; read l2; echo "got:$l2"'`
    // with `env_clear()` + explicit `ALLOWED=yes` + `initial_read_credit = 1`.
    let spec = line_reader();

    within(local.send(PortActorCommand::Spawn {
        id: 1,
        spec,
        credit: NonZeroU32::new(1).expect("1 credit"),
    }))
    .await
    .expect("spawn command");

    let spawned = within(rx.recv()).await.expect("spawned event");
    assert!(matches!(spawned, ProcessPortEvent::Spawned { id: 1, os_pid } if os_pid > 0));

    // Credit 1 delivers strictly the first frame (`yes:` — proving `PATH` was cleared by `env_clear()`!).
    let first_frame = within(rx.recv()).await.expect("first frame");
    assert_eq!(
        first_frame,
        ProcessPortEvent::StdoutFrame {
            id: 1,
            bytes: Bytes::from_static(b"yes:"),
        }
    );

    // Write two lines to stdin; with 0 credit left, NOTHING must be injected until GrantCredit!
    within(local.send(PortActorCommand::Write {
        id: 1,
        bytes: Bytes::from_static(b"alpha"),
    }))
    .await
    .expect("write alpha");
    within(local.send(PortActorCommand::Write {
        id: 1,
        bytes: Bytes::from_static(b"beta"),
    }))
    .await
    .expect("write beta");
    within(local.send(PortActorCommand::CloseStdin { id: 1 }))
        .await
        .expect("close stdin");

    assert!(
        tokio::time::timeout(Duration::from_millis(60), rx.recv())
            .await
            .is_err(),
        "zero read credit must pause stdout frame injection"
    );

    // Grant 1 credit -> only `r1:alpha` arrives!
    within(local.send(PortActorCommand::GrantCredit {
        id: 1,
        frames: NonZeroU32::new(1).expect("1"),
    }))
    .await
    .expect("grant 1");
    assert_eq!(
        within(rx.recv()).await.expect("r1:alpha"),
        ProcessPortEvent::StdoutFrame {
            id: 1,
            bytes: Bytes::from_static(b"r1:alpha"),
        }
    );

    // Grant 2 more credits -> `r2:beta` + `Exited(Code(0))` arrive!
    within(local.send(PortActorCommand::GrantCredit {
        id: 1,
        frames: NonZeroU32::new(2).expect("2"),
    }))
    .await
    .expect("grant 2");
    assert_eq!(
        within(rx.recv()).await.expect("r2:beta"),
        ProcessPortEvent::StdoutFrame {
            id: 1,
            bytes: Bytes::from_static(b"r2:beta"),
        }
    );
    assert_eq!(
        within(rx.recv()).await.expect("exited"),
        ProcessPortEvent::Exited {
            id: 1,
            status: bombay::ports::process::ProcessExitDisposition::Code(0),
        }
    );

    // 2. Oversized frame rejection (`LengthPrefixed { max_frame_bytes: 8 }` receiving 1024-byte header).
    verify_oversize_length_prefixed_rejection(local, &mut rx).await;

    within(app.shutdown()).await.expect("clean shutdown");
}

#[cfg(unix)]
async fn verify_oversize_length_prefixed_rejection(
    local: &bombay::LocalClient<StopOnShutdown<ProcessHarnessActor>>,
    rx: &mut mpsc::Receiver<ProcessPortEvent<u64>>,
) {
    let oversize_spec = ProcessSpawnSpec {
        program: PathBuf::from("/bin/sh"),
        args: vec![
            OsString::from("-c"),
            OsString::from(r"printf '\000\000\004\000'; exec /bin/sleep 60"),
        ],
        working_dir: std::env::temp_dir(),
        cleared_env_overrides: Vec::new(),
        framing: FrameCodecKind::LengthPrefixed {
            max_frame_bytes: NonZeroUsize::new(8).expect("8"),
        },
        stderr: ChildStderr::Credited,
        group_termination: ProcessIsolationSession::standard(),
        parent_death: ParentDeathSignal::Detached,
        sandbox_wrapper: None,
        inherited_descriptors: InheritedDescriptors::default(),
    };
    within(local.send(PortActorCommand::Spawn {
        id: 2,
        spec: oversize_spec,
        credit: NonZeroU32::new(4).expect("4"),
    }))
    .await
    .expect("spawn oversize");
    let _spawned = within(rx.recv()).await.expect("spawned 2");
    let too_large = within(rx.recv()).await.expect("too large");
    assert_eq!(
        too_large,
        ProcessPortEvent::FrameTooLarge {
            id: 2,
            observed_len: 1024,
        }
    );
    within(local.send(PortActorCommand::Terminate {
        id: 2,
        signal: TerminationSignal::ForceKill,
    }))
    .await
    .expect("terminate 2");
    let exited_2 = within(rx.recv()).await.expect("exited 2");
    assert!(matches!(exited_2, ProcessPortEvent::Exited { id: 2, .. }));
    verify_zero_credit_exit_and_id_reuse(local, rx).await;
}

#[cfg(unix)]
async fn verify_zero_credit_exit_and_id_reuse(
    local: &bombay::LocalClient<StopOnShutdown<ProcessHarnessActor>>,
    rx: &mut mpsc::Receiver<ProcessPortEvent<u64>>,
) {
    let one_shot_spec = ProcessSpawnSpec {
        program: PathBuf::from("/bin/sh"),
        args: vec![OsString::from("-c"), OsString::from("printf 'done\\n'")],
        working_dir: std::env::temp_dir(),
        cleared_env_overrides: Vec::new(),
        framing: FrameCodecKind::LineDelimited {
            max_frame_bytes: NonZeroUsize::new(64).expect("64"),
        },
        stderr: ChildStderr::Credited,
        group_termination: ProcessIsolationSession::NewProcessGroupKillOnRetire {
            grace_period: Duration::from_millis(50),
        },
        parent_death: ParentDeathSignal::Detached,
        sandbox_wrapper: None,
        inherited_descriptors: InheritedDescriptors::default(),
    };
    for _reuse_round in 0..2 {
        within(local.send(PortActorCommand::Spawn {
            id: 77,
            spec: one_shot_spec.clone(),
            credit: NonZeroU32::MIN,
        }))
        .await
        .expect("spawn id 77");
        let ev1 = within(rx.recv()).await.expect("spawned 77");
        assert!(matches!(ev1, ProcessPortEvent::Spawned { id: 77, .. }));
        let ev2 = within(rx.recv()).await.expect("stdout 77");
        assert!(matches!(ev2, ProcessPortEvent::StdoutFrame { id: 77, .. }));
        let ev3 = within(rx.recv())
            .await
            .expect("Exited must arrive even when read credit reached 0");
        assert!(matches!(
            ev3,
            ProcessPortEvent::Exited {
                id: 77,
                status: bombay::ports::process::ProcessExitDisposition::Code(0),
            }
        ));
    }
}

#[cfg(unix)]
#[tokio::test]
async fn b7_actor_fold_panic_kills_and_reaps_entire_process_group_including_grandchild() {
    let child = fold_panic_reaps_the_group(ProcessIsolationSession::NewProcessGroupKillOnRetire {
        grace_period: Duration::from_millis(50),
    })
    .await;
    assert_eq!(
        child.session,
        session_of(0),
        "the child stays in the host's session"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn b16_new_session_child_leads_its_own_session_and_dies_with_the_panicked_actor() {
    let child = fold_panic_reaps_the_group(ProcessIsolationSession::NewSessionKillOnRetire {
        grace_period: Duration::from_millis(50),
    })
    .await;
    assert_eq!(child.session, child.pid);
    assert_ne!(child.session, session_of(0));
}

#[cfg(unix)]
struct ObservedChild {
    pid: i32,
    session: i32,
}

#[cfg(unix)]
fn session_of(pid: i32) -> i32 {
    // SAFETY: `getsid` has no preconditions.
    unsafe { libc::getsid(pid) }
}

/// Wait until no process is left in the group led by `leader`.
#[cfg(unix)]
async fn group_is_gone(leader: i32) {
    within(async {
        // SAFETY: signal 0 only checks whether the group exists.
        while unsafe { libc::kill(-leader, 0) } == 0
            || std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

#[cfg(unix)]
async fn fold_panic_reaps_the_group(isolation: ProcessIsolationSession) -> ObservedChild {
    let (tx, mut rx) = mpsc::channel(16);
    let actor = ProcessHarnessActor { observed: tx }
        .stop_on_shutdown()
        .with_interpreter(FramedProcessPort::<u64>::factory());

    let mut app = within(App::begin().open()).await.expect("app starts");
    let port_actor = within(app.actor(actor)).await.expect("app starts");
    let app = within(app.ready()).await.expect("app starts");
    let local = calls::local(&port_actor);

    // Child spawns a background grandchild (`sleep 60`), prints the grandchild PID, and waits.
    let spec = ProcessSpawnSpec {
        program: PathBuf::from("/bin/sh"),
        args: vec![
            OsString::from("-c"),
            OsString::from("/bin/sleep 60 & echo $!; wait"),
        ],
        working_dir: std::env::temp_dir(),
        cleared_env_overrides: Vec::new(),
        framing: FrameCodecKind::LineDelimited {
            max_frame_bytes: NonZeroUsize::new(64).expect("64"),
        },
        stderr: ChildStderr::Credited,
        group_termination: isolation,
        parent_death: ParentDeathSignal::Detached,
        sandbox_wrapper: None,
        inherited_descriptors: InheritedDescriptors::default(),
    };

    within(local.send(PortActorCommand::Spawn {
        id: 99,
        spec,
        credit: NonZeroU32::new(4).expect("4"),
    }))
    .await
    .expect("spawn tree");

    let spawned = within(rx.recv()).await.expect("spawned");
    let ProcessPortEvent::Spawned {
        id: 99,
        os_pid: child_pid,
    } = spawned
    else {
        panic!("expected Spawned, got {spawned:?}");
    };
    let pid_frame = within(rx.recv()).await.expect("grandchild pid frame");
    let ProcessPortEvent::StdoutFrame { id: 99, bytes } = pid_frame else {
        panic!("expected StdoutFrame with grandchild PID, got {pid_frame:?}");
    };
    let grandchild_pid: i32 = std::str::from_utf8(&bytes)
        .expect("utf8 pid")
        .trim()
        .parse()
        .expect("numeric grandchild pid");
    assert!(grandchild_pid > 0 && grandchild_pid != child_pid.cast_signed());

    let child = ObservedChild {
        pid: child_pid.cast_signed(),
        session: session_of(child_pid.cast_signed()),
    };
    assert_eq!(session_of(grandchild_pid), child.session);
    // SAFETY: `getpgid` has no preconditions.
    assert_eq!(unsafe { libc::getpgid(grandchild_pid) }, child.pid);

    // Trigger an intentional panic inside the actor's pure transition!
    within(local.send(PortActorCommand::PanicNow))
        .await
        .expect("send panic trigger");

    // Wait for application shutdown to join actor retirement (`D-RETIRE-1`).
    within(app.stopped()).await;
    let _report = within(app.shutdown_with_report())
        .await
        .expect("retirement report");

    // Defect inversion proof: BOTH the child AND its grandchild `sleep 60` must be dead!
    group_is_gone(child.pid).await;
    child
}

// =============================================================================
// B16 child isolation and exit custody
// =============================================================================

/// Child side of the B16 tests: the test binary runs itself with one test selected.
#[cfg(unix)]
#[test]
fn b16_child_probe() {
    match std::env::var("B16_PROBE").as_deref() {
        Ok("terminal") => {
            let opened = std::fs::File::open("/dev/tty");
            let refusal = opened.err().and_then(|error| error.raw_os_error());
            println!("\nprobe:{refusal:?}");
        }
        Ok("descriptors") => {
            for number in std::env::var("B16_READ").expect("numbers").split(',') {
                let number = number.parse().expect("descriptor number");
                println!("\nprobe:{number}:{}", read_inherited(number));
            }
            if std::env::var_os("B16_REPLY").is_some() {
                // SAFETY: the parent passed descriptor 5 for this process to own.
                let mut reply = std::fs::File::from(unsafe { OwnedFd::from_raw_fd(5) });
                reply.write_all(b"reply").expect("write reply");
                drop(reply);
                println!("\nprobe:replied");
                std::io::stdin()
                    .read_to_end(&mut Vec::new())
                    .expect("stdin EOF");
            }
        }
        Ok("escape") => {
            let mut escapee = std::process::Command::new("/bin/sleep");
            escapee.arg("60");
            // SAFETY: `setsid` is async-signal-safe.
            unsafe {
                escapee.pre_exec(|| {
                    libc::setsid();
                    Ok(())
                });
            }
            #[expect(
                clippy::zombie_processes,
                reason = "the escapee must outlive this process"
            )]
            let escapee = escapee.spawn().expect("spawn escapee");
            println!("\nprobe:{}", escapee.id());
        }
        Ok("stdin") => {
            let mut stdin = std::io::stdin().lock();
            let mut first = String::new();
            stdin.read_line(&mut first).expect("first line");
            println!("\nprobe:{}", first.trim_end());
            assert_eq!(read_inherited(3), "go");
            println!("\nprobe:eof after {} lines", stdin.lines().count());
        }
        #[cfg(target_os = "linux")]
        Ok("park") => loop {
            std::thread::park();
        },
        _ => {}
    }
}

/// Everything readable on `number`, or the errno that `fcntl` gives for it.
#[cfg(unix)]
fn read_inherited(number: i32) -> String {
    // SAFETY: `fcntl` accepts any descriptor number.
    if unsafe { libc::fcntl(number, libc::F_GETFD) } == -1 {
        return format!("{:?}", std::io::Error::last_os_error().raw_os_error());
    }
    // SAFETY: the descriptor is open and the probe owns what it inherited.
    let mut file = std::fs::File::from(unsafe { OwnedFd::from_raw_fd(number) });
    let mut content = String::new();
    file.read_to_string(&mut content).expect("read inherited");
    content
}

#[cfg(unix)]
fn b16_spec(program: PathBuf, args: &[&str]) -> ProcessSpawnSpec {
    ProcessSpawnSpec {
        program,
        args: args.iter().map(OsString::from).collect(),
        working_dir: std::env::temp_dir(),
        cleared_env_overrides: Vec::new(),
        framing: FrameCodecKind::LineDelimited {
            max_frame_bytes: NonZeroUsize::new(512).expect("512"),
        },
        stderr: ChildStderr::Credited,
        group_termination: ProcessIsolationSession::standard(),
        parent_death: ParentDeathSignal::Detached,
        sandbox_wrapper: None,
        inherited_descriptors: InheritedDescriptors::default(),
    }
}

#[cfg(unix)]
fn shell_spec(script: &str) -> ProcessSpawnSpec {
    b16_spec(PathBuf::from("/bin/sh"), &["-c", script])
}

#[cfg(unix)]
fn probe_spec(mode: &str) -> ProcessSpawnSpec {
    ProcessSpawnSpec {
        cleared_env_overrides: vec![EnvOverride::new("B16_PROBE", mode)],
        ..b16_spec(
            std::env::current_exe().expect("test binary"),
            &[
                "b16_child_probe",
                "--exact",
                "--nocapture",
                "--test-threads=1",
            ],
        )
    }
}

/// One started port actor with child 1 running under `spec`.
#[cfg(unix)]
async fn with_child(
    spec: ProcessSpawnSpec,
    credit: u32,
    scenario: impl AsyncFnOnce(
        &bombay::LocalClient<StopOnShutdown<ProcessHarnessActor>>,
        &mut mpsc::Receiver<ProcessPortEvent<u64>>,
    ),
) {
    let (tx, mut rx) = mpsc::channel(64);
    let actor = ProcessHarnessActor { observed: tx }
        .stop_on_shutdown()
        .with_interpreter(FramedProcessPort::<u64>::factory());
    let mut app = within(App::begin().open()).await.expect("app starts");
    let port_actor = within(app.actor(actor)).await.expect("app starts");
    let app = within(app.ready()).await.expect("app starts");
    let local = calls::local(&port_actor);
    within(local.send(PortActorCommand::Spawn {
        id: 1,
        spec,
        credit: NonZeroU32::new(credit).expect("credit"),
    }))
    .await
    .expect("spawn command");
    scenario(local, &mut rx).await;
    within(app.shutdown()).await.expect("clean shutdown");
}

#[cfg(unix)]
async fn next_event(rx: &mut mpsc::Receiver<ProcessPortEvent<u64>>) -> ProcessPortEvent<u64> {
    within(rx.recv()).await.expect("port event")
}

#[cfg(unix)]
async fn spawned_pid(rx: &mut mpsc::Receiver<ProcessPortEvent<u64>>) -> i32 {
    match next_event(rx).await {
        ProcessPortEvent::Spawned { id: 1, os_pid } => os_pid.cast_signed(),
        other => panic!("expected Spawned, got {other:?}"),
    }
}

#[cfg(unix)]
fn line(text: &str) -> ProcessPortEvent<u64> {
    ProcessPortEvent::StdoutFrame {
        id: 1,
        bytes: Bytes::copy_from_slice(text.as_bytes()),
    }
}

#[cfg(unix)]
const CLEAN_EXIT: ProcessPortEvent<u64> = ProcessPortEvent::Exited {
    id: 1,
    status: ProcessExitDisposition::Code(0),
};

/// The next line a probe printed itself, skipping the test runner's own output.
#[cfg(unix)]
async fn probe_line(rx: &mut mpsc::Receiver<ProcessPortEvent<u64>>) -> String {
    loop {
        match next_event(rx).await {
            ProcessPortEvent::StdoutFrame { bytes, .. } => {
                let text = String::from_utf8(bytes.to_vec()).expect("utf8 frame");
                if let Some(probe) = text.strip_prefix("probe:") {
                    return probe.to_owned();
                }
            }
            ProcessPortEvent::Spawned { .. } => {}
            other => panic!("expected a probe line, got {other:?}"),
        }
    }
}

#[cfg(unix)]
async fn exit_of(rx: &mut mpsc::Receiver<ProcessPortEvent<u64>>) -> ProcessExitDisposition {
    loop {
        if let ProcessPortEvent::Exited { status, .. } = next_event(rx).await {
            return status;
        }
    }
}

/// The read end of a pipe that holds `content` and then EOF.
#[cfg(unix)]
fn pipe_holding(content: &str) -> Arc<OwnedFd> {
    let (reader, mut writer) = std::io::pipe().expect("pipe");
    writer.write_all(content.as_bytes()).expect("fill pipe");
    Arc::new(OwnedFd::from(reader))
}

#[cfg(unix)]
fn inherit<const COUNT: usize>(pairs: [(&Arc<OwnedFd>, u32); COUNT]) -> InheritedDescriptors {
    let descriptors = pairs.map(|(parent_fd, target)| {
        InheritedDescriptor::new(Arc::clone(parent_fd), target).expect("valid descriptor")
    });
    InheritedDescriptors::new(descriptors.into()).expect("contiguous targets")
}

#[cfg(unix)]
#[tokio::test]
async fn b16_new_session_child_has_no_controlling_terminal() {
    with_child(probe_spec("terminal"), 64, async |_local, rx| {
        assert_eq!(probe_line(rx).await, format!("{:?}", Some(libc::ENXIO)));
        assert_eq!(exit_of(rx).await, ProcessExitDisposition::Code(0));
    })
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn b16_child_inherits_only_listed_descriptors_and_the_port_keeps_no_copy() {
    let alpha = pipe_holding("alpha");
    let beta = pipe_holding("beta");
    let (mut reply, reply_writer) = std::io::pipe().expect("reply pipe");
    // SAFETY: both calls name descriptors this test owns; 64 stays clear of the targets.
    let leaked = unsafe {
        libc::fcntl(reply.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK);
        OwnedFd::from_raw_fd(libc::fcntl(alpha.as_raw_fd(), libc::F_DUPFD, 64))
    };
    // SAFETY: `leaked` is open.
    let leaked_flags = unsafe { libc::fcntl(leaked.as_raw_fd(), libc::F_GETFD) };
    assert_eq!(leaked_flags, 0, "exec would keep the unlisted descriptor");

    let mut spec = probe_spec("descriptors");
    spec.cleared_env_overrides.extend([
        EnvOverride::new("B16_READ", format!("3,4,{}", leaked.as_raw_fd())),
        EnvOverride::new("B16_REPLY", "5"),
    ]);
    spec.inherited_descriptors = inherit([
        (&alpha, 3),
        (&beta, 4),
        (&Arc::new(OwnedFd::from(reply_writer)), 5),
    ]);
    with_child(spec, 64, async |local, rx| {
        assert_eq!(probe_line(rx).await, "3:alpha");
        assert_eq!(probe_line(rx).await, "4:beta");
        assert_eq!(
            probe_line(rx).await,
            format!("{}:{:?}", leaked.as_raw_fd(), Some(libc::EBADF))
        );
        assert_eq!(probe_line(rx).await, "replied");

        // The live child closed its end, so EOF proves that no parent copy is left.
        let mut received = Vec::new();
        within(async {
            while reply.read_to_end(&mut received).is_err() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        assert_eq!(received, b"reply");

        within(local.send(PortActorCommand::CloseStdin { id: 1 }))
            .await
            .expect("close stdin");
        assert_eq!(exit_of(rx).await, ProcessExitDisposition::Code(0));
    })
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn b16_descriptors_may_swap_numbers_or_keep_their_own() {
    let [alpha, beta, kept] = ["alpha", "beta", "kept"].map(pipe_holding);
    let filler = Arc::new(OwnedFd::from(
        std::fs::File::open("/dev/null").expect("/dev/null"),
    ));
    let [alpha_fd, beta_fd, kept_fd] = [&alpha, &beta, &kept].map(AsRawFd::as_raw_fd);
    let highest = alpha_fd.max(beta_fd).max(kept_fd);
    let descriptors = (3..=highest)
        .map(|target| {
            let source = match target {
                _ if target == alpha_fd => &beta,
                _ if target == beta_fd => &alpha,
                _ if target == kept_fd => &kept,
                _ => &filler,
            };
            InheritedDescriptor::new(Arc::clone(source), target.cast_unsigned())
                .expect("valid descriptor")
        })
        .collect();

    let mut spec = probe_spec("descriptors");
    spec.cleared_env_overrides.push(EnvOverride::new(
        "B16_READ",
        format!("{alpha_fd},{beta_fd},{kept_fd}"),
    ));
    spec.inherited_descriptors = InheritedDescriptors::new(descriptors).expect("contiguous");
    with_child(spec, 64, async |_local, rx| {
        assert_eq!(probe_line(rx).await, format!("{alpha_fd}:beta"));
        assert_eq!(probe_line(rx).await, format!("{beta_fd}:alpha"));
        assert_eq!(probe_line(rx).await, format!("{kept_fd}:kept"));
        assert_eq!(exit_of(rx).await, ProcessExitDisposition::Code(0));
    })
    .await;
}

#[cfg(unix)]
#[test]
fn b16_descriptor_targets_must_be_unique_and_contiguous_above_standard_io() {
    let source = pipe_holding("");
    let targets = |numbers: &[u32]| {
        let descriptors = numbers
            .iter()
            .map(|target| InheritedDescriptor::new(Arc::clone(&source), *target))
            .collect::<Result<Vec<_>, _>>()?;
        InheritedDescriptors::new(descriptors).map(drop)
    };
    assert_eq!(targets(&[]), Ok(()));
    assert_eq!(targets(&[4, 3]), Ok(()));
    assert_eq!(
        targets(&[2]),
        Err(InvalidDescriptorError::ReservedTarget(2))
    );
    for refused in [&[4][..], &[3, 3], &[3, 5], &[3, u32::MAX]] {
        assert_eq!(
            targets(refused),
            Err(InvalidDescriptorError::NonContiguousTargets)
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn b16_leader_exit_kills_a_grandchild_that_holds_its_pipes() {
    let spec = shell_spec("/bin/sleep 60 & echo started");
    with_child(spec, 4, async |_local, rx| {
        let leader = spawned_pid(rx).await;
        assert_eq!(next_event(rx).await, line("started"));
        assert_eq!(next_event(rx).await, CLEAN_EXIT);
        group_is_gone(leader).await;
    })
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn b16_leader_exit_is_reported_while_an_escaped_descendant_holds_its_pipes() {
    with_child(probe_spec("escape"), 64, async |_local, rx| {
        let escapee: i32 = probe_line(rx).await.parse().expect("escapee pid");
        assert_eq!(exit_of(rx).await, ProcessExitDisposition::Code(0));
        // SAFETY: the escapee sleeps for a minute, so its ID is still its own.
        assert_eq!(unsafe { libc::kill(escapee, libc::SIGKILL) }, 0);
    })
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn b16_close_stdin_behind_a_full_queue_delivers_every_frame_then_eof() {
    let (go, mut go_writer) = std::io::pipe().expect("pipe");
    let mut spec = probe_spec("stdin");
    spec.inherited_descriptors = inherit([(&Arc::new(OwnedFd::from(go)), 3)]);
    with_child(spec, 64, async |local, rx| {
        // The rest of this frame exceeds the pipe, so it stays with the custodian
        // and the 64 frames after it fill the queue exactly.
        let mut oversized = b"first\n".to_vec();
        oversized.resize(200_000, b'y');
        let write = async |bytes| {
            within(local.send(PortActorCommand::Write { id: 1, bytes }))
                .await
                .expect("write");
        };
        write(Bytes::from(oversized)).await;
        assert_eq!(probe_line(rx).await, "first");
        for _ in 0..64 {
            write(Bytes::from_static(b"queued")).await;
        }
        within(local.send(PortActorCommand::CloseStdin { id: 1 }))
            .await
            .expect("close stdin");
        go_writer.write_all(b"go").expect("release the child");
        drop(go_writer);

        assert_eq!(probe_line(rx).await, "eof after 65 lines");
        assert_eq!(exit_of(rx).await, ProcessExitDisposition::Code(0));
    })
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn b16_a_child_that_never_reads_stdin_can_still_be_terminated() {
    with_child(shell_spec("exec /bin/sleep 60"), 1, async |local, rx| {
        let _pid = spawned_pid(rx).await;
        within(local.send(PortActorCommand::Write {
            id: 1,
            bytes: Bytes::from(vec![b'y'; 1_000_000]),
        }))
        .await
        .expect("write");
        // Let the custodian reach the full pipe before it is asked to stop.
        tokio::time::sleep(Duration::from_millis(50)).await;
        within(local.send(PortActorCommand::Terminate {
            id: 1,
            signal: TerminationSignal::ForceKill,
        }))
        .await
        .expect("terminate");
        assert_eq!(
            exit_of(rx).await,
            ProcessExitDisposition::Signal(libc::SIGKILL)
        );
    })
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn b16_stderr_between_two_halves_of_a_frame_costs_no_read_credit() {
    let script = r"printf par; /bin/sleep 0.1; printf err >&2; /bin/sleep 0.1; printf 'tial\n'";
    with_child(shell_spec(script), 1, async |_local, rx| {
        let _pid = spawned_pid(rx).await;
        assert_eq!(
            next_event(rx).await,
            ProcessPortEvent::StderrChunk {
                id: 1,
                bytes: Bytes::from_static(b"err"),
            }
        );
        assert_eq!(next_event(rx).await, line("partial"));
        assert_eq!(next_event(rx).await, CLEAN_EXIT);
    })
    .await;
}

/// Host side of the parent-death test: it keeps one parked child until it is killed.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn b16_host_probe() {
    if std::env::var("B16_PROBE").as_deref() != Ok("host") {
        return;
    }
    let spec = ProcessSpawnSpec {
        parent_death: ParentDeathSignal::SigKillOnHostExit,
        ..probe_spec("park")
    };
    with_child(spec, 1, async |_local, rx| {
        println!("\nprobe:{}", spawned_pid(rx).await);
        core::future::pending::<()>().await;
    })
    .await;
}

#[cfg(target_os = "linux")]
#[test]
fn b16_killed_host_takes_its_child_with_it() {
    let mut host = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args([
            "b16_host_probe",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("B16_PROBE", "host")
        .env("LLVM_PROFILE_FILE", "/dev/null")
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("spawn host");
    let child = std::io::BufReader::new(host.stdout.take().expect("stdout"))
        .lines()
        .map(|line| line.expect("host output"))
        .find_map(|line| line.strip_prefix("probe:").map(str::to_owned))
        .expect("child pid");
    // An unreaped orphan stays listed as a zombie.
    let is_running = || {
        std::fs::read_to_string(format!("/proc/{child}/stat"))
            .is_ok_and(|stat| !stat.contains(") Z "))
    };
    assert!(is_running(), "the parked child runs while its host lives");

    host.kill().expect("kill host");
    host.wait().expect("reap host");

    let deadline = std::time::Instant::now() + application_support::STEP_LIMIT;
    while is_running() {
        assert!(
            std::time::Instant::now() < deadline,
            "the child outlived its host"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

// =============================================================================
// B9 & B13 Tests: LocalIpcServer (`0600` UDS with `.identity(..)`) & `serve_client_ingress`
// =============================================================================

#[cfg(all(feature = "axum", feature = "remote"))]
mod ipc_and_ingress {
    use core::convert::Infallible;
    use core::future::poll_fn;
    use core::num::NonZeroUsize;
    use core::pin::Pin;
    use core::time::Duration;
    use std::net::SocketAddr;
    #[cfg(unix)]
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
    #[cfg(unix)]
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    #[cfg(unix)]
    use std::sync::atomic::{AtomicUsize, Ordering};

    use bombay::ServeError;
    use bombay::http::axum::body::Body;
    use bombay::http::extract::Request;
    use bombay::http::types::StatusCode;
    use bombay::http::types::header::{CONNECTION, UPGRADE};
    use bombay::http::{
        BoundLocalIpcAddr, LocalIpcEndpoint, LocalIpcServer, LoopbackIpcPolicy, Router, routing,
    };
    #[cfg(unix)]
    use bombay::http::{
        LocalIpcBindError, LocalIpcPolicy, PeerCredentialPolicy, UnixSocketEndpoint,
    };
    use bombay::prelude::*;
    use bombay::remote::{DeploymentId, Network, NodeAid};
    use bombay::testing::SimulatedMeshIdentity;
    use futures_util::stream;
    use hyper::rt::{Read, ReadBuf};
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
    use tokio::net::TcpStream;
    #[cfg(unix)]
    use tokio::net::UnixStream;
    use tokio::sync::{Notify, mpsc, oneshot};
    use tokio::time::{Instant, sleep, timeout};

    use crate::application_support::within;
    use crate::network_support::network::endpoints;
    use crate::network_support::network::reserve_localhost_addresses;

    #[derive(Default)]
    struct EchoActor {
        calls: u64,
    }

    #[bombay::actor(remote)]
    impl EchoActor {
        pub fn echo(&mut self, text: String) -> String {
            self.calls = self.calls.saturating_add(1);
            let mut out = String::from("echo:");
            out.push_str(&text);
            out
        }
    }

    fn deployment(name: &str) -> DeploymentId {
        DeploymentId::try_from(Box::<str>::from(name)).expect("valid deployment")
    }

    fn node_aid(qb64: &str) -> NodeAid {
        qb64.parse().expect("valid NodeAid")
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn b9_local_ipc_server_coexists_with_mesh_identity_secures_0600_and_unlinks() {
        let [mesh_addr] = reserve_localhost_addresses::<1>();
        let server_net = Network::peer(Some(endpoints(vec![mesh_addr])), None);
        let server_aid = node_aid("EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");

        let directory = PrivateDirectory::create("b9");
        let endpoint = directory.endpoint("ipc.sock");
        let socket_path_for_test = directory.path.join("ipc.sock");
        let (ready_tx, ready_rx) = oneshot::channel::<StopHandle>();

        let server_task = tokio::spawn(async move {
            let mut app = App::begin()
                .test_identity(SimulatedMeshIdentity::new(
                    server_aid,
                    deployment("b9-local-ipc"),
                    server_net,
                    0x5eed,
                ))
                .open()
                .await
                .expect("ipc server opens");
            let echo = app
                .actor(EchoActor::default().expose())
                .await
                .expect("the echo actor starts");
            let app = app.ready().await.expect("ipc server is ready");
            let stop = app.stop_handle();
            app.serve_local_ipc(LocalIpcEndpoint::UnixDomainSocket(endpoint), move |bound| {
                assert!(matches!(bound, BoundLocalIpcAddr::UnixDomainSocket(_)));
                drop(ready_tx.send(stop));
                Router::new().route(
                    "/ping",
                    routing::get(move || {
                        let echo = echo.clone();
                        async move { echo.echo("uds".to_string()).await.expect("echo") }
                    }),
                )
            })
            .await
        });

        let stop_handle = within(ready_rx).await.expect("ipc server ready");

        // Verify `0600` owner-only socket permissions!
        let mode = std::fs::metadata(&socket_path_for_test)
            .expect("socket metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "Unix Domain Socket must be locked to 0600");

        // Send a real HTTP/1.1 request over the Unix Domain Socket.
        let mut stream = within(tokio::net::UnixStream::connect(&socket_path_for_test))
            .await
            .expect("connect UDS");
        within(
            stream.write_all(b"GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
        )
        .await
        .expect("write HTTP over UDS");
        let mut response = String::new();
        within(stream.read_to_string(&mut response))
            .await
            .expect("read HTTP response over UDS");
        assert!(
            response.contains("200 OK") && response.contains("echo:uds"),
            "expected 200 OK + echo:uds over UDS, got: {response}"
        );

        stop_handle.stop();
        within(server_task)
            .await
            .expect("join ipc server")
            .expect("clean ipc shutdown");
        assert!(
            !socket_path_for_test.exists(),
            "UDS socket file must be unlinked cleanly on shutdown"
        );

        // M3 defect inversion: `LocalIpcServer::bind` must refuse a regular file or symlink at
        // the UDS path without unlinking the victim file!
        let regular_path = directory.path.join("regular.txt");
        std::fs::write(&regular_path, b"keep-me").expect("write regular file");
        symlink(&regular_path, directory.path.join("symlink.sock")).expect("create symlink");
        for occupied in ["regular.txt", "symlink.sock"] {
            let refused = bind_error(directory.endpoint(occupied)).await;
            assert!(
                matches!(refused, LocalIpcBindError::Occupied),
                "{occupied} must be refused, got {refused:?}"
            );
        }
        assert_eq!(
            std::fs::read(directory.path.join("symlink.sock")).expect("victim file untouched"),
            b"keep-me"
        );
    }

    /// A `0700` directory removed with its contents on drop.
    #[cfg(unix)]
    struct PrivateDirectory {
        path: PathBuf,
    }

    #[cfg(unix)]
    impl PrivateDirectory {
        fn create(name: &str) -> Self {
            let path = std::env::temp_dir().join(format!("{name}-{}", std::process::id()));
            std::fs::create_dir(&path).expect("create test directory");
            let directory = Self { path };
            directory.set_mode(0o700);
            directory
        }

        fn set_mode(&self, mode: u32) {
            std::fs::set_permissions(&self.path, std::fs::Permissions::from_mode(mode))
                .expect("set directory mode");
        }

        fn endpoint(&self, filename: &str) -> UnixSocketEndpoint {
            UnixSocketEndpoint::new(&self.path, filename)
        }
    }

    #[cfg(unix)]
    impl Drop for PrivateDirectory {
        fn drop(&mut self) {
            drop(std::fs::remove_dir_all(&self.path));
        }
    }

    #[cfg(unix)]
    async fn bind_error(endpoint: UnixSocketEndpoint) -> LocalIpcBindError {
        within(LocalIpcServer::bind(LocalIpcEndpoint::UnixDomainSocket(
            endpoint,
        )))
        .await
        .err()
        .expect("the endpoint is refused")
    }

    const DEADLINE: Duration = Duration::from_millis(300);
    const PING: &[u8] = b"GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    const PONG_STATUS: &str = "HTTP/1.1 200 OK";

    /// A server without an application, stopped and joined by [`IpcServing::stop`].
    struct IpcServing {
        stop: oneshot::Sender<()>,
        running: tokio::task::JoinHandle<std::io::Result<()>>,
        addr: BoundLocalIpcAddr,
    }

    impl IpcServing {
        async fn start(endpoint: LocalIpcEndpoint, router: Router) -> Self {
            let server = within(LocalIpcServer::bind(endpoint))
                .await
                .expect("bind local IPC");
            let addr = server.local_addr();
            let (stop, stopped) = oneshot::channel();
            let running = tokio::spawn(server.serve_until_shutdown(router, async move {
                drop(stopped.await);
            }));
            Self {
                stop,
                running,
                addr,
            }
        }

        async fn stop(self) {
            self.stop.send(()).expect("the server is still running");
            within(self.running)
                .await
                .expect("join local IPC server")
                .expect("clean local IPC shutdown");
        }
    }

    fn ping_router() -> Router {
        Router::new().route("/ping", routing::get(async || "pong"))
    }

    /// Everything the server sends before it closes or resets the connection.
    async fn answer_of(mut stream: impl AsyncRead + Unpin) -> String {
        let mut answer = Vec::new();
        drop(within(stream.read_to_end(&mut answer)).await);
        String::from_utf8(answer).expect("UTF-8 response")
    }

    async fn ping(mut stream: impl AsyncRead + AsyncWrite + Unpin) -> String {
        // A refused connection may already be closed; its empty answer is the evidence.
        drop(within(stream.write_all(PING)).await);
        answer_of(stream).await
    }

    fn assert_pong(answer: &str) {
        assert!(
            answer.starts_with(PONG_STATUS) && answer.ends_with("pong"),
            "expected a served ping, got: {answer:?}"
        );
    }

    #[cfg(unix)]
    async fn connect(path: &Path) -> UnixStream {
        within(UnixStream::connect(path))
            .await
            .expect("connect to the socket")
    }

    #[cfg(unix)]
    async fn half_open(path: &Path) -> UnixStream {
        let mut stream = connect(path).await;
        within(stream.write_all(b"GET / "))
            .await
            .expect("write half a request line");
        stream
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn b17_parent_directory_must_be_private_and_not_a_symlink() {
        // SAFETY: `geteuid` takes no arguments and always succeeds.
        let own_uid = unsafe { libc::geteuid() };
        let directory = PrivateDirectory::create("b17-dir");
        for mode in [0o755, 0o710, 0o701] {
            directory.set_mode(mode);
            let refused = bind_error(directory.endpoint("s")).await;
            let LocalIpcBindError::InsecureParentDirectory {
                observed_mode,
                observed_uid,
            } = refused
            else {
                panic!("mode {mode:o} must be refused as insecure, got {refused:?}");
            };
            assert_eq!(observed_mode, 0o040_000 | mode);
            assert_eq!(observed_uid, own_uid);
        }
        directory.set_mode(0o700);

        // The target is private, so only the symlink itself can be the reason. A trailing
        // slash makes the kernel follow it despite `O_NOFOLLOW`.
        let links = PrivateDirectory::create("b17-links");
        symlink(&directory.path, links.path.join("link")).expect("create symlink");
        for link in ["link", "link/", "link/."] {
            let refused = bind_error(UnixSocketEndpoint::new(links.path.join(link), "s")).await;
            let LocalIpcBindError::InsecureParentDirectory { observed_mode, .. } = refused else {
                panic!("{link} must be refused as insecure, got {refused:?}");
            };
            assert_eq!(observed_mode & 0o170_000, 0o120_000, "{link} is a symlink");
        }
        let entries = std::fs::read_dir(&directory.path).expect("list directory");
        assert_eq!(entries.count(), 0, "nothing may be created before refusal");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn b17_name_and_path_length_are_checked_before_the_filesystem() {
        let absent = Path::new("/bombay-b17-absent");
        let of_length = |bytes: usize| {
            let filename = "s".repeat(bytes - absent.as_os_str().len() - 1);
            UnixSocketEndpoint::new(absent, filename)
        };
        for length in [100, 104] {
            let refused = bind_error(of_length(length)).await;
            assert!(
                matches!(refused, LocalIpcBindError::SocketPathTooLong { observed_bytes } if observed_bytes == length),
                "{length} bytes must be refused, got {refused:?}"
            );
        }
        let refused = bind_error(of_length(99)).await;
        assert!(
            matches!(&refused, LocalIpcBindError::Io(error) if error.kind() == std::io::ErrorKind::NotFound),
            "99 bytes must reach the absent directory, got {refused:?}"
        );
        for filename in ["", ".", "..", "a/b", "/", "nul\0"] {
            let refused = bind_error(UnixSocketEndpoint::new(absent, filename)).await;
            assert!(
                matches!(refused, LocalIpcBindError::InvalidSocketFilename),
                "{filename:?} must be refused, got {refused:?}"
            );
        }

        let app = within(App::begin().open())
            .await
            .expect("the application opens");
        let app = within(app.ready()).await.expect("the application is ready");
        let refused = within(
            app.serve_local_ipc(LocalIpcEndpoint::UnixDomainSocket(of_length(104)), |_| {
                panic!("the router is built only after a successful bind")
            }),
        )
        .await;
        assert!(
            matches!(
                refused,
                Err(ServeError::LocalIpcBind {
                    error: LocalIpcBindError::SocketPathTooLong {
                        observed_bytes: 104
                    },
                    shutdown: Ok(()),
                })
            ),
            "the application must report the bind refusal, got {refused:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn b17_only_an_abandoned_socket_is_replaced() {
        let directory = PrivateDirectory::create("b17-stale");
        let path = directory.path.join("s");
        drop(std::os::unix::net::UnixListener::bind(&path).expect("leave a socket behind"));
        assert!(path.exists(), "the standard library does not unlink");

        let serving = IpcServing::start(
            LocalIpcEndpoint::UnixDomainSocket(directory.endpoint("s")),
            ping_router(),
        )
        .await;
        let refused = bind_error(directory.endpoint("s")).await;
        assert!(
            matches!(refused, LocalIpcBindError::Occupied),
            "a socket in use must be refused, got {refused:?}"
        );
        assert_pong(&ping(connect(&path).await).await);
        serving.stop().await;
        assert!(!path.exists(), "the server unlinks its own socket");
    }

    /// A live server whose slots and backlog are full refuses connections, exactly as an
    /// abandoned socket does, so only its lock on the directory tells the two apart.
    #[cfg(unix)]
    #[tokio::test]
    async fn b17_a_saturated_live_socket_is_never_replaced() {
        let directory = PrivateDirectory::create("b17-busy");
        let path = directory.path.join("s");
        let mut endpoint = directory.endpoint("s");
        endpoint.policy.max_concurrent_connections = NonZeroUsize::MIN;
        let serving =
            IpcServing::start(LocalIpcEndpoint::UnixDomainSocket(endpoint), ping_router()).await;
        let socket = std::fs::metadata(&path).expect("socket metadata").ino();
        let mut waiting = vec![half_open(&path).await];
        // Linux keeps a client waiting once the backlog is full; macOS refuses it.
        while waiting.len() < 4_096 {
            match timeout(DEADLINE, UnixStream::connect(&path)).await {
                Ok(Ok(stream)) => waiting.push(stream),
                Ok(Err(_)) | Err(_) => break,
            }
        }

        for name in ["s", "another"] {
            let refused = bind_error(directory.endpoint(name)).await;
            assert!(
                matches!(refused, LocalIpcBindError::Occupied),
                "{name} must be refused while a server runs, got {refused:?}"
            );
        }
        let found = std::fs::metadata(&path).expect("the live socket is still there");
        assert_eq!(found.ino(), socket, "the live socket was not replaced");
        drop(waiting);
        let recovered = within(async {
            loop {
                match UnixStream::connect(&path).await {
                    Ok(stream) => break stream,
                    Err(_) => sleep(DEADLINE / 20).await,
                }
            }
        })
        .await;
        assert_pong(&ping(recovered).await);
        serving.stop().await;

        // The lock ends with the server.
        let successor = within(LocalIpcServer::bind(LocalIpcEndpoint::UnixDomainSocket(
            directory.endpoint("another"),
        )))
        .await;
        assert!(successor.is_ok(), "the directory is free again");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn b17_cleanup_spares_whatever_took_the_socket_name() {
        let directory = PrivateDirectory::create("b17-inode");
        let path = directory.path.join("s");
        let bind = || async {
            within(LocalIpcServer::bind(LocalIpcEndpoint::UnixDomainSocket(
                directory.endpoint("s"),
            )))
            .await
            .expect("bind local IPC")
        };

        let server = bind().await;
        std::fs::remove_file(&path).expect("remove the bound name");
        std::fs::write(&path, b"keep-me").expect("write a file under that name");
        drop(server);
        assert_eq!(std::fs::read(&path).expect("file is spared"), b"keep-me");
        std::fs::remove_file(&path).expect("remove the file");

        let server = bind().await;
        std::fs::remove_file(&path).expect("remove the bound name");
        let successor = std::os::unix::net::UnixListener::bind(&path).expect("bind a successor");
        drop(server);
        assert!(path.exists(), "a successor's socket is spared");
        drop(successor);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn b17_unlisted_peers_are_disconnected_before_the_router_runs() {
        // SAFETY: `geteuid` takes no arguments and always succeeds.
        let own_uid = unsafe { libc::geteuid() };
        let directory = PrivateDirectory::create("b17-peer");
        let path = directory.path.join("s");
        for (case_label, peer_policy, expected_calls) in [
            (
                "unlisted_uid",
                PeerCredentialPolicy::AllowExplicitUids(Arc::from([u32::MAX - 1])),
                0,
            ),
            (
                "explicit_with_own_uid",
                PeerCredentialPolicy::AllowExplicitUids(Arc::from([u32::MAX - 1, own_uid])),
                1,
            ),
            (
                "same_effective_uid",
                PeerCredentialPolicy::SameEffectiveUid,
                1,
            ),
        ] {
            let calls = Arc::new(AtomicUsize::new(0));
            let counted = Arc::clone(&calls);
            let router = ping_router().layer(bombay::http::axum::middleware::from_fn(
                move |request, next: bombay::http::axum::middleware::Next| {
                    counted.fetch_add(1, Ordering::Release);
                    next.run(request)
                },
            ));
            let mut endpoint = directory.endpoint("s");
            endpoint.policy.peer_policy = peer_policy;
            let serving =
                IpcServing::start(LocalIpcEndpoint::UnixDomainSocket(endpoint), router).await;
            let answer = ping(connect(&path).await).await;
            if expected_calls == 0 {
                assert_eq!(answer, "", "{case_label} must not answer");
            } else {
                assert_pong(&answer);
            }
            serving.stop().await;
            assert_eq!(
                calls.load(Ordering::Acquire),
                expected_calls,
                "{case_label}"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn b17_half_open_connections_release_their_slots_and_cannot_stall_shutdown() {
        let directory = PrivateDirectory::create("b17-slow");
        let path = directory.path.join("s");
        let mut endpoint = directory.endpoint("s");
        endpoint.policy = LocalIpcPolicy {
            max_concurrent_connections: NonZeroUsize::new(2).expect("two is not zero"),
            first_frame_deadline: DEADLINE,
            ..LocalIpcPolicy::standard()
        };
        let (ready, started) = oneshot::channel::<StopHandle>();
        let served = tokio::spawn(async move {
            let mut app = App::begin().open().await.expect("local IPC server opens");
            app.actor(EchoActor::default())
                .await
                .expect("the echo actor starts");
            let app = app.ready().await.expect("local IPC server is ready");
            let stop = app.stop_handle();
            app.serve_local_ipc(LocalIpcEndpoint::UnixDomainSocket(endpoint), move |_| {
                drop(ready.send(stop));
                ping_router()
            })
            .await
        });
        let stop = within(started).await.expect("local IPC server is ready");

        let opened = Instant::now();
        let slow = [half_open(&path).await, half_open(&path).await];
        assert_pong(&ping(connect(&path).await).await);
        assert!(
            opened.elapsed() >= DEADLINE,
            "a third connection must wait for a slot, answered after {:?}",
            opened.elapsed()
        );
        for stream in slow {
            assert_eq!(answer_of(stream).await, "");
        }

        // Connections are accepted in order, so the answered ping proves that the
        // half-open connection before it holds a slot when shutdown starts.
        let slow = half_open(&path).await;
        assert_pong(&ping(connect(&path).await).await);
        stop.stop();
        within(served)
            .await
            .expect("join local IPC server")
            .expect("clean shutdown despite a half-open connection");
        assert_eq!(answer_of(slow).await, "");
        assert!(!path.exists(), "the socket is unlinked on shutdown");
    }

    /// Serve `router` on loopback under [`DEADLINE`].
    async fn serve_loopback(router: Router, connections: NonZeroUsize) -> IpcServing {
        IpcServing::start(
            LocalIpcEndpoint::LoopbackV4Only {
                port: 0,
                policy: LoopbackIpcPolicy {
                    max_concurrent_connections: connections,
                    first_frame_deadline: DEADLINE,
                },
            },
            router,
        )
        .await
    }

    async fn connect_loopback(serving: &IpcServing) -> TcpStream {
        let BoundLocalIpcAddr::LoopbackV4(addr) = &serving.addr else {
            panic!("loopback endpoint, got {:?}", serving.addr);
        };
        within(TcpStream::connect(addr))
            .await
            .expect("connect to loopback")
    }

    #[tokio::test]
    async fn b17_an_idle_keep_alive_connection_frees_its_slot() {
        let serving = serve_loopback(ping_router(), NonZeroUsize::MIN).await;
        let mut idle = connect_loopback(&serving).await;
        let mut pong = [0; 512];
        // The connection may be used again before the deadline, which then starts over.
        for _ in 0..3 {
            within(idle.write_all(b"GET /ping HTTP/1.1\r\nHost: x\r\n\r\n"))
                .await
                .expect("write a keep-alive request");
            let read = within(idle.read(&mut pong)).await.expect("read the answer");
            assert!(pong[..read].ends_with(b"pong"), "{:?}", &pong[..read]);
            sleep(DEADLINE / 2).await;
        }
        let answered = Instant::now();
        assert_pong(&ping(connect_loopback(&serving).await).await);
        assert!(
            answered.elapsed() >= DEADLINE / 4,
            "the only slot was free after {:?}",
            answered.elapsed()
        );
        assert_eq!(answer_of(idle).await, "", "the idle connection is closed");
        serving.stop().await;
    }

    /// A background task drops the request body after the answer. Hyper then drains it, and
    /// its bytes look like a complete request head. They must not hold the only slot forever.
    #[tokio::test]
    async fn b17_unread_body_bytes_cannot_hold_a_slot() {
        let sent = Arc::new(Notify::new());
        let body_sent = Arc::clone(&sent);
        let router = ping_router().route(
            "/ignore",
            routing::post(async move |unread: Request| {
                drop(tokio::spawn(async move {
                    body_sent.notified().await;
                    drop(unread);
                }));
                "pong"
            }),
        );
        let serving = serve_loopback(router, NonZeroUsize::MIN).await;
        let mut unread = connect_loopback(&serving).await;
        within(unread.write_all(b"POST /ignore HTTP/1.1\r\nHost: x\r\nContent-Length: 3\r\n\r\n"))
            .await
            .expect("write the head");
        let mut pong = [0; 512];
        let read = within(unread.read(&mut pong))
            .await
            .expect("read the answer");
        assert!(pong[..read].ends_with(b"pong"), "{:?}", &pong[..read]);
        within(unread.write_all(b"x\n\n"))
            .await
            .expect("write the body");
        // Hyper keeps the connection only if the body is ready when it is dropped.
        sleep(DEADLINE / 6).await;
        sent.notify_one();

        let answered = Instant::now();
        let served = timeout(DEADLINE * 4, async {
            ping(connect_loopback(&serving).await).await
        })
        .await
        .expect("the deadline frees the only slot");
        assert_pong(&served);
        assert!(
            answered.elapsed() >= DEADLINE / 4,
            "the only slot was free after {:?}",
            answered.elapsed()
        );
        assert_eq!(answer_of(unread).await, "", "the connection is closed");
        serving.stop().await;
    }

    /// Hyper reads from the socket while it answers, so the deadline must not run out on a
    /// connection whose handler or response body is still busy.
    #[tokio::test]
    async fn b17_a_busy_connection_outlives_the_deadline() {
        let (reports, mut reported) = mpsc::channel(1);
        let router = ping_router()
            .route(
                "/slow",
                routing::get(async |_unread: Request| {
                    sleep(DEADLINE * 2).await;
                    "pong"
                }),
            )
            .route(
                "/stream",
                routing::get(async || {
                    let events = stream::unfold(0_u8, |sent| async move {
                        if sent == 2 {
                            return None;
                        }
                        sleep(DEADLINE * 2 * u32::from(sent)).await;
                        Some((Ok::<_, Infallible>(format!("event {sent};")), sent + 1))
                    });
                    Body::from_stream(events)
                }),
            )
            .route(
                "/upgrade",
                routing::get(async move |mut request: Request| {
                    let upgrading = hyper::upgrade::on(&mut request);
                    drop(tokio::spawn(async move {
                        let mut upgraded = upgrading.await.expect("the connection upgrades");
                        let mut received = [0; 4];
                        let mut unread = ReadBuf::new(&mut received);
                        let read =
                            poll_fn(|cx| Pin::new(&mut upgraded).poll_read(cx, unread.unfilled()))
                                .await
                                .map(|()| unread.filled().to_vec());
                        let _reported = reports.send(read).await;
                    }));
                    (
                        StatusCode::SWITCHING_PROTOCOLS,
                        [(UPGRADE, "test"), (CONNECTION, "upgrade")],
                    )
                }),
            );
        let serving = serve_loopback(router, NonZeroUsize::MIN).await;

        // The slow request arrives in full before the first answer is written.
        let mut pipelined = connect_loopback(&serving).await;
        within(pipelined.write_all(
            b"GET /ping HTTP/1.1\r\nHost: x\r\n\r\nGET /slow HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
        ))
        .await
        .expect("write two requests");
        let answers = answer_of(pipelined).await;
        assert_eq!(answers.matches("pong").count(), 2, "{answers:?}");

        // Hyper reads nothing while a handler leaves an expected body alone, so the deadline
        // passes unnoticed and must not cost the answer.
        let mut unread = connect_loopback(&serving).await;
        within(unread.write_all(
            b"GET /slow HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\nContent-Length: 3\r\nConnection: close\r\n\r\n",
        ))
        .await
        .expect("write the head");
        assert_pong(&answer_of(unread).await);

        let mut streamed = connect_loopback(&serving).await;
        within(streamed.write_all(b"GET /stream HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"))
            .await
            .expect("request the stream");
        let answer = answer_of(streamed).await;
        assert!(
            answer.contains("event 0;") && answer.contains("event 1;"),
            "{answer:?}"
        );

        let mut upgraded = connect_loopback(&serving).await;
        within(upgraded.write_all(
            b"GET /upgrade HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nUpgrade: test\r\n\r\n",
        ))
        .await
        .expect("request the upgrade");
        sleep(DEADLINE * 2).await;
        within(upgraded.write_all(b"late"))
            .await
            .expect("write after the upgrade");
        let read = within(reported.recv()).await.expect("the handler reports");
        assert_eq!(read.expect("the upgraded connection stays open"), b"late");
        drop(upgraded);
        serving.stop().await;
    }

    #[tokio::test]
    async fn b17_only_a_complete_request_head_ends_the_deadline() {
        let router = ping_router().route(
            "/slow",
            routing::get(async || {
                sleep(DEADLINE * 2).await;
                "pong"
            }),
        );
        let unlimited = NonZeroUsize::new(usize::MAX).expect("the maximum is not zero");
        let serving = serve_loopback(router, unlimited).await;
        let open = || connect_loopback(&serving);

        // A head split inside its final blank line ends the deadline, so a response
        // may take longer than it.
        for [first, second] in [
            [
                "GET /slow HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r",
                "\n",
            ],
            ["GET /slow HTTP/1.1\nHost: x\nConnection: close\n", "\n"],
        ] {
            let mut stream = open().await;
            stream.set_nodelay(true).expect("disable Nagle");
            within(stream.write_all(first.as_bytes()))
                .await
                .expect("write most of the head");
            sleep(DEADLINE / 6).await;
            within(stream.write_all(second.as_bytes()))
                .await
                .expect("write the rest of the head");
            assert_pong(&answer_of(stream).await);
        }

        // Blank lines before the request line are not a head.
        let mut blank = open().await;
        within(blank.write_all(b"\r\n\r\n"))
            .await
            .expect("write blank lines");
        assert_eq!(answer_of(blank).await, "");

        // Steady progress does not extend the deadline.
        let mut trickle = open().await;
        within(async {
            while trickle.write_all(b"G").await.is_ok() {
                sleep(DEADLINE / 20).await;
            }
        })
        .await;
        serving.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn b13_serve_client_ingress_serves_outbound_client_and_refuses_peer_layout() {
        let [mesh_addr] = reserve_localhost_addresses::<1>();
        let router_net = Network::router(endpoints(vec![mesh_addr.clone()]));
        let client_net = Network::client(endpoints(vec![mesh_addr.clone()]));
        let exposing_net = Network::client(endpoints(vec![mesh_addr.clone()]));
        let peer_net = Network::peer(None, Some(endpoints(vec![mesh_addr])));
        let router_aid = node_aid("EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
        let client_aid = node_aid("DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
        let dep = deployment("b13-client-ingress");

        // Start upstream mesh router hosting `EchoActor`.
        let mut upstream = within(
            App::begin()
                .test_identity(SimulatedMeshIdentity::new(
                    router_aid.clone(),
                    dep.clone(),
                    router_net,
                    0x5eed,
                ))
                .open(),
        )
        .await
        .expect("upstream router starts");
        within(upstream.actor(EchoActor::default().expose()))
            .await
            .expect("upstream router starts");
        let upstream = within(upstream.ready())
            .await
            .expect("upstream router starts");

        // Reserve an ephemeral loopback port for the edge client ingress listener.
        let [ingress_tcp] = reserve_localhost_addresses::<1>();
        let ingress_addr: SocketAddr = ingress_tcp
            .replace("localhost:", "127.0.0.1:")
            .parse()
            .expect("valid SocketAddr");
        let (ready_tx, ready_rx) = oneshot::channel::<StopHandle>();

        let dep_for_client = dep.clone();
        let router_aid_for_client = router_aid.clone();
        let ingress_task = tokio::spawn(async move {
            let app = App::begin()
                .test_identity(SimulatedMeshIdentity::new(
                    client_aid,
                    dep_for_client,
                    client_net,
                    0x5eed,
                ))
                .open()
                .await
                .expect("ingress client opens");
            let app = app.ready().await.expect("ingress client is ready");
            let remote = Arc::new(app.remote::<EchoActor>(router_aid_for_client));
            drop(ready_tx.send(app.stop_handle()));
            let router = Router::new().route(
                "/remote",
                routing::get(move || {
                    let remote = Arc::clone(&remote);
                    async move { remote.echo("edge".to_string()).await.expect("remote echo") }
                }),
            );
            app.serve_client_ingress(ingress_addr, router).await
        });

        let stop_handle = within(ready_rx).await.expect("ingress ready");
        let response = http_get_tcp(ingress_addr, "/remote").await;
        assert!(
            response.contains("200 OK") && response.contains("echo:edge"),
            "expected 200 OK + echo:edge from client ingress, got: {response}"
        );

        stop_handle.stop();
        within(ingress_task)
            .await
            .expect("join ingress")
            .expect("clean ingress shutdown");

        // Defect inversion: `Network::peer` MUST be refused with `RequiresClientLayout { observed: "peer" }`!
        Box::pin(assert_peer_layout_refused(dep.clone(), peer_net)).await;
        // Defect inversion: an application with an exposed actor MUST be refused!
        Box::pin(assert_exposed_actor_refused(dep, exposing_net)).await;

        within(upstream.shutdown())
            .await
            .expect("upstream clean shutdown");
    }

    async fn http_get_tcp(addr: SocketAddr, path: &str) -> String {
        // The stop handle is known before the ingress listens.
        let mut conn = within(async {
            loop {
                if let Ok(conn) = TcpStream::connect(addr).await {
                    return conn;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        within(conn.write_all(req.as_bytes()))
            .await
            .expect("write HTTP request");
        let mut response = String::new();
        within(conn.read_to_string(&mut response))
            .await
            .expect("read HTTP response");
        response
    }

    async fn assert_peer_layout_refused(dep: DeploymentId, peer_net: Network) {
        let app = within(
            App::begin()
                .test_identity(SimulatedMeshIdentity::new(
                    node_aid("EG5vYm9keQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
                    dep,
                    peer_net,
                    0x5eed,
                ))
                .open(),
        )
        .await
        .expect("the peer opens");
        let app = within(app.ready()).await.expect("the peer is ready");
        let peer_refusal = Box::pin(within(
            app.serve_client_ingress(([127, 0, 0, 1], 0).into(), Router::new()),
        ))
        .await;
        assert!(
            matches!(
                peer_refusal,
                Err(ServeError::RequiresClientLayout {
                    observed: bombay::remote::NetworkLayoutKind::Peer,
                    shutdown: Ok(())
                })
            ),
            "expected RequiresClientLayout(Peer), got {peer_refusal:?}"
        );
    }

    async fn assert_exposed_actor_refused(dep: DeploymentId, client_net: Network) {
        let mut app = within(
            App::begin()
                .test_identity(SimulatedMeshIdentity::new(
                    node_aid("EG5vYm9keQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
                    dep,
                    client_net,
                    0x5eed,
                ))
                .open(),
        )
        .await
        .expect("the client opens");
        within(app.actor(EchoActor::default().expose()))
            .await
            .expect("the exposed actor starts");
        let app = within(app.ready()).await.expect("the client is ready");
        let refusal = Box::pin(within(
            app.serve_client_ingress(([127, 0, 0, 1], 0).into(), Router::new()),
        ))
        .await;
        assert!(
            matches!(refusal, Err(ServeError::ExposesActors { shutdown: Ok(()) })),
            "expected ExposesActors, got {refusal:?}"
        );
    }
}
