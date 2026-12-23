//! Integration and defect-inversion tests for Wave 2A:
//! - `B7`: `FramedProcessPort` (credit-paced framing, `env_clear()`, length-prefixed overflow
//!   protection, and OS `-pgid` grandchild kill-on-panic `D-RETIRE-1` custody).
//! - `B16`: child isolation (own session, descriptor inheritance and scrubbing, parent-death
//!   signal) and exit custody that no pipe holder or full `stdin` queue can stall.
//! - `B9`: `LocalIpcServer` / `App::serve_local_ipc` (`0600` Unix Domain Socket + unlink on
//!   shutdown, compatible with `App::identity(..)`).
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
    EnvOverride, FrameCodecKind, InheritedDescriptor, InheritedDescriptors, InvalidDescriptorError,
    ParentDeathSignal, ProcessExitDisposition, ProcessIsolationSession, ProcessPortCommand,
    ProcessPortEvent, ProcessSpawnSpec, TerminationSignal,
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

#[cfg(unix)]
#[tokio::test]
async fn b7_framed_process_port_credit_pacing_env_clear_and_oversize_rejection() {
    let (tx, mut rx) = mpsc::channel(32);
    let actor = ProcessHarnessActor { observed: tx }
        .stop_on_shutdown()
        .with_interpreter(FramedProcessPort::<u64>::factory());

    let app = within(App::new().actor(actor).start())
        .await
        .expect("app starts");
    let port_actor = app.actor::<StopOnShutdown<ProcessHarnessActor>, _>();
    let local = ActorRef::local(&port_actor);

    // 1. Spawn `sh -c 'echo "$ALLOWED:$HOST_SECRET"; read l1; echo "got:$l1"; read l2; echo "got:$l2"'`
    // with `env_clear()` + explicit `ALLOWED=yes` + `initial_read_credit = 1`.
    let spec = ProcessSpawnSpec {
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
        group_termination: ProcessIsolationSession::standard(),
        parent_death: ParentDeathSignal::Detached,
        sandbox_wrapper: None,
        inherited_descriptors: InheritedDescriptors::default(),
    };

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

    let app = within(App::new().actor(actor).start())
        .await
        .expect("app starts");
    let port_actor = app.actor::<StopOnShutdown<ProcessHarnessActor>, _>();
    let local = ActorRef::local(&port_actor);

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
    let app = within(App::new().actor(actor).start())
        .await
        .expect("app starts");
    let port_actor = app.actor::<StopOnShutdown<ProcessHarnessActor>, _>();
    let local = ActorRef::local(&port_actor);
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
    use std::net::SocketAddr;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    use std::sync::Arc;

    use bombay::http::{BoundLocalIpcAddr, LocalIpcEndpoint, Router, routing};
    use bombay::prelude::*;
    use bombay::remote::{DeploymentId, Network, NodeAid};
    use bombay::testing::SimulatedMeshIdentity;
    use bombay::{NoExposedActors, ServeError};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::oneshot;

    use crate::application_support::within;
    use crate::network_support::certificates::{Holder, deployment_roots, endpoints};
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

    const fn assert_no_exposed<T: NoExposedActors>() {}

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
        let server_net = Network::peer(
            Some(endpoints(&Holder::Recipient, vec![mesh_addr])),
            None,
            deployment_roots(),
        );
        let server_aid = node_aid("EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");

        let socket_path =
            std::env::temp_dir().join(format!("bombay-b9-ipc-{}.sock", std::process::id()));
        let socket_path_for_test = socket_path.clone();
        let (ready_tx, ready_rx) = oneshot::channel::<StopHandle>();

        let server_task = tokio::spawn(async move {
            App::new()
                .test_identity(SimulatedMeshIdentity::new(
                    server_aid,
                    deployment("b9-local-ipc"),
                    server_net,
                    0x5eed,
                ))
                .actor(EchoActor::default().expose())
                .serve_local_ipc(
                    LocalIpcEndpoint::UnixDomainSocket { path: socket_path },
                    move |app, bound| {
                        assert!(matches!(bound, BoundLocalIpcAddr::UnixDomainSocket(_)));
                        let echo = app.actor::<EchoActor, _>();
                        let stop = app.stop_handle();
                        drop(ready_tx.send(stop));
                        Router::new().route(
                            "/ping",
                            routing::get(move || {
                                let echo = echo.clone();
                                async move { echo.echo("uds".to_string()).await.expect("echo") }
                            }),
                        )
                    },
                )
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
        let regular_path =
            std::env::temp_dir().join(format!("bombay-b9-regular-{}.txt", std::process::id()));
        let symlink_path =
            std::env::temp_dir().join(format!("bombay-b9-symlink-{}.sock", std::process::id()));
        std::fs::write(&regular_path, b"keep-me").expect("write regular file");
        drop(std::fs::remove_file(&symlink_path));
        std::os::unix::fs::symlink(&regular_path, &symlink_path).expect("create symlink");

        let reg_err = bombay::http::LocalIpcServer::bind(LocalIpcEndpoint::UnixDomainSocket {
            path: regular_path.clone(),
        })
        .await
        .err()
        .expect("regular file at UDS path must be refused");
        assert_eq!(reg_err.kind(), std::io::ErrorKind::AlreadyExists);

        let sym_err = bombay::http::LocalIpcServer::bind(LocalIpcEndpoint::UnixDomainSocket {
            path: symlink_path.clone(),
        })
        .await
        .err()
        .expect("symlink at UDS path must be refused");
        assert_eq!(sym_err.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(
            std::fs::read(&regular_path).expect("victim file untouched"),
            b"keep-me"
        );
        drop(std::fs::remove_file(&symlink_path));
        drop(std::fs::remove_file(&regular_path));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn b13_serve_client_ingress_serves_outbound_client_and_refuses_peer_layout() {
        let [mesh_addr] = reserve_localhost_addresses::<1>();
        let router_net = Network::router(
            endpoints(&Holder::Recipient, vec![mesh_addr.clone()]),
            None,
            deployment_roots(),
        );
        let client_net = Network::client(
            endpoints(&Holder::Caller, vec![mesh_addr.clone()]),
            deployment_roots(),
        );
        let peer_net = Network::peer(
            None,
            Some(endpoints(&Holder::Caller, vec![mesh_addr])),
            deployment_roots(),
        );
        let router_aid = node_aid("EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
        let client_aid = node_aid("DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
        let dep = deployment("b13-client-ingress");

        // Start upstream mesh router hosting `EchoActor`.
        let upstream = within(
            App::new()
                .test_identity(SimulatedMeshIdentity::new(
                    router_aid.clone(),
                    dep.clone(),
                    router_net,
                    0x5eed,
                ))
                .actor(EchoActor::default().expose())
                .start(),
        )
        .await
        .expect("upstream router starts");

        // Reserve an ephemeral loopback port for the edge client ingress listener.
        let [ingress_tcp] = reserve_localhost_addresses::<1>();
        let ingress_addr: SocketAddr = ingress_tcp
            .replace("localhost:", "127.0.0.1:")
            .parse()
            .expect("valid SocketAddr");
        let (ready_tx, ready_rx) = oneshot::channel::<StopHandle>();
        assert_no_exposed::<()>();

        let dep_for_client = dep.clone();
        let router_aid_for_client = router_aid.clone();
        let ingress_task = tokio::spawn(async move {
            App::new()
                .test_identity(SimulatedMeshIdentity::new(
                    client_aid,
                    dep_for_client,
                    client_net,
                    0x5eed,
                ))
                .serve_client_ingress(ingress_addr, move |app| {
                    let remote = Arc::new(app.remote::<EchoActor>(router_aid_for_client));
                    drop(ready_tx.send(app.stop_handle()));
                    Router::new().route(
                        "/remote",
                        routing::get(move || {
                            let remote = Arc::clone(&remote);
                            async move { remote.echo("edge".to_string()).await.expect("remote echo") }
                        }),
                    )
                })
                .await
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
        Box::pin(assert_peer_layout_refused(dep, peer_net)).await;

        within(upstream.shutdown())
            .await
            .expect("upstream clean shutdown");
    }

    async fn http_get_tcp(addr: SocketAddr, path: &str) -> String {
        let mut conn = within(tokio::net::TcpStream::connect(addr))
            .await
            .expect("connect ingress");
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
        let peer_refusal = Box::pin(within(
            App::new()
                .test_identity(SimulatedMeshIdentity::new(
                    node_aid("EG5vYm9keQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
                    dep,
                    peer_net,
                    0x5eed,
                ))
                .serve_client_ingress(([127, 0, 0, 1], 0).into(), |_app| Router::new()),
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
}
