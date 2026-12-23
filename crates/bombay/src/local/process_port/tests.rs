//! Admission refusals and leader custody that no actor event can show.

use core::num::{NonZeroU32, NonZeroUsize};
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;
use std::ffi::OsString;
use std::fs::File;
use std::io;
use std::os::fd::OwnedFd;
#[cfg(target_os = "linux")]
use std::os::fd::{AsRawFd, FromRawFd};
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;

use behavior::{EventLayer, Here, ItemSettlement, Never};
use communication::{Config, channel};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::time::{sleep, timeout};

use super::FramedProcessPort;
use super::spawn::SpawnedProcess;
#[cfg(target_os = "linux")]
use super::spawn::scrub_listed_descriptors_from;
use crate::local::execution::ActivationTasks;
use crate::local::mailbox::MailboxCapacity;
use crate::ports::process::{
    FrameCodecKind, InheritedDescriptor, InheritedDescriptors, ParentDeathSignal,
    ProcessCommandRejection, ProcessIsolationSession, ProcessPortCommand, ProcessPortEvent,
    ProcessSpawnSpec,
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
        group_termination: ProcessIsolationSession::standard(),
        parent_death,
        sandbox_wrapper: None,
        inherited_descriptors: InheritedDescriptors::default(),
    }
}

#[tokio::test]
async fn parent_death_signal_is_admitted_only_where_the_kernel_enforces_it() {
    let (control, _users, _consumer) = channel::<PortEvent, ()>(Config::new(1));
    let mut tasks = ActivationTasks::new();
    let mut port = FramedProcessPort::<u64>::new();
    let spec = shell(":", ParentDeathSignal::SigKillOnHostExit);

    let settlement = port.interpret_command::<PortEvent, Here>(
        ProcessPortCommand::Spawn {
            id: 7,
            spec: spec.clone(),
            initial_read_credit: NonZeroU32::MIN,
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

    let outcomes: Vec<_> = thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                while !stop.load(Ordering::Acquire) {
                    drop([(); 8].map(|()| File::open("/dev/null")));
                }
            });
        }
        let outcomes = (0..200)
            .map(|_| SpawnedProcess::spawn(&spec).err().map(|error| error.kind()))
            .collect();
        stop.store(true, Ordering::Release);
        outcomes
    });

    assert_eq!(outcomes, vec![Some(io::ErrorKind::NotFound); 200]);
}

/// Kernels without `close_range(CLOSE_RANGE_CLOEXEC)` take this path in the forked child.
#[cfg(target_os = "linux")]
#[test]
fn descriptor_listing_marks_every_open_descriptor_close_on_exec() {
    let source = File::open("/proc/self/stat").expect("open");
    // More entries than one 4096-byte listing buffer holds.
    let inheritable: Vec<OwnedFd> = (0..300)
        .map(|_| {
            // SAFETY: `source` is open and each duplicate gets one owner.
            unsafe { OwnedFd::from_raw_fd(libc::fcntl(source.as_raw_fd(), libc::F_DUPFD, 64)) }
        })
        .collect();
    // SAFETY: `fcntl` accepts any descriptor number.
    let flags = |fd: &OwnedFd| unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFD) };
    assert!(inheritable.iter().all(|fd| flags(fd) == 0));
    let first = inheritable[1].as_raw_fd();

    scrub_listed_descriptors_from(first).expect("scrub");

    assert_eq!(
        flags(&inheritable[0]),
        0,
        "a descriptor below the range stays"
    );
    assert!(
        inheritable[1..]
            .iter()
            .all(|fd| flags(fd) == libc::FD_CLOEXEC)
    );
}
