//! Separate-OS-binary mutual-TLS Zenoh backend for the shared `SIM-09` parity suite.
//!
//! Spawns genuine separate OS child processes (`remote_adapter::parity::zenoh_parity_peer`)
//! communicating over real loopback mTLS Zenoh TCP sockets, strips `RUST_LOG` and drains
//! child `stderr` in a bounded background thread to prevent pipe deadlock under Nix trace
//! logging, and enforces bounded per-phase timeouts with `Drop`-safe child cleanup.

use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::{Mutex, OnceLock, PoisonError, mpsc};
use std::thread::{self, JoinHandle};

use serde::Serialize;

use super::network_support::certificates::directory as certs_directory;
use super::network_support::network::reserve_localhost_addresses;
use super::peer::{
    CallerCommand, ENV_ADDR, ENV_CASE, ENV_CERTS, ENV_GENERATION, ENV_ROLE, EVENT_PREFIX,
    HostCommand, PeerEvent, PeerReady, PeerReport, PeerRole, READY_PREFIX, REPORT_PREFIX,
};
use super::scenario::{
    IsolationDomain, ParityCase, ParityRunner, ParityTranscript, RuntimeEpochTransition,
};

const PEER_TEST_NAME: &str = "remote_adapter::parity::zenoh_parity_peer";
pub(super) const PHASE_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_STDERR_BYTES: usize = 64 * 1024;
const STDOUT_CHANNEL_CAPACITY: usize = 256;

/// Separate-OS-binary mTLS Zenoh implementation of [`ParityRunner`].
pub(super) struct ZenohBinaryRunner;

impl ParityRunner for ZenohBinaryRunner {
    fn execute(&self, case: ParityCase) -> ParityTranscript {
        let addr = allocate_unique_localhost_addr();
        match case {
            ParityCase::AuthorizedRoundTrip
            | ParityCase::AuthenticatedDenialPreservesState
            | ParityCase::ForgedProofYieldsUncertainAndNoMutation => {
                execute_direct_case(case, &addr)
            }
            ParityCase::VolatileRestartAdvancesRuntimeAndFencesStaleTraffic => {
                execute_volatile_restart(&addr)
            }
            ParityCase::AuthorizedStopAndDeniedStopWithSiblingProgress => {
                execute_authorized_stop(&addr)
            }
            ParityCase::LostLinkYieldsUncertainAndPreservesCustody => execute_lost_link(&addr),
            ParityCase::SaturatedShutdownAndStaleReplayIsolation => {
                execute_saturated_shutdown(&addr)
            }
        }
    }
}

pub(super) fn allocate_unique_localhost_addr() -> String {
    static USED_PORTS: OnceLock<Mutex<BTreeSet<u16>>> = OnceLock::new();
    let used = USED_PORTS.get_or_init(|| Mutex::new(BTreeSet::new()));
    for _ in 0..64 {
        let [candidate] = reserve_localhost_addresses::<1>();
        let port: u16 = candidate
            .rsplit(':')
            .next()
            .expect("host:port format")
            .parse()
            .expect("numeric port");
        let inserted = {
            let mut guard = used.lock().unwrap_or_else(PoisonError::into_inner);
            guard.insert(port)
        };
        if inserted {
            return candidate;
        }
    }
    panic!("could not reserve a unique localhost port for parity test")
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ChildBanner {
    Unseen,
    RunningOne,
    RunningZero,
}

pub(super) struct ChildGuard {
    label: String,
    child: Child,
    stdin: Option<ChildStdin>,
    stdout_rx: Option<mpsc::Receiver<String>>,
    stdout_thread: Option<JoinHandle<()>>,
    stderr_thread: Option<JoinHandle<String>>,
    banner: ChildBanner,
    captured_stdout: Vec<String>,
}

impl ChildGuard {
    fn spawn(case: ParityCase, role: PeerRole, addr: &str, generation: u8) -> Self {
        let case_json = serde_json::to_string(&case).expect("serialize ParityCase");
        let role_str = match role {
            PeerRole::Caller => "caller",
            PeerRole::Host => "host",
        };
        let envs = BTreeMap::from([
            (ENV_ROLE, role_str.to_owned()),
            (ENV_CASE, case_json),
            (ENV_ADDR, addr.to_owned()),
            (ENV_CERTS, certs_directory().display().to_string()),
            (ENV_GENERATION, generation.to_string()),
        ]);
        Self::spawn_test(
            format!("{case:?}/{role_str}/gen{generation}"),
            PEER_TEST_NAME,
            &envs,
        )
    }

    /// Re-invoke this test binary running only the ignored child entry `test_name`.
    pub(super) fn spawn_test(
        label: String,
        test_name: &str,
        envs: &BTreeMap<&'static str, String>,
    ) -> Self {
        let exe = std::env::current_exe().expect("resolve current test binary");
        let mut child = Command::new(exe)
            .args([
                "--exact",
                test_name,
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env_remove("RUST_LOG")
            .env("LLVM_PROFILE_FILE", "/dev/null")
            .envs(envs)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn parity OS peer child");

        let stdin = child.stdin.take();
        let stdout = child.stdout.take().expect("child stdout piped");
        let stderr = child.stderr.take().expect("child stderr piped");

        let (stdout_tx, stdout_rx) = mpsc::sync_channel(STDOUT_CHANNEL_CAPACITY);
        let stdout_thread = thread::spawn(move || {
            let reader = BufReader::new(stdout);
            for line in reader.lines() {
                let Ok(text) = line else {
                    break;
                };
                if stdout_tx.send(text).is_err() {
                    break;
                }
            }
        });
        let stderr_thread = thread::spawn(move || drain_bounded_stderr(stderr));

        Self {
            label,
            child,
            stdin,
            stdout_rx: Some(stdout_rx),
            stdout_thread: Some(stdout_thread),
            stderr_thread: Some(stderr_thread),
            banner: ChildBanner::Unseen,
            captured_stdout: Vec::new(),
        }
    }

    pub(super) fn send_command<CommandPayload: Serialize>(&mut self, command: &CommandPayload) {
        let encoded = serde_json::to_string(command).expect("serialize peer command");
        let write_result = {
            let Some(stdin) = self.stdin.as_mut() else {
                let diagnostics = self.kill_and_collect_diagnostics();
                panic!(
                    "{}: stdin already closed before sending {encoded}\n{diagnostics}",
                    self.label
                );
            };
            writeln!(stdin, "{encoded}").and_then(|()| stdin.flush())
        };
        if let Err(error) = write_result {
            let diagnostics = self.kill_and_collect_diagnostics();
            panic!(
                "{}: failed to send command {encoded}: {error}\n{diagnostics}",
                self.label
            );
        }
    }

    pub(super) fn next_stdout_line(&mut self) -> Option<String> {
        let recv_result = self.stdout_rx.as_ref()?.recv_timeout(PHASE_TIMEOUT);
        match recv_result {
            Ok(line) => {
                if line.trim() == "running 0 tests" {
                    self.banner = ChildBanner::RunningZero;
                } else if line.trim() == "running 1 test" && self.banner == ChildBanner::Unseen {
                    self.banner = ChildBanner::RunningOne;
                }
                self.captured_stdout.push(line.clone());
                Some(line)
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => None,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                let diagnostics = self.kill_and_collect_diagnostics();
                panic!(
                    "{}: timed out after {:?} waiting for stdout line\n{diagnostics}",
                    self.label, PHASE_TIMEOUT
                );
            }
        }
    }

    fn wait_ready(&mut self, expected_role: PeerRole) -> PeerReady {
        while let Some(line) = self.next_stdout_line() {
            if let Some(pos) = line.find(READY_PREFIX) {
                let rest = &line[pos + READY_PREFIX.len()..];
                let ready: PeerReady = serde_json::from_str(rest).expect("valid PeerReady JSON");
                assert_eq!(ready.role, expected_role, "{}: unexpected role", self.label);
                return ready;
            }
        }
        let diagnostics = self.kill_and_collect_diagnostics();
        panic!(
            "{}: child exited before emitting {READY_PREFIX}\n{diagnostics}",
            self.label
        );
    }

    fn wait_event(&mut self, expected_kind: &str) {
        while let Some(line) = self.next_stdout_line() {
            if let Some(pos) = line.find(EVENT_PREFIX) {
                let rest = &line[pos + EVENT_PREFIX.len()..];
                let event: PeerEvent = serde_json::from_str(rest).expect("valid PeerEvent JSON");
                if event.kind == expected_kind {
                    return;
                }
            }
        }
        let diagnostics = self.kill_and_collect_diagnostics();
        panic!(
            "{}: child exited before emitting event `{expected_kind}`\n{diagnostics}",
            self.label
        );
    }

    fn wait_report_and_exit(mut self) -> PeerReport {
        let mut report = None;
        while let Some(line) = self.next_stdout_line() {
            if let Some(pos) = line.find(REPORT_PREFIX) {
                let rest = &line[pos + REPORT_PREFIX.len()..];
                report =
                    Some(serde_json::from_str::<PeerReport>(rest).expect("valid PeerReport JSON"));
                break;
            }
        }
        drop(self.stdin.take());
        while self.next_stdout_line().is_some() {}
        drop(self.stdout_rx.take());
        let status = self.child.wait().expect("wait for parity child");
        if let Some(handle) = self.stdout_thread.take() {
            drop(handle.join());
        }
        let stderr_text = self
            .stderr_thread
            .take()
            .and_then(|handle| handle.join().ok())
            .unwrap_or_default();
        assert!(
            status.success(),
            "{}: child exited with {status}\nstdout:\n{}\nstderr:\n{stderr_text}",
            self.label,
            self.captured_stdout.join("\n")
        );
        assert_eq!(
            self.banner,
            ChildBanner::RunningOne,
            "{}: child stdout must confirm `running 1 test` and never `running 0 tests`\nstdout:\n{}\nstderr:\n{stderr_text}",
            self.label,
            self.captured_stdout.join("\n")
        );
        report.unwrap_or_else(|| {
            panic!(
                "{}: child exited cleanly without {REPORT_PREFIX}\nstdout:\n{}\nstderr:\n{stderr_text}",
                self.label,
                self.captured_stdout.join("\n")
            )
        })
    }

    fn drain_and_close_stdout_rx(&mut self) {
        if let Some(rx) = self.stdout_rx.take() {
            for _ in 0..STDOUT_CHANNEL_CAPACITY {
                let Ok(line) = rx.try_recv() else {
                    break;
                };
                self.captured_stdout.push(line);
            }
            drop(rx);
        }
    }

    pub(super) fn kill_and_collect_diagnostics(&mut self) -> String {
        drop(self.stdin.take());
        drop(self.child.kill());
        drop(self.child.wait());
        self.drain_and_close_stdout_rx();
        if let Some(handle) = self.stdout_thread.take() {
            drop(handle.join());
        }
        let stderr_text = self
            .stderr_thread
            .take()
            .and_then(|handle| handle.join().ok())
            .unwrap_or_default();
        format!(
            "stdout:\n{}\nstderr:\n{stderr_text}",
            self.captured_stdout.join("\n")
        )
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        drop(self.stdin.take());
        drop(self.child.kill());
        drop(self.child.wait());
        self.drain_and_close_stdout_rx();
        if let Some(handle) = self.stdout_thread.take() {
            drop(handle.join());
        }
        if let Some(handle) = self.stderr_thread.take() {
            drop(handle.join());
        }
    }
}

fn drain_bounded_stderr(mut stderr: impl Read) -> String {
    let mut buf = Vec::new();
    let mut chunk = [0_u8; 4096];
    loop {
        match stderr.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(read) => {
                if buf.len() < MAX_STDERR_BYTES {
                    let remaining = MAX_STDERR_BYTES - buf.len();
                    let take = read.min(remaining);
                    buf.extend_from_slice(&chunk[..take]);
                }
            }
        }
    }
    String::from_utf8_lossy(&buf).into_owned()
}

// ---------------------------------------------------------------------------
// Per-case orchestration over genuine separate OS binaries
// ---------------------------------------------------------------------------

fn execute_direct_case(case: ParityCase, addr: &str) -> ParityTranscript {
    let mut caller = ChildGuard::spawn(case, PeerRole::Caller, addr, 1);
    let caller_ready = caller.wait_ready(PeerRole::Caller);

    let mut host = ChildGuard::spawn(case, PeerRole::Host, addr, 1);
    let host_ready = host.wait_ready(PeerRole::Host);

    caller.send_command(&CallerCommand::RunDirectCase);
    let caller_report = caller.wait_report_and_exit();

    host.send_command(&HostCommand::Shutdown);
    let host_report = host.wait_report_and_exit();

    ParityTranscript {
        case,
        settlements: caller_report.settlements,
        host_counter_after: host_report.host_counter_after,
        sibling_counter_after: host_report.sibling_counter_after,
        runtime_transition: RuntimeEpochTransition::Stable,
        isolation: IsolationDomain::SeparateOsBinaries {
            caller_pid: caller_ready.pid,
            host_pid: host_ready.pid,
        },
    }
}

fn execute_volatile_restart(addr: &str) -> ParityTranscript {
    let case = ParityCase::VolatileRestartAdvancesRuntimeAndFencesStaleTraffic;
    let mut caller = ChildGuard::spawn(case, PeerRole::Caller, addr, 1);
    let caller_ready = caller.wait_ready(PeerRole::Caller);

    let mut host_gen1 = ChildGuard::spawn(case, PeerRole::Host, addr, 1);
    let gen1_ready = host_gen1.wait_ready(PeerRole::Host);

    caller.send_command(&CallerCommand::CacheAndIncrement { by: 4 });
    caller.wait_event("step_done");

    host_gen1.send_command(&HostCommand::Shutdown);
    let gen1_report = host_gen1.wait_report_and_exit();
    assert_eq!(gen1_report.host_counter_after, 4);

    // Boot fresh volatile host OS process on the exact same NodeAid.
    let mut host_gen2 = ChildGuard::spawn(case, PeerRole::Host, addr, 2);
    let gen2_ready = host_gen2.wait_ready(PeerRole::Host);
    assert_ne!(
        gen1_ready.pid, gen2_ready.pid,
        "volatile restart must spawn a distinct gen-2 OS process"
    );

    caller.send_command(&CallerCommand::AwaitGen2AndVerifyStaleFenced {
        stale_by: 99,
        fresh_by: 2,
    });
    let caller_report = caller.wait_report_and_exit();

    host_gen2.send_command(&HostCommand::Shutdown);
    let gen2_report = host_gen2.wait_report_and_exit();

    ParityTranscript {
        case,
        settlements: caller_report.settlements,
        host_counter_after: gen2_report.host_counter_after,
        sibling_counter_after: gen2_report.sibling_counter_after,
        runtime_transition: RuntimeEpochTransition::Advanced,
        isolation: IsolationDomain::SeparateOsBinaries {
            caller_pid: caller_ready.pid,
            host_pid: gen2_ready.pid,
        },
    }
}

fn execute_authorized_stop(addr: &str) -> ParityTranscript {
    let case = ParityCase::AuthorizedStopAndDeniedStopWithSiblingProgress;
    let mut caller = ChildGuard::spawn(case, PeerRole::Caller, addr, 1);
    let caller_ready = caller.wait_ready(PeerRole::Caller);

    let mut host = ChildGuard::spawn(case, PeerRole::Host, addr, 1);
    let host_ready = host.wait_ready(PeerRole::Host);

    caller.send_command(&CallerCommand::StopPhaseDenied);
    caller.wait_event("denied_stop_done");

    host.send_command(&HostCommand::AssertNotStopped);
    host.wait_event("still_running");

    caller.send_command(&CallerCommand::StopPhaseAuthorized);
    let caller_report = caller.wait_report_and_exit();

    host.send_command(&HostCommand::Shutdown);
    let host_report = host.wait_report_and_exit();

    ParityTranscript {
        case,
        settlements: caller_report.settlements,
        host_counter_after: host_report.host_counter_after,
        sibling_counter_after: host_report.sibling_counter_after,
        runtime_transition: RuntimeEpochTransition::Stable,
        isolation: IsolationDomain::SeparateOsBinaries {
            caller_pid: caller_ready.pid,
            host_pid: host_ready.pid,
        },
    }
}

fn execute_lost_link(addr: &str) -> ParityTranscript {
    let case = ParityCase::LostLinkYieldsUncertainAndPreservesCustody;
    let mut caller = ChildGuard::spawn(case, PeerRole::Caller, addr, 1);
    let caller_ready = caller.wait_ready(PeerRole::Caller);

    let mut host = ChildGuard::spawn(case, PeerRole::Host, addr, 1);
    let host_ready = host.wait_ready(PeerRole::Host);

    caller.send_command(&CallerCommand::LostLinkStart {
        initial_by: 2,
        gated_by: 5,
    });
    host.wait_event("admitted");
    caller.wait_event("uncertain_observed");

    host.send_command(&HostCommand::ReleaseGate);
    host.wait_event("gate_released");

    caller.send_command(&CallerCommand::LostLinkFinish { sibling_by: 1 });
    let caller_report = caller.wait_report_and_exit();

    host.send_command(&HostCommand::Shutdown);
    let host_report = host.wait_report_and_exit();

    ParityTranscript {
        case,
        settlements: caller_report.settlements,
        host_counter_after: host_report.host_counter_after,
        sibling_counter_after: host_report.sibling_counter_after,
        runtime_transition: RuntimeEpochTransition::Stable,
        isolation: IsolationDomain::SeparateOsBinaries {
            caller_pid: caller_ready.pid,
            host_pid: host_ready.pid,
        },
    }
}

fn execute_saturated_shutdown(addr: &str) -> ParityTranscript {
    let case = ParityCase::SaturatedShutdownAndStaleReplayIsolation;
    let mut caller = ChildGuard::spawn(case, PeerRole::Caller, addr, 1);
    let caller_ready = caller.wait_ready(PeerRole::Caller);

    let mut host_gen1 = ChildGuard::spawn(case, PeerRole::Host, addr, 1);
    let gen1_ready = host_gen1.wait_ready(PeerRole::Host);

    caller.send_command(&CallerCommand::SaturateFour);
    host_gen1.wait_event("saturated");

    host_gen1.send_command(&HostCommand::ReleaseAndShutdown);
    let gen1_report = host_gen1.wait_report_and_exit();
    assert_eq!(gen1_report.host_counter_after, 1);
    caller.wait_event("saturated_settled");

    let mut host_gen2 = ChildGuard::spawn(case, PeerRole::Host, addr, 2);
    let gen2_ready = host_gen2.wait_ready(PeerRole::Host);
    assert_ne!(
        gen1_ready.pid, gen2_ready.pid,
        "C-04 restart must spawn a distinct gen-2 OS process"
    );

    caller.send_command(&CallerCommand::VerifyGen2StaleFenced);
    let caller_report = caller.wait_report_and_exit();

    host_gen2.send_command(&HostCommand::Shutdown);
    let gen2_report = host_gen2.wait_report_and_exit();

    ParityTranscript {
        case,
        settlements: caller_report.settlements,
        host_counter_after: gen2_report.host_counter_after,
        sibling_counter_after: gen2_report.sibling_counter_after,
        runtime_transition: RuntimeEpochTransition::Advanced,
        isolation: IsolationDomain::SeparateOsBinaries {
            caller_pid: caller_ready.pid,
            host_pid: gen2_ready.pid,
        },
    }
}
