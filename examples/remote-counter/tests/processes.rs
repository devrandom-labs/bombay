//! Two real programs on one mTLS mesh: a call, a foreign certificate and a wrong-secret peer.
#![allow(
    clippy::expect_used,
    reason = "test fixtures assert successful setup and acquired results"
)]

use std::fs;
use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStderr, Command, Output, Stdio};
use tempfile::TempDir;

const PROGRAM: &str = env!("CARGO_BIN_EXE_bombay-example-remote-counter");
const SECRET: &str = "1337";
const WAIT_MS: &str = "3000";

fn certificates() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/transport-custody/certificates")
}

/// A caller certificate directory issued by a root the deployment does not trust.
fn foreign() -> TempDir {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let source = certificates().join("foreign");
    for (from, to) in [
        ("root-ca.pem", "root-ca.pem"),
        ("localhost-certificate.pem", "caller-certificate.pem"),
        ("localhost-private-key.pem", "caller-private-key.pem"),
    ] {
        fs::copy(source.join(from), directory.path().join(to)).expect("a copied credential");
    }
    directory
}

/// A serving program, killed and reaped if a test ends without closing it.
struct Server {
    child: Child,
    address: String,
}

impl Server {
    fn start() -> Self {
        let reserved = TcpListener::bind(("localhost", 0)).expect("a free local port");
        let address = format!("localhost:{}", reserved.local_addr().expect("bound").port());
        drop(reserved);
        let mut child = Command::new(PROGRAM)
            .args(["serve", &address])
            .arg(certificates())
            .arg(SECRET)
            .stdin(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("the server starts");
        let stderr = child.stderr.take().expect("piped diagnostics");
        assert_eq!(first_line(stderr), "counter serving");
        Self { child, address }
    }

    fn call(&self, certificates: &Path, secret: &str) -> Output {
        Command::new(PROGRAM)
            .args(["call", WAIT_MS, &self.address])
            .arg(certificates)
            .arg(secret)
            .output()
            .expect("the customer runs")
    }

    fn stop(mut self) -> bool {
        drop(self.child.stdin.take());
        self.child.wait().expect("the server exits").success()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        drop(self.child.kill());
        drop(self.child.wait());
    }
}

fn first_line(stderr: ChildStderr) -> String {
    let mut line = String::new();
    BufReader::new(stderr)
        .read_line(&mut line)
        .expect("a diagnostic line");
    line.trim_end().to_owned()
}

fn printed(output: &Output) -> &str {
    std::str::from_utf8(&output.stdout).expect("UTF-8 output")
}

#[test]
fn a_customer_increments_the_served_counter_over_the_mesh() {
    let server = Server::start();
    let called = server.call(&certificates(), SECRET);
    assert_eq!(called.status.code(), Some(0), "{called:?}");
    assert_eq!(printed(&called), "counter value: 1\n");
    assert!(server.stop(), "the server retires cleanly");
}

#[test]
fn a_foreign_certificate_is_refused_and_the_counter_never_moves() {
    let server = Server::start();
    let foreign = foreign();
    let refused = server.call(foreign.path(), SECRET);
    assert_eq!(refused.status.code(), Some(1), "{refused:?}");
    assert_eq!(printed(&refused), "");

    let called = server.call(&certificates(), SECRET);
    assert_eq!(printed(&called), "counter value: 1\n", "{called:?}");
    assert!(server.stop(), "the server retires cleanly");
}

#[test]
fn a_wrong_secret_peer_is_refused_during_discovery_and_the_counter_never_moves() {
    let server = Server::start();
    let refused = server.call(&certificates(), "7");
    assert_eq!(refused.status.code(), Some(1), "{refused:?}");
    assert_eq!(printed(&refused), "");
    assert!(
        std::str::from_utf8(&refused.stderr)
            .expect("UTF-8 stderr")
            .contains("counter refused:"),
        "{refused:?}"
    );

    let called = server.call(&certificates(), SECRET);
    assert_eq!(printed(&called), "counter value: 1\n", "{called:?}");
    assert!(server.stop(), "the server retires cleanly");
}
