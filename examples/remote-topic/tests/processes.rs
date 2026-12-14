//! Real programs on one mTLS mesh: verified readings, a foreign certificate and a forged publisher.
#![allow(
    clippy::expect_used,
    reason = "test fixtures assert successful setup and acquired results"
)]

use std::fs;
use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use tempfile::TempDir;

const PROGRAM: &str = env!("CARGO_BIN_EXE_bombay-example-remote-topic");
const PUBLISHER: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECRET: &str = "1337";
const MATCH_MS: &str = "5000";
const RECEIVE_MS: &str = "30000";

fn certificates() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/transport-custody/certificates")
}

/// A publisher certificate directory issued by a root the deployment does not trust.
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

/// A subscribing program expecting `count` readings, killed and reaped if a test ends early.
struct Subscriber {
    child: Option<Child>,
    address: String,
}

impl Subscriber {
    fn start(count: u64) -> Self {
        let reserved = TcpListener::bind(("localhost", 0)).expect("a free local port");
        let address = format!("localhost:{}", reserved.local_addr().expect("bound").port());
        drop(reserved);
        let child = Command::new(PROGRAM)
            .args(["subscribe", &count.to_string(), RECEIVE_MS, &address])
            .arg(certificates())
            .arg(SECRET)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("the subscriber starts");
        let mut subscriber = Self {
            child: Some(child),
            address,
        };
        let running = subscriber.child.as_mut().expect("a running subscriber");
        let diagnostics = running.stderr.as_mut().expect("piped diagnostics");
        // One-byte buffer: later diagnostics stay in the pipe for `received`.
        let mut line = String::new();
        BufReader::with_capacity(1, diagnostics)
            .read_line(&mut line)
            .expect("a diagnostic line");
        assert_eq!(line, "topic subscribed\n");
        subscriber
    }

    fn publish(&self, count: u64, certificates: &Path, secret: &str) -> Output {
        Command::new(PROGRAM)
            .args(["publish", &count.to_string(), MATCH_MS, &self.address])
            .arg(certificates)
            .arg(secret)
            .output()
            .expect("the publisher runs")
    }

    /// Wait for the subscriber to receive its readings and exit.
    fn received(mut self) -> Output {
        self.child
            .take()
            .expect("a running subscriber")
            .wait_with_output()
            .expect("the subscriber exits")
    }
}

impl Drop for Subscriber {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            drop(child.kill());
            drop(child.wait());
        }
    }
}

fn printed(output: &Output) -> &str {
    std::str::from_utf8(&output.stdout).expect("UTF-8 output")
}

fn reading(id: u64, provenance: &str) -> String {
    format!("reading {id} from {PUBLISHER} as {provenance}, total {id}\n")
}

#[test]
fn published_readings_reach_the_subscriber_in_order_from_the_publisher_aid() {
    let subscriber = Subscriber::start(3);
    let published = subscriber.publish(3, &certificates(), SECRET);
    assert_eq!(published.status.code(), Some(0), "{published:?}");
    assert_eq!(
        printed(&published),
        "published reading 1 as sequence 0\n\
         published reading 2 as sequence 1\n\
         published reading 3 as sequence 2\n"
    );

    let received = subscriber.received();
    assert_eq!(received.status.code(), Some(0), "{received:?}");
    let expected = [
        reading(1, "Initial { sequence: 0 }"),
        reading(2, "InOrder"),
        reading(3, "InOrder"),
    ];
    assert_eq!(printed(&received), expected.concat());
}

#[test]
fn a_foreign_certificate_is_refused_and_publishes_nothing() {
    let subscriber = Subscriber::start(1);
    let foreign = foreign();
    let refused = subscriber.publish(1, foreign.path(), SECRET);
    assert_eq!(refused.status.code(), Some(1), "{refused:?}");
    assert_eq!(printed(&refused), "");
    let diagnostics = std::str::from_utf8(&refused.stderr).expect("UTF-8 diagnostics");
    assert_eq!(diagnostics, "topic refused: no subscriber matched\n");

    let published = subscriber.publish(1, &certificates(), SECRET);
    assert_eq!(published.status.code(), Some(0), "{published:?}");
    let received = subscriber.received();
    assert_eq!(received.status.code(), Some(0), "{received:?}");
    assert_eq!(printed(&received), reading(1, "Initial { sequence: 0 }"));
}

#[test]
fn a_wrong_secret_publisher_is_never_delivered() {
    let subscriber = Subscriber::start(2);
    let forged = subscriber.publish(1, &certificates(), "7");
    assert_eq!(forged.status.code(), Some(0), "{forged:?}");
    assert_eq!(printed(&forged), "published reading 1 as sequence 0\n");

    let published = subscriber.publish(2, &certificates(), SECRET);
    assert_eq!(published.status.code(), Some(0), "{published:?}");
    let received = subscriber.received();
    assert_eq!(received.status.code(), Some(0), "{received:?}");
    let expected = [reading(1, "Initial { sequence: 0 }"), reading(2, "InOrder")];
    assert_eq!(printed(&received), expected.concat());
}
