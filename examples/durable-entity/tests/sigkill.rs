//! A committed command survives a real `SIGKILL` of the process that committed it.

use std::io::{BufRead, BufReader};
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};

struct Example(Child);

impl Example {
    fn start(directory: &Path, hold: bool) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_bombay-example-durable-entity"));
        command.arg(directory).stdout(Stdio::piped());
        if hold {
            command.arg("hold");
        }
        Self(command.spawn().expect("start the example process"))
    }

    fn committed(&mut self) -> String {
        let stdout = self.0.stdout.take().expect("piped stdout");
        let mut line = String::new();
        BufReader::new(stdout)
            .read_line(&mut line)
            .expect("read the commit line");
        line.trim().to_owned()
    }
}

impl Drop for Example {
    fn drop(&mut self) {
        drop(self.0.kill());
        drop(self.0.wait());
    }
}

#[test]
fn committed_total_survives_sigkill_restarts() {
    let directory = tempfile::tempdir().expect("isolated Fjall directory");
    for expected in ["committed 1", "committed 2"] {
        let mut example = Example::start(directory.path(), true);
        assert_eq!(example.committed(), expected);
        example
            .0
            .kill()
            .expect("SIGKILL after the commit was reported");
        let status = example.0.wait().expect("reap the killed process");
        assert_eq!(
            status.signal(),
            Some(9),
            "terminated by SIGKILL: {status:?}"
        );
    }
    let mut last = Example::start(directory.path(), false);
    assert_eq!(last.committed(), "committed 3");
    assert!(last.0.wait().expect("final process exits").success());
}
