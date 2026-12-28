//! A Counter served on one node and called from another over the mTLS mesh.
use bombay::blocking::{self, BlockingError};
use bombay::prelude::*;
use bombay::remote::{ConnectionEndpoints, CredentialSource, DeploymentId, Network};
use bombay::testing::SimulatedMeshIdentity;
use std::env;
use std::error::Error;
use std::fmt::Display;
use std::io::{self, Read, stdin};
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

const SERVER: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CUSTOMER: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const USAGE: &str = "usage: remote-counter (serve | call WAIT_MS) HOST:PORT CERTIFICATES SECRET";

#[derive(Debug, Default)]
struct Counter {
    value: u64,
}

#[bombay::actor(remote)]
impl Counter {
    fn increment(&mut self) -> Option<u64> {
        self.value = self.value.checked_add(1)?;
        Some(self.value)
    }
}

enum Role {
    Serve,
    Call(Duration),
}

/// The node identity of `role`, proving with `secret` over the certificates in `directory`.
fn identity(role: &Role, address: &str, directory: &Path, secret: u64) -> SimulatedMeshIdentity {
    let (node, holder) = match role {
        Role::Serve => (SERVER, "recipient"),
        Role::Call(_) => (CUSTOMER, "caller"),
    };
    let endpoints = ConnectionEndpoints {
        addresses: vec![address.to_owned()],
        certificate: CredentialSource::File(directory.join(format!("{holder}-certificate.pem"))),
        private_key: CredentialSource::File(directory.join(format!("{holder}-private-key.pem"))),
    };
    let roots = CredentialSource::File(directory.join("root-ca.pem"));
    let network = match role {
        Role::Serve => Network::peer(Some(endpoints), None, roots),
        Role::Call(_) => Network::peer(None, Some(endpoints), roots),
    };
    let deployment = DeploymentId::try_from(Box::from("remote-counter")).expect("a deployment");
    SimulatedMeshIdentity::new(
        node.parse().expect("a node AID"),
        deployment,
        network,
        secret,
    )
}

/// Wait until the operator closes standard input.
async fn closed_input() -> Result<io::Result<usize>, BlockingError> {
    blocking::run(|| stdin().lock().read_to_end(&mut Vec::new())).await
}

async fn serve(identity: SimulatedMeshIdentity) -> Result<ExitCode, Box<dyn Error>> {
    let app = App::new()
        .test_identity(identity)
        .actor(Counter::default().expose());
    let app = app.start().await?;
    eprintln!("counter serving");
    closed_input().await??;
    let stopped = app.shutdown().await;
    Ok(stopped.map_or_else(|failed| refused_with(&failed), |()| ExitCode::SUCCESS))
}

async fn call(identity: SimulatedMeshIdentity, wait: Duration) -> Result<ExitCode, Box<dyn Error>> {
    let app = App::new().test_identity(identity).start().await?;
    let counter = app.remote::<Counter>(SERVER.parse().expect("a server AID"));
    let outcome = counter.with_timeout(wait).increment().await;
    let shutdown = app.shutdown().await;
    let code = match outcome {
        Ok(Some(value)) => {
            println!("counter value: {value}");
            if let Err(failed) = shutdown {
                eprintln!("counter shutdown refused: {failed}");
                return Ok(ExitCode::from(3));
            }
            return Ok(ExitCode::SUCCESS);
        }
        Ok(None) => ExitCode::FAILURE,
        Err(RemoteCallError::Uncertain(cause)) => {
            eprintln!("counter uncertain: {cause}");
            ExitCode::from(2)
        }
        Err(refused) => refused_with(&refused),
    };
    if let Err(failed) = shutdown {
        eprintln!("counter shutdown refused: {failed}");
    }
    Ok(code)
}

fn refused_with(cause: &dyn Display) -> ExitCode {
    eprintln!("counter refused: {cause}");
    ExitCode::FAILURE
}

#[bombay::main]
async fn main() -> ExitCode {
    let arguments = env::args().skip(1).collect::<Vec<_>>();
    let role = match arguments.as_slice() {
        [serve, _, _, _] if serve == "serve" => Some(Role::Serve),
        [call, wait, _, _, _] if call == "call" => {
            wait.parse().ok().map(Duration::from_millis).map(Role::Call)
        }
        _ => None,
    };
    let (Some(role), [.., address, certificates, secret]) = (role, arguments.as_slice()) else {
        return refused_with(&USAGE);
    };
    let Ok(secret) = secret.parse() else {
        return refused_with(&USAGE);
    };
    let identity = identity(&role, address, Path::new(certificates), secret);
    let ran = match role {
        Role::Serve => serve(identity).await,
        Role::Call(wait) => call(identity, wait).await,
    };
    ran.unwrap_or_else(|refused| refused_with(&refused))
}
