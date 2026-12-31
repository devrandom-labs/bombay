//! A Counter served on one node and called from another over the mesh.
use bombay::blocking::{self, BlockingError};
use bombay::prelude::*;
use bombay::remote::{ConnectionEndpoints, DeploymentId, Network};
use bombay::testing::SimulatedMeshIdentity;
use std::env;
use std::error::Error;
use std::fmt::Display;
use std::io::{self, Read, stdin};
use std::process::ExitCode;
use std::time::Duration;

const SERVER: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CUSTOMER: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const USAGE: &str = "usage: remote-counter (serve | call WAIT_MS) HOST:PORT SECRET";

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

/// The node identity of `role`, proving with `secret`. Its TLS certificate is made in memory.
fn identity(role: &Role, address: &str, secret: u64) -> SimulatedMeshIdentity {
    let address = Some(ConnectionEndpoints::new(vec![address.to_owned()]));
    let (node, network) = match role {
        Role::Serve => (SERVER, Network::peer(address, None)),
        Role::Call(_) => (CUSTOMER, Network::peer(None, address)),
    };
    let node = node.parse().expect("a node AID");
    let deployment = DeploymentId::try_from(Box::from("remote-counter")).expect("a deployment");
    SimulatedMeshIdentity::new(node, deployment, network, secret)
}

/// Wait until the operator closes standard input.
async fn closed_input() -> Result<io::Result<usize>, BlockingError> {
    blocking::run(|| stdin().lock().read_to_end(&mut Vec::new())).await
}

async fn serve(identity: SimulatedMeshIdentity) -> Result<ExitCode, Box<dyn Error>> {
    let mut app = App::begin().test_identity(identity).open().await?;
    let _counter = app.actor(Counter::default().expose()).await?;
    let app = app.ready().await?;
    eprintln!("counter serving");
    closed_input().await??;
    let stopped = app.shutdown().await;
    Ok(stopped.map_or_else(|failed| refused_with(&failed), |()| ExitCode::SUCCESS))
}

async fn call(identity: SimulatedMeshIdentity, wait: Duration) -> Result<ExitCode, Box<dyn Error>> {
    let app = App::begin().test_identity(identity).open().await?;
    let app = app.ready().await?;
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
        [serve, _, _] if serve == "serve" => Some(Role::Serve),
        [call, wait, _, _] if call == "call" => {
            wait.parse().ok().map(Duration::from_millis).map(Role::Call)
        }
        _ => None,
    };
    let (Some(role), [.., address, secret]) = (role, arguments.as_slice()) else {
        return refused_with(&USAGE);
    };
    let Ok(secret) = secret.parse() else {
        return refused_with(&USAGE);
    };
    let identity = identity(&role, address, secret);
    let ran = match role {
        Role::Serve => serve(identity).await,
        Role::Call(wait) => call(identity, wait).await,
    };
    ran.unwrap_or_else(|refused| refused_with(&refused))
}
