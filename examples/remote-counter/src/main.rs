//! One receiving Counter or one ordinary outgoing Counter customer.
use bombay::actors::ActorExt;
use bombay::behavior::User;
use bombay::prelude::*;
use bombay::remote::{
    CallbackClientInputs, CallbackExportInputs, Client, ClientLimits, Export, ExportLimits,
    NodeCloseError, NodeExecutionRefusal, NodeOpenError, NodeParts, NodeRun, NodeStartupRefusal,
    NodeWork, RefusalRetention, json, reply, stop,
};
use bombay::timing::ReceiveTimeout;
use bombay::{ActorFailureAssessment, ActorRetirementReport, RetirementAssessment};
use std::any::Any;
use std::cell::RefCell;
use std::env;
use std::ffi::OsString;
use std::fmt;
use std::num::{NonZeroU64, NonZeroUsize, ParseIntError};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;
use thiserror::Error;
use tokio::io::BufReader;
use tokio::net::UnixStream;
use tokio::runtime::TryCurrentError;

#[expect(
    dead_code,
    reason = "the remote application uses the counter's correlated increment rather than its local one-way increment"
)]
mod counter;
mod deployment;
mod network;
mod protocol;

use counter::Counter;
use deployment::{Binding, Deployment, Operation, Purpose, Receipt, Role};
use protocol::{Caller, Journey, Requests, Results};

/// The registered customer: the pure caller with its inactivity timeout.
type Customer = StopOnShutdown<ReceiveTimeout<Caller>>;

// These are application dispositions, not new runtime or delivery outcomes.
enum Outcome {
    Stopped,
    Complete(u64),
    Uncertain(Operation),
}

enum Mode {
    Test,
    ProductionRequired,
}

#[derive(Error)]
enum Refusal {
    #[error(
        "usage: remote-counter serve MODE HOST:PORT CERTIFICATES ASSIGNMENT_SOCKET | remote-counter call MODE HOST:PORT CERTIFICATES ASSIGNMENT_SOCKET WAIT_SECONDS"
    )]
    Arguments,
    #[error("this finite test provider cannot satisfy a production deployment")]
    ProductionProvider,
    #[error("a command-line value is not supported")]
    Argument { original: OsString },
    #[error("the wait duration must be a positive integer")]
    Duration {
        #[source]
        cause: ParseIntError,
    },
    #[error("counter assignment IO failed")]
    Io {
        #[from]
        cause: std::io::Error,
    },
    #[error("counter deployment was refused")]
    Deployment {
        #[from]
        cause: deployment::Refusal,
    },
    #[error("counter JSON was refused")]
    Json {
        #[from]
        cause: serde_json::Error,
    },
    #[error("counter protocol was refused")]
    Protocol {
        #[source]
        cause: protocol::Refusal,
    },
    #[error("counter application endpoint was refused")]
    Endpoint {
        #[from]
        cause: ExternalActorError,
    },
    #[error("counter target is not owned by this application")]
    Target {
        #[from]
        cause: bombay::remote::ExportError,
    },
    #[error("counter deployment is not configured")]
    NotConfigured,
    #[error("counter authority scope differs")]
    Scope,
    #[error("counter Node could not open")]
    Startup {
        #[source]
        cause: NodeStartupRefusal,
    },
    #[error("counter execution has already been issued")]
    ExecutionIssued,
    #[error("counter Session was already closed")]
    SessionClosed,
    #[error("counter execution host is unavailable")]
    Host {
        #[source]
        cause: TryCurrentError,
    },
    #[error("counter application did not start")]
    Application {
        #[source]
        cause: StartupError,
    },
    #[error("counter actor `{actor}` is not registered")]
    Unregistered { actor: &'static str },
    #[error("counter joined execution did not return its inputs ({node})")]
    Handoff { node: String },
    #[error("counter binding result is absent")]
    Binding,
    #[error("counter close failed")]
    Close {
        #[from]
        cause: NodeCloseError,
    },
    #[error("counter execution polling panicked")]
    Poll { original: Box<dyn Any + Send> },
    #[error("counter execution disposal panicked")]
    Disposal { original: Box<dyn Any + Send> },
    #[error("counter withdrawal polling panicked")]
    WithdrawalPoll { original: Box<dyn Any + Send> },
    #[error("counter withdrawal disposal panicked")]
    WithdrawalDisposal { original: Box<dyn Any + Send> },
    #[error("counter application shutdown was not joined")]
    Shutdown {
        #[from]
        cause: ShutdownError,
    },
    #[error("counter cleanup did not establish successful retirement")]
    Retirement { report: ActorRetirementReport },
    #[error("counter customer did not return a domain result")]
    Result,
    #[error("counter work was never invoked")]
    WorkNotInvoked,
    #[error("counter work was interrupted")]
    WorkInterrupted,
    #[error("counter customer refused an unexpected reply")]
    Reply {
        #[source]
        cause: protocol::Unexpected,
    },
}

impl fmt::Debug for Refusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("Refusal")
            .field(&format_args!("{self}"))
            .finish()
    }
}

fn refused<Work>(cause: NodeExecutionRefusal<Work>) -> Refusal {
    match cause {
        NodeExecutionRefusal::ExecutionIssued { .. } => Refusal::ExecutionIssued,
        NodeExecutionRefusal::SessionClosed { .. } => Refusal::SessionClosed,
        NodeExecutionRefusal::Host { cause, .. } => Refusal::Host { cause },
        NodeExecutionRefusal::Startup { cause, .. } => Refusal::Application { cause },
        NodeExecutionRefusal::Unregistered { actor, .. } => Refusal::Unregistered { actor },
    }
}

/// The output of one joined Node execution, or its first applicable refusal.
fn joined<Exports, Targets, Work, Output>(
    parts: Result<NodeParts<Exports, Targets, Refusal>, impl fmt::Debug>,
    run: NodeRun<Work, Output>,
) -> Result<Output, Refusal> {
    let parts = parts.map_err(|node| Refusal::Handoff {
        node: format!("{node:?}"),
    })?;
    parts.binding.ok_or(Refusal::Binding)??;
    parts.close?;
    if let Some(original) = parts.execution_poll_panic {
        return Err(Refusal::Poll { original });
    }
    if let Some(original) = parts.execution_disposal_panics.into_iter().next() {
        return Err(Refusal::Disposal { original });
    }
    if let Some(original) = parts.withdrawal_poll_panic {
        return Err(Refusal::WithdrawalPoll { original });
    }
    if let Some(original) = parts.withdrawal_disposal_panic {
        return Err(Refusal::WithdrawalDisposal { original });
    }
    let report = run.shutdown?.assessment();
    if report.retirement() != RetirementAssessment::Established
        || report.failures() != ActorFailureAssessment::NoFailuresFound
    {
        return Err(Refusal::Retirement { report });
    }
    match run.work {
        NodeWork::Completed(output) => Ok(output),
        NodeWork::NotInvoked(_) => Err(Refusal::WorkNotInvoked),
        NodeWork::Interrupted => Err(Refusal::WorkInterrupted),
    }
}

struct Configuration {
    address: String,
    certificates: PathBuf,
    assignment: PathBuf,
}

enum Command {
    Serve(Configuration),
    Call {
        configuration: Configuration,
        wait: Duration,
    },
}

impl Command {
    fn read() -> Result<Self, Refusal> {
        let mut arguments = env::args_os().skip(1);
        let role = arguments.next().ok_or(Refusal::Arguments)?;
        let role = match role.to_str() {
            Some("serve") => Role::Serve,
            Some("call") => Role::Call,
            _ => return Err(Refusal::Argument { original: role }),
        };
        let mut arguments = arguments.collect::<Vec<_>>().into_iter();
        match (role, arguments.len()) {
            (Role::Serve, 4) | (Role::Call, 5) => {}
            _ => return Err(Refusal::Arguments),
        }
        let mode = arguments.next().ok_or(Refusal::Arguments)?;
        let mode = match mode.to_str() {
            Some("test") => Mode::Test,
            Some("production-required") => Mode::ProductionRequired,
            _ => return Err(Refusal::Argument { original: mode }),
        };
        match mode {
            Mode::Test => {}
            Mode::ProductionRequired => return Err(Refusal::ProductionProvider),
        }
        let address = arguments
            .next()
            .ok_or(Refusal::Arguments)?
            .into_string()
            .map_err(|original| Refusal::Argument { original })?;
        let configuration = Configuration {
            address,
            certificates: arguments.next().ok_or(Refusal::Arguments)?.into(),
            assignment: arguments.next().ok_or(Refusal::Arguments)?.into(),
        };
        match role {
            Role::Serve => Ok(Self::Serve(configuration)),
            Role::Call => {
                let wait = arguments
                    .next()
                    .ok_or(Refusal::Arguments)?
                    .into_string()
                    .map_err(|original| Refusal::Argument { original })?
                    .parse::<NonZeroU64>()
                    .map_err(|cause| Refusal::Duration { cause })?;
                Ok(Self::Call {
                    configuration,
                    wait: Duration::from_secs(wait.get()),
                })
            }
        }
    }
}

fn limits() -> json::Limits {
    json::Limits {
        input_bytes: NonZeroUsize::new(8192).expect("constant capacity is positive"),
        proof_bytes: NonZeroUsize::new(32).expect("constant capacity is positive"),
        token_bytes: NonZeroUsize::new(1024).expect("constant capacity is positive"),
        nesting: NonZeroUsize::new(8).expect("constant capacity is positive"),
        parser_states: NonZeroUsize::new(32).expect("constant capacity is positive"),
    }
}

/// Read the assigned deployment once this process's binding has configured it.
fn assigned<Value>(
    identity: &RefCell<Option<Deployment>>,
    read: impl FnOnce(&Deployment) -> Result<Value, Refusal>,
) -> Result<Value, Refusal> {
    read(identity.borrow().as_ref().ok_or(Refusal::NotConfigured)?)
}

/// Report this process's actual binding to the trusted operator and validate its assignment.
async fn assignment(socket: &Path, actual: Binding) -> Result<Deployment, Refusal> {
    let (input, output) = UnixStream::connect(socket).await?.into_split();
    Ok(deployment::configure(&actual, BufReader::new(input), output, &limits()).await?)
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> ExitCode {
    match execute().await {
        Ok(Outcome::Stopped) => {
            println!("counter stopped");
            ExitCode::SUCCESS
        }
        Ok(Outcome::Complete(value)) => {
            println!("counter value: {value}");
            println!("counter stopped");
            ExitCode::SUCCESS
        }
        Ok(Outcome::Uncertain(operation)) => {
            println!("counter uncertain: {operation:?}");
            ExitCode::from(2)
        }
        Err(cause) => {
            eprintln!("{cause}");
            ExitCode::FAILURE
        }
    }
}

async fn execute() -> Result<Outcome, Refusal> {
    match Command::read()? {
        Command::Serve(configuration) => serve(configuration).await,
        Command::Call {
            configuration,
            wait,
        } => call(configuration, wait).await,
    }
}

async fn serve(configuration: Configuration) -> Result<Outcome, Refusal> {
    let identity = RefCell::new(None::<Deployment>);
    let network = network::configuration(
        configuration.address,
        &configuration.certificates,
        Role::Serve,
    );
    let node = App::new()
        .actor(Counter::new().stop_on_shutdown())
        .open_node(network)
        .await
        .map_err(|NodeOpenError { cause, .. }| Refusal::Startup { cause })?;
    let runtime = node.runtime_id();
    let current = |receipt: &Receipt, runtime: &str, target: MailAddr| {
        assigned(&identity, |identity| {
            let configured = identity.metadata(receipt.operation())?;
            if receipt.metadata() == configured
                && configured.runtime_generation.as_ref() == runtime
                && configured.actor_generation == target.0
            {
                Ok(())
            } else {
                Err(Refusal::Scope)
            }
        })
    };
    let export = Export::new(
        CallbackExportInputs {
            key: protocol::KEY.to_owned(),
            limits: ExportLimits {
                refusals: RefusalRetention::Discharge,
                ..ExportLimits::standard()
            },
            json_limits: limits(),
            decode: |bytes: &[u8]| serde_json::from_slice::<protocol::Request>(bytes),
            verify: async |bytes: &[u8], proof: &[u8]| {
                assigned(&identity, |identity| {
                    Ok(identity.verify(Purpose::Request, bytes, proof)?)
                })
            },
            protect: async |bytes: &[u8], receipt: &Receipt| {
                let parsed: protocol::Response = serde_json::from_slice(bytes)?;
                if parsed.bombay != *receipt.metadata()
                    || parsed.operation != receipt.operation()
                    || parsed.kind != Purpose::Reply
                {
                    return Err(Refusal::Scope);
                }
                assigned(&identity, |identity| {
                    Ok(identity.protect(Purpose::Reply, bytes)?)
                })
            },
            same_request: |left: &Receipt, right: &Receipt| {
                left.operation() == right.operation() && left.metadata() == right.metadata()
            },
            current_request: &current,
            current_reply: &current,
        },
        (
            reply(protocol::increment, protocol::processed),
            (
                reply(protocol::read, protocol::value),
                stop(protocol::stop, protocol::stopped),
            ),
        ),
    );
    let mut node =
        node.exports::<StopOnShutdown<Counter>, _, _, _, _>(export, async |application| {
            let target = application.root().established_recipient();
            let actual = Binding {
                role: Role::Serve,
                runtime,
                actor: application.actor_address(&target)?.0,
            };
            *identity.borrow_mut() = Some(assignment(&configuration.assignment, actual).await?);
            Ok::<_, Refusal>(target)
        });
    for address in node.listen_addresses().await {
        eprintln!("counter listening: {address}");
    }
    // A serving Node's work is to wait until its Counter stops.
    let run = node
        .run_with(async |application: &RunningApp<_, _>| application.stopped().await)
        .await
        .map_err(refused)?;
    joined(node.into_parts(), run)?;
    Ok(Outcome::Stopped)
}

#[expect(
    clippy::too_many_lines,
    reason = "one outgoing application composition preserves the domain result and independent joined cleanup facts"
)]
async fn call(configuration: Configuration, wait: Duration) -> Result<Outcome, Refusal> {
    let identity = RefCell::new(None::<Deployment>);
    let application = App::new();
    let requests = application.external::<Requests>()?;
    let mut results = application.external::<Results>()?;
    let caller = Caller {
        service: requests.recipient(),
        results: results.recipient(),
        journey: Journey::Increment,
    }
    .with_receive_timeout(wait, Caller::expire)
    .stop_on_shutdown();
    let network = network::configuration(
        configuration.address,
        &configuration.certificates,
        Role::Call,
    );
    let node = application
        .actor(caller)
        .open_node(network)
        .await
        .map_err(|NodeOpenError { cause, .. }| Refusal::Startup { cause })?;
    let runtime = node.runtime_id();
    let client = Client::new(
        requests,
        CallbackClientInputs {
            key: protocol::KEY.to_owned(),
            limits: ClientLimits::standard(),
            json_limits: limits(),
            timeout: wait,
            encode: |original: &User<MailAddr, Operation>, _: &str, _: MailAddr| {
                assigned(&identity, |identity| {
                    protocol::request(identity.metadata(original.message)?, original.message)
                        .map(Some)
                        .map_err(|cause| Refusal::Protocol { cause })
                })
            },
            protect: async |bytes: &[u8], _: &User<MailAddr, Operation>| {
                assigned(&identity, |identity| {
                    Ok(identity.protect(Purpose::Request, bytes)?)
                })
            },
            verify: async |bytes: &[u8], proof: &[u8]| {
                assigned(&identity, |identity| {
                    Ok(identity.verify(Purpose::Reply, bytes, proof)?)
                })
            },
            decode: |receipt: &Receipt, bytes: &[u8], original: &User<MailAddr, Operation>| {
                let parsed: protocol::Response = serde_json::from_slice(bytes)?;
                if parsed.bombay != *receipt.metadata()
                    || parsed.kind != Purpose::Reply
                    || parsed.operation != receipt.operation()
                    || original.message != parsed.operation
                {
                    return Err(Refusal::Scope);
                }
                Ok(protocol::Reply {
                    operation: parsed.operation,
                    sequence: parsed.bombay.request_sequence,
                    value: parsed.value,
                })
            },
            current_request: |original: &User<MailAddr, Operation>,
                              runtime: &str,
                              target: MailAddr| {
                assigned(&identity, |identity| {
                    if original.from == target
                        && identity.caller().runtime == runtime
                        && identity.caller().actor == target.0
                    {
                        Ok(())
                    } else {
                        Err(Refusal::Scope)
                    }
                })
            },
            current_reply: |receipt: &Receipt,
                            original: &User<MailAddr, Operation>,
                            runtime: &str,
                            target: MailAddr| {
                assigned(&identity, |identity| {
                    let metadata = identity.metadata(receipt.operation())?;
                    if original.from == target
                        && identity.caller().runtime == runtime
                        && identity.caller().actor == target.0
                        && receipt.metadata() == metadata
                        && original.message == receipt.operation()
                    {
                        Ok(())
                    } else {
                        Err(Refusal::Scope)
                    }
                })
            },
        },
    );
    let mut node = node.exports::<Customer, _, _, _, _>(client, async |application| {
        let target = application.root().established_recipient();
        let actual = Binding {
            role: Role::Call,
            runtime,
            actor: application.actor_address(&target)?.0,
        };
        *identity.borrow_mut() = Some(assignment(&configuration.assignment, actual).await?);
        Ok::<_, Refusal>(target)
    });
    // The only Work is useful domain output. Node owns joined cleanup.
    let run = node
        .run_with(async move |_: &RunningApp<_, _>| {
            results.receive().await.map(|result| result.message)
        })
        .await
        .map_err(refused)?;
    match joined(node.into_parts(), run)?.ok_or(Refusal::Result)? {
        protocol::Outcome::Complete(value) => Ok(Outcome::Complete(value)),
        protocol::Outcome::Uncertain(operation) => Ok(Outcome::Uncertain(operation)),
        protocol::Outcome::Failed(cause) => Err(Refusal::Reply { cause }),
    }
}
