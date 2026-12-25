//! Compile the shared actor runtime independently of application composition and adapters.
#![allow(
    dead_code,
    reason = "application composition consumes the runtime's crate-private entry points"
)]

extern crate self as bombay;

pub use ::behavior;
pub use ::behavior_actors::{
    composition, diagnostic, discovery, lifecycle, operations, persistence, pool, proxy, routing,
    supervisor, time as timing, worker, workflow,
};
pub use bombay_engine::{Completion, SettlementFailure};
pub use bombay_macros::actor;
pub use communication::TrySendError;

#[path = "../../../../crates/bombay/src/actor_execution.rs"]
mod actor_execution;
#[path = "../../../../crates/bombay/src/actor_outcome.rs"]
mod actor_outcome;
#[path = "../../../../crates/bombay/src/actors/mod.rs"]
pub mod actors;
#[path = "../../../../crates/bombay/src/address.rs"]
mod address;
#[path = "../../../../crates/bombay/src/capabilities/mod.rs"]
mod capabilities;
#[path = "../../../../crates/bombay/src/domain/mod.rs"]
pub(crate) mod domain;
#[path = "../../../../crates/bombay/src/entity/mod.rs"]
#[allow(
    unused_imports,
    reason = "the application facade consumes the private family re-exports"
)]
pub mod entity;
#[path = "../../../../crates/bombay/src/interface.rs"]
mod interface;
#[path = "../../../../crates/bombay/src/launch.rs"]
#[allow(
    unused_imports,
    reason = "the application facade consumes the launch error re-exports"
)]
mod launch;
#[path = "../../../../crates/bombay/src/local/mod.rs"]
mod local;
#[path = "../../../../crates/bombay/src/observe/mod.rs"]
mod observe;
#[path = "../../../../crates/bombay/src/ports/mod.rs"]
pub mod ports;
#[path = "../../../../crates/bombay/src/retirement.rs"]
mod retirement;
#[path = "../../../../crates/bombay/src/sim/mod.rs"]
pub(crate) mod sim;
#[path = "../../../../crates/bombay/src/terminal.rs"]
mod terminal;
#[path = "../../../../crates/bombay/src/termination.rs"]
mod termination;
#[cfg(test)]
#[path = "../../../../crates/bombay/src/testing/mod.rs"]
pub mod testing;
#[path = "../../../../crates/bombay/src/topology.rs"]
mod topology;
#[path = "../../../../crates/bombay/src/worker_preparation.rs"]
mod worker_preparation;

pub(crate) use actor_execution::ActorExecution;
pub(crate) use actor_outcome::ActorExecutionOutcome;
pub use address::MailAddr;
pub use capabilities::interpreters::{ExternalRequest, InterpreterFactory, NativeHost, Runtime};
pub use capabilities::{EstablishNativeChild, NativeChild, PendingChild};
pub use interface::{
    ActorInterface, ApplicationClient, ApplicationHandle, ApplicationLifecycle, ApplicationSender,
    ExternalActor, ExternalActorError, ExternalTarget,
};
pub use launch::ActorSpace;
pub use local::endpoint::{ActorRef, InstalledActor, SendError};
pub use local::environment::LocalActivationRejection;
#[cfg(unix)]
pub use local::ipc::{
    FramedIpcCallError, FramedIpcConfig, FramedIpcError, FramedUnixIpcClient, FramedUnixIpcServer,
    LocalIpcPolicy, PeerCredentialPolicy, UnixSocketEndpoint,
};
#[cfg(unix)]
pub use local::ipc_types::LocalIpcBindError;
pub use local::mailbox::{MailboxCapacity, MailboxCapacityError};
pub use local::reply::{ApplicationCallRefusal, CallError, Reply, ReplyToCaller};
pub(crate) use retirement::Retirement;
#[cfg(feature = "durable")]
pub use terminal::RetiredFamily;
pub use terminal::{
    ActorNotificationReceipts, RetiredActor, RetirementNotificationError, ShutdownReport,
};
pub use termination::{ActorFailureAssessment, ActorRetirementReport, RetirementAssessment};
pub use topology::Hosts;
pub use worker_preparation::{WorkerFactory, WorkerPreparationSource, WorkerPreparationStart};

/// Conventional imports for actors in the standalone runtime.
pub mod prelude {
    pub use crate::actors::ActorExt;
    pub use crate::{ActorInterface, ActorRef, ExternalActor, ExternalActorError, MailAddr};
}

#[cfg(test)]
use crate::testing::{LedgerProtocol, ShutdownLedger};
