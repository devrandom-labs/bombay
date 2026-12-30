//! Compile the Zenoh adapter over Layers 1 and 2 without application composition or HTTP.
#![allow(
    dead_code,
    unused_imports,
    reason = "application composition consumes the kernel and adapter's crate-private entry points"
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
pub mod entity;
#[path = "../../../../crates/bombay/src/interface.rs"]
mod interface;
#[path = "../../../../crates/bombay/src/launch.rs"]
mod launch;
#[path = "../../../../crates/bombay/src/local/mod.rs"]
mod local;
#[path = "../../../../crates/bombay/src/observe/mod.rs"]
mod observe;
#[path = "../../../../crates/bombay/src/ports/mod.rs"]
pub mod ports;
#[cfg(feature = "remote")]
#[path = "../../../../crates/bombay/src/remote/mod.rs"]
pub mod remote;
#[path = "../../../../crates/bombay/src/retirement.rs"]
mod retirement;
#[path = "../../../../crates/bombay/src/shared_error.rs"]
mod shared_error;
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
pub use local::mailbox::{MailboxCapacity, MailboxCapacityError};
pub use local::reply::{ApplicationCallRefusal, CallError, Reply, ReplyToCaller};
pub use local::snapshot::{Snapshot, SnapshotReader, SnapshotWriter};
pub(crate) use retirement::Retirement;
#[cfg(feature = "durable")]
pub use terminal::RetiredFamily;
pub use terminal::{
    ActorNotificationReceipts, RetiredActor, RetirementNotificationError, ShutdownReport,
    ShutdownStanding,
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
