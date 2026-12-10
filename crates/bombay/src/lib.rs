//! Bombay runtime core, built one ownership layer at a time.
//!
//! [`bombay_engine::Driver`] owns universal Behavior execution. Bombay keeps
//! lifecycle and local-launch plumbing private while exposing typed actor
//! references.
//!
//! # Panic strategy
//!
//! Caught Behavior fold panics preserve their original cause and surviving state
//! for asynchronous retirement. Drop does not join; cleanup needs a live,
//! cooperative host. Other unwinding cannot promise completed cleanup.
//! The runtime requires `panic = "unwind"`; abort destroys recoverable custody.

#![doc = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/", env!("CARGO_PKG_README")))]

extern crate self as bombay;

#[cfg(panic = "abort")]
compile_error!(
    "bombay requires panic=unwind to classify actor panics and complete terminal retirement"
);

pub use crate::address::MailAddr;
pub use ::behavior;
pub use ::behavior_actors::{
    composition, diagnostic, discovery, lifecycle, operations, persistence, pool, proxy, routing,
    supervisor, time as timing, worker, workflow,
};
pub mod actors;
pub use crate::application::{
    ActorInterface, ApplicationBehavior, ApplicationCleanupError, ApplicationClient,
    ApplicationDefinitionError, ApplicationHandle, ApplicationLifecycle, ApplicationOutcome,
    ApplicationParts, ApplicationRetirement, ApplicationSender, ApplicationStagingError,
    ClientTargetError, CompletedApplicationWork, CompletedWork, EntityStagingRejection,
    ExternalActor, ExternalActorError, ExternalTarget, RootRetirement, RunError, WorkOutcome,
};
pub use crate::application::{
    Application, ApplicationScope, MailboxCapacity, MailboxCapacityError,
};
#[cfg(feature = "axum")]
pub use crate::application::{
    HttpInputs, HttpOpenError, HttpOutcome, HttpStagingRejection, HttpWork,
};
pub use bombay_engine::{Completion, SettlementFailure};
pub use bombay_macros::{ActorSpaces, TerminalProjection, actor, topology};
pub use communication::TrySendError;
mod actor_execution;
mod actor_outcome;
mod address;
mod application;
mod capabilities;
pub(crate) mod domain;
#[cfg(all(feature = "durable", not(bombay_layer_check)))]
pub mod durable;
pub mod entity;
#[cfg(feature = "axum")]
pub mod http;
mod interface;
mod launch;
mod local;
pub use capabilities::interpreters::{ExternalRequest, InterpreterFactory, NativeHost, Runtime};
#[allow(
    dead_code,
    reason = "Bombay uses pair publication while this same private source retains the separately verified keyed Observe API"
)]
mod observe;
pub mod ports;
#[cfg(feature = "remote")]
#[path = "remote/mod.rs"]
mod remote_adapter;
/// Remote declarations, verification and ingress retention, with `remote`.
///
/// The provider owns authentication policy. Network connections, authorization
/// and actor-mailbox admission retain their separate contracts.
#[cfg(feature = "remote")]
pub mod remote {
    pub use crate::application::node::{
        IdentityNodeOpenError, Node, NodeExecutionRefusal, NodeOpenError, NodeParts,
    };
    pub use crate::domain::wire::key;
    pub use crate::remote_adapter::{
        Attempt, CallbackClientInputs, CallbackExportInputs, Client, ClientError, ClientLimits,
        ClientProtocol, ConnectionEndpoints, CredentialSource, Export, ExportClientError,
        ExportError, ExportLimits, ExportPanics, ExportProtocol, ExportRefusals, IdentityClient,
        IdentityClientConfig, IdentityClientInputs, IdentityDeployment, IdentityExport,
        IdentityExportConfig, IdentityExportInputs, IdentityReplyRefusal, IdentityRequestRefusal,
        IngressError, Metadata, Network, NetworkLayout, NodeCloseError, NodeStartupRefusal,
        OperationDeclaration, OutgoingOperation, ProducerPanics, ReceivedPair, RefusalRetention,
        Reply, ReplyOriginal, Request, RequestKey, RequestParts, Response, Stop, StopOriginal,
        Submission, SubmissionOriginal, SubmissionPermission, json, reply, stop, submission,
        try_retain, verify,
    };
    #[cfg(feature = "durable")]
    pub use crate::remote_adapter::{
        DurableEntry, DurableExport, DurableExportMismatch, DurableOutcome, DurableReply,
        DurableRoute, durable_reply,
    };
}
mod retirement;
pub(crate) mod sim;
mod terminal;
mod termination;
pub mod testing;
mod topology;
mod worker_preparation;

pub(crate) use crate::actor_execution::ActorExecution;
pub(crate) use crate::actor_outcome::ActorExecutionOutcome;
pub use crate::launch::ActorSpace;
pub use crate::local::endpoint::{ActorRef, InstalledActor, SendError};
pub use crate::local::environment::LocalActivationRejection;
pub use crate::local::reply::{ApplicationCallRefusal, CallError, Reply, ReplyToCaller};
pub(crate) use crate::retirement::Retirement;
pub use crate::terminal::{
    ActorCustody, ActorNotificationReceipts, ActorRetirement, ChildFailure, ChildOrigin,
    ProjectTerminal, RetainedActor, RetirementNotificationError, RetirementOutcome,
    RetirementSchema, RootOrigin,
};
pub use crate::termination::{ActorFailureAssessment, ActorRetirementReport, RetirementAssessment};
pub use crate::topology::hosted::{Hosted, HostedRoot};
pub use crate::topology::{ApplicationTopology, Hosts, RootRegistration};
pub use crate::worker_preparation::{
    WorkerFactory, WorkerPreparationSource, WorkerPreparationStart,
};

/// Conventional imports for Bombay applications.
pub mod prelude {
    pub use crate::actors::ActorExt;
    pub use crate::behavior::{
        Actions, BehaviorActed, ChildDelivery, ChildRole, Children, CreationRejection, Delivery,
        EstablishedCreation, EstablishedDelivery, EstablishedRecipient, Never, Protocol, Recipient,
        Step,
    };
    pub use crate::entity::{
        Entities, EntityActivationError, EntityAdmission, EntityCapacity, EntityDefinition,
        EntityMetrics, EntityRef,
    };
    pub use crate::{
        ActorInterface, ActorRef, ActorRetirement, Application, ApplicationBehavior,
        ApplicationCallRefusal, ApplicationClient, ApplicationHandle, ApplicationLifecycle,
        ApplicationSender, ApplicationStagingError, CallError, ChildFailure, ChildOrigin,
        ClientTargetError, Completion, ExternalActor, ExternalActorError, ExternalTarget, Hosted,
        MailAddr, Reply, ReplyToCaller, RootOrigin, RootRetirement, RunError, SettlementFailure,
        TerminalProjection,
    };
    pub use behavior_actors::{
        Activate, Crash, Exit, Machine, MachineError, Move, ShutdownRejection, StopOnShutdown,
        TimerId,
    };
}

#[cfg(test)]
use crate::testing::{LedgerProtocol, ShutdownLedger};

pub use crate::capabilities::{EstablishNativeChild, NativeChild, PendingChild};
