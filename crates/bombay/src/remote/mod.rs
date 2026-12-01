//! Remote declarations, verification and ingress retention, with `remote`.
//!
//! The provider owns authentication policy. Network connections, authorization
//! and actor-mailbox admission retain their separate contracts.

mod export;
mod ingress;
mod network;
mod session;
pub(crate) mod startup;
mod verification;

mod client;
pub use client::{Client, ClientError, ClientLimits, ClientResponse as Response};

pub(crate) use export::Exports;
pub use export::{
    Attempt, Export, ExportError, ExportLimits, ExportPanics, ExportRefusals,
    ExportRequest as Request, ReceivedPair, RefusalRetention, Reply, RequestKey, RequestParts,
    Stop, Submission, reply, stop, submission,
};
pub use ingress::{IngressError, try_retain};
pub use network::{ConnectionEndpoints, CredentialSource, Network, NetworkLayout};
pub(crate) use session::TransportSession;
pub use startup::{NodeCloseError, NodeStartupRefusal};
pub use verification::{ProducerPanics, verify};

#[cfg(not(bombay_layer_check))]
pub use crate::application::node::{Node, NodeExecutionRefusal};
pub use crate::domain::wire::{Metadata, json};
