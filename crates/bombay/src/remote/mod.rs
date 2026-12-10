//! Remote declarations, verification and ingress retention, with `remote`.
//!
//! The provider owns authentication policy. Network connections, authorization
//! and actor-mailbox admission retain their separate contracts.

mod export;
pub(crate) mod identity;
mod ingress;
mod network;
mod session;
pub(crate) mod startup;
mod verification;

mod client;
pub use client::{
    CallbackClientInputs, Client, ClientError, ClientLimits, ClientProtocol,
    ClientResponse as Response, IdentityClient, IdentityClientConfig, IdentityClientInputs,
    IdentityReplyRefusal, IdentityRequestRefusal, OutgoingOperation,
};

#[cfg(feature = "durable")]
pub(crate) use export::BindDurable;
pub(crate) use export::Exports;
pub use export::{
    Attempt, CallbackExportInputs, Export, ExportClientError, ExportError, ExportLimits,
    ExportPanics, ExportProtocol, ExportRefusals, ExportRequest as Request, IdentityExport,
    IdentityExportConfig, IdentityExportInputs, OperationDeclaration, ReceivedPair,
    RefusalRetention, Reply, ReplyOriginal, RequestKey, RequestParts, Stop, StopOriginal,
    Submission, SubmissionOriginal, reply, stop, submission,
};
#[cfg(feature = "durable")]
pub use export::{
    DurableEntry, DurableExport, DurableExportMismatch, DurableOutcome, DurableReply, DurableRoute,
    durable_reply,
};

/// Select Send or Administer for a Submission declaration.
pub type SubmissionPermission = export::SubmissionPermission;

pub use identity::IdentityDeployment;
pub use ingress::{IngressError, try_retain};
pub use network::{ConnectionEndpoints, CredentialSource, Network, NetworkLayout};
pub(crate) use session::{RemoteRuntimeId, TransportSession};
pub use startup::{NodeCloseError, NodeStartupRefusal};
pub use verification::{ProducerPanics, verify};

pub use crate::domain::wire::{Metadata, json, key};

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/remote_key_support/cases.rs"]
mod key_cases;
