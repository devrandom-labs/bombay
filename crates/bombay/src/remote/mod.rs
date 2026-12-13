//! The automatic mTLS mesh, with `remote`.
//!
//! The identity provider owns keys and proofs. The mesh owns route keys, the
//! protected envelope, replay windows and the classification of every call
//! outcome, keeping uncertainty explicit.

mod envelope;
mod forwarding;
mod ingress;
mod mesh;
mod network;
mod session;
mod startup;

pub use envelope::{EnvelopeError, request_binding};
pub(crate) use forwarding::ForwardingMode;
pub use forwarding::{DEFAULT_DISCOVERY_TIMEOUT, ForwardingConfig, ForwardingConfigError};
pub use mesh::{
    CallOutput, DEFAULT_CALL_TIMEOUT, DEFAULT_MESH_WIRE_LIMITS, InboundCall, MeshCloseError,
    MeshIdentity, MeshStartupError, RemoteCallError, RemoteCaller, RemoteRefusal,
    RemoteUncertainty,
};
pub(crate) use mesh::{Exposure, Mesh, Responder};
#[cfg(all(test, not(bombay_layer_check)))]
pub(crate) use mesh::{Retaining, actor_key, retaining};
pub use network::{ConnectionEndpoints, CredentialSource, Network, NetworkLayout};
pub(crate) use session::TransportSession;
pub use startup::TransportStartupError;

pub use crate::domain::wire::{json, key};
pub use crate::ports::identity::{
    AuthorizationDenial, DeploymentId, ForwardingHop, ForwardingLimits, ForwardingProvenance,
    ForwardingRefusal, IdentityStartupError, NodeAid, OperationPermission,
};

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/remote_key_support/cases.rs"]
mod key_cases;

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/remote_parity/mod.rs"]
mod parity;
