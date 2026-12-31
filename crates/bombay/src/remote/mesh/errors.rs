//! Typed startup, teardown, pre-send refusal, and post-send uncertainty errors for the mesh.

use core::fmt;
use std::error::Error;

use tokio::task::JoinError;

use super::super::envelope::EnvelopeError;
use super::super::key;
use super::super::{TransportStartupError, json};
use crate::domain::auth::SequenceExhausted;
use crate::domain::wire::query::{
    AcceptedMilestone, QueryCollectionError, QueryRefusal, ResponderGrantRefusal, StreamTermination,
};
use crate::ports::identity::{
    AdvertisementError, AuthorizationDenial, AuthorizationRefusal, CompatibilityRefusal,
    ForwardingRefusal, IdentityNameError, IdentityStartupError, VerificationFailure,
};
use crate::shared_error::SharedError;

/// Why a mesh node did not start.
#[derive(Debug, thiserror::Error)]
pub enum MeshStartupError {
    /// The provider's assurance is not allowed by the deployment mode.
    #[error("the identity does not satisfy the deployment")]
    Identity(#[source] IdentityStartupError),
    /// The mTLS session did not open.
    #[error("the mesh session did not open")]
    Transport(#[source] TransportStartupError),
    /// The deployment or protocol cannot form a route key.
    #[error("the mesh route key was refused")]
    Key(#[source] key::Error),
    /// A name the mesh derives is not a valid identity name.
    #[error("mesh name `{field}` is invalid: {cause:?}")]
    Name {
        /// What the name identifies.
        field: &'static str,
        /// The name validator's refusal.
        cause: IdentityNameError,
    },
    /// The application is still starting: a route declared now would answer peers before
    /// everything behind it runs.
    #[error("the application is not ready to declare a route")]
    NotReady,
    /// The session refused a route declaration.
    #[error("the mesh session refused a route declaration")]
    Declaration(#[source] Box<dyn Error + Send + Sync>),
    /// This node's discovery advertisement violated construction bounds or invariants.
    #[error("the node discovery advertisement was invalid")]
    Advertisement(#[source] AdvertisementError),
    /// Local hosting authority refused this node's discovery advertisement before startup.
    #[error("hosting authority refused the node discovery advertisement: {0:?}")]
    AdvertisementDenied(AuthorizationRefusal),
    /// The identity provider failed to protect this node's discovery advertisement.
    #[error("the identity provider did not protect the node discovery advertisement")]
    AdvertisementProtection(#[source] Box<dyn Error + Send + Sync>),
    /// The signed discovery advertisement exceeded configured wire limits.
    #[error("the node discovery advertisement exceeds the wire limits")]
    AdvertisementWireLimits(#[source] json::Error),
}

/// Why a mesh node did not withdraw and close cleanly.
#[derive(Debug)]
pub enum MeshCloseError {
    /// The session refused to withdraw an exposed route.
    Withdraw(Box<dyn Error + Send + Sync>),
    /// An exposed route's serving task did not join.
    Serving(JoinError),
    /// The session did not close.
    Close(Box<dyn Error + Send + Sync>),
    /// The task that owns the mesh ended before it closed the session.
    Abandoned,
    /// Two or more withdrawal, serving, or session-close failures occurred during teardown.
    Multiple {
        /// First failure observed in teardown order.
        first: Box<Self>,
        /// Remaining coexisting failures observed in teardown order (always non-empty when returned by Bombay).
        rest: Vec<Self>,
    },
}

impl fmt::Display for MeshCloseError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Withdraw(_) => formatter.write_str("an exposed route could not be withdrawn"),
            Self::Serving(_) => formatter.write_str("an exposed route's serving task did not join"),
            Self::Close(_) => formatter.write_str("the mesh session did not close"),
            Self::Abandoned => {
                formatter.write_str("the task that owns the mesh ended before closing it")
            }
            Self::Multiple { first, rest } => write!(
                formatter,
                "multiple mesh teardown failures occurred ({} failures; first: {first})",
                rest.len().saturating_add(1),
            ),
        }
    }
}

impl Error for MeshCloseError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Withdraw(cause) | Self::Close(cause) => Some(cause.as_ref()),
            Self::Serving(cause) => Some(cause),
            Self::Abandoned => None,
            Self::Multiple { first, .. } => Some(first.as_ref()),
        }
    }
}

impl MeshCloseError {
    /// Combine coexisting teardown errors in order, flattening nested `Multiple` variants
    /// so `first` and every element of `rest` are leaf failures and `rest` is non-empty.
    pub(crate) fn combine(acc: &mut Option<Self>, next: Self) {
        let Some(existing) = acc.take() else {
            *acc = Some(next);
            return;
        };
        let (first, mut rest) = match existing {
            Self::Multiple { first, rest } => (first, rest),
            leaf => (Box::new(leaf), Vec::new()),
        };
        Self::push_flat(next, &mut rest);
        *acc = Some(Self::Multiple { first, rest });
    }

    fn push_flat(error: Self, out: &mut Vec<Self>) {
        match error {
            Self::Multiple { first, rest } => {
                Self::push_flat(*first, out);
                for item in rest {
                    Self::push_flat(item, out);
                }
            }
            leaf => out.push(leaf),
        }
    }
}

/// Why a remote call produced no value.
///
/// `Protection`, `Refused` and `Denied` prove the remote method never ran.
/// `Uncertain` means the request may have run: a timeout, a lost link or an
/// unverifiable reply never proves non-execution.
#[derive(Debug, thiserror::Error)]
pub enum RemoteCallError {
    /// The provider did not protect the request; it was never sent.
    #[error("the identity provider did not protect the request; it was never sent")]
    Protection(#[source] SharedError),
    /// The request was refused before it was sent.
    #[error("the request was refused before it was sent")]
    Refused(#[source] RemoteRefusal),
    /// The target node authenticated a denial; the method never ran.
    #[error("the target node denied the request: {0}")]
    Denied(AuthorizationDenial),
    /// The target node authenticated that it shed the call under load; the
    /// method never ran. The node is reachable and its route stays cached, so
    /// a later attempt can succeed.
    #[error("the target node shed the request under load")]
    Overloaded,
    /// The request was sent and its outcome is unknown.
    #[error("the request was sent and its outcome is unknown")]
    Uncertain(#[source] RemoteUncertainty),
}

/// Why a remote call was refused before its request was sent.
#[derive(Debug, thiserror::Error)]
pub enum RemoteRefusal {
    /// The application was opened without `.identity(..)`, so it has no mesh.
    #[error("the application has no mesh identity")]
    NoIdentity,
    /// The application closed its mesh session before it accepted the request.
    #[error("the application's outbound mesh pool stopped")]
    PoolStopped,
    /// The provider's assurance changed since the node started.
    #[error("the identity provider's assurance changed")]
    Assurance,
    /// No node with the target AID answered on this deployment.
    #[error("no node with the target AID answered")]
    Unreachable,
    /// The session refused to send a query.
    #[error("the mesh session refused the query")]
    Transport(#[source] Box<dyn Error + Send + Sync>),
    /// This node's caller session used its last request sequence.
    #[error("the caller session exhausted its request sequences: {0:?}")]
    Sequence(SequenceExhausted),
    /// The arguments could not be encoded.
    #[error("the call arguments could not be encoded")]
    Encode(#[source] serde_json::Error),
    /// The call envelope was refused before encoding.
    #[error("the call envelope was refused")]
    Envelope(#[source] EnvelopeError),
    /// The protected request exceeds the wire limits.
    #[error("the protected request exceeds the wire limits")]
    WireLimits(#[source] json::Error),
    /// The route key was refused.
    #[error("the route key was refused")]
    Key(#[source] key::Error),
    /// A name in the request is not a valid identity name.
    #[error("request name `{field}` is invalid: {cause:?}")]
    Name {
        /// What the name identifies.
        field: &'static str,
        /// The name validator's refusal.
        cause: IdentityNameError,
    },
    /// Forwarding provenance failed pre-send validation.
    #[error("the forwarded route was refused")]
    Forwarding(#[source] ForwardingRefusal),
    /// The peer's authenticated discovery advertisement is incompatible with this call.
    #[error("the target node's discovery advertisement is incompatible")]
    Incompatible(#[source] CompatibilityRefusal),
    /// Discovery redirect resolution encountered a cycle.
    #[error("discovery redirect resolution encountered a loop")]
    RedirectLoop,
    /// Discovery redirect resolution exceeded the configured hop bound.
    #[error("discovery redirect resolution exceeded the hop limit")]
    RedirectLimitExceeded,
    /// Local redirect policy denied traversing a cross-AID redirect hint.
    #[error("local policy denied the discovery redirect: {0:?}")]
    RedirectDenied(AuthorizationRefusal),
    /// The query configuration or operation kind was refused pre-send (`QUERY-01`, `QUERY-04`).
    #[error("the distributed query was refused before sending")]
    Query(#[source] QueryRefusal),
    /// The local node reached its configured concurrent outbound query limit (`QUERY-04`).
    #[error("the node reached its concurrent outbound query limit")]
    QueryCapacity,
    /// Local responder hosting authority refused the target host or epoch pre-send (`QUERY-06`).
    #[error("responder hosting authority refused the call before sending")]
    ResponderGrant(#[source] ResponderGrantRefusal),
}

/// What is known about a sent request whose outcome is unknown.
#[derive(Debug, thiserror::Error)]
pub enum RemoteUncertainty {
    /// The application closed its mesh session while the request was in flight.
    #[error("the application's outbound mesh pool stopped before a reply arrived")]
    PoolStopped,
    /// No reply arrived before the deadline or the link closed.
    #[error("no reply arrived")]
    NoReply,
    /// The transport reported a failed reply.
    #[error("the transport reported a failed reply")]
    Transport,
    /// The reply carried no proof.
    #[error("the reply carried no proof")]
    MissingProof,
    /// The reply exceeds the wire limits.
    #[error("the reply exceeds the wire limits")]
    WireLimits(#[source] json::Error),
    /// The provider did not verify the reply.
    #[error("the reply did not verify: {0:?}")]
    Unverified(VerificationFailure<SharedError>),
    /// The verified claims do not describe a reply to this request.
    #[error("the verified reply does not belong to this request")]
    Claims,
    /// The verified reply is not a well-formed reply envelope.
    #[error("the verified reply is malformed")]
    Envelope(#[source] EnvelopeError),
    /// The verified reply's responder failed grant, evidence-freshness, or epoch checks (`QUERY-06`).
    #[error("the verified reply responder was not authorized")]
    ResponderGrant(#[source] ResponderGrantRefusal),
    /// A single-target command received an authenticated `Accepted` milestone, then ended before `Committed` (`QUERY-03`, `QUERY-05`).
    #[error("the command was accepted but ended before completion")]
    IncompleteStream {
        /// The verified `Accepted` milestone observed before stream termination.
        accepted: AcceptedMilestone,
        /// Whether the reply stream closed or the caller deadline expired.
        termination: StreamTermination,
    },
    /// The reply stream violated query protocol or duplicate-responder bounds (`QUERY-02..04`).
    #[error("the query reply stream violated protocol bounds")]
    QueryProtocol(#[source] QueryCollectionError),
}
