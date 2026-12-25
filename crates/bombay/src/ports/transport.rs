//! Nonwaiting transport submission from one bound runtime.

use std::error::Error;
use std::fmt;
use std::sync::Arc;

use super::identity::{NodeAid, RuntimeSessionId};

/// A routing address for one runtime session. It carries no proof of identity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Endpoint {
    node: NodeAid,
    session: RuntimeSessionId,
}

impl Endpoint {
    /// Pair a stable node with the intended runtime session.
    #[must_use]
    pub fn new(node: NodeAid, session: RuntimeSessionId) -> Self {
        Self { node, session }
    }

    /// Borrow the destination node.
    #[must_use]
    pub fn node(&self) -> &NodeAid {
        &self.node
    }

    /// Borrow the session at that node.
    #[must_use]
    pub fn session(&self) -> &RuntimeSessionId {
        &self.session
    }
}

/// Exact protected bytes and their proof. Clones share both buffers.
#[derive(Clone, Eq, PartialEq)]
pub struct Datagram {
    protected: Arc<[u8]>,
    proof: Arc<[u8]>,
}

impl Datagram {
    /// Take custody of the original buffers.
    #[must_use]
    pub fn new(protected: Arc<[u8]>, proof: Arc<[u8]>) -> Self {
        Self { protected, proof }
    }

    /// Borrow the protected bytes for verification or transmission.
    #[must_use]
    pub fn protected(&self) -> &[u8] {
        &self.protected
    }

    /// Borrow the proof that accompanies the protected bytes.
    #[must_use]
    pub fn proof(&self) -> &[u8] {
        &self.proof
    }
}

impl fmt::Debug for Datagram {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Datagram").finish_non_exhaustive()
    }
}

/// The sender's evidence about local transport custody.
#[must_use]
#[derive(Debug, Eq, PartialEq)]
pub enum Handoff<Cause> {
    /// The local transport accepted custody.
    Enqueued,
    /// The local transport refused custody and returns the original datagram.
    Refused { datagram: Datagram, cause: Cause },
    /// The sender has no definitive evidence of local custody.
    Uncertain { cause: Cause },
}

/// Bounded local submission from a transport already bound to a source session.
pub trait TransportPort {
    /// The transport's original refusal or uncertainty cause.
    type Error: Error + 'static;

    /// Submit without waiting for capacity, delivery, or actor admission.
    fn try_send(&mut self, to: &Endpoint, datagram: Datagram) -> Handoff<Self::Error>;
}
