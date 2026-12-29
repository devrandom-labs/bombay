//! What a resident does in one turn.

use std::sync::Arc;

use tokio::sync::oneshot;

use super::super::transaction::TurnLeaseRequest;
use super::DurableState;
use super::effect::ErasedStateCommand;

/// One request to a resident. A resident runs them in order, one at a time.
pub(crate) enum StateTurn<M: DurableState> {
    Command(ErasedStateCommand<M>),
    /// Hand out the state held in memory, if no other node can have changed it.
    Read(oneshot::Sender<Option<Arc<M>>>),
    /// Lend the row to a transaction until it settles.
    Lease(TurnLeaseRequest),
}

impl<M: DurableState> StateTurn<M> {
    /// Whether nobody waits for this turn any more. A command runs all the same.
    pub(super) fn is_abandoned(&self) -> bool {
        match self {
            Self::Command(_) => false,
            Self::Read(reply) => reply.is_closed(),
            Self::Lease(request) => request.is_abandoned(),
        }
    }
}
