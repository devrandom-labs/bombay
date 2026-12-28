//! Reference [`RetainedRestoreAuthority`] reading placement marks from a [`PlacementAuthorityPort`] (`C-09`).

use crate::local::placement_memory::InMemoryPlacementAuthority;
use crate::ports::placement::{
    NodeAid, OwnedCredentialHead, OwnedExternalHistory, OwnedRestoreHead, OwnedRestoreSnapshot,
    OwnedRestoreStream, Ownership, PlacementAuthorityPort, PlacementPortError, RetainedRestore,
    RetainedRestoreAuthority,
};

/// Retained restore marks: placement from `placement`, the rest held independently of any backup.
///
/// `scope` and `last_issued` come from the observed row (`Vacant(e)` or `Held(lease)` give
/// `Some`, `Unassigned` gives `None`, and a read without a row is `Unavailable`); `node`
/// comes from this authority, never from the snapshot.
#[derive(Clone, Debug)]
pub struct ReferenceRetainedAuthority<
    Authority: PlacementAuthorityPort = InMemoryPlacementAuthority,
> {
    placement: Authority,
    node: NodeAid,
    stream: OwnedRestoreStream,
    credential: OwnedCredentialHead,
    history: OwnedExternalHistory,
}

impl<Authority: PlacementAuthorityPort> ReferenceRetainedAuthority<Authority> {
    /// Retain `node`, `stream`, `credential` and `history` beside the `placement` authority.
    pub const fn new(
        placement: Authority,
        node: NodeAid,
        stream: OwnedRestoreStream,
        credential: OwnedCredentialHead,
        history: OwnedExternalHistory,
    ) -> Self {
        Self {
            placement,
            node,
            stream,
            credential,
            history,
        }
    }
}

impl<Authority: PlacementAuthorityPort> RetainedRestoreAuthority
    for ReferenceRetainedAuthority<Authority>
{
    type Error = PlacementPortError<Authority::Error>;

    async fn retained(
        &self,
        snapshot: &OwnedRestoreSnapshot,
    ) -> Result<RetainedRestore, Self::Error> {
        let read = self.placement.observe(&snapshot.scope).await?;
        let Some(row) = read.row() else {
            return Ok(RetainedRestore::Unavailable);
        };
        let last_issued = match &row.ownership {
            Ownership::Unassigned => None,
            Ownership::Vacant(epoch) => Some(*epoch),
            Ownership::Held(lease) => Some(lease.epoch()),
        };
        Ok(RetainedRestore::Current(Box::new(OwnedRestoreHead {
            scope: row.scope.clone(),
            node: self.node.clone(),
            last_issued,
            stream: self.stream.clone(),
            credential: self.credential.clone(),
            history: self.history.clone(),
        })))
    }
}
