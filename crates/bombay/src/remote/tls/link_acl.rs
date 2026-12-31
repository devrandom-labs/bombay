//! Which received frames a verified peer may put into this session's routing tables.

use std::sync::Arc;

use zenoh::key_expr::keyexpr;
use zenoh::link::{
    BombayLinkAuthorizer, LinkFrameAction, LinkFrameAuthorizer, VerifiedLinkIdentity,
    VerifiedLinkScope,
};

use super::standing::LinkStanding;
use crate::domain::auth::{PrincipalAid, RevocationView};
use crate::local::snapshot::SnapshotReader;

/// Topic keys name no owner: each publication is signed and checked on its own.
const TOPICS: &str = "bombay/v1-topic/**";

/// The upstream mesh policy, applied only to peers that are not revoked and whose admission
/// to the mesh still holds.
///
/// The transport asks for every frame, so a revocation or an expired grant cuts links that
/// are already open.
pub(crate) struct MeshLinkAuthorizer {
    revocations: SnapshotReader<RevocationView>,
    standing: Arc<LinkStanding>,
}

impl MeshLinkAuthorizer {
    pub(super) const fn new(
        revocations: SnapshotReader<RevocationView>,
        standing: Arc<LinkStanding>,
    ) -> Self {
        Self {
            revocations,
            standing,
        }
    }

    /// Only links within a mesh that admits by grant need one.
    fn is_admitted(&self, peer: &VerifiedLinkIdentity) -> bool {
        !self.standing.requires_admission()
            || peer.link_scope == VerifiedLinkScope::FederatedPointToPoint
            || self
                .revocations
                .with(|view| {
                    self.standing
                        .admission_holds(&peer.node_aid, peer.link_scope, view)
                })
                .unwrap_or(false)
    }

    fn is_revoked(&self, peer: &VerifiedLinkIdentity) -> bool {
        self.revocations.with(|view| {
            // An identifier that no longer parses cannot be shown to be in good standing.
            !view.is_empty()
                && PrincipalAid::try_from(&*peer.node_aid)
                    .map_or(true, |node| view.is_revoked(&node))
        })
    }
}

impl LinkFrameAuthorizer for MeshLinkAuthorizer {
    fn allow_inbound(
        &self,
        peer: Option<&VerifiedLinkIdentity>,
        action: LinkFrameAction,
        key_expr: &str,
    ) -> bool {
        if peer.is_some_and(|peer| self.is_revoked(peer) || !self.is_admitted(peer)) {
            return false;
        }
        let in_cluster =
            peer.is_some_and(|peer| peer.link_scope != VerifiedLinkScope::FederatedPointToPoint);
        // A tenant or topic may be called `node`, which the upstream policy reads as a marker.
        (action != LinkFrameAction::LinkState && in_cluster && is_topic(key_expr))
            || BombayLinkAuthorizer.allow_inbound(peer, action, key_expr)
    }

    fn allow_outbound(&self, peer: Option<&VerifiedLinkIdentity>) -> bool {
        !peer.is_some_and(|peer| self.is_revoked(peer) || !self.is_admitted(peer))
    }
}

fn is_topic(key_expr: &str) -> bool {
    keyexpr::new(TOPICS)
        .is_ok_and(|topics| keyexpr::new(key_expr).is_ok_and(|key_expr| topics.includes(key_expr)))
}
