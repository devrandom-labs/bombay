//! Direct cached routes already re-pulled for the grant that refused them (`PLACE-11`, #905).
//!
//! Re-pulling a direct route whose node the grant does not name learns nothing new until that
//! node's advertisement or the grant changes, so each such route is re-pulled once per grant,
//! not on every call.

use core::num::NonZeroUsize;
use std::collections::BTreeMap;

use super::ResolvedRoute;
use crate::domain::wire::query::OwnedResponderAuthority;
use crate::ports::identity::{
    ActorHost, DiscoveryEpoch, HostedActor, NodeAid, RequestBinding, RuntimeSessionId,
    ScopedActorId,
};

/// What the placement view asks of a cached route before send.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum CachedRouteCheck {
    /// The route names the grant's host at a current epoch.
    Current,
    /// Invalidate the target and every redirect hop, then re-resolve once.
    Refresh,
    /// This direct route was already re-pulled for this grant and still names another host.
    Rechecked,
}

/// How a cached route stands against the placement view.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RouteStanding {
    Current,
    StaleEpoch,
    WrongHostIndirect,
    WrongHostDirect,
}

fn standing(
    resolved: &ResolvedRoute,
    binding: &RequestBinding,
    auth: &OwnedResponderAuthority,
) -> RouteStanding {
    let stale_epoch = matches!(
        resolved.target_epoch,
        DiscoveryEpoch::Fenced(value)
            if auth.authoritative_epoch.is_some_and(|epoch| value < epoch.get())
    );
    let holder = &auth.hosting.target.placement;
    let wrong_host = holder.node != binding.target.node || holder.runtime != binding.target.runtime;
    let indirect = !resolved.redirect_hops.is_empty() || resolved.forwarding.is_some();
    match (stale_epoch, wrong_host, indirect) {
        (true, _, _) => RouteStanding::StaleEpoch,
        (false, false, _) => RouteStanding::Current,
        (false, true, true) => RouteStanding::WrongHostIndirect,
        (false, true, false) => RouteStanding::WrongHostDirect,
    }
}

/// The advertised runtime a direct route was re-pulled at, and the grant holder it missed.
#[derive(Clone, Debug, Eq, PartialEq)]
struct RecheckedRoute {
    runtime: RuntimeSessionId,
    holder: ActorHost,
}

/// Per target node, per granted actor: the direct route already re-pulled for that grant.
///
/// Holds at most `max_nodes` target nodes, the route cache's own bound; recording a new node
/// past it evicts the lowest-ordered one, whose next wrong-host call re-pulls once more.
pub(in super::super) struct WrongHostRechecks {
    routes: BTreeMap<NodeAid, BTreeMap<ScopedActorId, RecheckedRoute>>,
    max_nodes: NonZeroUsize,
}

impl WrongHostRechecks {
    pub(in super::super) const fn new(max_nodes: NonZeroUsize) -> Self {
        Self {
            routes: BTreeMap::new(),
            max_nodes,
        }
    }

    /// Classify a cached route, forgetting any recheck of a route the grant now names.
    #[must_use]
    pub(super) fn check(
        &mut self,
        resolved: &ResolvedRoute,
        binding: &RequestBinding,
        auth: &OwnedResponderAuthority,
    ) -> CachedRouteCheck {
        self.check_standing(
            &standing(resolved, binding, auth),
            &binding.target,
            &auth.hosting.target,
        )
    }

    /// Remember a re-resolved direct route that still names a host the grant does not.
    pub(super) fn record_refreshed(
        &mut self,
        resolved: &ResolvedRoute,
        binding: &RequestBinding,
        auth: &OwnedResponderAuthority,
    ) {
        self.record_standing(
            &standing(resolved, binding, auth),
            &binding.target,
            &auth.hosting.target,
        );
    }

    fn check_standing(
        &mut self,
        standing: &RouteStanding,
        target: &ActorHost,
        grant: &HostedActor,
    ) -> CachedRouteCheck {
        match standing {
            RouteStanding::Current => {
                self.forget(&target.node, &grant.actor);
                CachedRouteCheck::Current
            }
            RouteStanding::StaleEpoch | RouteStanding::WrongHostIndirect => {
                CachedRouteCheck::Refresh
            }
            RouteStanding::WrongHostDirect => self
                .routes
                .get(&target.node)
                .and_then(|actors| actors.get(&grant.actor))
                .filter(|route| route.runtime == target.runtime && route.holder == grant.placement)
                .map_or(CachedRouteCheck::Refresh, |_| CachedRouteCheck::Rechecked),
        }
    }

    fn record_standing(
        &mut self,
        standing: &RouteStanding,
        target: &ActorHost,
        grant: &HostedActor,
    ) {
        if !matches!(standing, RouteStanding::WrongHostDirect) {
            return;
        }
        if !self.routes.contains_key(&target.node) && self.routes.len() >= self.max_nodes.get() {
            let _evicted = self.routes.pop_first();
        }
        let _replaced = self.routes.entry(target.node.clone()).or_default().insert(
            grant.actor.clone(),
            RecheckedRoute {
                runtime: target.runtime.clone(),
                holder: grant.placement.clone(),
            },
        );
    }

    fn forget(&mut self, node: &NodeAid, actor: &ScopedActorId) {
        let Some(actors) = self.routes.get_mut(node) else {
            return;
        };
        let _forgotten = actors.remove(actor);
        if actors.is_empty() {
            let _emptied = self.routes.remove(node);
        }
    }
}

#[cfg(all(test, not(bombay_layer_check)))]
mod tests;
