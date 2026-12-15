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
    ActorHost, DiscoveryEpoch, NodeAid, RequestBinding, RuntimeSessionId, ScopedActorId,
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
/// Holds at most `max_nodes` target nodes, the route cache's own bound; past it a route is
/// not remembered and is re-pulled on every call, as before #905.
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
        match standing(resolved, binding, auth) {
            RouteStanding::Current => {
                self.forget(&binding.target.node, &auth.hosting.target.actor);
                CachedRouteCheck::Current
            }
            RouteStanding::StaleEpoch | RouteStanding::WrongHostIndirect => {
                CachedRouteCheck::Refresh
            }
            RouteStanding::WrongHostDirect => self
                .routes
                .get(&binding.target.node)
                .and_then(|actors| actors.get(&auth.hosting.target.actor))
                .filter(|route| {
                    route.runtime == binding.target.runtime
                        && route.holder == auth.hosting.target.placement
                })
                .map_or(CachedRouteCheck::Refresh, |_| CachedRouteCheck::Rechecked),
        }
    }

    /// Remember a re-resolved direct route that still names a host the grant does not.
    pub(super) fn record_refreshed(
        &mut self,
        resolved: &ResolvedRoute,
        binding: &RequestBinding,
        auth: &OwnedResponderAuthority,
    ) {
        if !matches!(
            standing(resolved, binding, auth),
            RouteStanding::WrongHostDirect
        ) {
            return;
        }
        if !self.routes.contains_key(&binding.target.node)
            && self.routes.len() >= self.max_nodes.get()
        {
            return;
        }
        let _replaced = self
            .routes
            .entry(binding.target.node.clone())
            .or_default()
            .insert(
                auth.hosting.target.actor.clone(),
                RecheckedRoute {
                    runtime: binding.target.runtime.clone(),
                    holder: auth.hosting.target.placement.clone(),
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
