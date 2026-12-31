#![allow(
    clippy::unwrap_used,
    reason = "recheck tests parse fixed, valid identity fixtures"
)]

use core::num::NonZeroUsize;

use super::super::{Delivery, ResolvedRoute, RouteDomain, synthetic_test_authority};
use super::{CachedRouteCheck, RouteStanding, WrongHostRechecks, standing};
use crate::domain::wire::key::QueryKey;
use crate::ports::identity::{
    ActorHost, ActorName, CallerSession, DeploymentId, DiscoveryEpoch, ForwardingProvenance,
    HostedActor, NodeAid, Operation, OperationName, OperationPermission, PrincipalAid,
    ProtocolName, RequestBinding, RequestScope, RuntimeSessionId, ScopedActorId, TenantId,
};

const TARGET: &str = "EG5vYm9keQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECOND_TARGET: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const HOLDER: &str = "EGdhdGV3YXktMQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CONTROLLER: &str = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CALLER: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const GATEWAY: &str = "EBfdlu8R27Fbx-ehrqwImnK-8Cm79sqbAQ4MmvEAYqao";

fn node(aid: &str) -> NodeAid {
    aid.parse().unwrap()
}

fn host(aid: &str, runtime: &str, generation: u64) -> ActorHost {
    ActorHost {
        node: node(aid),
        runtime: RuntimeSessionId::try_from(Box::<str>::from(runtime)).unwrap(),
        generation,
    }
}

fn grant(actor: &str, placement: ActorHost) -> HostedActor {
    HostedActor {
        actor: ScopedActorId {
            controller: CONTROLLER.parse::<PrincipalAid>().unwrap(),
            name: ActorName::try_from(Box::<str>::from(actor)).unwrap(),
        },
        placement,
    }
}

fn rechecks(max_nodes: usize) -> WrongHostRechecks {
    WrongHostRechecks::new(NonZeroUsize::new(max_nodes).unwrap())
}

fn binding(target: ActorHost) -> RequestBinding {
    RequestBinding {
        caller: CallerSession {
            principal: CALLER.parse::<PrincipalAid>().unwrap(),
            runtime: RuntimeSessionId::try_from(Box::<str>::from("caller-rt")).unwrap(),
        },
        deployment: DeploymentId::try_from(Box::<str>::from("recheck-unit")).unwrap(),
        scope: RequestScope {
            tenant: TenantId::try_from(Box::<str>::from("default")).unwrap(),
            actor: ScopedActorId {
                controller: CONTROLLER.parse::<PrincipalAid>().unwrap(),
                name: ActorName::try_from(Box::<str>::from("counter")).unwrap(),
            },
            protocol: ProtocolName::try_from(Box::<str>::from("counter")).unwrap(),
            operation: Operation {
                name: OperationName::try_from(Box::<str>::from("value")).unwrap(),
                permission: OperationPermission::Send,
            },
        },
        target,
        sequence: 0,
        grant_issuer: CONTROLLER.parse::<PrincipalAid>().unwrap(),
        authority_revision: 0,
        forwarding: None,
    }
}

fn forwarded_route(target: &ActorHost) -> ResolvedRoute {
    ResolvedRoute {
        target_node: target.node.clone(),
        host_runtime: target.runtime.clone(),
        target_epoch: DiscoveryEpoch::Volatile,
        forwarding: Some(ForwardingProvenance::single_hop(
            node(GATEWAY),
            RuntimeSessionId::try_from(Box::<str>::from("gateway-rt")).unwrap(),
        )),
        send_key: QueryKey::try_from("bombay/v1-gw/recheck-unit/gateway/forward").unwrap(),
        redirect_hops: Vec::new(),
        domain: RouteDomain::Mesh,
        delivery: Delivery::Mesh,
    }
}

#[test]
fn a_recorded_direct_route_is_skipped_only_for_the_same_runtime_and_holder() {
    let mut rechecks = rechecks(4);
    let target = host(TARGET, "target-rt", 0);
    let held = grant("counter", host(HOLDER, "holder-rt", 1));
    assert_eq!(
        rechecks.check_standing(RouteStanding::WrongHostDirect, &target, &held),
        CachedRouteCheck::Refresh
    );
    rechecks.record_standing(RouteStanding::WrongHostDirect, &target, &held);

    assert_eq!(
        rechecks.check_standing(RouteStanding::WrongHostDirect, &target, &held),
        CachedRouteCheck::Rechecked
    );
    let restarted = host(TARGET, "restarted-rt", 0);
    assert_eq!(
        rechecks.check_standing(RouteStanding::WrongHostDirect, &restarted, &held),
        CachedRouteCheck::Refresh
    );
    let moved = grant("counter", host(SECOND_TARGET, "holder-rt", 1));
    assert_eq!(
        rechecks.check_standing(RouteStanding::WrongHostDirect, &target, &moved),
        CachedRouteCheck::Refresh
    );
    let regranted = grant("counter", host(HOLDER, "holder-rt", 2));
    assert_eq!(
        rechecks.check_standing(RouteStanding::WrongHostDirect, &target, &regranted),
        CachedRouteCheck::Refresh
    );
    let other_actor = grant("ledger", host(HOLDER, "holder-rt", 1));
    assert_eq!(
        rechecks.check_standing(RouteStanding::WrongHostDirect, &target, &other_actor),
        CachedRouteCheck::Refresh
    );
}

#[test]
fn a_stale_epoch_or_indirect_route_always_refreshes_and_is_never_recorded() {
    let mut rechecks = rechecks(4);
    let target = host(TARGET, "target-rt", 0);
    let held = grant("counter", host(HOLDER, "holder-rt", 1));
    for standing in [
        RouteStanding::Current,
        RouteStanding::StaleEpoch,
        RouteStanding::WrongHostIndirect,
    ] {
        rechecks.record_standing(standing, &target, &held);
    }
    assert_eq!(
        rechecks.check_standing(RouteStanding::WrongHostDirect, &target, &held),
        CachedRouteCheck::Refresh
    );

    rechecks.record_standing(RouteStanding::WrongHostDirect, &target, &held);
    assert_eq!(
        rechecks.check_standing(RouteStanding::StaleEpoch, &target, &held),
        CachedRouteCheck::Refresh
    );
    assert_eq!(
        rechecks.check_standing(RouteStanding::WrongHostIndirect, &target, &held),
        CachedRouteCheck::Refresh
    );
}

#[test]
fn a_route_the_grant_names_forgets_its_recheck() {
    let mut rechecks = rechecks(4);
    let target = host(TARGET, "target-rt", 0);
    let held = grant("counter", host(HOLDER, "holder-rt", 1));
    rechecks.record_standing(RouteStanding::WrongHostDirect, &target, &held);

    assert_eq!(
        rechecks.check_standing(RouteStanding::Current, &target, &held),
        CachedRouteCheck::Current
    );
    assert_eq!(rechecks.routes.len(), 0);
    assert_eq!(
        rechecks.check_standing(RouteStanding::WrongHostDirect, &target, &held),
        CachedRouteCheck::Refresh
    );
}

#[test]
fn a_new_node_past_capacity_evicts_one_while_a_known_node_takes_more_actors() {
    let mut rechecks = rechecks(1);
    let first = host(TARGET, "target-rt", 0);
    let second = host(SECOND_TARGET, "second-rt", 0);
    let counter = grant("counter", host(HOLDER, "holder-rt", 1));
    let ledger = grant("ledger", host(HOLDER, "holder-rt", 1));

    rechecks.record_standing(RouteStanding::WrongHostDirect, &first, &counter);
    rechecks.record_standing(RouteStanding::WrongHostDirect, &first, &ledger);
    for held in [&counter, &ledger] {
        assert_eq!(
            rechecks.check_standing(RouteStanding::WrongHostDirect, &first, held),
            CachedRouteCheck::Rechecked
        );
    }

    rechecks.record_standing(RouteStanding::WrongHostDirect, &second, &counter);
    assert_eq!(
        rechecks.check_standing(RouteStanding::WrongHostDirect, &second, &counter),
        CachedRouteCheck::Rechecked
    );
    assert_eq!(
        rechecks.check_standing(RouteStanding::WrongHostDirect, &first, &counter),
        CachedRouteCheck::Refresh
    );
    assert_eq!(rechecks.routes.len(), 1);
}

#[test]
fn a_forwarded_route_with_no_redirect_hops_is_indirect_and_never_recorded() {
    let mut rechecks = rechecks(4);
    let target = host(TARGET, "target-rt", 0);
    let route = forwarded_route(&target);
    let mut binding = binding(target);
    binding.forwarding = route.forwarding.clone();
    let mut auth = synthetic_test_authority(&binding);
    auth.hosting.target.placement = host(HOLDER, "holder-rt", 1);

    assert_eq!(
        standing(&route, &binding, &auth),
        RouteStanding::WrongHostIndirect
    );
    assert_eq!(
        rechecks.check(&route, &binding, &auth),
        CachedRouteCheck::Refresh
    );
    rechecks.record_refreshed(&route, &binding, &auth);
    assert!(rechecks.routes.is_empty());
    assert_eq!(
        rechecks.check(&route, &binding, &auth),
        CachedRouteCheck::Refresh
    );
}
