#![allow(
    clippy::unwrap_used,
    reason = "recheck tests parse fixed, valid identity fixtures"
)]

use core::num::NonZeroUsize;

use super::{CachedRouteCheck, RouteStanding, WrongHostRechecks};
use crate::ports::identity::{
    ActorHost, ActorName, HostedActor, NodeAid, PrincipalAid, RuntimeSessionId, ScopedActorId,
};

const TARGET: &str = "EG5vYm9keQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECOND_TARGET: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const HOLDER: &str = "EGdhdGV3YXktMQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CONTROLLER: &str = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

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
