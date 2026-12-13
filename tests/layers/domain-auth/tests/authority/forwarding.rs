use std::collections::BTreeSet;
use std::num::NonZeroUsize;

use bombay_domain_auth::{
    ForwardingHop, ForwardingLimits, ForwardingProvenance, ForwardingRefusal, NodeAid,
    RuntimeSessionId,
};
use proptest::prelude::*;

use super::{TWO, request};

const GATEWAY_ONE: &str = "EGdhdGV3YXktMQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const GATEWAY_TWO: &str = "EGdhdGV3YXktMgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const GATEWAY_THREE: &str = "EGdhdGV3YXktMwAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const GATEWAY_FOUR: &str = "EGdhdGV3YXktNAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn gateway_aid(qb64: &str) -> NodeAid {
    qb64.parse::<NodeAid>().expect("valid fixture gateway AID")
}

fn runtime_id(text: &str) -> RuntimeSessionId {
    RuntimeSessionId::try_from(Box::from(text)).expect("valid fixture runtime session")
}

fn hop(qb64: &str, runtime: &str) -> ForwardingHop {
    ForwardingHop {
        gateway: gateway_aid(qb64),
        runtime: runtime_id(runtime),
    }
}

#[test]
fn forwarding_limits_default_to_single_gateway_two_hop() {
    let limits = ForwardingLimits::default();
    assert_eq!(limits, ForwardingLimits::two_hop());
    assert_eq!(limits.max_hops, NonZeroUsize::MIN);
}

#[test]
fn forwarding_provenance_enforces_nonempty_depth_and_cycle_invariants() {
    let first = hop(GATEWAY_ONE, "gw-1");
    let second = hop(GATEWAY_TWO, "gw-2");
    let third = hop(GATEWAY_THREE, "gw-3");
    let two_limit = ForwardingLimits { max_hops: TWO };

    assert_eq!(
        ForwardingProvenance::new(Vec::new(), ForwardingLimits::two_hop()),
        Err(ForwardingRefusal::Empty)
    );
    assert_eq!(
        ForwardingProvenance::new(
            vec![first.clone(), second.clone()],
            ForwardingLimits::two_hop()
        ),
        Err(ForwardingRefusal::TooDeep)
    );
    assert_eq!(
        ForwardingProvenance::new(vec![first.clone(), second.clone(), third], two_limit),
        Err(ForwardingRefusal::TooDeep)
    );

    // Duplicate gateway AID with distinct runtimes is a cycle.
    let duplicate_aid = hop(GATEWAY_ONE, "gw-1-other");
    assert_eq!(
        ForwardingProvenance::new(vec![first.clone(), duplicate_aid], two_limit),
        Err(ForwardingRefusal::Cycle)
    );

    // Distinct gateway AIDs sharing a runtime session is also a cycle.
    let duplicate_runtime = hop(GATEWAY_TWO, "gw-1");
    assert_eq!(
        ForwardingProvenance::new(vec![first.clone(), duplicate_runtime], two_limit),
        Err(ForwardingRefusal::Cycle)
    );

    let single = ForwardingProvenance::single_hop(first.gateway.clone(), first.runtime.clone());
    assert_eq!(single.hops(), std::slice::from_ref(&first));
    assert_eq!(single.first_hop(), &first);
    assert_eq!(single.last_hop(), &first);

    let two = ForwardingProvenance::new(vec![first.clone(), second.clone()], two_limit)
        .expect("two distinct hops within depth 2");
    assert_eq!(two.hops(), &[first.clone(), second.clone()]);
    assert_eq!(two.first_hop(), &first);
    assert_eq!(two.last_hop(), &second);
    assert_ne!(two.first_hop(), two.last_hop());
}

#[test]
fn forwarding_validation_rejects_caller_target_and_depth_violations() {
    let req = request();
    let caller_as_node = NodeAid::try_from(req.caller.principal.as_ref().clone())
        .expect("caller principal is a valid identifier");
    let valid_first = hop(GATEWAY_ONE, "gw-1");
    let valid_second = hop(GATEWAY_TWO, "gw-2");
    let two_limit = ForwardingLimits { max_hops: TWO };

    let valid_two =
        ForwardingProvenance::new(vec![valid_first.clone(), valid_second.clone()], two_limit)
            .expect("valid two-hop provenance");
    assert_eq!(valid_two.validate_for_request(&req, two_limit), Ok(()));
    assert_eq!(
        valid_two.validate_for_request(&req, ForwardingLimits::two_hop()),
        Err(ForwardingRefusal::TooDeep)
    );

    let caller_principal_hop = ForwardingHop {
        gateway: caller_as_node,
        runtime: runtime_id("gw-distinct"),
    };
    let caller_runtime_hop = ForwardingHop {
        gateway: gateway_aid(GATEWAY_THREE),
        runtime: req.caller.runtime.clone(),
    };
    for bad in [caller_principal_hop, caller_runtime_hop] {
        let one = ForwardingProvenance::single_hop(bad.gateway.clone(), bad.runtime.clone());
        assert_eq!(
            one.validate_for_request(&req, ForwardingLimits::two_hop()),
            Err(ForwardingRefusal::CallerAsGateway)
        );
        let second_slot = ForwardingProvenance::new(vec![valid_first.clone(), bad], two_limit)
            .expect("second-slot caller hop passes cycle check");
        assert_eq!(
            second_slot.validate_for_request(&req, two_limit),
            Err(ForwardingRefusal::CallerAsGateway)
        );
    }

    let target_node_hop = ForwardingHop {
        gateway: req.target.node.clone(),
        runtime: runtime_id("gw-distinct-target"),
    };
    let target_runtime_hop = ForwardingHop {
        gateway: gateway_aid(GATEWAY_FOUR),
        runtime: req.target.runtime.clone(),
    };
    for bad in [target_node_hop, target_runtime_hop] {
        let one = ForwardingProvenance::single_hop(bad.gateway.clone(), bad.runtime.clone());
        assert_eq!(
            one.validate_for_request(&req, ForwardingLimits::two_hop()),
            Err(ForwardingRefusal::TargetAsGateway)
        );
        let second_slot = ForwardingProvenance::new(vec![valid_first.clone(), bad], two_limit)
            .expect("second-slot target hop passes cycle check");
        assert_eq!(
            second_slot.validate_for_request(&req, two_limit),
            Err(ForwardingRefusal::TargetAsGateway)
        );
    }
}

#[test]
fn two_hop_gateway_and_target_validators_enforce_exact_hop_identity() {
    let req = request();
    let expected = hop(GATEWAY_ONE, "gw-1");
    let wrong_aid = hop(GATEWAY_TWO, "gw-1");
    let stale_runtime = hop(GATEWAY_ONE, "gw-1-stale");
    let provenance =
        ForwardingProvenance::single_hop(expected.gateway.clone(), expected.runtime.clone());

    assert_eq!(provenance.validate_two_hop_gateway(&expected, &req), Ok(()));
    assert_eq!(
        provenance.validate_two_hop_gateway(&wrong_aid, &req),
        Err(ForwardingRefusal::UnexpectedGateway)
    );
    assert_eq!(
        provenance.validate_two_hop_gateway(&stale_runtime, &req),
        Err(ForwardingRefusal::UnexpectedGateway)
    );
    assert_eq!(provenance.validate_two_hop_target(&req), Ok(&expected));

    let two = ForwardingProvenance::new(
        vec![expected.clone(), hop(GATEWAY_TWO, "gw-2")],
        ForwardingLimits { max_hops: TWO },
    )
    .expect("two-hop chain");
    assert_eq!(
        two.validate_two_hop_gateway(&expected, &req),
        Err(ForwardingRefusal::TooDeep)
    );
    assert_eq!(
        two.validate_two_hop_target(&req),
        Err(ForwardingRefusal::TooDeep)
    );
}

#[test]
fn forwarding_refusal_display_messages_are_distinct_and_bounded() {
    let variants = [
        ForwardingRefusal::Empty,
        ForwardingRefusal::TooDeep,
        ForwardingRefusal::Cycle,
        ForwardingRefusal::CallerAsGateway,
        ForwardingRefusal::TargetAsGateway,
        ForwardingRefusal::UnexpectedGateway,
        ForwardingRefusal::PolicyDenied,
    ];
    let mut rendered = BTreeSet::new();
    for variant in variants {
        let text = variant.to_string();
        assert_ne!(text, "");
        let inserted = rendered.insert(text);
        assert!(inserted, "duplicate Display for {variant:?}");
    }
    assert_eq!(rendered.len(), variants.len());
}

fn hop_strategy() -> impl Strategy<Value = ForwardingHop> {
    let aids = [
        GATEWAY_ONE,
        GATEWAY_TWO,
        GATEWAY_THREE,
        GATEWAY_FOUR,
        "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
        "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    ];
    let runtimes = [
        "gw-a",
        "gw-b",
        "gw-c",
        "gw-d",
        "sender-runtime",
        "host-runtime",
    ];
    (0..aids.len(), 0..runtimes.len())
        .prop_map(move |(aid_idx, rt_idx)| hop(aids[aid_idx], runtimes[rt_idx]))
}

proptest! {
    #[test]
    fn forwarding_provenance_construction_and_validation_match_set_invariants(
        hops in prop::collection::vec(hop_strategy(), 0..5),
        max_hops in 1usize..=4,
    ) {
        let req = request();
        let limits = ForwardingLimits {
            max_hops: NonZeroUsize::new(max_hops).expect("nonzero max_hops"),
        };
        let unique_aids: BTreeSet<&NodeAid> = hops.iter().map(|entry| &entry.gateway).collect();
        let unique_runtimes: BTreeSet<&RuntimeSessionId> =
            hops.iter().map(|entry| &entry.runtime).collect();
        let built = ForwardingProvenance::new(hops.clone(), limits);
        if hops.is_empty() {
            prop_assert_eq!(built, Err(ForwardingRefusal::Empty));
        } else if hops.len() > max_hops {
            prop_assert_eq!(built, Err(ForwardingRefusal::TooDeep));
        } else if unique_aids.len() != hops.len() || unique_runtimes.len() != hops.len() {
            prop_assert_eq!(built, Err(ForwardingRefusal::Cycle));
        } else {
            let provenance = built.expect("distinct nonempty hops within limit");
            prop_assert_eq!(provenance.hops(), hops.as_slice());
            prop_assert_eq!(provenance.first_hop(), &hops[0]);
            prop_assert_eq!(provenance.last_hop(), &hops[hops.len() - 1]);

            let validated = provenance.validate_for_request(&req, limits);
            let first_violation = hops.iter().find_map(|entry| {
                if entry.gateway.as_ref() == req.caller.principal.as_ref()
                    || entry.runtime == req.caller.runtime
                {
                    Some(ForwardingRefusal::CallerAsGateway)
                } else if entry.gateway == req.target.node || entry.runtime == req.target.runtime {
                    Some(ForwardingRefusal::TargetAsGateway)
                } else {
                    None
                }
            });
            if let Some(refusal) = first_violation {
                prop_assert_eq!(validated, Err(refusal));
            } else {
                prop_assert_eq!(validated, Ok(()));
            }
        }
    }
}
