use std::collections::{BTreeMap, BTreeSet};
use std::error::Error as StdError;
use std::num::{NonZeroU64, NonZeroUsize};

use bombay_domain_auth::{
    AdvertisedProtocol, AdvertisementEndpoint, AdvertisementError, AdvertisementLimits,
    AdvertisementRoute, AdvertisementRouteInput, AdvertisementVersion, AdvertisementWithdrawal,
    AuthorityTime, CompatibilityRefusal, CompatibilityRequirement, ConcreteSegmentError,
    DeploymentId, DirectRoute, DiscoveryEpoch, ForwardingSupport, MAX_ADVERTISEMENT_ENDPOINT_BYTES,
    MAX_RETIRED_RUNTIMES_PER_NODE, NodeAdvertisement, NodeAdvertisementInput, NodeAid,
    PrincipalAid, ProtocolName, RouteCache, RouteCacheConfig, RouteRejectReason, RouteResolution,
    RouteTime, RouteUpdate, RouteUpdateOutcome, RuntimeSessionId, TenantId, WithdrawalOutcome,
    WithdrawalUpdate, check_compatibility, check_gateway_compatibility, validate_concrete_segments,
};
use cesr::core::matter::builder::MatterBuilder;
use cesr::core::matter::code::{DigestCode, VerKeyCode};
use keri_events::{BasicPrefix, Identifier, Said};
use proptest::prelude::*;

const NODE_A: &str = "EG5vZGUtYQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NODE_B: &str = "EG5vZGUtYgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NODE_C: &str = "EG5vZGUtYwAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NODE_D: &str = "EG5vZGUtZAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NODE_E: &str = "EG5vZGUtZQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn aid(text: &str) -> NodeAid {
    text.parse().expect("valid test node AID")
}

fn dep(text: &str) -> DeploymentId {
    DeploymentId::try_from(Box::from(text)).expect("valid deployment")
}

fn tenant(text: &str) -> TenantId {
    TenantId::try_from(Box::from(text)).expect("valid tenant")
}

fn rt(text: &str) -> RuntimeSessionId {
    RuntimeSessionId::try_from(Box::from(text)).expect("valid runtime")
}

fn proto(text: &str) -> ProtocolName {
    ProtocolName::try_from(Box::from(text)).expect("valid protocol")
}

fn ep(text: &str) -> AdvertisementEndpoint {
    AdvertisementEndpoint::try_from(text).expect("valid endpoint")
}

fn nz64(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).expect("non-zero u64")
}

fn nzu(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("non-zero usize")
}

fn time(monotonic_millis: u64, authority: u64) -> RouteTime {
    RouteTime {
        monotonic_millis,
        authority: AuthorityTime(authority),
    }
}

fn direct_adv(
    node: &str,
    runtime: &str,
    epoch: DiscoveryEpoch,
    sequence: u64,
    forwarding: ForwardingSupport,
    ttl_millis: u64,
    expires_at: u64,
) -> NodeAdvertisement {
    NodeAdvertisement::new(
        NodeAdvertisementInput {
            deployment: dep("dep-main"),
            tenant: tenant("tenant-main"),
            node: aid(node),
            runtime: rt(runtime),
            version: AdvertisementVersion { epoch, sequence },
            wire_version: nz64(1),
            route: AdvertisementRouteInput::Direct {
                endpoints: vec![ep(&format!("bombay/v1/dep-main/{runtime}"))],
                protocols: vec![AdvertisedProtocol {
                    protocol: proto("Counter"),
                    schema_version: nz64(1),
                }],
                forwarding,
            },
            ttl_millis: nz64(ttl_millis),
            expires_at: AuthorityTime(expires_at),
        },
        AdvertisementLimits::standard(),
    )
    .expect("valid direct advertisement")
}

fn redirect_adv(
    node: &str,
    target: &str,
    runtime: &str,
    epoch: DiscoveryEpoch,
    sequence: u64,
    ttl_millis: u64,
    expires_at: u64,
) -> NodeAdvertisement {
    NodeAdvertisement::new(
        NodeAdvertisementInput {
            deployment: dep("dep-main"),
            tenant: tenant("tenant-main"),
            node: aid(node),
            runtime: rt(runtime),
            version: AdvertisementVersion { epoch, sequence },
            wire_version: nz64(1),
            route: AdvertisementRouteInput::Redirect {
                target: aid(target),
            },
            ttl_millis: nz64(ttl_millis),
            expires_at: AuthorityTime(expires_at),
        },
        AdvertisementLimits::standard(),
    )
    .expect("valid redirect advertisement")
}

fn withdrawal(
    node: &str,
    runtime: &str,
    epoch: DiscoveryEpoch,
    sequence: u64,
    expires_at: u64,
) -> AdvertisementWithdrawal {
    AdvertisementWithdrawal {
        deployment: dep("dep-main"),
        tenant: tenant("tenant-main"),
        node: aid(node),
        runtime: rt(runtime),
        version: AdvertisementVersion { epoch, sequence },
        expires_at: AuthorityTime(expires_at),
    }
}

fn default_requirement<'a>(
    deployment: &'a DeploymentId,
    tenant_id: &'a TenantId,
    protocol: &'a ProtocolName,
) -> CompatibilityRequirement<'a> {
    CompatibilityRequirement {
        deployment,
        tenant: tenant_id,
        wire_version: nz64(1),
        protocol,
        schema_version: nz64(1),
    }
}

fn base_adv_input(route: AdvertisementRouteInput) -> NodeAdvertisementInput {
    NodeAdvertisementInput {
        deployment: dep("dep-main"),
        tenant: tenant("tenant-main"),
        node: aid(NODE_A),
        runtime: rt("rt-1"),
        version: AdvertisementVersion {
            epoch: DiscoveryEpoch::Volatile,
            sequence: 0,
        },
        wire_version: nz64(1),
        route,
        ttl_millis: nz64(5_000),
        expires_at: AuthorityTime(100),
    }
}

fn apply_adv(
    cache: &mut RouteCache,
    adv: NodeAdvertisement,
    proof_expires_at: u64,
    now: RouteTime,
) -> RouteUpdateOutcome {
    cache
        .apply_advertisement(adv, AuthorityTime(proof_expires_at), now)
        .outcome
}

fn apply_wd(
    cache: &mut RouteCache,
    wd: AdvertisementWithdrawal,
    proof_expires_at: u64,
    now: RouteTime,
) -> WithdrawalOutcome {
    cache
        .apply_withdrawal(wd, AuthorityTime(proof_expires_at), now)
        .outcome
}

fn v_adv(node: &str, runtime: &str, sequence: u64) -> NodeAdvertisement {
    direct_adv(
        node,
        runtime,
        DiscoveryEpoch::Volatile,
        sequence,
        ForwardingSupport::Disabled,
        10_000,
        500,
    )
}

fn f_adv(node: &str, runtime: &str, epoch: u64, sequence: u64) -> NodeAdvertisement {
    direct_adv(
        node,
        runtime,
        DiscoveryEpoch::Fenced(nz64(epoch)),
        sequence,
        ForwardingSupport::Disabled,
        10_000,
        500,
    )
}

fn v_redir(node: &str, target: &str, runtime: &str, sequence: u64) -> NodeAdvertisement {
    redirect_adv(
        node,
        target,
        runtime,
        DiscoveryEpoch::Volatile,
        sequence,
        10_000,
        500,
    )
}

#[test]
fn public_discovery_types_are_send_sync_and_unpin() {
    fn assert_traits<T: Send + Sync + Unpin>() {}
    assert_traits::<ConcreteSegmentError>();
    assert_traits::<DiscoveryEpoch>();
    assert_traits::<AdvertisementVersion>();
    assert_traits::<AdvertisementEndpoint>();
    assert_traits::<ForwardingSupport>();
    assert_traits::<AdvertisedProtocol>();
    assert_traits::<AdvertisementLimits>();
    assert_traits::<AdvertisementError>();
    assert_traits::<AdvertisementRouteInput>();
    assert_traits::<DirectRoute>();
    assert_traits::<AdvertisementRoute>();
    assert_traits::<NodeAdvertisementInput>();
    assert_traits::<NodeAdvertisement>();
    assert_traits::<AdvertisementWithdrawal>();
    assert_traits::<CompatibilityRefusal>();
    assert_traits::<RouteCacheConfig>();
    assert_traits::<RouteTime>();
    assert_traits::<RouteRejectReason>();
    assert_traits::<RouteUpdateOutcome>();
    assert_traits::<RouteUpdate>();
    assert_traits::<WithdrawalOutcome>();
    assert_traits::<WithdrawalUpdate>();
    assert_traits::<RouteCache>();
}

#[test]
fn presets_and_version_ordering_match_standard_defaults() {
    let adv_limits = AdvertisementLimits::default();
    assert_eq!(adv_limits, AdvertisementLimits::standard());
    assert_eq!(adv_limits.max_protocols.get(), 64);
    assert_eq!(adv_limits.max_endpoints.get(), 16);

    let cache_cfg = RouteCacheConfig::default();
    assert_eq!(cache_cfg, RouteCacheConfig::standard());
    assert_eq!(cache_cfg.max_nodes.get(), 1_024);
    assert_eq!(cache_cfg.max_ttl_millis.get(), 30_000);
    assert_eq!(cache_cfg.max_redirects.get(), 3);

    assert!(DiscoveryEpoch::Volatile < DiscoveryEpoch::Fenced(nz64(1)));
    assert!(DiscoveryEpoch::Fenced(nz64(1)) < DiscoveryEpoch::Fenced(nz64(2)));
    assert_eq!(DiscoveryEpoch::default(), DiscoveryEpoch::Volatile);
    assert_eq!(ForwardingSupport::default(), ForwardingSupport::Disabled);

    let version = AdvertisementVersion {
        epoch: DiscoveryEpoch::Fenced(nz64(2)),
        sequence: 7,
    };
    assert_eq!(
        version.next_sequence(),
        Some(AdvertisementVersion {
            epoch: DiscoveryEpoch::Fenced(nz64(2)),
            sequence: 8,
        })
    );
    assert_eq!(
        AdvertisementVersion {
            epoch: DiscoveryEpoch::Volatile,
            sequence: u64::MAX,
        }
        .next_sequence(),
        None
    );
}

#[test]
fn segment_validation_and_endpoints_enforce_exact_bounds_and_diagnostics() {
    let exact_max = "a".repeat(MAX_ADVERTISEMENT_ENDPOINT_BYTES);
    let over_max = "a".repeat(MAX_ADVERTISEMENT_ENDPOINT_BYTES + 1);
    let endpoint = AdvertisementEndpoint::try_from(exact_max.as_str()).expect("at max bytes");
    assert_eq!(endpoint.as_str(), exact_max);
    assert_eq!(endpoint.to_string(), exact_max);
    assert_eq!(
        AdvertisementEndpoint::try_from(Box::<str>::from(exact_max.as_str())),
        Ok(endpoint)
    );
    assert_eq!(
        AdvertisementEndpoint::try_from(over_max.as_str()),
        Err(ConcreteSegmentError::TooLong)
    );
    assert_eq!(
        AdvertisementEndpoint::try_from(Box::<str>::from(over_max.as_str())),
        Err(ConcreteSegmentError::TooLong)
    );

    let invalid_cases = [
        ("", ConcreteSegmentError::EmptySegment),
        ("a//b", ConcreteSegmentError::EmptySegment),
        ("a/./b", ConcreteSegmentError::TraversalSegment),
        ("a/../b", ConcreteSegmentError::TraversalSegment),
        ("a/b*", ConcreteSegmentError::Wildcard),
        ("a/@b", ConcreteSegmentError::ReservedCharacter),
        ("a/b$c", ConcreteSegmentError::ReservedCharacter),
        ("a/b?c", ConcreteSegmentError::ReservedCharacter),
        ("a/b#c", ConcreteSegmentError::ReservedCharacter),
        ("a/b\nc", ConcreteSegmentError::ReservedCharacter),
    ];
    for (input, expected) in invalid_cases {
        assert_eq!(validate_concrete_segments(input, 16), Err(expected));
    }

    let messages = [
        (
            ConcreteSegmentError::TooLong,
            "concrete segment path exceeds its byte limit",
        ),
        (
            ConcreteSegmentError::EmptySegment,
            "concrete segment path contains an empty segment",
        ),
        (
            ConcreteSegmentError::TraversalSegment,
            "concrete segment path contains a traversal segment",
        ),
        (
            ConcreteSegmentError::Wildcard,
            "concrete segment path contains a wildcard",
        ),
        (
            ConcreteSegmentError::ReservedCharacter,
            "concrete segment path contains a reserved character",
        ),
    ];
    for (err, expected) in messages {
        assert_eq!(err.to_string(), expected);
        assert!(err.source().is_none());
    }
}

#[test]
fn advertisement_construction_rejects_invalid_bounds_duplicates_and_self_redirect() {
    let tight = AdvertisementLimits {
        max_protocols: nzu(2),
        max_endpoints: nzu(2),
    };
    let rejected = [
        (
            AdvertisementRouteInput::Direct {
                endpoints: vec![],
                protocols: vec![],
                forwarding: ForwardingSupport::Enabled,
            },
            AdvertisementError::EmptyEndpoints,
        ),
        (
            AdvertisementRouteInput::Direct {
                endpoints: vec![ep("a/1"), ep("a/2"), ep("a/3")],
                protocols: vec![],
                forwarding: ForwardingSupport::Disabled,
            },
            AdvertisementError::TooManyEndpoints,
        ),
        (
            AdvertisementRouteInput::Direct {
                endpoints: vec![ep("a/1"), ep("a/1")],
                protocols: vec![],
                forwarding: ForwardingSupport::Disabled,
            },
            AdvertisementError::DuplicateEndpoint,
        ),
        (
            AdvertisementRouteInput::Direct {
                endpoints: vec![ep("a/1")],
                protocols: vec![
                    AdvertisedProtocol {
                        protocol: proto("A"),
                        schema_version: nz64(1),
                    },
                    AdvertisedProtocol {
                        protocol: proto("B"),
                        schema_version: nz64(1),
                    },
                    AdvertisedProtocol {
                        protocol: proto("C"),
                        schema_version: nz64(1),
                    },
                ],
                forwarding: ForwardingSupport::Disabled,
            },
            AdvertisementError::TooManyProtocols,
        ),
        (
            AdvertisementRouteInput::Direct {
                endpoints: vec![ep("a/1")],
                protocols: vec![
                    AdvertisedProtocol {
                        protocol: proto("Counter"),
                        schema_version: nz64(1),
                    },
                    AdvertisedProtocol {
                        protocol: proto("Counter"),
                        schema_version: nz64(2),
                    },
                ],
                forwarding: ForwardingSupport::Disabled,
            },
            AdvertisementError::DuplicateProtocol,
        ),
        (
            AdvertisementRouteInput::Redirect {
                target: aid(NODE_A),
            },
            AdvertisementError::SelfRedirect,
        ),
    ];
    for (route, expected) in rejected {
        assert_eq!(
            NodeAdvertisement::new(base_adv_input(route), tight),
            Err(expected)
        );
    }
}

#[test]
fn advertisement_construction_sorts_canonically_and_allows_empty_gateway_protocols() {
    let tight = AdvertisementLimits {
        max_protocols: nzu(2),
        max_endpoints: nzu(2),
    };
    let sorted = NodeAdvertisement::new(
        base_adv_input(AdvertisementRouteInput::Direct {
            endpoints: vec![ep("z/2"), ep("a/1")],
            protocols: vec![
                AdvertisedProtocol {
                    protocol: proto("Vault"),
                    schema_version: nz64(2),
                },
                AdvertisedProtocol {
                    protocol: proto("Counter"),
                    schema_version: nz64(1),
                },
            ],
            forwarding: ForwardingSupport::Enabled,
        }),
        tight,
    )
    .expect("valid direct advertisement");
    let AdvertisementRoute::Direct(direct) = sorted.route() else {
        panic!("expected direct route");
    };
    assert_eq!(direct.endpoints(), &[ep("a/1"), ep("z/2")]);
    assert_eq!(
        direct.protocols(),
        &[
            AdvertisedProtocol {
                protocol: proto("Counter"),
                schema_version: nz64(1),
            },
            AdvertisedProtocol {
                protocol: proto("Vault"),
                schema_version: nz64(2),
            },
        ]
    );
    assert_eq!(direct.forwarding(), ForwardingSupport::Enabled);
    assert_eq!(sorted.deployment(), &dep("dep-main"));
    assert_eq!(sorted.tenant(), &tenant("tenant-main"));
    assert_eq!(sorted.node(), &aid(NODE_A));
    assert_eq!(sorted.runtime(), &rt("rt-1"));
    assert_eq!(sorted.wire_version(), nz64(1));
    assert_eq!(sorted.ttl_millis(), nz64(5_000));
    assert_eq!(sorted.expires_at(), AuthorityTime(100));

    let gateway_only = NodeAdvertisement::new(
        base_adv_input(AdvertisementRouteInput::Direct {
            endpoints: vec![ep("a/1")],
            protocols: vec![],
            forwarding: ForwardingSupport::Enabled,
        }),
        tight,
    )
    .expect("forwarding-only gateway advertisement with empty protocols");
    let AdvertisementRoute::Direct(gw_direct) = gateway_only.route() else {
        panic!("expected direct gateway route");
    };
    assert_eq!(gw_direct.protocols(), []);

    for (err, expected) in [
        (
            AdvertisementError::EmptyEndpoints,
            "direct advertisement requires at least one endpoint",
        ),
        (
            AdvertisementError::TooManyEndpoints,
            "advertisement exceeds endpoint limit",
        ),
        (
            AdvertisementError::DuplicateEndpoint,
            "advertisement contains duplicate endpoint",
        ),
        (
            AdvertisementError::TooManyProtocols,
            "advertisement exceeds protocol limit",
        ),
        (
            AdvertisementError::DuplicateProtocol,
            "advertisement contains duplicate protocol name",
        ),
        (
            AdvertisementError::SelfRedirect,
            "redirect advertisement cannot target its own node",
        ),
    ] {
        assert_eq!(err.to_string(), expected);
        assert!(err.source().is_none());
    }
}

#[test]
fn direct_compatibility_checks_enforce_exact_precedence() {
    let d_main = dep("dep-main");
    let d_other = dep("dep-other");
    let t_main = tenant("tenant-main");
    let t_other = tenant("tenant-other");
    let p_counter = proto("Counter");
    let p_vault = proto("Vault");

    let direct = direct_adv(
        NODE_A,
        "rt-1",
        DiscoveryEpoch::Volatile,
        0,
        ForwardingSupport::Disabled,
        10_000,
        100,
    );
    let redirect = redirect_adv(
        NODE_C,
        NODE_A,
        "rt-3",
        DiscoveryEpoch::Volatile,
        0,
        10_000,
        100,
    );

    assert_eq!(
        check_compatibility(&direct, &default_requirement(&d_main, &t_main, &p_counter)),
        Ok(())
    );
    assert_eq!(
        check_compatibility(&direct, &default_requirement(&d_other, &t_other, &p_vault)),
        Err(CompatibilityRefusal::DeploymentMismatch)
    );
    assert_eq!(
        check_compatibility(&direct, &default_requirement(&d_main, &t_other, &p_vault)),
        Err(CompatibilityRefusal::TenantMismatch)
    );
    assert_eq!(
        check_compatibility(
            &direct,
            &CompatibilityRequirement {
                deployment: &d_main,
                tenant: &t_main,
                wire_version: nz64(2),
                protocol: &p_vault,
                schema_version: nz64(9),
            },
        ),
        Err(CompatibilityRefusal::WireVersionMismatch {
            expected: nz64(2),
            advertised: nz64(1),
        })
    );
    assert_eq!(
        check_compatibility(
            &redirect,
            &default_requirement(&d_main, &t_main, &p_counter)
        ),
        Err(CompatibilityRefusal::NotDirect)
    );
    assert_eq!(
        check_compatibility(&direct, &default_requirement(&d_main, &t_main, &p_vault)),
        Err(CompatibilityRefusal::ProtocolNotAdvertised)
    );
    assert_eq!(
        check_compatibility(
            &direct,
            &CompatibilityRequirement {
                deployment: &d_main,
                tenant: &t_main,
                wire_version: nz64(1),
                protocol: &p_counter,
                schema_version: nz64(3),
            },
        ),
        Err(CompatibilityRefusal::SchemaVersionMismatch {
            expected: nz64(3),
            advertised: nz64(1),
        })
    );
}

#[test]
fn gateway_compatibility_checks_enforce_exact_precedence_and_display() {
    let d_main = dep("dep-main");
    let d_other = dep("dep-other");
    let t_main = tenant("tenant-main");
    let t_other = tenant("tenant-other");

    let direct = direct_adv(
        NODE_A,
        "rt-1",
        DiscoveryEpoch::Volatile,
        0,
        ForwardingSupport::Disabled,
        10_000,
        100,
    );
    let gateway = direct_adv(
        NODE_B,
        "rt-2",
        DiscoveryEpoch::Volatile,
        0,
        ForwardingSupport::Enabled,
        10_000,
        100,
    );
    let redirect = redirect_adv(
        NODE_C,
        NODE_A,
        "rt-3",
        DiscoveryEpoch::Volatile,
        0,
        10_000,
        100,
    );

    assert_eq!(
        check_gateway_compatibility(&gateway, &d_main, &t_main, nz64(1)),
        Ok(())
    );
    assert_eq!(
        check_gateway_compatibility(&gateway, &d_other, &t_other, nz64(2)),
        Err(CompatibilityRefusal::DeploymentMismatch)
    );
    assert_eq!(
        check_gateway_compatibility(&gateway, &d_main, &t_other, nz64(2)),
        Err(CompatibilityRefusal::TenantMismatch)
    );
    assert_eq!(
        check_gateway_compatibility(&gateway, &d_main, &t_main, nz64(2)),
        Err(CompatibilityRefusal::WireVersionMismatch {
            expected: nz64(2),
            advertised: nz64(1),
        })
    );
    assert_eq!(
        check_gateway_compatibility(&redirect, &d_main, &t_main, nz64(1)),
        Err(CompatibilityRefusal::NotDirect)
    );
    assert_eq!(
        check_gateway_compatibility(&direct, &d_main, &t_main, nz64(1)),
        Err(CompatibilityRefusal::ForwardingNotAdvertised)
    );

    for refusal in [
        CompatibilityRefusal::DeploymentMismatch,
        CompatibilityRefusal::TenantMismatch,
        CompatibilityRefusal::WireVersionMismatch {
            expected: nz64(2),
            advertised: nz64(1),
        },
        CompatibilityRefusal::NotDirect,
        CompatibilityRefusal::ProtocolNotAdvertised,
        CompatibilityRefusal::SchemaVersionMismatch {
            expected: nz64(2),
            advertised: nz64(1),
        },
        CompatibilityRefusal::ForwardingNotAdvertised,
    ] {
        assert_ne!(refusal.to_string(), "");
        assert!(refusal.source().is_none());
    }
}

#[test]
fn route_cache_rejects_mismatched_namespace_on_advertisement_and_withdrawal() {
    let d_main = dep("dep-main");
    let t_main = tenant("tenant-main");
    let mut cache = RouteCache::new(d_main, t_main, RouteCacheConfig::standard());
    assert!(cache.is_empty());

    let mut wrong_dep_input = base_adv_input(AdvertisementRouteInput::Direct {
        endpoints: vec![ep("bombay/v1/dep-other/rt-1")],
        protocols: vec![],
        forwarding: ForwardingSupport::Disabled,
    });
    wrong_dep_input.deployment = dep("dep-other");
    let wrong_dep =
        NodeAdvertisement::new(wrong_dep_input, AdvertisementLimits::standard()).expect("adv");
    assert_eq!(
        apply_adv(&mut cache, wrong_dep, 100, time(0, 10)),
        RouteUpdateOutcome::Rejected(RouteRejectReason::DeploymentMismatch)
    );

    let mut wrong_tenant_input = base_adv_input(AdvertisementRouteInput::Direct {
        endpoints: vec![ep("bombay/v1/dep-main/rt-1")],
        protocols: vec![],
        forwarding: ForwardingSupport::Disabled,
    });
    wrong_tenant_input.tenant = tenant("tenant-other");
    let wrong_tenant =
        NodeAdvertisement::new(wrong_tenant_input, AdvertisementLimits::standard()).expect("adv");
    assert_eq!(
        apply_adv(&mut cache, wrong_tenant, 100, time(0, 10)),
        RouteUpdateOutcome::Rejected(RouteRejectReason::TenantMismatch)
    );

    let mut wrong_dep_wd = withdrawal(NODE_A, "rt-1", DiscoveryEpoch::Volatile, 1, 100);
    wrong_dep_wd.deployment = dep("dep-other");
    assert_eq!(
        apply_wd(&mut cache, wrong_dep_wd, 100, time(0, 10)),
        WithdrawalOutcome::Rejected(RouteRejectReason::DeploymentMismatch)
    );

    let mut wrong_tenant_wd = withdrawal(NODE_A, "rt-1", DiscoveryEpoch::Volatile, 1, 100);
    wrong_tenant_wd.tenant = tenant("tenant-other");
    assert_eq!(
        apply_wd(&mut cache, wrong_tenant_wd, 100, time(0, 10)),
        WithdrawalOutcome::Rejected(RouteRejectReason::TenantMismatch)
    );
    assert!(cache.is_empty());
}

#[test]
fn route_cache_enforces_exclusive_expiry_and_ttl_clamping() {
    let d_main = dep("dep-main");
    let t_main = tenant("tenant-main");
    let p_counter = proto("Counter");
    let req = default_requirement(&d_main, &t_main, &p_counter);
    let mut cache = RouteCache::new(
        d_main.clone(),
        t_main.clone(),
        RouteCacheConfig {
            max_nodes: nzu(4),
            max_ttl_millis: nz64(5_000),
            max_redirects: nzu(2),
        },
    );

    let adv = direct_adv(
        NODE_A,
        "rt-1",
        DiscoveryEpoch::Volatile,
        0,
        ForwardingSupport::Disabled,
        60_000,
        100,
    );
    assert_eq!(
        apply_adv(&mut cache, adv.clone(), 100, time(0, 100)),
        RouteUpdateOutcome::Rejected(RouteRejectReason::Expired)
    );
    assert_eq!(
        apply_adv(&mut cache, adv.clone(), 50, time(0, 50)),
        RouteUpdateOutcome::Rejected(RouteRejectReason::Expired)
    );
    assert_eq!(
        apply_wd(
            &mut cache,
            withdrawal(NODE_A, "rt-1", DiscoveryEpoch::Volatile, 1, 100),
            40,
            time(0, 40),
        ),
        WithdrawalOutcome::Rejected(RouteRejectReason::Expired)
    );

    assert_eq!(
        apply_adv(&mut cache, adv.clone(), 80, time(1_000, 10)),
        RouteUpdateOutcome::Accepted
    );
    let node_a = aid(NODE_A);
    assert!(!cache.is_empty());
    assert_eq!(cache.len(), 1);
    assert!(cache.contains_node(&node_a));
    assert_eq!(
        cache.resolve(&node_a, &req, time(5_999, 79)),
        RouteResolution::Ready {
            advertisement: &adv,
            redirect_path: Box::default(),
        }
    );
    assert_eq!(
        cache.resolve(&node_a, &req, time(6_000, 79)),
        RouteResolution::StaleRoute {
            node: &node_a,
            redirect_path: Box::default(),
        }
    );
    assert_eq!(
        cache.resolve(&node_a, &req, time(5_999, 80)),
        RouteResolution::StaleRoute {
            node: &node_a,
            redirect_path: Box::default(),
        }
    );
    assert_eq!(
        apply_adv(&mut cache, adv.clone(), 90, time(6_000, 79)),
        RouteUpdateOutcome::Refreshed
    );
    assert_eq!(
        cache.resolve(&node_a, &req, time(10_999, 89)),
        RouteResolution::Ready {
            advertisement: &adv,
            redirect_path: Box::default(),
        }
    );
}

#[test]
fn route_cache_fenced_upgrade_forbids_volatile_downgrade_and_checks_equal_version() {
    let mut cache = RouteCache::new(
        dep("dep-main"),
        tenant("tenant-main"),
        RouteCacheConfig::standard(),
    );
    let e1 = DiscoveryEpoch::Fenced(nz64(1));

    assert_eq!(
        apply_adv(&mut cache, v_adv(NODE_A, "rt-vol", 10), 500, time(0, 1)),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        apply_wd(
            &mut cache,
            withdrawal(NODE_A, "rt-vol", DiscoveryEpoch::Volatile, 11, 500),
            500,
            time(1, 2),
        ),
        WithdrawalOutcome::Withdrawn
    );

    let f1_s0 = f_adv(NODE_A, "rt-vol", 1, 0);
    assert_eq!(
        apply_adv(&mut cache, f1_s0.clone(), 500, time(2, 3)),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        apply_adv(&mut cache, v_adv(NODE_A, "rt-other", 999), 500, time(3, 4)),
        RouteUpdateOutcome::Rejected(RouteRejectReason::StaleVersion)
    );
    assert_eq!(
        apply_wd(
            &mut cache,
            withdrawal(NODE_A, "rt-vol", DiscoveryEpoch::Volatile, 999, 500),
            500,
            time(3, 4),
        ),
        WithdrawalOutcome::Rejected(RouteRejectReason::StaleVersion)
    );

    let f1_conflict = direct_adv(
        NODE_A,
        "rt-vol",
        e1,
        0,
        ForwardingSupport::Enabled,
        10_000,
        500,
    );
    assert_eq!(
        apply_adv(&mut cache, f1_conflict, 500, time(4, 5)),
        RouteUpdateOutcome::Rejected(RouteRejectReason::ConflictingRecord)
    );
    assert_eq!(
        apply_adv(&mut cache, f1_s0, 500, time(4, 5)),
        RouteUpdateOutcome::Refreshed
    );
    assert_eq!(
        apply_wd(
            &mut cache,
            withdrawal(NODE_A, "rt-vol", e1, 0, 500),
            500,
            time(5, 6)
        ),
        WithdrawalOutcome::Rejected(RouteRejectReason::StaleVersion)
    );
    assert_eq!(
        apply_wd(
            &mut cache,
            withdrawal(NODE_A, "rt-other", e1, 0, 500),
            500,
            time(5, 6),
        ),
        WithdrawalOutcome::Rejected(RouteRejectReason::ConflictingRecord)
    );
}

#[test]
fn route_cache_fenced_same_epoch_blocks_retired_runtime_resurrection() {
    let mut cache = RouteCache::new(
        dep("dep-main"),
        tenant("tenant-main"),
        RouteCacheConfig::standard(),
    );
    let e1 = DiscoveryEpoch::Fenced(nz64(1));

    assert_eq!(
        apply_adv(&mut cache, f_adv(NODE_A, "rt-1", 1, 0), 500, time(0, 1)),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        apply_adv(&mut cache, f_adv(NODE_A, "rt-2", 1, 1), 500, time(1, 2)),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        apply_adv(&mut cache, f_adv(NODE_A, "rt-3", 1, 0), 500, time(2, 3)),
        RouteUpdateOutcome::Rejected(RouteRejectReason::StaleVersion)
    );
    assert_eq!(
        apply_adv(&mut cache, f_adv(NODE_A, "rt-1", 1, 2), 500, time(3, 4)),
        RouteUpdateOutcome::Rejected(RouteRejectReason::RetiredRuntime)
    );
    assert_eq!(
        apply_wd(
            &mut cache,
            withdrawal(NODE_A, "rt-1", e1, 2, 500),
            500,
            time(3, 4)
        ),
        WithdrawalOutcome::Rejected(RouteRejectReason::RetiredRuntime)
    );
}

#[test]
fn route_cache_fenced_withdrawals_and_higher_epoch_reset_retired_runtimes() {
    let mut cache = RouteCache::new(
        dep("dep-main"),
        tenant("tenant-main"),
        RouteCacheConfig::standard(),
    );
    let e1 = DiscoveryEpoch::Fenced(nz64(1));
    let e2 = DiscoveryEpoch::Fenced(nz64(2));

    assert_eq!(
        apply_adv(&mut cache, f_adv(NODE_A, "rt-2", 1, 1), 500, time(0, 1)),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        apply_wd(
            &mut cache,
            withdrawal(NODE_A, "rt-3", e1, 2, 500),
            500,
            time(1, 2)
        ),
        WithdrawalOutcome::Withdrawn
    );
    assert_eq!(
        apply_wd(
            &mut cache,
            withdrawal(NODE_A, "rt-3", e1, 2, 500),
            500,
            time(1, 2)
        ),
        WithdrawalOutcome::Unchanged
    );
    assert_eq!(
        apply_wd(
            &mut cache,
            withdrawal(NODE_A, "rt-4", e1, 2, 500),
            500,
            time(1, 2)
        ),
        WithdrawalOutcome::Rejected(RouteRejectReason::ConflictingRecord)
    );
    assert_eq!(
        apply_wd(
            &mut cache,
            withdrawal(NODE_A, "rt-3", e1, 1, 500),
            500,
            time(1, 2)
        ),
        WithdrawalOutcome::Rejected(RouteRejectReason::StaleVersion)
    );
    assert_eq!(
        apply_adv(&mut cache, f_adv(NODE_A, "rt-4", 1, 2), 500, time(2, 3)),
        RouteUpdateOutcome::Rejected(RouteRejectReason::StaleVersion)
    );
    assert_eq!(
        apply_adv(&mut cache, f_adv(NODE_A, "rt-2", 1, 3), 500, time(2, 3)),
        RouteUpdateOutcome::Rejected(RouteRejectReason::RetiredRuntime)
    );
    assert_eq!(
        apply_wd(
            &mut cache,
            withdrawal(NODE_A, "rt-2", e2, 0, 500),
            500,
            time(3, 4)
        ),
        WithdrawalOutcome::Withdrawn
    );
    assert_eq!(
        apply_adv(&mut cache, f_adv(NODE_A, "rt-3", 2, 1), 500, time(4, 5)),
        RouteUpdateOutcome::Accepted
    );
}

#[test]
fn route_cache_volatile_monotonicity_and_invalidation_defend_against_equivocation() {
    let d_main = dep("dep-main");
    let t_main = tenant("tenant-main");
    let p_counter = proto("Counter");
    let req = default_requirement(&d_main, &t_main, &p_counter);
    let mut cache = RouteCache::new(d_main.clone(), t_main.clone(), RouteCacheConfig::standard());
    let node_a = aid(NODE_A);

    assert_eq!(
        apply_adv(&mut cache, v_adv(NODE_A, "rt-1", 5), 500, time(100, 10)),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        apply_adv(&mut cache, v_adv(NODE_A, "rt-1", 4), 500, time(101, 10)),
        RouteUpdateOutcome::Rejected(RouteRejectReason::StaleVersion)
    );
    assert_eq!(
        apply_adv(
            &mut cache,
            direct_adv(
                NODE_A,
                "rt-1",
                DiscoveryEpoch::Volatile,
                5,
                ForwardingSupport::Enabled,
                10_000,
                500,
            ),
            500,
            time(101, 10),
        ),
        RouteUpdateOutcome::Rejected(RouteRejectReason::ConflictingRecord)
    );

    let adv_s6 = v_adv(NODE_A, "rt-1", 6);
    assert_eq!(
        apply_adv(&mut cache, adv_s6.clone(), 500, time(102, 10)),
        RouteUpdateOutcome::Accepted
    );
    let fresh_rt2 = v_adv(NODE_A, "rt-2", 0);
    assert_eq!(
        apply_adv(&mut cache, fresh_rt2.clone(), 500, time(103, 10)),
        RouteUpdateOutcome::Rejected(RouteRejectReason::ConflictingRecord)
    );

    cache.invalidate(&aid(NODE_B), &rt("rt-1"));
    cache.invalidate(&node_a, &rt("rt-wrong"));
    assert_eq!(
        cache.resolve(&node_a, &req, time(104, 10)),
        RouteResolution::Ready {
            advertisement: &adv_s6,
            redirect_path: Box::default(),
        }
    );
    cache.invalidate(&node_a, &rt("rt-1"));
    assert_eq!(
        cache.resolve(&node_a, &req, time(104, 10)),
        RouteResolution::StaleRoute {
            node: &node_a,
            redirect_path: Box::default(),
        }
    );
    assert_eq!(
        apply_adv(
            &mut cache,
            direct_adv(
                NODE_A,
                "rt-1",
                DiscoveryEpoch::Volatile,
                6,
                ForwardingSupport::Enabled,
                10_000,
                500,
            ),
            500,
            time(105, 10),
        ),
        RouteUpdateOutcome::Rejected(RouteRejectReason::ConflictingRecord)
    );
    assert_eq!(
        apply_adv(&mut cache, adv_s6, 500, time(105, 10)),
        RouteUpdateOutcome::Refreshed
    );

    cache.invalidate(&node_a, &rt("rt-1"));
    assert_eq!(
        apply_adv(&mut cache, fresh_rt2, 500, time(107, 10)),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        apply_adv(&mut cache, v_adv(NODE_A, "rt-1", 99), 500, time(108, 10)),
        RouteUpdateOutcome::Rejected(RouteRejectReason::RetiredRuntime)
    );
}

#[test]
fn route_cache_volatile_withdrawals_defend_against_fifo_poisoning_and_resurrection() {
    let d_main = dep("dep-main");
    let t_main = tenant("tenant-main");
    let p_counter = proto("Counter");
    let req = default_requirement(&d_main, &t_main, &p_counter);
    let mut cache = RouteCache::new(d_main.clone(), t_main.clone(), RouteCacheConfig::standard());
    let node_a = aid(NODE_A);

    let adv_rt1 = direct_adv(
        NODE_A,
        "rt-1",
        DiscoveryEpoch::Volatile,
        0,
        ForwardingSupport::Disabled,
        100,
        500,
    );
    assert_eq!(
        apply_adv(&mut cache, adv_rt1, 500, time(0, 10)),
        RouteUpdateOutcome::Accepted
    );
    let adv_rt2 = v_adv(NODE_A, "rt-2", 0);
    assert_eq!(
        apply_adv(&mut cache, adv_rt2.clone(), 500, time(100, 10)),
        RouteUpdateOutcome::Accepted
    );

    for seq in 0..20 {
        assert_eq!(
            apply_wd(
                &mut cache,
                withdrawal(NODE_A, "rt-old", DiscoveryEpoch::Volatile, seq, 500),
                500,
                time(109, 10),
            ),
            WithdrawalOutcome::Unchanged
        );
    }
    assert_eq!(
        cache.resolve(&node_a, &req, time(110, 10)),
        RouteResolution::Ready {
            advertisement: &adv_rt2,
            redirect_path: Box::default(),
        }
    );
    assert_eq!(
        apply_adv(&mut cache, v_adv(NODE_A, "rt-1", 100), 500, time(110, 10)),
        RouteUpdateOutcome::Rejected(RouteRejectReason::RetiredRuntime)
    );
    assert_eq!(
        apply_wd(
            &mut cache,
            withdrawal(NODE_A, "rt-2", DiscoveryEpoch::Volatile, 0, 500),
            500,
            time(111, 10),
        ),
        WithdrawalOutcome::Rejected(RouteRejectReason::StaleVersion)
    );
    assert_eq!(
        apply_wd(
            &mut cache,
            withdrawal(NODE_A, "rt-2", DiscoveryEpoch::Volatile, 1, 500),
            500,
            time(112, 10),
        ),
        WithdrawalOutcome::Withdrawn
    );

    for idx in 0..MAX_RETIRED_RUNTIMES_PER_NODE {
        assert_eq!(
            apply_wd(
                &mut cache,
                withdrawal(
                    NODE_A,
                    &format!("rt-delayed-{idx}"),
                    DiscoveryEpoch::Volatile,
                    1,
                    500,
                ),
                500,
                time(113, 10),
            ),
            WithdrawalOutcome::Unchanged
        );
    }
    assert_eq!(
        apply_adv(&mut cache, v_adv(NODE_A, "rt-2", 2), 500, time(114, 10)),
        RouteUpdateOutcome::Rejected(RouteRejectReason::RetiredRuntime)
    );
    assert_eq!(
        apply_wd(
            &mut cache,
            withdrawal(NODE_A, "rt-2", DiscoveryEpoch::Volatile, 2, 500),
            500,
            time(114, 10),
        ),
        WithdrawalOutcome::Unchanged
    );
}

#[test]
fn route_cache_eviction_prefers_expired_active_before_lru_across_updates() {
    let mut cache = RouteCache::new(
        dep("dep-main"),
        tenant("tenant-main"),
        RouteCacheConfig {
            max_nodes: nzu(2),
            max_ttl_millis: nz64(10_000),
            max_redirects: nzu(2),
        },
    );

    let adv_a = direct_adv(
        NODE_A,
        "rt-a",
        DiscoveryEpoch::Volatile,
        0,
        ForwardingSupport::Disabled,
        10_000,
        500,
    );
    let adv_b = direct_adv(
        NODE_B,
        "rt-b",
        DiscoveryEpoch::Volatile,
        0,
        ForwardingSupport::Disabled,
        100,
        500,
    );
    assert_eq!(
        cache
            .apply_advertisement(adv_a.clone(), AuthorityTime(500), time(0, 1))
            .evicted,
        None
    );
    assert_eq!(
        cache
            .apply_advertisement(adv_b, AuthorityTime(500), time(0, 1))
            .evicted,
        None
    );

    let adv_c = direct_adv(
        NODE_C,
        "rt-c",
        DiscoveryEpoch::Volatile,
        0,
        ForwardingSupport::Disabled,
        10_000,
        500,
    );
    assert_eq!(
        cache.apply_advertisement(adv_c, AuthorityTime(500), time(200, 1)),
        RouteUpdate {
            outcome: RouteUpdateOutcome::Accepted,
            evicted: Some(aid(NODE_B)),
        }
    );

    assert_eq!(
        apply_adv(&mut cache, adv_a, 500, time(201, 1)),
        RouteUpdateOutcome::Refreshed
    );
    assert_eq!(
        cache.apply_withdrawal(
            withdrawal(NODE_D, "rt-d", DiscoveryEpoch::Volatile, 1, 500),
            AuthorityTime(500),
            time(202, 1),
        ),
        WithdrawalUpdate {
            outcome: WithdrawalOutcome::Withdrawn,
            evicted: Some(aid(NODE_C)),
        }
    );

    cache.invalidate(&aid(NODE_A), &rt("rt-a"));
    let adv_e = direct_adv(
        NODE_E,
        "rt-e",
        DiscoveryEpoch::Volatile,
        0,
        ForwardingSupport::Disabled,
        10_000,
        500,
    );
    assert_eq!(
        cache.apply_advertisement(adv_e, AuthorityTime(500), time(203, 1)),
        RouteUpdate {
            outcome: RouteUpdateOutcome::Accepted,
            evicted: Some(aid(NODE_A)),
        }
    );
    assert!(!cache.contains_node(&aid(NODE_A)));
    assert!(cache.contains_node(&aid(NODE_D)));
    assert!(cache.contains_node(&aid(NODE_E)));
}

#[test]
fn route_cache_withdrawal_touches_lru_only_when_withdrawn_not_when_rejected_or_unchanged() {
    // Case 1: Rejected and Unchanged withdrawals on A must NOT move A to MRU -> C evicts A.
    let mut cache_untouched = RouteCache::new(
        dep("dep-main"),
        tenant("tenant-main"),
        RouteCacheConfig {
            max_nodes: nzu(2),
            max_ttl_millis: nz64(10_000),
            max_redirects: nzu(2),
        },
    );
    assert_eq!(
        apply_adv(
            &mut cache_untouched,
            v_adv(NODE_A, "rt-a", 1),
            500,
            time(0, 1)
        ),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        apply_adv(
            &mut cache_untouched,
            v_adv(NODE_B, "rt-b", 1),
            500,
            time(0, 1)
        ),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        apply_wd(
            &mut cache_untouched,
            withdrawal(NODE_A, "rt-a", DiscoveryEpoch::Volatile, 1, 500),
            500,
            time(1, 1),
        ),
        WithdrawalOutcome::Rejected(RouteRejectReason::StaleVersion)
    );
    assert_eq!(
        apply_wd(
            &mut cache_untouched,
            withdrawal(NODE_A, "rt-old", DiscoveryEpoch::Volatile, 1, 500),
            500,
            time(1, 1),
        ),
        WithdrawalOutcome::Unchanged
    );
    assert_eq!(
        cache_untouched.apply_advertisement(
            v_adv(NODE_C, "rt-c", 0),
            AuthorityTime(500),
            time(2, 1),
        ),
        RouteUpdate {
            outcome: RouteUpdateOutcome::Accepted,
            evicted: Some(aid(NODE_A)),
        }
    );

    // Case 2: Valid withdrawal on A DOES move A to MRU -> C evicts B.
    let mut cache = RouteCache::new(
        dep("dep-main"),
        tenant("tenant-main"),
        RouteCacheConfig {
            max_nodes: nzu(2),
            max_ttl_millis: nz64(10_000),
            max_redirects: nzu(2),
        },
    );
    assert_eq!(
        apply_adv(&mut cache, v_adv(NODE_A, "rt-a", 1), 500, time(0, 1)),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        apply_adv(&mut cache, v_adv(NODE_B, "rt-b", 1), 500, time(0, 1)),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        apply_wd(
            &mut cache,
            withdrawal(NODE_A, "rt-a", DiscoveryEpoch::Volatile, 2, 500),
            500,
            time(2, 1),
        ),
        WithdrawalOutcome::Withdrawn
    );
    assert_eq!(
        cache.apply_advertisement(v_adv(NODE_C, "rt-c", 0), AuthorityTime(500), time(3, 1)),
        RouteUpdate {
            outcome: RouteUpdateOutcome::Accepted,
            evicted: Some(aid(NODE_B)),
        }
    );
    assert!(cache.contains_node(&aid(NODE_A)));
    assert!(!cache.contains_node(&aid(NODE_B)));
    assert!(cache.contains_node(&aid(NODE_C)));
}

#[test]
fn route_cache_resolve_direct_gateway_and_redirect_paths() {
    let d_main = dep("dep-main");
    let t_main = tenant("tenant-main");
    let p_counter = proto("Counter");
    let req = default_requirement(&d_main, &t_main, &p_counter);
    let mut cache = RouteCache::new(
        d_main.clone(),
        t_main.clone(),
        RouteCacheConfig {
            max_nodes: nzu(8),
            max_ttl_millis: nz64(10_000),
            max_redirects: nzu(2),
        },
    );
    let node_a = aid(NODE_A);
    let node_b = aid(NODE_B);

    assert_eq!(
        cache.resolve(&node_a, &req, time(0, 1)),
        RouteResolution::Unavailable
    );
    assert_eq!(
        cache.resolve_direct(&node_a, &req, time(0, 1)),
        RouteResolution::Unavailable
    );
    assert_eq!(
        cache.resolve_gateway(&node_a, nz64(1), time(0, 1)),
        RouteResolution::Unavailable
    );

    assert_eq!(
        apply_adv(
            &mut cache,
            v_redir(NODE_A, NODE_B, "rt-a", 0),
            500,
            time(0, 1)
        ),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        cache.resolve(&node_a, &req, time(1, 1)),
        RouteResolution::Redirect {
            from: &node_a,
            target: &node_b,
            redirect_path: Box::from([node_b.clone()]),
        }
    );
    assert_eq!(
        cache.resolve_direct(&node_a, &req, time(1, 1)),
        RouteResolution::Incompatible(CompatibilityRefusal::NotDirect)
    );
    assert_eq!(
        cache.resolve_gateway(&node_a, nz64(1), time(1, 1)),
        RouteResolution::Incompatible(CompatibilityRefusal::NotDirect)
    );

    assert_eq!(
        apply_wd(
            &mut cache,
            withdrawal(NODE_B, "rt-b0", DiscoveryEpoch::Volatile, 0, 500),
            500,
            time(2, 1),
        ),
        WithdrawalOutcome::Withdrawn
    );
    assert_eq!(
        cache.resolve(&node_a, &req, time(2, 1)),
        RouteResolution::Redirect {
            from: &node_a,
            target: &node_b,
            redirect_path: Box::from([node_b.clone()]),
        }
    );
}

#[test]
fn route_cache_resolve_follows_multi_hop_redirect_and_checks_direct_and_gateway() {
    let d_main = dep("dep-main");
    let t_main = tenant("tenant-main");
    let p_counter = proto("Counter");
    let req = default_requirement(&d_main, &t_main, &p_counter);
    let mut cache = RouteCache::new(
        d_main.clone(),
        t_main.clone(),
        RouteCacheConfig {
            max_nodes: nzu(8),
            max_ttl_millis: nz64(10_000),
            max_redirects: nzu(2),
        },
    );
    let node_a = aid(NODE_A);
    let node_b = aid(NODE_B);
    let node_c = aid(NODE_C);

    assert_eq!(
        apply_adv(
            &mut cache,
            v_redir(NODE_A, NODE_B, "rt-a", 0),
            500,
            time(0, 1)
        ),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        apply_adv(
            &mut cache,
            v_redir(NODE_B, NODE_C, "rt-b1", 0),
            500,
            time(3, 1)
        ),
        RouteUpdateOutcome::Accepted
    );
    let adv_c = direct_adv(
        NODE_C,
        "rt-c",
        DiscoveryEpoch::Volatile,
        0,
        ForwardingSupport::Enabled,
        10_000,
        500,
    );
    assert_eq!(
        apply_adv(&mut cache, adv_c.clone(), 500, time(3, 1)),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        cache.resolve(&node_a, &req, time(4, 1)),
        RouteResolution::Ready {
            advertisement: &adv_c,
            redirect_path: Box::from([node_b, node_c.clone()]),
        }
    );
    assert_eq!(
        cache.resolve_direct(&node_c, &req, time(4, 1)),
        RouteResolution::Ready {
            advertisement: &adv_c,
            redirect_path: Box::default(),
        }
    );
    assert_eq!(
        cache.resolve_gateway(&node_c, nz64(1), time(4, 1)),
        RouteResolution::Ready {
            advertisement: &adv_c,
            redirect_path: Box::default(),
        }
    );
    assert_eq!(
        cache.resolve_gateway(&node_c, nz64(2), time(4, 1)),
        RouteResolution::Incompatible(CompatibilityRefusal::WireVersionMismatch {
            expected: nz64(2),
            advertised: nz64(1),
        })
    );
    // Expired Active slot returns StaleRoute for both resolve_direct and resolve_gateway.
    assert_eq!(
        cache.resolve_direct(&node_c, &req, time(20_000, 1)),
        RouteResolution::StaleRoute {
            node: &node_c,
            redirect_path: Box::default(),
        }
    );
    assert_eq!(
        cache.resolve_gateway(&node_c, nz64(1), time(20_000, 1)),
        RouteResolution::StaleRoute {
            node: &node_c,
            redirect_path: Box::default(),
        }
    );
}

#[test]
fn route_cache_resolve_detects_stale_hops_incompatibility_loops_and_hop_limits() {
    let d_main = dep("dep-main");
    let t_main = tenant("tenant-main");
    let p_counter = proto("Counter");
    let req = default_requirement(&d_main, &t_main, &p_counter);
    let mut cache = RouteCache::new(
        d_main.clone(),
        t_main.clone(),
        RouteCacheConfig {
            max_nodes: nzu(8),
            max_ttl_millis: nz64(10_000),
            max_redirects: nzu(2),
        },
    );
    let node_a = aid(NODE_A);
    let node_b = aid(NODE_B);
    let node_c = aid(NODE_C);

    assert_eq!(
        apply_adv(
            &mut cache,
            v_redir(NODE_A, NODE_B, "rt-a", 0),
            500,
            time(0, 1)
        ),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        apply_adv(
            &mut cache,
            v_redir(NODE_B, NODE_C, "rt-b", 0),
            500,
            time(0, 1)
        ),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        apply_adv(&mut cache, v_adv(NODE_C, "rt-c", 0), 500, time(0, 1)),
        RouteUpdateOutcome::Accepted
    );

    cache.invalidate(&node_c, &rt("rt-c"));
    assert_eq!(
        cache.resolve(&node_a, &req, time(5, 1)),
        RouteResolution::StaleRoute {
            node: &node_c,
            redirect_path: Box::from([node_b.clone(), node_c.clone()]),
        }
    );
    assert_eq!(
        cache.resolve_direct(&node_c, &req, time(5, 1)),
        RouteResolution::StaleRoute {
            node: &node_c,
            redirect_path: Box::default(),
        }
    );
    assert_eq!(
        cache.resolve_gateway(&node_c, nz64(1), time(5, 1)),
        RouteResolution::StaleRoute {
            node: &node_c,
            redirect_path: Box::default(),
        }
    );

    let bad_req = CompatibilityRequirement {
        deployment: &d_main,
        tenant: &t_main,
        wire_version: nz64(2),
        protocol: &p_counter,
        schema_version: nz64(1),
    };
    assert_eq!(
        cache.resolve(&node_a, &bad_req, time(5, 1)),
        RouteResolution::Incompatible(CompatibilityRefusal::WireVersionMismatch {
            expected: nz64(2),
            advertised: nz64(1),
        })
    );
}

#[test]
fn route_cache_active_runtime_returns_some_only_for_active_slots() {
    let d_main = dep("dep-main");
    let t_main = tenant("tenant-main");
    let mut cache = RouteCache::new(d_main.clone(), t_main.clone(), RouteCacheConfig::standard());
    let node_a = aid(NODE_A);
    let node_b = aid(NODE_B);
    let node_c = aid(NODE_C);

    assert_eq!(cache.active_runtime(&node_a), None);

    assert_eq!(
        apply_adv(
            &mut cache,
            v_redir(NODE_A, NODE_B, "rt-a1", 0),
            500,
            time(0, 1)
        ),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(cache.active_runtime(&node_a), Some(&rt("rt-a1")));
    assert_eq!(cache.active_runtime(&node_b), None);

    assert_eq!(
        apply_adv(&mut cache, v_adv(NODE_B, "rt-b1", 0), 500, time(0, 1)),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(cache.active_runtime(&node_b), Some(&rt("rt-b1")));

    // Invalidated slot returns None, then refreshing restores Some.
    cache.invalidate(&node_a, &rt("rt-a1"));
    assert_eq!(cache.active_runtime(&node_a), None);
    assert_eq!(
        apply_adv(
            &mut cache,
            v_redir(NODE_A, NODE_B, "rt-a1", 0),
            500,
            time(1, 2)
        ),
        RouteUpdateOutcome::Refreshed
    );
    assert_eq!(cache.active_runtime(&node_a), Some(&rt("rt-a1")));

    // Withdrawn slot returns None.
    assert_eq!(
        cache
            .apply_withdrawal(
                AdvertisementWithdrawal {
                    deployment: d_main,
                    tenant: t_main,
                    node: node_b.clone(),
                    runtime: rt("rt-b1"),
                    version: AdvertisementVersion {
                        epoch: DiscoveryEpoch::Volatile,
                        sequence: 1,
                    },
                    expires_at: AuthorityTime(500),
                },
                AuthorityTime(500),
                time(2, 3),
            )
            .outcome,
        WithdrawalOutcome::Withdrawn
    );
    assert_eq!(cache.active_runtime(&node_b), None);
    assert_eq!(cache.active_runtime(&node_c), None);
}

/// An invalidated route's node can still be connected; a withdrawn one has said it left.
#[test]
fn route_cache_advertised_runtime_outlives_invalidation_but_not_withdrawal() {
    let mut cache = RouteCache::new(
        dep("dep-main"),
        tenant("tenant-main"),
        RouteCacheConfig::standard(),
    );
    for (node, runtime) in [(NODE_A, "rt-a1"), (NODE_B, "rt-b1")] {
        assert_eq!(
            apply_adv(&mut cache, v_adv(node, runtime, 0), 500, time(0, 1)),
            RouteUpdateOutcome::Accepted
        );
    }
    let advertised = |cache: &RouteCache, node: &str| {
        cache
            .advertised_runtime(&PrincipalAid::from(aid(node)))
            .cloned()
    };
    let by_other = |cache: &RouteCache, runtime: &str, node: &str| {
        cache.is_runtime_advertised_by_other(&rt(runtime), &PrincipalAid::from(aid(node)))
    };
    assert!(by_other(&cache, "rt-b1", NODE_A));
    assert!(!by_other(&cache, "rt-b1", NODE_B));
    assert!(!by_other(&cache, "rt-unknown", NODE_A));
    cache.invalidate(&aid(NODE_A), &rt("rt-a1"));
    assert!(by_other(&cache, "rt-a1", NODE_B));
    assert_eq!(advertised(&cache, NODE_A), Some(rt("rt-a1")));
    assert_eq!(advertised(&cache, NODE_B), Some(rt("rt-b1")));
    assert_eq!(advertised(&cache, NODE_C), None);

    let withdrawal = AdvertisementWithdrawal {
        deployment: dep("dep-main"),
        tenant: tenant("tenant-main"),
        node: aid(NODE_B),
        runtime: rt("rt-b1"),
        version: AdvertisementVersion {
            epoch: DiscoveryEpoch::Volatile,
            sequence: 1,
        },
        expires_at: AuthorityTime(500),
    };
    let withdrawn = cache.apply_withdrawal(withdrawal, AuthorityTime(500), time(2, 3));
    assert_eq!(withdrawn.outcome, WithdrawalOutcome::Withdrawn);
    assert_eq!(advertised(&cache, NODE_B), None);
    assert!(!by_other(&cache, "rt-b1", NODE_A));
}

#[test]
fn route_cache_resolve_detects_redirect_hop_limit_and_cycles() {
    let d_main = dep("dep-main");
    let t_main = tenant("tenant-main");
    let p_counter = proto("Counter");
    let req = default_requirement(&d_main, &t_main, &p_counter);
    let mut cache = RouteCache::new(
        d_main.clone(),
        t_main.clone(),
        RouteCacheConfig {
            max_nodes: nzu(8),
            max_ttl_millis: nz64(10_000),
            max_redirects: nzu(2),
        },
    );
    let node_a = aid(NODE_A);
    let node_b = aid(NODE_B);

    assert_eq!(
        apply_adv(
            &mut cache,
            v_redir(NODE_A, NODE_B, "rt-a", 0),
            500,
            time(0, 1)
        ),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        apply_adv(
            &mut cache,
            v_redir(NODE_B, NODE_C, "rt-b", 0),
            500,
            time(0, 1)
        ),
        RouteUpdateOutcome::Accepted
    );

    assert_eq!(
        apply_adv(
            &mut cache,
            v_redir(NODE_C, NODE_D, "rt-c2", 0),
            500,
            time(6, 1)
        ),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        cache.resolve(&node_a, &req, time(6, 1)),
        RouteResolution::RedirectLimitExceeded { hops: 3 }
    );

    assert_eq!(
        apply_adv(
            &mut cache,
            v_redir(NODE_C, NODE_A, "rt-c2", 1),
            500,
            time(7, 1)
        ),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        cache.resolve(&node_a, &req, time(7, 1)),
        RouteResolution::RedirectLoop { repeated: &node_a }
    );
    assert_eq!(
        apply_adv(
            &mut cache,
            v_redir(NODE_C, NODE_B, "rt-c2", 2),
            500,
            time(8, 1)
        ),
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        cache.resolve(&node_a, &req, time(8, 1)),
        RouteResolution::RedirectLoop { repeated: &node_b }
    );
}

#[derive(Clone, Debug)]
enum CacheOp {
    ApplyAdv {
        node_idx: usize,
        rt_idx: usize,
        epoch_kind: u8,
        seq: u64,
        is_redirect: bool,
        redirect_idx: usize,
        forwarding: bool,
        ttl_millis: u64,
        expires_at: u64,
        proof_expires_at: u64,
    },
    ApplyWithdrawal {
        node_idx: usize,
        rt_idx: usize,
        epoch_kind: u8,
        seq: u64,
        expires_at: u64,
        proof_expires_at: u64,
    },
    Invalidate {
        node_idx: usize,
        rt_idx: usize,
    },
    AdvanceClock {
        delta_mono: u64,
        delta_auth: u64,
    },
}

fn cache_op_strategy() -> impl Strategy<Value = CacheOp> {
    prop_oneof![
        (
            0usize..5,
            0usize..4,
            0u8..3,
            0u64..6,
            any::<bool>(),
            0usize..5,
            any::<bool>(),
            1u64..50,
            1u64..80,
            1u64..80,
        )
            .prop_map(
                |(
                    node_idx,
                    rt_idx,
                    epoch_kind,
                    seq,
                    is_redirect,
                    redirect_idx,
                    forwarding,
                    ttl_millis,
                    expires_at,
                    proof_expires_at,
                )| CacheOp::ApplyAdv {
                    node_idx,
                    rt_idx,
                    epoch_kind,
                    seq,
                    is_redirect,
                    redirect_idx,
                    forwarding,
                    ttl_millis,
                    expires_at,
                    proof_expires_at,
                },
            ),
        (0usize..5, 0usize..4, 0u8..3, 0u64..6, 1u64..80, 1u64..80).prop_map(
            |(node_idx, rt_idx, epoch_kind, seq, expires_at, proof_expires_at)| {
                CacheOp::ApplyWithdrawal {
                    node_idx,
                    rt_idx,
                    epoch_kind,
                    seq,
                    expires_at,
                    proof_expires_at,
                }
            }
        ),
        (0usize..5, 0usize..4)
            .prop_map(|(node_idx, rt_idx)| CacheOp::Invalidate { node_idx, rt_idx }),
        (0u64..20, 0u64..15).prop_map(|(delta_mono, delta_auth)| CacheOp::AdvanceClock {
            delta_mono,
            delta_auth,
        }),
    ]
}

fn epoch_from_kind(kind: u8) -> DiscoveryEpoch {
    match kind {
        0 => DiscoveryEpoch::Volatile,
        1 => DiscoveryEpoch::Fenced(nz64(1)),
        _ => DiscoveryEpoch::Fenced(nz64(2)),
    }
}

fn check_fsm_resolution_invariants(
    cache: &RouteCache,
    nodes: &[NodeAid],
    req: &CompatibilityRequirement<'_>,
    max_nodes: usize,
    max_redirects: usize,
    now: RouteTime,
) -> Result<(), TestCaseError> {
    let len = cache.len();
    prop_assert!(len <= max_nodes);
    prop_assert_eq!(cache.is_empty(), len == 0);
    for node in nodes {
        match cache.resolve(node, req, now) {
            RouteResolution::Ready {
                advertisement,
                redirect_path,
            } => {
                prop_assert!(redirect_path.len() <= max_redirects);
                prop_assert!(now.authority.0 < advertisement.expires_at().0);
                prop_assert_eq!(check_compatibility(advertisement, req), Ok(()));
                let unique: BTreeSet<&NodeAid> = redirect_path.iter().collect();
                prop_assert_eq!(unique.len(), redirect_path.len());
                prop_assert!(!unique.contains(node));
            }
            RouteResolution::Redirect { redirect_path, .. }
            | RouteResolution::StaleRoute { redirect_path, .. } => {
                prop_assert!(redirect_path.len() <= max_redirects);
            }
            RouteResolution::RedirectLimitExceeded { hops } => {
                prop_assert_eq!(hops, max_redirects + 1);
            }
            RouteResolution::Unavailable
            | RouteResolution::Incompatible(_)
            | RouteResolution::RedirectLoop { .. } => {}
        }
        if let RouteResolution::Ready {
            advertisement,
            redirect_path,
        } = cache.resolve_gateway(node, nz64(1), now)
        {
            prop_assert!(redirect_path.is_empty());
            prop_assert_eq!(
                check_gateway_compatibility(advertisement, req.deployment, req.tenant, nz64(1)),
                Ok(())
            );
        }
    }
    Ok(())
}

proptest! {
    #[test]
    fn principal_and_node_aids_round_trip_and_stay_zenoh_segment_safe(
        kind in 0u8..4,
        raw in prop::array::uniform32(any::<u8>()),
    ) {
        let identifier = match kind {
            0 => Identifier::Basic(BasicPrefix::from_matter(
                MatterBuilder::new()
                    .with_code(VerKeyCode::Ed25519)
                    .with_raw(raw.to_vec())
                    .expect("valid key length")
                    .build()
                    .expect("valid Ed25519 matter"),
            )),
            1 => Identifier::Basic(BasicPrefix::from_matter(
                MatterBuilder::new()
                    .with_code(VerKeyCode::Ed25519N)
                    .with_raw(raw.to_vec())
                    .expect("valid key length")
                    .build()
                    .expect("valid Ed25519N matter"),
            )),
            2 => Identifier::SelfAddressing(Said::from_matter(
                MatterBuilder::new()
                    .with_code(DigestCode::Blake3_256)
                    .with_raw(raw.to_vec())
                    .expect("valid digest length")
                    .build()
                    .expect("valid Blake3 matter"),
            )),
            _ => Identifier::SelfAddressing(Said::from_matter(
                MatterBuilder::new()
                    .with_code(DigestCode::SHA2_256)
                    .with_raw(raw.to_vec())
                    .expect("valid digest length")
                    .build()
                    .expect("valid SHA2 matter"),
            )),
        };
        let principal = PrincipalAid::try_from(identifier.clone()).expect("valid principal");
        let node = NodeAid::try_from(identifier).expect("valid node");
        let principal_text = principal.to_string();
        let node_text = node.to_string();
        prop_assert_eq!(&principal_text, &principal.to_qb64());
        prop_assert_eq!(&node_text, &node.to_qb64());
        prop_assert_eq!(PrincipalAid::try_from(principal_text.as_str()), Ok(principal.clone()));
        prop_assert_eq!(principal_text.parse::<PrincipalAid>(), Ok(principal));
        prop_assert_eq!(NodeAid::try_from(node_text.as_str()), Ok(node.clone()));
        prop_assert_eq!(node_text.parse::<NodeAid>(), Ok(node));
        prop_assert_eq!(validate_concrete_segments(&principal_text, 256), Ok(()));
        prop_assert_eq!(validate_concrete_segments(&node_text, 256), Ok(()));
        let has_forbidden = |text: &str| {
            text.chars().any(|ch| {
                matches!(ch, '/' | '*' | '$' | '?' | '#' | '@')
                    || ch.is_whitespace()
                    || ch.is_control()
            })
        };
        prop_assert!(!has_forbidden(&principal_text));
        prop_assert!(!has_forbidden(&node_text));
    }

    #[test]
    fn principal_and_node_aids_unconditionally_reject_forbidden_delimiters(
        prefix in "[A-Za-z0-9_-]{0,44}",
        forbidden in prop::sample::select(vec![
            '/', '*', '$', '?', '#', '@', ' ', '\t', '\n', '\r', '\0', '\u{007f}', '\u{0085}',
        ]),
        suffix in "[A-Za-z0-9_-]{0,44}",
    ) {
        let candidate = format!("{prefix}{forbidden}{suffix}");
        prop_assert!(PrincipalAid::try_from(candidate.as_str()).is_err());
        prop_assert!(candidate.parse::<PrincipalAid>().is_err());
        prop_assert!(NodeAid::try_from(candidate.as_str()).is_err());
        prop_assert!(candidate.parse::<NodeAid>().is_err());
    }

    #[test]
    fn route_cache_fsm_preserves_bounds_monotonicity_and_resolution_safety(
        max_nodes in 1usize..=4,
        max_redirects in 1usize..=3,
        ops in prop::collection::vec(cache_op_strategy(), 1..60),
    ) {
        let nodes = [aid(NODE_A), aid(NODE_B), aid(NODE_C), aid(NODE_D), aid(NODE_E)];
        let runtimes = ["rt-0", "rt-1", "rt-2", "rt-3"];
        let d_main = dep("dep-main");
        let t_main = tenant("tenant-main");
        let p_counter = proto("Counter");
        let req = default_requirement(&d_main, &t_main, &p_counter);

        let mut cache = RouteCache::new(
            d_main.clone(),
            t_main.clone(),
            RouteCacheConfig {
                max_nodes: nzu(max_nodes),
                max_ttl_millis: nz64(25),
                max_redirects: nzu(max_redirects),
            },
        );
        let mut mono = 0_u64;
        let mut auth = 1_u64;
        let mut fenced_high: BTreeMap<NodeAid, AdvertisementVersion> = BTreeMap::new();

        for op in ops {
            let now = time(mono, auth);
            match op {
                CacheOp::ApplyAdv {
                    node_idx,
                    rt_idx,
                    epoch_kind,
                    seq,
                    is_redirect,
                    redirect_idx,
                    forwarding,
                    ttl_millis,
                    expires_at,
                    proof_expires_at,
                } => {
                    let node = nodes[node_idx].clone();
                    let target_idx = if redirect_idx == node_idx {
                        (node_idx + 1) % nodes.len()
                    } else {
                        redirect_idx
                    };
                    let epoch = epoch_from_kind(epoch_kind);
                    let route = if is_redirect {
                        AdvertisementRouteInput::Redirect {
                            target: nodes[target_idx].clone(),
                        }
                    } else {
                        AdvertisementRouteInput::Direct {
                            endpoints: vec![ep(&format!("bombay/v1/dep-main/{node_idx}"))],
                            protocols: vec![AdvertisedProtocol {
                                protocol: p_counter.clone(),
                                schema_version: nz64(1),
                            }],
                            forwarding: if forwarding {
                                ForwardingSupport::Enabled
                            } else {
                                ForwardingSupport::Disabled
                            },
                        }
                    };
                    let adv = NodeAdvertisement::new(
                        NodeAdvertisementInput {
                            deployment: d_main.clone(),
                            tenant: t_main.clone(),
                            node: node.clone(),
                            runtime: rt(runtimes[rt_idx]),
                            version: AdvertisementVersion { epoch, sequence: seq },
                            wire_version: nz64(1),
                            route,
                            ttl_millis: nz64(ttl_millis),
                            expires_at: AuthorityTime(expires_at),
                        },
                        AdvertisementLimits::standard(),
                    )
                    .expect("valid generated advertisement");
                    let was_present = cache.contains_node(&node);
                    let len_before = cache.len();
                    let update = cache.apply_advertisement(adv.clone(), AuthorityTime(proof_expires_at), now);
                    if let Some(evicted) = &update.evicted {
                        prop_assert!(!was_present);
                        prop_assert_eq!(len_before, max_nodes);
                        prop_assert!(!cache.contains_node(evicted));
                        fenced_high.remove(evicted);
                    }
                    if matches!(
                        update.outcome,
                        RouteUpdateOutcome::Accepted | RouteUpdateOutcome::Refreshed
                    ) {
                        prop_assert!(auth < expires_at.min(proof_expires_at));
                        if let Some(prev) = fenced_high.get(&node) {
                            prop_assert!(adv.version() >= *prev);
                        }
                        if matches!(epoch, DiscoveryEpoch::Fenced(_)) {
                            fenced_high.insert(node, adv.version());
                        }
                    }
                }
                CacheOp::ApplyWithdrawal {
                    node_idx,
                    rt_idx,
                    epoch_kind,
                    seq,
                    expires_at,
                    proof_expires_at,
                } => {
                    let node = nodes[node_idx].clone();
                    let epoch = epoch_from_kind(epoch_kind);
                    let wd = AdvertisementWithdrawal {
                        deployment: d_main.clone(),
                        tenant: t_main.clone(),
                        node: node.clone(),
                        runtime: rt(runtimes[rt_idx]),
                        version: AdvertisementVersion { epoch, sequence: seq },
                        expires_at: AuthorityTime(expires_at),
                    };
                    let was_present = cache.contains_node(&node);
                    let len_before = cache.len();
                    let update = cache.apply_withdrawal(wd.clone(), AuthorityTime(proof_expires_at), now);
                    if let Some(evicted) = &update.evicted {
                        prop_assert!(!was_present);
                        prop_assert_eq!(len_before, max_nodes);
                        prop_assert!(!cache.contains_node(evicted));
                        fenced_high.remove(evicted);
                    }
                    if update.outcome == WithdrawalOutcome::Withdrawn {
                        prop_assert!(auth < expires_at.min(proof_expires_at));
                        if let Some(prev) = fenced_high.get(&node) {
                            prop_assert!(wd.version >= *prev);
                        }
                        if matches!(epoch, DiscoveryEpoch::Fenced(_)) {
                            fenced_high.insert(node, wd.version);
                        }
                    }
                }
                CacheOp::Invalidate { node_idx, rt_idx } => {
                    cache.invalidate(&nodes[node_idx], &rt(runtimes[rt_idx]));
                }
                CacheOp::AdvanceClock { delta_mono, delta_auth } => {
                    mono = mono.saturating_add(delta_mono);
                    auth = auth.saturating_add(delta_auth);
                }
            }

            check_fsm_resolution_invariants(&cache, &nodes, &req, max_nodes, max_redirects, time(mono, auth))?;
        }
    }
}

fn insert_volatile_route(cache: &mut RouteCache, node: &str, runtime: &str, tick: u64) {
    let advertisement = direct_adv(
        node,
        runtime,
        DiscoveryEpoch::Volatile,
        0,
        ForwardingSupport::Disabled,
        100,
        100,
    );
    let outcome = cache
        .apply_advertisement(advertisement, AuthorityTime(100), time(tick, 1))
        .outcome;
    assert_eq!(outcome, RouteUpdateOutcome::Accepted);
}

#[test]
fn route_cache_evict_principal_purges_matching_slot() {
    let mut cache = RouteCache::new(
        dep("dep-main"),
        tenant("tenant-main"),
        RouteCacheConfig {
            max_nodes: nzu(2),
            ..RouteCacheConfig::standard()
        },
    );
    let node_a = aid(NODE_A);
    let node_b = aid(NODE_B);
    let unknown = PrincipalAid::from(aid(NODE_E));

    insert_volatile_route(&mut cache, NODE_A, "rt-a", 1);
    insert_volatile_route(&mut cache, NODE_B, "rt-b", 2);
    assert_eq!(cache.evict_principal(&unknown), None);

    assert_eq!(
        cache.evict_principal(&PrincipalAid::from(node_b.clone())),
        Some(node_b.clone())
    );
    assert!(cache.contains_node(&node_a) && !cache.contains_node(&node_b));
    assert_eq!(cache.len(), 1);
}

#[test]
fn route_cache_evict_principal_preserves_lru_order_for_remaining_slots() {
    let mut cache = RouteCache::new(
        dep("dep-main"),
        tenant("tenant-main"),
        RouteCacheConfig {
            max_nodes: nzu(2),
            ..RouteCacheConfig::standard()
        },
    );
    let node_a = aid(NODE_A);
    let node_b = aid(NODE_B);
    let node_c = aid(NODE_C);
    let node_d = aid(NODE_D);

    insert_volatile_route(&mut cache, NODE_A, "rt-a", 1);
    insert_volatile_route(&mut cache, NODE_B, "rt-b", 2);
    let _evicted = cache.evict_principal(&PrincipalAid::from(node_b));

    insert_volatile_route(&mut cache, NODE_C, "rt-c", 3);
    let fourth_adv = direct_adv(
        NODE_D,
        "rt-d",
        DiscoveryEpoch::Volatile,
        0,
        ForwardingSupport::Disabled,
        100,
        100,
    );
    let fourth_update = cache.apply_advertisement(fourth_adv, AuthorityTime(100), time(4, 1));
    assert_eq!(fourth_update.evicted, Some(node_a.clone()));
    assert!(!cache.contains_node(&node_a));
    assert!(cache.contains_node(&node_c) && cache.contains_node(&node_d));
}
