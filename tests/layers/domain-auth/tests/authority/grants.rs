use std::collections::BTreeSet;
use std::num::NonZeroUsize;

use bombay_domain_auth::{
    ActorName, AuthorityTime, AuthorizationRefusal, DelegationChain, DelegationDepth,
    DelegationLimits, DeploymentId, GrantAuthority, GrantId, GrantParent, GrantRefusal,
    HostedActor, HostingGrant, IssuerAuthority, NodeAid, OperationName, OperationPermission,
    PrincipalAid, ProtocolName, RuntimeSessionId, TenantId,
};
use proptest::prelude::*;

use super::{TWO, grants, issuers, limits, request, root};

#[test]
fn hosting_checks_the_exact_actor_and_runtime_in_this_deployment() {
    let request = request();
    let grant = HostingGrant {
        deployment: request.deployment.clone(),
        target: HostedActor {
            actor: request.scope.actor.clone(),
            placement: request.target.clone(),
        },
        controller_revision: 3,
        expires_at: AuthorityTime(20),
    };
    let active = IssuerAuthority::Active { revision: 3 };
    assert_eq!(
        grant.authorize(&request, &active, AuthorityTime(19)),
        Ok(())
    );
    assert_eq!(
        grant.authorize(&request, &active, AuthorityTime(20)),
        Err(AuthorizationRefusal::Expired)
    );
    assert_eq!(
        grant.authorize(&request, &active, AuthorityTime(21)),
        Err(AuthorizationRefusal::Expired)
    );
    assert_eq!(
        grant.authorize(&request, &IssuerAuthority::Revoked, AuthorityTime(19)),
        Err(AuthorizationRefusal::Hosting)
    );
    assert_eq!(
        grant.authorize(
            &request,
            &IssuerAuthority::Active { revision: 4 },
            AuthorityTime(19)
        ),
        Err(AuthorizationRefusal::Stale)
    );

    let mut deployment = request.clone();
    deployment.deployment = DeploymentId::try_from(Box::from("other")).unwrap();
    let mut controller = request.clone();
    controller.scope.actor.controller = "DGFub3RoZXItY29udHJvbGxlcgAAAAAAAAAAAAAAAAAA"
        .parse::<PrincipalAid>()
        .unwrap();
    let mut actor = request.clone();
    actor.scope.actor.name = ActorName::try_from(Box::from("another-actor")).unwrap();
    let mut node = request.clone();
    node.target.node = "EGFub3RoZXItbm9kZQAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse::<NodeAid>()
        .unwrap();
    let mut runtime = request.clone();
    runtime.target.runtime = RuntimeSessionId::try_from(Box::from("another-runtime")).unwrap();
    let mut generation = request;
    generation.target.generation += 1;
    for different in [deployment, controller, actor, node, runtime, generation] {
        assert_eq!(
            grant.authorize(&different, &active, AuthorityTime(19)),
            Err(AuthorizationRefusal::Hosting)
        );
    }
}

#[test]
fn construction_rejects_disconnected_or_unbounded_grants() {
    let request = request();
    assert_eq!(
        DelegationChain::new(Vec::new(), limits()).unwrap_err(),
        GrantRefusal::Empty
    );
    let mut small = limits();
    small.depth = NonZeroUsize::MIN;
    assert_eq!(
        DelegationChain::new(grants(&request), small).unwrap_err(),
        GrantRefusal::TooDeep
    );
    small = limits();
    small.scopes_per_grant = NonZeroUsize::MIN;
    assert_eq!(
        DelegationChain::new(grants(&request), small).unwrap_err(),
        GrantRefusal::ScopeLimit
    );

    let mut missing_root = grants(&request);
    missing_root.remove(0);
    let mut wrong_parent = grants(&request);
    wrong_parent[1].parent = GrantParent::Delegated(
        "EG90aGVyAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse::<GrantId>()
            .unwrap(),
    );
    let mut wrong_issuer = grants(&request);
    wrong_issuer[1].issuer = "DGFub3RoZXItaXNzdWVyAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse::<PrincipalAid>()
        .unwrap();
    let mut repeated_id = grants(&request);
    repeated_id[1].id = repeated_id[0].id.clone();
    let mut repeated_principal = grants(&request);
    repeated_principal[1].subject = repeated_principal[0].issuer.clone();
    let mut foreign = grants(&request);
    foreign[1].deployment = DeploymentId::try_from(Box::from("other")).unwrap();
    let mut longer = grants(&request);
    longer[1].expires_at = AuthorityTime(31);

    for (grants, expected) in [
        (missing_root, GrantRefusal::Link),
        (wrong_parent, GrantRefusal::Link),
        (wrong_issuer, GrantRefusal::Link),
        (repeated_id, GrantRefusal::Cycle),
        (repeated_principal, GrantRefusal::Cycle),
        (foreign, GrantRefusal::WrongDeployment),
        (longer, GrantRefusal::ExpiryExpanded),
    ] {
        assert_eq!(
            DelegationChain::new(grants, limits()).unwrap_err(),
            expected
        );
    }
}

#[test]
fn delegation_authorizes_only_the_bound_caller_scope_and_issuer() {
    let request = request();
    let chain = DelegationChain::new(grants(&request), limits()).unwrap();
    let authority = GrantAuthority {
        root: &root(&request),
        issuers: &issuers(&request),
        now: AuthorityTime(24),
    };
    assert_eq!(chain.authorize(&request, authority), Ok(()));

    let mut tenant = request.clone();
    tenant.scope.tenant = TenantId::try_from(Box::from("other")).unwrap();
    let mut actor = request.clone();
    actor.scope.actor.controller = "DG90aGVyAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse::<PrincipalAid>()
        .unwrap();
    let mut protocol = request.clone();
    protocol.scope.protocol = ProtocolName::try_from(Box::from("counter-v2")).unwrap();
    let mut increment = request.clone();
    increment.scope.operation.name = OperationName::try_from(Box::from("Increment")).unwrap();
    let mut stop = request.clone();
    stop.scope.operation.permission = OperationPermission::Stop;
    let mut administer = request.clone();
    administer.scope.operation.permission = OperationPermission::Administer;
    for different in [tenant, actor, protocol, increment, stop, administer] {
        assert_eq!(
            chain.authorize(&different, authority),
            Err(GrantRefusal::WrongOperation)
        );
    }

    let mut other_caller = request.clone();
    other_caller.caller.principal = "DG90aGVyAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse::<PrincipalAid>()
        .unwrap();
    let mut other_issuer = request.clone();
    other_issuer.grant_issuer = request.scope.actor.controller.clone();
    let mut other_revision = request.clone();
    other_revision.authority_revision += 1;
    let mut other_deployment = request;
    other_deployment.deployment = DeploymentId::try_from(Box::from("other")).unwrap();
    assert_eq!(
        chain.authorize(&other_caller, authority),
        Err(GrantRefusal::WrongCaller)
    );
    assert_eq!(
        chain.authorize(&other_issuer, authority),
        Err(GrantRefusal::Link)
    );
    assert_eq!(
        chain.authorize(&other_revision, authority),
        Err(GrantRefusal::Link)
    );
    assert_eq!(
        chain.authorize(&other_deployment, authority),
        Err(GrantRefusal::WrongDeployment)
    );
}

#[test]
fn authorization_rechecks_every_issuer_and_expiry() {
    let request = request();
    let chain = DelegationChain::new(grants(&request), limits()).unwrap();
    let root_grant = root(&request);
    let valid_issuers = issuers(&request);
    let authority = GrantAuthority {
        root: &root_grant,
        issuers: &valid_issuers,
        now: AuthorityTime(24),
    };
    for now in [AuthorityTime(25), AuthorityTime(26)] {
        assert_eq!(
            chain.authorize(&request, GrantAuthority { now, ..authority }),
            Err(GrantRefusal::Expired)
        );
    }

    let mut changed = issuers(&request);
    changed.remove(&request.grant_issuer);
    assert_eq!(
        chain.authorize(
            &request,
            GrantAuthority {
                issuers: &changed,
                ..authority
            }
        ),
        Err(GrantRefusal::UnknownIssuer)
    );
    for issuer in [&request.scope.actor.controller, &request.grant_issuer] {
        for (change, expected) in [
            (IssuerAuthority::Revoked, GrantRefusal::Revoked),
            (IssuerAuthority::Active { revision: 8 }, GrantRefusal::Stale),
        ] {
            let mut changed = issuers(&request);
            changed.insert(issuer.clone(), change);
            assert_eq!(
                chain.authorize(
                    &request,
                    GrantAuthority {
                        issuers: &changed,
                        ..authority
                    }
                ),
                Err(expected)
            );
        }
    }
}

#[test]
fn an_issuer_that_is_active_again_authorizes_the_same_chain_again() {
    let request = request();
    let chain = DelegationChain::new(grants(&request), limits()).unwrap();
    let root_grant = root(&request);
    let restored = issuers(&request);
    for issuer in [&request.scope.actor.controller, &request.grant_issuer] {
        let mut revoked = issuers(&request);
        revoked.insert(issuer.clone(), IssuerAuthority::Revoked);
        for (view, expected) in [(&revoked, Err(GrantRefusal::Revoked)), (&restored, Ok(()))] {
            let authority = GrantAuthority {
                root: &root_grant,
                issuers: view,
                now: AuthorityTime(24),
            };
            assert_eq!(chain.authorize(&request, authority), expected);
        }
    }
}

#[test]
fn a_rotated_issuer_authorizes_only_grants_issued_at_its_new_revision() {
    let request = request();
    let root_grant = root(&request);
    let old = DelegationChain::new(grants(&request), limits()).unwrap();
    let authorize = |chain: &DelegationChain, request: &_, controller, broker| {
        let mut view = issuers(request);
        view.insert(
            request.scope.actor.controller.clone(),
            IssuerAuthority::Active {
                revision: controller,
            },
        );
        view.insert(
            request.grant_issuer.clone(),
            IssuerAuthority::Active { revision: broker },
        );
        chain.authorize(
            request,
            GrantAuthority {
                root: &root_grant,
                issuers: &view,
                now: AuthorityTime(24),
            },
        )
    };

    let mut controller_reissued = grants(&request);
    controller_reissued[0].issuer_revision = 4;
    let controller_reissued = DelegationChain::new(controller_reissued, limits()).unwrap();
    assert_eq!(
        authorize(&old, &request, 4, 7),
        Err(GrantRefusal::Stale),
        "the controller rotation strands the chain issued before it"
    );
    assert_eq!(authorize(&controller_reissued, &request, 4, 7), Ok(()));
    assert_eq!(
        authorize(&controller_reissued, &request, 3, 7),
        Err(GrantRefusal::Stale),
        "a grant naming a newer revision than the issuer holds is refused too"
    );

    assert_eq!(
        authorize(&controller_reissued, &request, 4, 8),
        Err(GrantRefusal::Stale),
        "the broker rotation strands a leaf grant it issued before it, though the root grant is current"
    );
    let mut rotated = request.clone();
    rotated.authority_revision = 8;
    let mut broker_reissued = grants(&rotated);
    broker_reissued[0].issuer_revision = 4;
    let broker_reissued = DelegationChain::new(broker_reissued, limits()).unwrap();
    assert_eq!(authorize(&broker_reissued, &rotated, 4, 8), Ok(()));
    assert_eq!(
        authorize(&broker_reissued, &rotated, 4, 7),
        Err(GrantRefusal::Stale)
    );
}

#[test]
fn delegation_requires_the_issuer_cesr_code_as_well_as_its_payload() {
    let request = request();
    let chain = DelegationChain::new(grants(&request), limits()).unwrap();
    let root_grant = root(&request);
    let mut issuers = issuers(&request);
    let authority = GrantAuthority {
        root: &root_grant,
        issuers: &issuers,
        now: AuthorityTime(24),
    };
    assert_eq!(chain.authorize(&request, authority), Ok(()));

    let alternate = "BGJyb2tlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse::<PrincipalAid>()
        .unwrap();
    assert_eq!(
        alternate.as_ref().as_prefixer().unwrap().raw(),
        request.grant_issuer.as_ref().as_prefixer().unwrap().raw()
    );
    let revision = issuers.remove(&request.grant_issuer).unwrap();
    issuers.insert(alternate, revision);
    assert_eq!(
        chain.authorize(
            &request,
            GrantAuthority {
                root: &root_grant,
                issuers: &issuers,
                now: AuthorityTime(24)
            }
        ),
        Err(GrantRefusal::UnknownIssuer)
    );
}

#[test]
fn authorization_rechecks_the_configured_root() {
    let request = request();
    let chain = DelegationChain::new(grants(&request), limits()).unwrap();
    let root_grant = root(&request);
    let valid_issuers = issuers(&request);
    let authority = GrantAuthority {
        root: &root_grant,
        issuers: &valid_issuers,
        now: AuthorityTime(24),
    };
    let mut changed = root(&request);
    changed.deployment = DeploymentId::try_from(Box::from("other")).unwrap();
    assert_eq!(
        chain.authorize(
            &request,
            GrantAuthority {
                root: &changed,
                ..authority
            }
        ),
        Err(GrantRefusal::WrongDeployment)
    );
    changed = root(&request);
    changed.issuer = request.grant_issuer.clone();
    assert_eq!(
        chain.authorize(
            &request,
            GrantAuthority {
                root: &changed,
                ..authority
            }
        ),
        Err(GrantRefusal::Link)
    );
    changed = root(&request);
    changed.expires_at = AuthorityTime(29);
    assert_eq!(
        chain.authorize(
            &request,
            GrantAuthority {
                root: &changed,
                ..authority
            }
        ),
        Err(GrantRefusal::ExpiryExpanded)
    );
    changed = root(&request);
    changed.scopes = BTreeSet::from([request.scope.clone()]);
    assert_eq!(
        chain.authorize(
            &request,
            GrantAuthority {
                root: &changed,
                ..authority
            }
        ),
        Err(GrantRefusal::ScopeExpanded)
    );
    changed = root(&request);
    for depth in [
        DelegationDepth::Exactly(NonZeroUsize::MIN),
        DelegationDepth::UpTo(NonZeroUsize::MIN),
    ] {
        changed.depth = depth;
        assert_eq!(
            chain.authorize(
                &request,
                GrantAuthority {
                    root: &changed,
                    ..authority
                },
            ),
            Err(GrantRefusal::WrongDepth)
        );
    }
    changed.depth = DelegationDepth::UpTo(TWO);
    assert_eq!(
        chain.authorize(
            &request,
            GrantAuthority {
                root: &changed,
                ..authority
            }
        ),
        Ok(())
    );
}

#[test]
fn a_configured_root_cannot_authorize_a_chain_from_another_deployment() {
    let original = request();
    let chain = DelegationChain::new(grants(&original), limits()).unwrap();
    let mut request = original;
    request.deployment = DeploymentId::try_from(Box::from("other")).unwrap();
    let authority = GrantAuthority {
        root: &root(&request),
        issuers: &issuers(&request),
        now: AuthorityTime(24),
    };
    assert_eq!(
        chain.authorize(&request, authority),
        Err(GrantRefusal::WrongDeployment)
    );
}

#[test]
fn exact_depth_requires_a_broker_while_up_to_depth_admits_a_direct_grant() {
    let mut request = request();
    let mut direct = grants(&request);
    direct.truncate(1);
    direct[0].subject = request.caller.principal.clone();
    let issuers = issuers(&request);
    request.grant_issuer = direct[0].issuer.clone();
    request.authority_revision = direct[0].issuer_revision;
    let mut root = root(&request);
    let chain = DelegationChain::new(direct, limits()).unwrap();
    assert_eq!(
        chain.authorize(
            &request,
            GrantAuthority {
                root: &root,
                issuers: &issuers,
                now: AuthorityTime(29)
            }
        ),
        Err(GrantRefusal::WrongDepth)
    );
    root.depth = DelegationDepth::UpTo(TWO);
    assert_eq!(chain.grants().len(), 1);
    assert_eq!(
        chain.authorize(
            &request,
            GrantAuthority {
                root: &root,
                issuers: &issuers,
                now: AuthorityTime(29)
            }
        ),
        Ok(())
    );
}

proptest! {
    #[test]
    fn attenuation_agrees_with_inclusion_of_complete_scopes(parent in 0..8_u8, child in 0..8_u8) {
        let request = request();
        let mut other_tenant = request.scope.clone();
        other_tenant.tenant = TenantId::try_from(Box::from("other-tenant")).unwrap();
        other_tenant.operation.name = OperationName::try_from(Box::from("Increment")).unwrap();
        let mut cross_scope = request.scope.clone();
        cross_scope.operation = other_tenant.operation.clone();
        let scopes = [request.scope.clone(), other_tenant, cross_scope];
        let selected = |mask| scopes.iter().enumerate().filter(|(index, _)| mask & (1_u8 << index) != 0).map(|(_, scope)| scope.clone()).collect();
        let mut grants = grants(&request);
        grants[0].scopes = selected(parent);
        grants[1].scopes = selected(child);
        let limits = DelegationLimits { scopes_per_grant: NonZeroUsize::new(3).unwrap(), ..limits() };
        let observed = DelegationChain::new(grants, limits).map(|_| ());
        let expected = if child & !parent == 0 { Ok(()) } else { Err(GrantRefusal::ScopeExpanded) };
        prop_assert_eq!(observed, expected);
    }
}
