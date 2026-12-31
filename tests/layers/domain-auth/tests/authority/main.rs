mod cache;
mod forwarding;
mod grants;

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{Hash, Hasher};
use std::num::NonZeroUsize;

use bombay_domain_auth::{
    ActorHost, ActorName, AuthorityFloor, AuthorityRevision, AuthorityTime, CallerSession,
    DelegationDepth, DelegationGrant, DelegationLimits, DelegationRoot, DeploymentId, GrantId,
    GrantParent, IssuerAuthority, NodeAid, Operation, OperationName, OperationPermission,
    PrincipalAid, ProtocolName, RequestBinding, RequestScope, RevocationFloors, RevocationView,
    RuntimeSessionId, ScopedActorId, TenantId,
};

const TWO: NonZeroUsize = NonZeroUsize::new(2).expect("valid fixture value");

fn request() -> RequestBinding {
    RequestBinding {
        caller: CallerSession {
            principal: "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                .parse::<PrincipalAid>()
                .expect("valid fixture value"),
            runtime: RuntimeSessionId::try_from(Box::from("sender-runtime"))
                .expect("valid fixture value"),
        },
        deployment: DeploymentId::try_from(Box::from("deployment")).expect("valid fixture value"),
        scope: RequestScope {
            tenant: TenantId::try_from(Box::from("tenant")).expect("valid fixture value"),
            actor: ScopedActorId {
                controller: "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                    .parse::<PrincipalAid>()
                    .expect("valid fixture value"),
                name: ActorName::try_from(Box::from("counter")).expect("valid fixture value"),
            },
            protocol: ProtocolName::try_from(Box::from("counter-v1")).expect("valid fixture value"),
            operation: Operation {
                name: OperationName::try_from(Box::from("Read")).expect("valid fixture value"),
                permission: OperationPermission::Send,
            },
        },
        target: ActorHost {
            node: "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                .parse::<NodeAid>()
                .expect("valid fixture value"),
            runtime: RuntimeSessionId::try_from(Box::from("host-runtime"))
                .expect("valid fixture value"),
            generation: 82,
        },
        sequence: 13,
        grant_issuer: "DGJyb2tlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse::<PrincipalAid>()
            .expect("valid fixture value"),
        authority_revision: 7,
        forwarding: None,
    }
}

fn grants(request: &RequestBinding) -> Vec<DelegationGrant> {
    let parent = "EHBhcmVudAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse::<GrantId>()
        .expect("valid fixture value");
    let mut increment = request.scope.clone();
    increment.operation.name =
        OperationName::try_from(Box::from("Increment")).expect("valid fixture value");
    vec![
        DelegationGrant {
            id: parent.clone(),
            deployment: request.deployment.clone(),
            parent: GrantParent::Root,
            issuer: request.scope.actor.controller.clone(),
            subject: request.grant_issuer.clone(),
            issuer_revision: 3,
            expires_at: AuthorityTime(30),
            scopes: BTreeSet::from([request.scope.clone(), increment]),
        },
        DelegationGrant {
            id: "EGxlYWYAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                .parse::<GrantId>()
                .expect("valid fixture value"),
            deployment: request.deployment.clone(),
            parent: GrantParent::Delegated(parent),
            issuer: request.grant_issuer.clone(),
            subject: request.caller.principal.clone(),
            issuer_revision: request.authority_revision,
            expires_at: AuthorityTime(25),
            scopes: BTreeSet::from([request.scope.clone()]),
        },
    ]
}

fn limits() -> DelegationLimits {
    DelegationLimits {
        depth: TWO,
        scopes_per_grant: TWO,
    }
}

fn root(request: &RequestBinding) -> DelegationRoot {
    let mut increment = request.scope.clone();
    increment.operation.name =
        OperationName::try_from(Box::from("Increment")).expect("valid fixture value");
    DelegationRoot {
        deployment: request.deployment.clone(),
        issuer: request.scope.actor.controller.clone(),
        expires_at: AuthorityTime(30),
        depth: DelegationDepth::Exactly(TWO),
        scopes: BTreeSet::from([request.scope.clone(), increment]),
    }
}

fn issuers(request: &RequestBinding) -> BTreeMap<PrincipalAid, IssuerAuthority> {
    BTreeMap::from([
        (
            request.scope.actor.controller.clone(),
            IssuerAuthority::Active { revision: 3 },
        ),
        (
            request.grant_issuer.clone(),
            IssuerAuthority::Active {
                revision: request.authority_revision,
            },
        ),
    ])
}

#[test]
fn principal_hash_and_revocation_view_emptiness_reflect_domain_state() {
    let sample = request();
    let hash_of = |principal: &PrincipalAid| {
        let mut hasher = DefaultHasher::new();
        principal.hash(&mut hasher);
        hasher.finish()
    };
    assert_eq!(
        hash_of(&sample.caller.principal),
        hash_of(&sample.caller.principal.clone())
    );
    assert_ne!(
        hash_of(&sample.caller.principal),
        hash_of(&sample.scope.actor.controller)
    );

    assert!(RevocationView::<PrincipalAid>::default().is_empty());
    let mut floors = RevocationFloors::new(NonZeroUsize::MIN);
    assert!(floors.view().is_empty());
    let _raised = floors.raise(
        sample.caller.principal.clone(),
        AuthorityFloor::AtLeast(AuthorityRevision::new(1)),
    );
    assert!(!floors.view().is_empty());
}
