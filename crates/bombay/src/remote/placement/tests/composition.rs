use super::super::identity::advertisement_refusal;
use super::*;
use crate::ports::identity::{
    AdvertisementEndpoint, AdvertisementLimits, AdvertisementRouteInput, NodeAdvertisement,
    NodeAdvertisementInput,
};
use crate::ports::placement::AuthorityClock;
use crate::testing::SimulatedResponderGrant;

/// An authority clock that never advances past its start.
struct StoppedClock;

impl AuthorityClock for StoppedClock {
    fn now(&self) -> AuthorityTime {
        AuthorityTime(0)
    }
}

fn other_deployment() -> DeploymentId {
    DeploymentId::try_from(Box::from("other-deployment")).expect("valid deployment")
}

fn other_tenant() -> TenantId {
    TenantId::try_from(Box::from("other-tenant")).expect("valid tenant")
}

/// The inner identity's responder grant for `binding`'s own target.
fn inner_grant(
    binding: &RequestBinding,
    controller: IssuerAuthority,
    expires_at: AuthorityTime,
) -> SimulatedResponderGrant {
    SimulatedResponderGrant {
        hosting: HostingGrant {
            deployment: binding.deployment.clone(),
            target: HostedActor {
                actor: binding.scope.actor.clone(),
                placement: binding.target.clone(),
            },
            controller_revision: 4,
            expires_at,
        },
        controller,
        authoritative_epoch: None,
    }
}

/// The composed answer for a peer's observed live grant under `inner`.
async fn composed_answer(inner: SimulatedMeshIdentity) -> ComposedAnswer {
    let authority = open_authority();
    let identity = placed(
        inner,
        &authority,
        PlacedMeshConfig::standard()
            .with_controller_fallback(ControllerAuthorityFallback::ExplicitTestRevision(7)),
    );
    let grant = acquire_for(&authority, peer_holder()).await;
    observe_counter(&identity).await;
    let binding = request("Counter", &peer_holder());
    let answer = identity.responder_authority(&binding).expect("always some");
    ComposedAnswer {
        authority,
        identity,
        grant,
        binding,
        answer,
    }
}

struct ComposedAnswer {
    authority: Arc<InMemoryPlacementAuthority>,
    identity: InMemoryPlaced<SimulatedMeshIdentity>,
    grant: PlacementGrant,
    binding: RequestBinding,
    answer: OwnedResponderAuthority,
}

impl ComposedAnswer {
    fn live(
        &self,
        controller: IssuerAuthority,
        expires_at: AuthorityTime,
    ) -> OwnedResponderAuthority {
        OwnedResponderAuthority {
            hosting: HostingGrant {
                deployment: deployment(),
                target: HostedActor {
                    actor: self.binding.scope.actor.clone(),
                    placement: self.binding.target.clone(),
                },
                controller_revision: 4,
                expires_at,
            },
            controller,
            authoritative_epoch: Some(self.grant.claim().epoch),
        }
    }

    fn authorize(&self) -> Result<(), AuthorizationRefusal> {
        self.answer.hosting.authorize(
            &self.binding,
            &self.answer.controller,
            self.identity.authority_time(),
        )
    }
}

#[tokio::test]
async fn an_inner_revocation_survives_a_live_grant() {
    let binding = request("Counter", &peer_holder());
    let composed = composed_answer(simulated(HOST_AID).with_responder_grant(inner_grant(
        &binding,
        IssuerAuthority::Revoked,
        AuthorityTime(u64::MAX),
    )))
    .await;
    assert_eq!(
        composed.answer,
        composed.live(IssuerAuthority::Revoked, composed.grant.expires_at())
    );
    assert_eq!(composed.authorize(), Err(AuthorizationRefusal::Hosting));
}

#[tokio::test]
async fn an_inner_stale_controller_revision_survives_a_live_grant() {
    let binding = request("Counter", &peer_holder());
    let composed = composed_answer(simulated(HOST_AID).with_responder_grant(inner_grant(
        &binding,
        IssuerAuthority::Active { revision: 5 },
        AuthorityTime(u64::MAX),
    )))
    .await;
    assert_eq!(
        composed.answer,
        composed.live(
            IssuerAuthority::Active { revision: 5 },
            composed.grant.expires_at()
        )
    );
    assert_eq!(composed.authorize(), Err(AuthorizationRefusal::Stale));
}

#[tokio::test]
async fn an_earlier_inner_expiry_bounds_the_composed_grant() {
    let binding = request("Counter", &peer_holder());
    let composed = composed_answer(simulated(HOST_AID).with_responder_grant(inner_grant(
        &binding,
        IssuerAuthority::Active { revision: 4 },
        AuthorityTime(10),
    )))
    .await;
    assert_eq!(
        composed.answer,
        composed.live(IssuerAuthority::Active { revision: 4 }, AuthorityTime(10))
    );
    assert_eq!(composed.authorize(), Ok(()));
    composed
        .authority
        .advance_clock(AuthorityTime(10))
        .expect("clock advances");
    assert_eq!(composed.authorize(), Err(AuthorizationRefusal::Expired));
}

#[tokio::test]
async fn an_inner_grant_for_another_deployment_revokes_the_controller() {
    let binding = request("Counter", &peer_holder());
    let mut foreign = inner_grant(
        &binding,
        IssuerAuthority::Active { revision: 4 },
        AuthorityTime(u64::MAX),
    );
    foreign.hosting.deployment = other_deployment();
    let composed = composed_answer(simulated(HOST_AID).with_responder_grant(foreign)).await;
    let mut expected = composed.live(IssuerAuthority::Revoked, composed.grant.expires_at());
    expected.hosting.controller_revision = 0;
    assert_eq!(composed.answer, expected);
    assert_eq!(composed.authorize(), Err(AuthorizationRefusal::Hosting));
}

async fn hosting_identity(inner: SimulatedMeshIdentity) -> HostingIdentity {
    let authority = open_authority();
    let identity = placed(inner, &authority, PlacedMeshConfig::standard());
    identity
        .prepare_placed_session(&host_holder().runtime, &declared(&["Counter"]))
        .await
        .expect("session bound");
    let grant = identity
        .control()
        .active_grants()
        .and_then(|table| table.live_grant(&counter_scope()))
        .expect("live local grant");
    HostingIdentity { identity, grant }
}

struct HostingIdentity {
    identity: InMemoryPlaced<SimulatedMeshIdentity>,
    grant: PlacementGrant,
}

#[tokio::test]
async fn an_inner_hosting_refusal_overrides_a_live_local_grant() {
    let revoked = hosting_identity(simulated(HOST_AID).revoke_actor_hosting("Counter")).await;
    assert_eq!(
        revoked
            .identity
            .authorize_hosting(&request("Counter", &host_holder()), ExpectedEpoch::Any),
        Err(ResponderGrantRefusal::UnauthorizedHost)
    );
}

#[tokio::test]
async fn hosting_refuses_a_request_outside_the_bound_scope_tenancy() {
    let host = hosting_identity(simulated(HOST_AID)).await;
    let own = request("Counter", &host_holder());
    assert_eq!(
        host.identity.authorize_hosting(&own, ExpectedEpoch::Any),
        Ok(Some(host.grant.claim().epoch))
    );
    let mut foreign_deployment = own.clone();
    foreign_deployment.deployment = other_deployment();
    let mut foreign_tenant = own;
    foreign_tenant.scope.tenant = other_tenant();
    for foreign in [foreign_deployment, foreign_tenant] {
        assert_eq!(
            host.identity
                .authorize_hosting(&foreign, ExpectedEpoch::Any),
            Err(ResponderGrantRefusal::UnauthorizedHost),
            "{foreign:?}"
        );
    }
}

fn advertisement(host: &HostingIdentity) -> NodeAdvertisementInput {
    let holder = host_holder();
    NodeAdvertisementInput {
        deployment: deployment(),
        tenant: TenantId::default(),
        node: holder.node,
        runtime: holder.runtime,
        version: AdvertisementVersion {
            epoch: DiscoveryEpoch::Fenced(host.grant.claim().epoch.get()),
            sequence: 0,
        },
        wire_version: NonZeroU64::MIN,
        route: AdvertisementRouteInput::Direct {
            endpoints: vec![
                AdvertisementEndpoint::try_from("bombay/v1/placed-mesh/host")
                    .expect("valid endpoint"),
            ],
            protocols: declared(&["Counter"]),
            forwarding: ForwardingSupport::Disabled,
        },
        ttl_millis: NonZeroU64::new(30_000).expect("positive ttl"),
        expires_at: AuthorityTime(u64::MAX),
    }
}

fn signed(input: NodeAdvertisementInput) -> NodeAdvertisement {
    NodeAdvertisement::new(input, AdvertisementLimits::standard()).expect("valid advertisement")
}

#[tokio::test]
async fn an_inner_advertisement_refusal_overrides_live_grants() {
    let permitted = hosting_identity(simulated(HOST_AID)).await;
    assert_eq!(
        permitted
            .identity
            .authorize_advertisement(&signed(advertisement(&permitted))),
        Ok(())
    );
    let denied = hosting_identity(simulated(HOST_AID).deny_advertisement()).await;
    assert_eq!(
        denied
            .identity
            .authorize_advertisement(&signed(advertisement(&denied))),
        Err(AuthorizationRefusal::Hosting)
    );
}

/// `host`'s advertisement of exactly `protocols`.
fn advertising(host: &HostingIdentity, protocols: &[&str]) -> NodeAdvertisement {
    let mut input = advertisement(host);
    input.route = AdvertisementRouteInput::Direct {
        endpoints: vec![
            AdvertisementEndpoint::try_from("bombay/v1/placed-mesh/host").expect("valid endpoint"),
        ],
        protocols: declared(protocols),
        forwarding: ForwardingSupport::Disabled,
    };
    signed(input)
}

#[tokio::test]
async fn an_outbox_route_advertises_without_a_binding_beside_granted_actor_protocols() {
    let host = hosting_identity(simulated(HOST_AID)).await;
    assert_eq!(
        host.identity
            .authorize_advertisement(&advertising(&host, &["Counter", "outbox/ledger"])),
        Ok(())
    );
}

#[tokio::test]
async fn an_outbox_route_never_exempts_an_unbound_actor_or_malformed_outbox_protocol() {
    let host = hosting_identity(simulated(HOST_AID)).await;
    for protocols in [
        ["Ledger", "outbox/ledger"],
        ["Counter", "outbox/a/b"],
        ["Counter", "outbox/"],
        ["Counter", "outbox"],
    ] {
        assert_eq!(
            host.identity
                .authorize_advertisement(&advertising(&host, &protocols)),
            Err(AuthorizationRefusal::Hosting),
            "{protocols:?}"
        );
    }
}

#[tokio::test]
async fn the_first_grant_never_regresses_a_fenced_inner_discovery_epoch() {
    let persisted = DiscoveryEpoch::Fenced(NonZeroU64::new(100).expect("positive epoch"));
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID).with_discovery_epoch(persisted),
        &authority,
        PlacedMeshConfig::standard(),
    );
    let published = AdvertisementVersion {
        epoch: identity.discovery_epoch(),
        sequence: 0,
    };
    assert_eq!(published.epoch, persisted);
    identity
        .prepare_placed_session(&host_holder().runtime, &declared(&["Counter"]))
        .await
        .expect("session bound");
    let grant = identity
        .control()
        .active_grants()
        .and_then(|table| table.live_grant(&counter_scope()))
        .expect("live local grant");
    assert_eq!(grant.claim().epoch, OwnershipEpoch::new(NonZeroU64::MIN));
    let republished = AdvertisementVersion {
        epoch: persisted,
        sequence: 1,
    };
    assert_eq!(
        next_advertisement_version(published, identity.discovery_epoch()),
        Ok(republished)
    );
    let host = HostingIdentity { identity, grant };
    let mut input = advertisement(&host);
    input.version = republished;
    assert_eq!(
        host.identity.authorize_advertisement(&signed(input)),
        Ok(())
    );
}

#[tokio::test]
async fn a_fenced_inner_discovery_epoch_below_the_placement_high_water_yields_the_high_water() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID).with_discovery_epoch(DiscoveryEpoch::Fenced(NonZeroU64::MIN)),
        &authority,
        PlacedMeshConfig::standard(),
    );
    let vacated = acquire_for(&authority, peer_holder()).await;
    let released = authority.release(vacated.claim()).await.expect("released");
    assert_eq!(released, OwnershipEpoch::new(NonZeroU64::MIN));
    identity
        .prepare_placed_session(&host_holder().runtime, &declared(&["Counter"]))
        .await
        .expect("session bound");
    let second = NonZeroU64::new(2).expect("positive epoch");
    assert_eq!(
        identity
            .control()
            .active_grants()
            .and_then(|table| table.live_grant(&counter_scope()))
            .map(|grant| grant.claim().epoch),
        Some(OwnershipEpoch::new(second))
    );
    assert_eq!(identity.discovery_epoch(), DiscoveryEpoch::Fenced(second));
}

#[tokio::test]
async fn advertisement_refuses_scopes_outside_its_tenancy() {
    let host = hosting_identity(simulated(HOST_AID)).await;
    let mut foreign_deployment = advertisement(&host);
    foreign_deployment.deployment = other_deployment();
    let mut foreign_tenant = advertisement(&host);
    foreign_tenant.tenant = other_tenant();
    for foreign in [foreign_deployment, foreign_tenant] {
        assert_eq!(
            host.identity.authorize_advertisement(&signed(foreign)),
            Err(AuthorizationRefusal::Hosting)
        );
    }
}

#[tokio::test]
async fn responder_authority_revokes_a_request_outside_the_scope_tenancy() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard()
            .with_controller_fallback(ControllerAuthorityFallback::ExplicitTestRevision(7)),
    );
    let _grant = acquire_for(&authority, peer_holder()).await;
    observe_counter(&identity).await;
    let mut foreign_deployment = request("Counter", &peer_holder());
    foreign_deployment.deployment = other_deployment();
    let mut foreign_tenant = request("Counter", &peer_holder());
    foreign_tenant.scope.tenant = other_tenant();
    for foreign in [foreign_deployment, foreign_tenant] {
        assert_eq!(
            identity.responder_authority(&foreign),
            Some(revoked_on_target(&foreign, AuthorityTime(u64::MAX)))
        );
    }
}

#[tokio::test]
async fn authority_proven_expiry_is_grant_expired_under_a_lagging_clock() {
    let authority = open_authority();
    let identity = PlacedMeshIdentity::with_clock(
        simulated(HOST_AID),
        Arc::clone(&authority),
        Arc::new(StoppedClock),
        PlacedMeshConfig::standard().with_binding(counter_binding()),
    );
    let grant = acquire_for(&authority, peer_holder()).await;
    authority
        .advance_clock(grant.expires_at())
        .expect("clock advances");
    let read = identity
        .control()
        .sync_peer_grant(&counter_scope())
        .await
        .expect("observed");
    assert_eq!(read.row().map(|row| row.now), Some(grant.expires_at()));
    assert_eq!(identity.authority_time(), AuthorityTime(0));
    let binding = request("Counter", &peer_holder());
    let answer = identity.responder_authority(&binding);
    assert_eq!(answer, Some(revoked_on_target(&binding, AuthorityTime(0))));
    let answer = answer.expect("always some");
    assert_eq!(
        answer
            .hosting
            .authorize(&binding, &answer.controller, identity.authority_time()),
        Err(AuthorizationRefusal::Expired)
    );
}

#[test]
fn advertisement_refusal_preserves_unavailable_stale_and_expired_outcomes() {
    let epoch = OwnershipEpoch::new(NonZeroU64::MIN);
    let table = [
        (
            PlacementAdmissionRefusal::Unavailable,
            AuthorizationRefusal::Unavailable(None),
        ),
        (
            PlacementAdmissionRefusal::GateUnavailable,
            AuthorizationRefusal::Unavailable(None),
        ),
        (
            PlacementAdmissionRefusal::Expired {
                at: AuthorityTime(9),
            },
            AuthorizationRefusal::Expired,
        ),
        (
            PlacementAdmissionRefusal::StaleEpoch {
                expected: PlacementEpochFence::Exact(epoch),
                offered: epoch,
            },
            AuthorizationRefusal::Stale,
        ),
        (
            PlacementAdmissionRefusal::WrongScope,
            AuthorizationRefusal::Hosting,
        ),
        (
            PlacementAdmissionRefusal::Vacant { last_issued: None },
            AuthorizationRefusal::Hosting,
        ),
        (
            PlacementAdmissionRefusal::WrongHost {
                expected: Box::new(peer_holder()),
                actual: Box::new(host_holder()),
            },
            AuthorizationRefusal::Hosting,
        ),
        (
            PlacementAdmissionRefusal::MissingEpoch,
            AuthorizationRefusal::Hosting,
        ),
        (
            PlacementAdmissionRefusal::Frozen(MigrationId::new(NonZeroU64::MIN)),
            AuthorizationRefusal::Hosting,
        ),
        (
            PlacementAdmissionRefusal::WrongGate,
            AuthorizationRefusal::Hosting,
        ),
    ];
    for (refusal, expected) in table {
        assert_eq!(advertisement_refusal(&refusal), expected, "{refusal:?}");
    }
}
