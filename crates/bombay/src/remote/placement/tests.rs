use core::future::{Future, ready};
use core::num::NonZeroU64;
use std::collections::BTreeMap;
use std::sync::Arc;

mod composition;
mod control;
mod views;

use super::super::{CredentialSource, MeshIdentity, Network};
use super::discovery::next_advertisement_version;
use super::*;
use crate::domain::wire::query::{OwnedResponderAuthority, OwnershipEpoch};
use crate::local::placement_memory::InMemoryPlacementAuthority;
use crate::local::static_membership::StaticMembership;
use crate::ports::identity::{
    ActorHost, ActorName, AdvertisementVersion, AuthorityTime, AuthorizationDenial,
    AuthorizationRefusal, CallerSession, DeploymentId, DiscoveryEpoch, EvidenceClaims,
    ForwardingRefusal, HostedActor, HostingGrant, IdentityAssurance, IssuerAuthority, NodeAid,
    Operation, OperationName, OperationPermission, PrincipalAid, ProofEvidence, ProtectionInput,
    RequestBinding, RequestScope, RuntimeSessionId, ScopedActorId, TenantId, VerificationEpoch,
    VerificationFailure, VerificationInput,
};
use crate::ports::placement::{
    Affinity, FamilyPolicy, GrantAcquisition, Holder, MemberEligibility, MigrationId,
    OwnedCandidate, PlacementAuthorityPort, PlacementGrant, PlacementMode, ReplicationMode,
};
use crate::testing::{SimulatedMeshIdentity, SimulatedProofError, SimulatedTopicAuthority};

const HOST_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const PEER_AID: &str = "EGdhdGV3YXktMQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CALLER_AID: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CONTROLLER_AID: &str = "EGdhdGV3YXktMgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const LEASE_TERM: u64 = 100;

type InMemoryPlaced<Inner> = PlacedMeshIdentity<Inner, InMemoryPlacementAuthority>;

fn node(aid: &str) -> NodeAid {
    aid.parse().expect("valid node AID")
}

fn runtime(session: &str) -> RuntimeSessionId {
    RuntimeSessionId::try_from(Box::from(session)).expect("valid runtime session")
}

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::from("placed-mesh")).expect("valid deployment")
}

fn protocol(name: &str) -> ProtocolName {
    ProtocolName::try_from(Box::from(name)).expect("valid protocol")
}

fn simulated(aid: &str) -> SimulatedMeshIdentity {
    SimulatedMeshIdentity::new(
        node(aid),
        deployment(),
        Network::peer(None, None, CredentialSource::Base64(Box::from(""))),
        0x5eed,
    )
}

fn counter_scope() -> PlacementScope {
    actor_scope("Counter")
}

fn actor_scope(actor: &str) -> PlacementScope {
    PlacementScope {
        deployment: deployment(),
        tenant: TenantId::default(),
        actor: ScopedActorId {
            controller: CONTROLLER_AID.parse().expect("valid controller AID"),
            name: ActorName::try_from(Box::from(actor)).expect("valid actor"),
        },
    }
}

fn counter_binding() -> PlacedProtocolBinding {
    let resources = Resources {
        cpu_millis: 100,
        memory_bytes: 1_024,
    };
    PlacedProtocolBinding {
        protocol: protocol("Counter"),
        scope: counter_scope(),
        policy: OwnedPlacementPolicy {
            mode: PlacementMode::Automatic,
            family: FamilyPolicy {
                protocol: protocol("Counter"),
                durability: Durability::Durable,
                resources,
                lease_term: NonZeroU64::new(LEASE_TERM).expect("positive lease term"),
                replication: ReplicationMode::SingleWriter,
            },
            affinity: Affinity::default(),
        },
        acquisition_mode: GrantAcquisitionMode::Acquire,
        candidate_durability: Durability::Durable,
        candidate_resources: resources,
    }
}

fn ledger_binding() -> PlacedProtocolBinding {
    let mut binding = counter_binding();
    binding.protocol = protocol("Ledger");
    binding.scope = actor_scope("Ledger");
    binding.policy.family.protocol = protocol("Ledger");
    binding
}

fn host_holder() -> Holder {
    Holder {
        node: node(HOST_AID),
        runtime: runtime("host-rt"),
    }
}

fn declared(names: &[&str]) -> Vec<AdvertisedProtocol> {
    names
        .iter()
        .map(|name| AdvertisedProtocol {
            protocol: protocol(name),
            schema_version: NonZeroU64::MIN,
        })
        .collect()
}

fn open_authority() -> Arc<InMemoryPlacementAuthority> {
    let membership = StaticMembership::standard();
    for aid in [HOST_AID, PEER_AID] {
        membership
            .set_node_member(deployment(), node(aid), MemberEligibility::Eligible)
            .expect("membership capacity");
    }
    Arc::new(InMemoryPlacementAuthority::standard(membership))
}

fn placed<Inner: MeshIdentity>(
    inner: Inner,
    authority: &Arc<InMemoryPlacementAuthority>,
    config: PlacedMeshConfig,
) -> InMemoryPlaced<Inner> {
    PlacedMeshIdentity::new(
        inner,
        Arc::clone(authority),
        config.with_binding(counter_binding()),
    )
}

fn request(protocol_name: &str, target: &Holder) -> RequestBinding {
    RequestBinding {
        caller: CallerSession {
            principal: CALLER_AID.parse().expect("valid caller AID"),
            runtime: runtime("caller-rt"),
        },
        deployment: deployment(),
        scope: RequestScope {
            tenant: TenantId::default(),
            actor: ScopedActorId {
                controller: PrincipalAid::from(target.node.clone()),
                name: ActorName::try_from(Box::from(protocol_name)).expect("valid actor"),
            },
            protocol: protocol(protocol_name),
            operation: Operation {
                name: OperationName::try_from(Box::from("stop")).expect("valid operation"),
                permission: OperationPermission::Stop,
            },
        },
        target: ActorHost {
            node: target.node.clone(),
            runtime: target.runtime.clone(),
            generation: 0,
        },
        sequence: 0,
        grant_issuer: CALLER_AID.parse().expect("valid issuer AID"),
        authority_revision: 0,
        forwarding: None,
    }
}

fn claims(binding: &RequestBinding) -> EvidenceClaims {
    EvidenceClaims {
        epoch: VerificationEpoch(0),
        expires_at: AuthorityTime(u64::MAX),
        proof: ProofEvidence::Reply(binding.clone()),
    }
}

fn peer_holder() -> Holder {
    Holder {
        node: node(PEER_AID),
        runtime: runtime("peer-rt"),
    }
}

async fn acquire_for(authority: &InMemoryPlacementAuthority, holder: Holder) -> PlacementGrant {
    let binding = counter_binding();
    authority
        .acquire(GrantAcquisition {
            scope: binding.scope,
            mode: GrantAcquisitionMode::Acquire,
            policy: binding.policy,
            candidate: OwnedCandidate {
                holder,
                protocols: [protocol("Counter")].into(),
                durability: Durability::Durable,
                available: binding.candidate_resources,
                occupants: BTreeMap::new(),
            },
        })
        .await
        .expect("grant acquired")
}

async fn observe_counter<Inner: MeshIdentity>(identity: &InMemoryPlaced<Inner>) {
    let read = identity
        .control()
        .sync_peer_grant(&counter_scope())
        .await
        .expect("observed");
    assert_eq!(read.row().map(|row| &row.scope), Some(&counter_scope()));
}

fn revoked_on_target(
    request: &RequestBinding,
    expires_at: AuthorityTime,
) -> OwnedResponderAuthority {
    OwnedResponderAuthority {
        hosting: HostingGrant {
            deployment: request.deployment.clone(),
            target: HostedActor {
                actor: request.scope.actor.clone(),
                placement: request.target.clone(),
            },
            controller_revision: 0,
            expires_at,
        },
        controller: IssuerAuthority::Revoked,
        authoritative_epoch: None,
    }
}

/// A cryptographic inner identity that refuses every forwarded relay and placed session,
/// advertises nothing, and stamps topic publications at [`STRICT_TOPIC_EPOCH`] while its
/// discovery epoch stays `Volatile`.
struct StrictInner(SimulatedMeshIdentity);

const STRICT_TOPIC_EPOCH: DiscoveryEpoch =
    DiscoveryEpoch::Fenced(NonZeroU64::new(9).expect("positive epoch"));

impl MeshIdentity for StrictInner {
    type Error = SimulatedProofError;

    fn node_aid(&self) -> &NodeAid {
        self.0.node_aid()
    }

    fn deployment(&self) -> &DeploymentId {
        self.0.deployment()
    }

    fn tenant(&self) -> &TenantId {
        self.0.tenant()
    }

    fn network(&self) -> &Network {
        self.0.network()
    }

    fn assurance(&self) -> IdentityAssurance {
        IdentityAssurance::Cryptographic
    }

    fn protect<'a>(
        &'a self,
        _input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, Self::Error>> + Send + 'a {
        ready(Err(SimulatedProofError::Mismatch))
    }

    fn verify<'a>(
        &'a self,
        _input: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<Self::Error>>> + Send + 'a
    {
        ready(Err(VerificationFailure::Unavailable(Some(
            SimulatedProofError::Mismatch,
        ))))
    }

    fn authorize_forwarding(
        &self,
        _claims: &EvidenceClaims,
        _request: &RequestBinding,
    ) -> Result<(), ForwardingRefusal> {
        Err(ForwardingRefusal::UnexpectedGateway)
    }

    fn topic_publication_epoch(&self) -> DiscoveryEpoch {
        STRICT_TOPIC_EPOCH
    }

    fn prepare_placed_session<'a>(
        &'a self,
        _runtime: &'a RuntimeSessionId,
        _protocols: &'a [AdvertisedProtocol],
    ) -> impl Future<Output = Result<(), AuthorizationRefusal>> + Send + 'a {
        ready(Err(AuthorizationRefusal::Assurance))
    }

    fn advertisable_protocols(
        &self,
        _phase: DiscoveryPublishPhase,
        _declared: Vec<AdvertisedProtocol>,
    ) -> Vec<AdvertisedProtocol> {
        Vec::new()
    }
}

#[test]
fn authorize_inbound_delegates_to_inner_denial() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID).deny("stop"),
        &authority,
        PlacedMeshConfig::standard(),
    );
    let binding = request("Counter", &peer_holder());
    assert_eq!(
        identity.authorize_inbound(&claims(&binding), &binding),
        Err(AuthorizationDenial::Forbidden)
    );
}

#[test]
fn authorize_forwarding_delegates_to_inner_refusal() {
    let authority = open_authority();
    let identity = placed(
        StrictInner(simulated(HOST_AID)),
        &authority,
        PlacedMeshConfig::standard(),
    );
    let binding = request("Counter", &peer_holder());
    assert_eq!(
        identity.authorize_forwarding(&claims(&binding), &binding),
        Err(ForwardingRefusal::UnexpectedGateway)
    );
}

#[test]
fn authorize_redirect_delegates_to_inner_allow_list() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID).allow_redirect(node(HOST_AID), node(PEER_AID)),
        &authority,
        PlacedMeshConfig::standard(),
    );
    assert_eq!(
        identity.authorize_redirect(&node(HOST_AID), &node(PEER_AID)),
        Ok(())
    );
    assert_eq!(
        identity.authorize_redirect(&node(PEER_AID), &node(HOST_AID)),
        Err(AuthorizationRefusal::Hosting)
    );
}

#[test]
fn admission_refusals_project_to_exact_responder_refusals() {
    let epoch = OwnershipEpoch::new(NonZeroU64::new(3).expect("positive epoch"));
    let fence = PlacementEpochFence::AtLeast(OwnershipEpoch::new(
        NonZeroU64::new(4).expect("positive epoch"),
    ));
    let table = [
        (
            PlacementAdmissionRefusal::Unavailable,
            ResponderGrantRefusal::UnauthorizedHost,
        ),
        (
            PlacementAdmissionRefusal::WrongScope,
            ResponderGrantRefusal::UnauthorizedHost,
        ),
        (
            PlacementAdmissionRefusal::Vacant {
                last_issued: Some(epoch),
            },
            ResponderGrantRefusal::UnauthorizedHost,
        ),
        (
            PlacementAdmissionRefusal::WrongHost {
                expected: Box::new(peer_holder()),
                actual: Box::new(peer_holder()),
            },
            ResponderGrantRefusal::UnauthorizedHost,
        ),
        (
            PlacementAdmissionRefusal::MissingEpoch,
            ResponderGrantRefusal::MissingEpoch,
        ),
        (
            PlacementAdmissionRefusal::StaleEpoch {
                expected: fence,
                offered: epoch,
            },
            ResponderGrantRefusal::EpochMismatch {
                expected: ExpectedEpoch::AtLeast(OwnershipEpoch::new(
                    NonZeroU64::new(4).expect("positive epoch"),
                )),
                offered: epoch,
            },
        ),
        (
            PlacementAdmissionRefusal::Expired {
                at: AuthorityTime(9),
            },
            ResponderGrantRefusal::GrantExpired,
        ),
        (
            PlacementAdmissionRefusal::Frozen(MigrationId::new(
                NonZeroU64::new(1).expect("positive migration"),
            )),
            ResponderGrantRefusal::UnauthorizedHost,
        ),
        (
            PlacementAdmissionRefusal::WrongGate,
            ResponderGrantRefusal::UnauthorizedHost,
        ),
        (
            PlacementAdmissionRefusal::GateUnavailable,
            ResponderGrantRefusal::UnauthorizedHost,
        ),
    ];
    for (refusal, expected) in table {
        assert_eq!(
            ResponderGrantRefusal::from(refusal.clone()),
            expected,
            "{refusal:?}"
        );
    }
}

#[test]
fn expected_epoch_and_placement_fence_convert_losslessly() {
    let epoch = OwnershipEpoch::new(NonZeroU64::new(7).expect("positive epoch"));
    let pairs = [
        (ExpectedEpoch::Any, PlacementEpochFence::Any),
        (
            ExpectedEpoch::Exact(epoch),
            PlacementEpochFence::Exact(epoch),
        ),
        (
            ExpectedEpoch::AtLeast(epoch),
            PlacementEpochFence::AtLeast(epoch),
        ),
    ];
    for (expected, fence) in pairs {
        assert_eq!(PlacementEpochFence::from(expected), fence);
        assert_eq!(ExpectedEpoch::from(fence), expected);
    }
}

#[test]
fn responder_authority_for_unmapped_protocol_is_revoked_unauthorized_host() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard(),
    );
    let binding = request("Ledger", &peer_holder());
    let answer = identity.responder_authority(&binding);
    assert_eq!(
        answer,
        Some(revoked_on_target(&binding, AuthorityTime(u64::MAX)))
    );
    let answer = answer.expect("always some");
    assert_eq!(
        answer
            .hosting
            .authorize(&binding, &answer.controller, identity.authority_time()),
        Err(AuthorizationRefusal::Hosting)
    );
}

#[test]
fn responder_authority_without_observation_is_revoked_unauthorized_host() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard(),
    );
    let binding = request("Counter", &peer_holder());
    assert_eq!(
        identity.responder_authority(&binding),
        Some(revoked_on_target(&binding, AuthorityTime(u64::MAX)))
    );
}

#[tokio::test]
async fn responder_authority_for_live_grant_carries_holder_and_epoch() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard()
            .with_controller_fallback(ControllerAuthorityFallback::ExplicitTestRevision(7)),
    );
    let grant = acquire_for(&authority, peer_holder()).await;
    observe_counter(&identity).await;
    let binding = request("Counter", &peer_holder());
    let answer = identity.responder_authority(&binding);
    assert_eq!(
        answer,
        Some(OwnedResponderAuthority {
            hosting: HostingGrant {
                deployment: deployment(),
                target: HostedActor {
                    actor: binding.scope.actor.clone(),
                    placement: binding.target.clone(),
                },
                controller_revision: 7,
                expires_at: grant.expires_at(),
            },
            controller: IssuerAuthority::Active { revision: 7 },
            authoritative_epoch: Some(grant.claim().epoch),
        })
    );
    let answer = answer.expect("always some");
    assert_eq!(
        answer
            .hosting
            .authorize(&binding, &answer.controller, identity.authority_time()),
        Ok(())
    );
}

#[tokio::test]
async fn explicit_test_revision_fails_closed_for_cryptographic_inner() {
    let authority = open_authority();
    let identity = placed(
        StrictInner(simulated(HOST_AID)),
        &authority,
        PlacedMeshConfig::standard()
            .with_controller_fallback(ControllerAuthorityFallback::ExplicitTestRevision(7)),
    );
    let grant = acquire_for(&authority, peer_holder()).await;
    observe_counter(&identity).await;
    let answer = identity
        .responder_authority(&request("Counter", &peer_holder()))
        .expect("always some");
    assert_eq!(answer.controller, IssuerAuthority::Revoked);
    assert_eq!(answer.hosting.controller_revision, 0);
    assert_eq!(answer.authoritative_epoch, Some(grant.claim().epoch));
}

#[tokio::test]
async fn responder_authority_for_expired_grant_of_target_is_grant_expired() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard(),
    );
    let grant = acquire_for(&authority, peer_holder()).await;
    observe_counter(&identity).await;
    authority
        .advance_clock(grant.expires_at())
        .expect("clock advances");
    let binding = request("Counter", &peer_holder());
    let answer = identity.responder_authority(&binding);
    assert_eq!(
        answer,
        Some(revoked_on_target(&binding, grant.expires_at()))
    );
    let answer = answer.expect("always some");
    assert_eq!(
        answer
            .hosting
            .authorize(&binding, &answer.controller, identity.authority_time()),
        Err(AuthorizationRefusal::Expired)
    );
}

#[tokio::test]
async fn responder_authority_for_expired_grant_of_other_holder_is_unauthorized_host() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard(),
    );
    let grant = acquire_for(&authority, peer_holder()).await;
    observe_counter(&identity).await;
    authority
        .advance_clock(grant.expires_at())
        .expect("clock advances");
    let other = Holder {
        node: node(PEER_AID),
        runtime: runtime("other-rt"),
    };
    let binding = request("Counter", &other);
    assert_eq!(
        identity.responder_authority(&binding),
        Some(revoked_on_target(&binding, AuthorityTime(u64::MAX)))
    );
}

#[tokio::test]
async fn responder_authority_for_vacated_scope_is_unauthorized_host() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard(),
    );
    let grant = acquire_for(&authority, peer_holder()).await;
    let released = authority.release(grant.claim()).await.expect("released");
    assert_eq!(released, grant.claim().epoch);
    observe_counter(&identity).await;
    let binding = request("Counter", &peer_holder());
    assert_eq!(
        identity.responder_authority(&binding),
        Some(revoked_on_target(&binding, AuthorityTime(u64::MAX)))
    );
}

#[tokio::test]
async fn acquire_on_start_grants_hosting_and_fences_discovery() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard(),
    );
    let local = Holder {
        node: node(HOST_AID),
        runtime: runtime("host-rt"),
    };
    let declared = vec![AdvertisedProtocol {
        protocol: protocol("Counter"),
        schema_version: NonZeroU64::MIN,
    }];
    identity
        .prepare_placed_session(&local.runtime, &declared)
        .await
        .expect("session bound");
    let grant = identity
        .control()
        .active_grants()
        .and_then(|table| table.live_grant(&counter_scope()))
        .expect("live local grant");
    assert_eq!(identity.control().local_holder(), Some(local.clone()));
    assert_eq!(
        identity.discovery_epoch(),
        DiscoveryEpoch::Fenced(grant.claim().epoch.get())
    );
    assert_eq!(
        identity.advertisable_protocols(DiscoveryPublishPhase::Republish, declared.clone()),
        declared
    );
    assert_eq!(
        identity.authorize_hosting(&request("Counter", &local), ExpectedEpoch::Any),
        Ok(Some(grant.claim().epoch))
    );
    assert_eq!(
        identity.authorize_hosting(&request("Counter", &peer_holder()), ExpectedEpoch::Any),
        Err(ResponderGrantRefusal::UnauthorizedHost)
    );
}

#[tokio::test]
async fn topic_publication_epoch_follows_the_inner_identity_not_the_placement_high_water() {
    let authority = open_authority();
    let inner_epochs = SimulatedTopicAuthority::new();
    inner_epochs.set_discovery_epoch(DiscoveryEpoch::Fenced(
        NonZeroU64::new(7).expect("positive epoch"),
    ));
    let identity = placed(
        simulated(HOST_AID).with_topic_authority(inner_epochs.clone()),
        &authority,
        PlacedMeshConfig::standard(),
    );
    identity
        .prepare_placed_session(&runtime("host-rt"), &declared(&["Counter"]))
        .await
        .expect("session bound");
    assert_eq!(
        identity.discovery_epoch(),
        DiscoveryEpoch::Fenced(NonZeroU64::new(7).expect("positive epoch"))
    );
    assert_eq!(
        identity.topic_publication_epoch(),
        DiscoveryEpoch::Fenced(NonZeroU64::new(7).expect("positive epoch"))
    );

    inner_epochs.set_discovery_epoch(DiscoveryEpoch::Fenced(
        NonZeroU64::new(8).expect("positive epoch"),
    ));
    assert_eq!(
        identity.discovery_epoch(),
        DiscoveryEpoch::Fenced(NonZeroU64::new(8).expect("positive epoch"))
    );
    assert_eq!(
        identity.topic_publication_epoch(),
        DiscoveryEpoch::Fenced(NonZeroU64::new(8).expect("positive epoch"))
    );

    let volatile = placed(
        simulated(HOST_AID),
        &open_authority(),
        PlacedMeshConfig::standard(),
    );
    volatile
        .prepare_placed_session(&runtime("host-rt"), &declared(&["Counter"]))
        .await
        .expect("session bound");
    assert_eq!(
        (
            volatile.discovery_epoch(),
            volatile.topic_publication_epoch()
        ),
        (
            DiscoveryEpoch::Fenced(NonZeroU64::MIN),
            DiscoveryEpoch::Volatile
        )
    );

    let strict = placed(
        StrictInner(simulated(HOST_AID)),
        &authority,
        PlacedMeshConfig::standard(),
    );
    assert_eq!(
        (strict.discovery_epoch(), strict.topic_publication_epoch()),
        (DiscoveryEpoch::Volatile, STRICT_TOPIC_EPOCH)
    );
}

#[tokio::test]
async fn standby_binds_without_granting_or_advertising() {
    let authority = open_authority();
    let identity = placed(
        simulated(HOST_AID),
        &authority,
        PlacedMeshConfig::standard().with_startup_mode(StartupPlacementMode::Standby),
    );
    let local = Holder {
        node: node(HOST_AID),
        runtime: runtime("host-rt"),
    };
    let declared = vec![AdvertisedProtocol {
        protocol: protocol("Counter"),
        schema_version: NonZeroU64::MIN,
    }];
    identity
        .prepare_placed_session(&local.runtime, &declared)
        .await
        .expect("session bound");
    assert_eq!(
        identity.advertisable_protocols(DiscoveryPublishPhase::InitialStartup, declared),
        Vec::new()
    );
    assert_eq!(
        identity.authorize_hosting(&request("Counter", &local), ExpectedEpoch::Any),
        Err(ResponderGrantRefusal::UnauthorizedHost)
    );
}

fn version(epoch: u64, sequence: u64) -> AdvertisementVersion {
    AdvertisementVersion {
        epoch: DiscoveryEpoch::Fenced(NonZeroU64::new(epoch).expect("positive epoch")),
        sequence,
    }
}

#[test]
fn advertisement_version_restarts_sequence_on_a_newer_epoch() {
    assert_eq!(
        next_advertisement_version(version(1, 5), version(2, 0).epoch),
        Ok(version(2, 0))
    );
    let volatile = AdvertisementVersion {
        epoch: DiscoveryEpoch::Volatile,
        sequence: 9,
    };
    assert_eq!(
        next_advertisement_version(volatile, version(1, 0).epoch),
        Ok(version(1, 0))
    );
}

#[test]
fn advertisement_version_advances_sequence_within_an_epoch() {
    assert_eq!(
        next_advertisement_version(version(3, 0), version(3, 0).epoch),
        Ok(version(3, 1))
    );
    assert_eq!(
        next_advertisement_version(version(3, u64::MAX - 2), version(3, 0).epoch),
        Ok(version(3, u64::MAX - 1))
    );
}

#[test]
fn advertisement_version_refuses_regress_reserved_and_overflowing_sequences() {
    assert_eq!(
        next_advertisement_version(version(4, 0), version(3, 0).epoch),
        Err(AuthorizationRefusal::Stale)
    );
    assert_eq!(
        next_advertisement_version(version(3, u64::MAX - 1), version(3, 0).epoch),
        Err(AuthorizationRefusal::Stale)
    );
    assert_eq!(
        next_advertisement_version(version(3, u64::MAX), version(3, 0).epoch),
        Err(AuthorizationRefusal::Stale)
    );
}
