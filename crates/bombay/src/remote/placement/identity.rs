//! [`PlacedMeshIdentity`]: a [`MeshIdentity`] whose hosting authority is a live placement grant.

use core::future::Future;
use core::num::NonZeroU64;
use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;

use super::super::job::is_job_protocol;
use super::super::mesh::MeshIdentity;
use super::super::{Network, json};
use super::control::{PlacedMeshControl, PlacedSessionEnd, PlacedState};
use super::{
    ControllerAuthorityFallback, DiscoveryPublishPhase, PlacedMeshConfig, PlacementViewCache,
    StartupPlacementMode, belongs_to,
};
use crate::domain::auth::{AidSignature, AidSignatureRefusal, TransportBindingProof};
use crate::domain::wire::query::{
    ExpectedEpoch, OwnedResponderAuthority, OwnershipEpoch, QueryLimits, ResponderGrantRefusal,
};
use crate::local::active_grant::{ActiveGrantTable, AdvertisementGrantCheck};
use crate::ports::identity::{
    ActorHost, AdvertisedProtocol, AdvertisementRoute, AuthorityTime, AuthorizationDenial,
    AuthorizationRefusal, CallerSession, DeploymentId, DiscoveryEpoch, EvidenceClaims,
    ForwardingRefusal, HostedActor, HostingGrant, IdentityAssurance, IssuerAuthority,
    NodeAdvertisement, NodeAid, PrincipalAid, ProtectionInput, RequestBinding, RouteCacheConfig,
    RuntimeSessionId, TenantId, VerificationFailure, VerificationInput,
};
use crate::ports::placement::{
    AuthorityClock, Holder, Ownership, PlacementAdmissionRefusal, PlacementAuthorityPort,
    PlacementEpochFence, PlacementGrant, PlacementRead, PlacementScope,
};
use crate::ports::topic::{TopicAuthorityRequest, TopicName, TopicPublicationBinding};

/// Zero-ceremony Layer 3 wrapper binding any [`MeshIdentity`] to a [`PlacementAuthorityPort`]
/// and a live [`AuthorityClock`] (by default the authority itself).
///
/// Every method it does not override delegates verbatim to `Inner`.
pub struct PlacedMeshIdentity<
    Inner: MeshIdentity,
    Authority: PlacementAuthorityPort,
    Clock: AuthorityClock = Authority,
> {
    inner: Inner,
    clock: Arc<Clock>,
    startup_mode: StartupPlacementMode,
    controller_fallback: ControllerAuthorityFallback,
    state: Arc<PlacedState<Authority>>,
}

impl<Inner: MeshIdentity, ClockedAuthority: PlacementAuthorityPort + AuthorityClock>
    PlacedMeshIdentity<Inner, ClockedAuthority, ClockedAuthority>
{
    /// Place `inner` under `authority`, which is also its authority clock.
    #[must_use]
    pub fn new(inner: Inner, authority: Arc<ClockedAuthority>, config: PlacedMeshConfig) -> Self {
        let clock = Arc::clone(&authority);
        Self::with_clock(inner, authority, clock, config)
    }
}

impl<Inner: MeshIdentity, Authority: PlacementAuthorityPort, Clock: AuthorityClock>
    PlacedMeshIdentity<Inner, Authority, Clock>
{
    /// Place `inner` under `authority`, reading authority time from `clock`.
    #[must_use]
    pub fn with_clock(
        inner: Inner,
        authority: Arc<Authority>,
        clock: Arc<Clock>,
        config: PlacedMeshConfig,
    ) -> Self {
        let bindings = config
            .bindings
            .into_iter()
            .map(|binding| (binding.protocol.clone(), binding))
            .collect::<BTreeMap<_, _>>();
        Self {
            inner,
            clock,
            startup_mode: config.startup_mode,
            controller_fallback: config.controller_fallback,
            state: Arc::new(PlacedState::new(
                authority,
                bindings,
                PlacementViewCache::new(config.peer_views),
                config.active_grants,
            )),
        }
    }

    /// A runtime handle to this identity's placement state.
    #[must_use]
    pub fn control(&self) -> PlacedMeshControl<Authority> {
        PlacedMeshControl::new(Arc::clone(&self.state))
    }

    fn controller_view(
        &self,
        request: &RequestBinding,
        grant_expires_at: AuthorityTime,
    ) -> ControllerView {
        match self.inner.responder_authority(request) {
            Some(inner) if inner.hosting.deployment != request.deployment => ControllerView {
                controller: IssuerAuthority::Revoked,
                revision: 0,
                expires_at: grant_expires_at,
            },
            Some(inner) => ControllerView {
                controller: inner.controller,
                revision: inner.hosting.controller_revision,
                expires_at: AuthorityTime(inner.hosting.expires_at.0.min(grant_expires_at.0)),
            },
            None => match (self.controller_fallback, self.inner.assurance()) {
                (
                    ControllerAuthorityFallback::ExplicitTestRevision(revision),
                    IdentityAssurance::SimulatedTestOnly,
                ) => ControllerView {
                    controller: IssuerAuthority::Active { revision },
                    revision,
                    expires_at: grant_expires_at,
                },
                (
                    ControllerAuthorityFallback::ExplicitTestRevision(_),
                    IdentityAssurance::Cryptographic,
                )
                | (ControllerAuthorityFallback::FailClosedRevoked, _) => ControllerView {
                    controller: IssuerAuthority::Revoked,
                    revision: 0,
                    expires_at: grant_expires_at,
                },
            },
        }
    }

    fn live_authority(
        &self,
        request: &RequestBinding,
        grant: &PlacementGrant,
    ) -> OwnedResponderAuthority {
        let view = self.controller_view(request, grant.expires_at());
        let claim = grant.claim();
        OwnedResponderAuthority {
            hosting: HostingGrant {
                deployment: claim.scope.deployment.clone(),
                target: HostedActor {
                    actor: request.scope.actor.clone(),
                    placement: ActorHost {
                        node: claim.holder.node.clone(),
                        runtime: claim.holder.runtime.clone(),
                        generation: 0,
                    },
                },
                controller_revision: view.revision,
                expires_at: view.expires_at,
            },
            controller: view.controller,
            authoritative_epoch: Some(claim.epoch),
        }
    }

    fn observed_authority(
        &self,
        request: &RequestBinding,
        scope: &PlacementScope,
        read: &PlacementRead,
    ) -> OwnedResponderAuthority {
        let Some(Ownership::Held(lease)) = read.row().map(|row| &row.ownership) else {
            return revoked_authority(request, request.deployment.clone(), AuthorityTime(u64::MAX));
        };
        if !belongs_to(scope, &request.deployment, &request.scope.tenant) {
            return revoked_authority(request, request.deployment.clone(), AuthorityTime(u64::MAX));
        }
        let now = self.authority_time();
        match read.check_admission(scope, lease.holder(), PlacementEpochFence::Any) {
            Ok(grant) if now < grant.expires_at() => self.live_authority(request, &grant),
            Ok(_) | Err(PlacementAdmissionRefusal::Expired { .. })
                if hosts(lease.holder(), &request.target) =>
            {
                revoked_authority(
                    request,
                    scope.deployment.clone(),
                    lease.expires_at().min(now),
                )
            }
            Ok(_) | Err(_) => {
                revoked_authority(request, request.deployment.clone(), AuthorityTime(u64::MAX))
            }
        }
    }

    fn active_table(&self) -> Option<&ActiveGrantTable> {
        self.state.session.get().map(|session| &session.table)
    }

    /// Check the bindings, bind the session to `runtime`, and apply the startup mode.
    async fn prepare_own_session(
        &self,
        runtime: &RuntimeSessionId,
        protocols: &[AdvertisedProtocol],
    ) -> Result<(), AuthorizationRefusal> {
        self.state
            .check_bindings(self.inner.deployment(), self.inner.tenant())?;
        let session = self.state.bind(
            &Holder {
                node: self.inner.node_aid().clone(),
                runtime: runtime.clone(),
            },
            protocols,
        )?;
        match self.startup_mode {
            StartupPlacementMode::RequireLiveGrant | StartupPlacementMode::Standby => Ok(()),
            StartupPlacementMode::AcquireOnStart => {
                self.state.acquire_on_start(session, protocols).await
            }
        }
    }
}

/// Backstop for direct `Mesh` and identity users: a cloned [`PlacedMeshControl`] outlives the
/// identity and must not keep acquiring for a runtime whose transport is gone.
impl<Inner: MeshIdentity, Authority: PlacementAuthorityPort, Clock: AuthorityClock> Drop
    for PlacedMeshIdentity<Inner, Authority, Clock>
{
    fn drop(&mut self) {
        self.end_placed_session(PlacedSessionEnd::Closed);
    }
}

/// Controller authority composed with a live grant's expiry.
struct ControllerView {
    controller: IssuerAuthority,
    revision: u64,
    expires_at: AuthorityTime,
}

fn hosts(holder: &Holder, host: &ActorHost) -> bool {
    holder.node == host.node && holder.runtime == host.runtime
}

/// Revoked controller authority for `request`'s own target: `UnauthorizedHost` while
/// `expires_at` is ahead, `GrantExpired` once it has passed.
fn revoked_authority(
    request: &RequestBinding,
    deployment: DeploymentId,
    expires_at: AuthorityTime,
) -> OwnedResponderAuthority {
    OwnedResponderAuthority {
        hosting: HostingGrant {
            deployment,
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

/// An unavailable authority or source gate is not a hosting refusal (`ADR 0001` Law 2).
pub(super) const fn advertisement_refusal(
    refusal: &PlacementAdmissionRefusal,
) -> AuthorizationRefusal {
    match refusal {
        PlacementAdmissionRefusal::Expired { .. } => AuthorizationRefusal::Expired,
        PlacementAdmissionRefusal::StaleEpoch { .. } => AuthorizationRefusal::Stale,
        PlacementAdmissionRefusal::Unavailable | PlacementAdmissionRefusal::GateUnavailable => {
            AuthorizationRefusal::Unavailable(None)
        }
        PlacementAdmissionRefusal::WrongScope
        | PlacementAdmissionRefusal::Vacant { .. }
        | PlacementAdmissionRefusal::WrongHost { .. }
        | PlacementAdmissionRefusal::MissingEpoch
        | PlacementAdmissionRefusal::Frozen(_)
        | PlacementAdmissionRefusal::WrongGate => AuthorizationRefusal::Hosting,
    }
}

impl<Inner: MeshIdentity, Authority: PlacementAuthorityPort, Clock: AuthorityClock> MeshIdentity
    for PlacedMeshIdentity<Inner, Authority, Clock>
{
    type Error = Inner::Error;

    fn node_aid(&self) -> &NodeAid {
        self.inner.node_aid()
    }

    fn principal(&self) -> PrincipalAid {
        self.inner.principal()
    }

    fn grant_issuer(
        &self,
        target: &NodeAid,
        protocol: &crate::ports::identity::ProtocolName,
    ) -> PrincipalAid {
        self.inner.grant_issuer(target, protocol)
    }

    fn authority_revision(
        &self,
        target: &NodeAid,
        protocol: &crate::ports::identity::ProtocolName,
    ) -> u64 {
        self.inner.authority_revision(target, protocol)
    }

    fn deployment(&self) -> &DeploymentId {
        self.inner.deployment()
    }

    fn tenant(&self) -> &TenantId {
        self.inner.tenant()
    }

    fn network(&self) -> &Network {
        self.inner.network()
    }

    fn assurance(&self) -> IdentityAssurance {
        self.inner.assurance()
    }

    fn wire_limits(&self) -> json::Limits {
        self.inner.wire_limits()
    }

    fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, Self::Error>> + Send + 'a {
        self.inner.protect(input)
    }

    fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<Self::Error>>> + Send + 'a
    {
        self.inner.verify(input)
    }

    fn sign_transport_binding(&self, message: &[u8]) -> Result<Bytes, AidSignatureRefusal> {
        self.inner.sign_transport_binding(message)
    }

    fn verify_transport_binding(
        &self,
        proof: &TransportBindingProof,
    ) -> Result<(), AidSignatureRefusal> {
        self.inner.verify_transport_binding(proof)
    }

    fn verify_aid_signature(&self, claimed: AidSignature<'_>) -> Result<(), AidSignatureRefusal> {
        self.inner.verify_aid_signature(claimed)
    }

    fn key_events(&self) -> Option<Bytes> {
        self.inner.key_events()
    }

    fn admission_grant(&self) -> Option<Bytes> {
        self.inner.admission_grant()
    }

    fn authorize_router(&self, router: &NodeAid) -> Result<(), AuthorizationRefusal> {
        self.inner.authorize_router(router)
    }

    fn authorize_inbound(
        &self,
        claims: &EvidenceClaims,
        request: &RequestBinding,
    ) -> Result<(), AuthorizationDenial> {
        self.inner.authorize_inbound(claims, request)
    }

    fn authorize_forwarding(
        &self,
        claims: &EvidenceClaims,
        request: &RequestBinding,
    ) -> Result<(), ForwardingRefusal> {
        self.inner.authorize_forwarding(claims, request)
    }

    /// The later of the inner identity's epoch and the placement high-water, fencing this node's
    /// advertisements: observing the first grant never regresses an epoch this node has already
    /// advertised (card #910). Topic publications carry
    /// [`MeshIdentity::topic_publication_epoch`] instead.
    fn discovery_epoch(&self) -> DiscoveryEpoch {
        let inner = self.inner.discovery_epoch();
        self.active_table()
            .and_then(ActiveGrantTable::high_water_epoch)
            .map_or(inner, |epoch| {
                inner.max(DiscoveryEpoch::Fenced(epoch.get()))
            })
    }

    fn discovery_ttl_millis(&self) -> NonZeroU64 {
        self.inner.discovery_ttl_millis()
    }

    /// The later of the placement clock and the inner identity's clock; both must count ticks in
    /// the one authority time domain the placement authority stamps its rows with.
    fn authority_time(&self) -> AuthorityTime {
        AuthorityTime(self.clock.now().0.max(self.inner.authority_time().0))
    }

    fn advertisement_expires_at(&self) -> AuthorityTime {
        self.inner.advertisement_expires_at()
    }

    fn route_cache_config(&self) -> RouteCacheConfig {
        self.inner.route_cache_config()
    }

    /// Every advertised actor protocol needs a live grant on its bound scope. An
    /// `job/<queue>` route needs none: its actor is controlled by this node's own AID and
    /// its key names this node, so no other node can contend for it (card #902).
    fn authorize_advertisement(
        &self,
        advertisement: &NodeAdvertisement,
    ) -> Result<(), AuthorizationRefusal> {
        self.inner.authorize_advertisement(advertisement)?;
        let AdvertisementRoute::Direct(direct) = advertisement.route() else {
            return Err(AuthorizationRefusal::Hosting);
        };
        let table = self.active_table().ok_or(AuthorizationRefusal::Hosting)?;
        let scopes = direct
            .protocols()
            .iter()
            .filter(|entry| !is_job_protocol(&entry.protocol))
            .map(|entry| {
                self.state
                    .scope(&entry.protocol)
                    .filter(|scope| {
                        belongs_to(scope, advertisement.deployment(), advertisement.tenant())
                    })
                    .cloned()
            })
            .collect::<Option<Vec<_>>>()
            .ok_or(AuthorizationRefusal::Hosting)?;
        table
            .check_advertisement(AdvertisementGrantCheck {
                node: advertisement.node(),
                runtime: advertisement.runtime(),
                advertised_epoch: advertisement.version().epoch,
                scopes: &scopes,
                now: self.authority_time(),
            })
            .map_err(|refusal| advertisement_refusal(&refusal))?;
        Ok(())
    }

    fn authorize_redirect(&self, from: &NodeAid, to: &NodeAid) -> Result<(), AuthorizationRefusal> {
        self.inner.authorize_redirect(from, to)
    }

    fn query_limits(&self) -> QueryLimits {
        self.inner.query_limits()
    }

    fn authorize_hosting(
        &self,
        binding: &RequestBinding,
        expected_epoch: ExpectedEpoch,
    ) -> Result<Option<OwnershipEpoch>, ResponderGrantRefusal> {
        let _inner_epoch = self.inner.authorize_hosting(binding, ExpectedEpoch::Any)?;
        let table = self
            .active_table()
            .ok_or(ResponderGrantRefusal::UnauthorizedHost)?;
        if !hosts(&table.local_holder(), &binding.target) {
            return Err(ResponderGrantRefusal::UnauthorizedHost);
        }
        let scope = self
            .state
            .scope(&binding.scope.protocol)
            .filter(|scope| belongs_to(scope, &binding.deployment, &binding.scope.tenant))
            .ok_or(ResponderGrantRefusal::UnauthorizedHost)?;
        let grant = table.check_live(scope, self.authority_time(), expected_epoch.into())?;
        Ok(Some(grant.claim().epoch))
    }

    /// Always `Some`: an unmapped, missing, vacant, frozen, unavailable, or foreign-expired
    /// observation is a revoked authority on the request's own target, never `None`.
    fn responder_authority(&self, request: &RequestBinding) -> Option<OwnedResponderAuthority> {
        let Some(scope) = self.state.scope(&request.scope.protocol) else {
            return Some(revoked_authority(
                request,
                request.deployment.clone(),
                AuthorityTime(u64::MAX),
            ));
        };
        Some(self.state.views.observed(scope).map_or_else(
            || revoked_authority(request, request.deployment.clone(), AuthorityTime(u64::MAX)),
            |read| self.observed_authority(request, scope, &read),
        ))
    }

    fn authorize_topic(&self, request: &TopicAuthorityRequest) -> Result<(), AuthorizationRefusal> {
        self.inner.authorize_topic(request)
    }

    fn authorize_topic_subscribe(
        &self,
        subscriber: &CallerSession,
        topic: &TopicName,
    ) -> Result<(), AuthorizationDenial> {
        self.inner.authorize_topic_subscribe(subscriber, topic)
    }

    fn authorize_inbound_publication(
        &self,
        claims: &EvidenceClaims,
        binding: &TopicPublicationBinding,
    ) -> Result<(), AuthorizationDenial> {
        self.inner.authorize_inbound_publication(claims, binding)
    }

    fn topic_grant_issuer(&self, topic: &TopicName) -> PrincipalAid {
        self.inner.topic_grant_issuer(topic)
    }

    fn topic_authority_revision(&self, topic: &TopicName) -> u64 {
        self.inner.topic_authority_revision(topic)
    }

    fn topic_publication_expires_at(&self, topic: &TopicName) -> AuthorityTime {
        self.inner.topic_publication_expires_at(topic)
    }

    /// The inner identity's epoch, never the placement high-water: topic authority belongs to
    /// the inner identity alone, so a rising actor grant epoch must not fence publications
    /// still in flight (card #904).
    fn topic_publication_epoch(&self) -> DiscoveryEpoch {
        self.inner.topic_publication_epoch()
    }

    async fn prepare_placed_session<'a>(
        &'a self,
        runtime: &'a RuntimeSessionId,
        protocols: &'a [AdvertisedProtocol],
    ) -> Result<(), AuthorizationRefusal> {
        self.inner
            .prepare_placed_session(runtime, protocols)
            .await?;
        let prepared = self.prepare_own_session(runtime, protocols).await;
        if prepared.is_err() {
            self.inner.abandon_placed_session().await;
        }
        prepared
    }

    async fn abandon_placed_session(&self) {
        // `abandon_session` ends this layer first; fence the nested layers before its releases.
        self.inner.end_placed_session(PlacedSessionEnd::Abandoned);
        self.state.abandon_session().await;
        self.inner.abandon_placed_session().await;
    }

    fn end_placed_session(&self, end: PlacedSessionEnd) {
        self.state.end(end);
        self.inner.end_placed_session(end);
    }

    fn advertisable_protocols(
        &self,
        phase: DiscoveryPublishPhase,
        declared: Vec<AdvertisedProtocol>,
    ) -> Vec<AdvertisedProtocol> {
        let declared = self.inner.advertisable_protocols(phase, declared);
        let filtered = matches!(phase, DiscoveryPublishPhase::Republish)
            || matches!(self.startup_mode, StartupPlacementMode::Standby);
        if !filtered {
            return declared;
        }
        let Some(table) = self.active_table() else {
            return Vec::new();
        };
        let now = self.authority_time();
        declared
            .into_iter()
            .filter(|entry| {
                self.state.scope(&entry.protocol).is_some_and(|scope| {
                    table
                        .check_live(scope, now, PlacementEpochFence::Any)
                        .is_ok()
                })
            })
            .collect()
    }
}
