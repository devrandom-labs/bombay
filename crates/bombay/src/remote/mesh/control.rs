//! Runtime [`MeshControl`] handle for roaming LAN fail-back, validated
//! dynamic connect-endpoint updates, and immediate principal revocation
//! eviction (`B11`).

use core::fmt;
use core::time::Duration;
use std::sync::{Arc, PoisonError};

use zenoh::session::EndpointReprobeOutcome;

use super::super::job::{JobExposure, JobResponder, ZenohJobTransport};
use super::super::network::ConnectEndpoints;
use super::super::topic::TopicSubscriptionAdmission;
use super::errors::{MeshStartupError, RemoteCallError};
use super::{Mesh, MeshIdentity};
use crate::domain::auth::{
    EvidenceClaims, PrincipalEviction, ProofEvidence, ReplayWindow, RevocationFloors,
};
#[cfg(all(test, not(bombay_layer_check)))]
use crate::ports::identity::RuntimeSessionId;
use crate::ports::identity::{
    AuthorityFloor, AuthorityRevision, AuthorizationRefusal, NodeAid, PrincipalAid, RequestBinding,
    RevocationFloorState,
};
use crate::ports::job::JobQueueName;
use crate::ports::topic::{TopicAuthorityRequest, TopicName, TopicPublicationBinding};

/// Outcome of probing higher-priority connect endpoints on a live mesh session (`B11`).
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EndpointSelectionReport {
    /// Session is already connected to its highest-priority configured endpoint.
    AlreadyPreferred { endpoint: Box<str> },
    /// Migrated the live session link to a higher-priority reachable endpoint
    /// while preserving runtime identity and active declarations.
    Migrated {
        previous: Option<Box<str>>,
        selected: Box<str>,
    },
    /// No higher-priority endpoint responded within the probe timeout; current
    /// connectivity was left intact.
    NoPreferredReachable { current: Option<Box<str>> },
}

/// Summary of cached sessions, routes, and live topic handles purged by
/// [`MeshControl::evict_principal`] (`B11`).
#[must_use]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct EvictionReport {
    /// Caller runtime sessions removed from this node's `ReplayWindow`.
    pub evicted_replay_sessions: usize,
    /// Cached discovery route slots removed from this node's `RouteCache`.
    pub evicted_routes: usize,
    /// Active local topic publisher/subscriber handles revoked and torn down.
    pub evicted_topic_handles: usize,
    /// Whether the node-wide revocation floors still tell principals apart.
    pub floor_state: RevocationFloorState,
}

/// Outcome of [`MeshControl::evict_topic_subscriber`] (`B18`).
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TopicSubscriberEvictionReport {
    /// Local subscriber handles that were revoked and whose teardown finished.
    pub evicted_local_subscribers: usize,
    /// How many of those handles failed to undeclare from the transport. They
    /// deliver nothing more, but peers may still see their declaration.
    pub failed_local_teardowns: usize,
    /// Remote runtime sessions whose admission this eviction ended or whose live
    /// delivery it cut. Sessions that an earlier eviction cut are not counted again.
    /// The node knows only the sessions that asked it for admission, called it or were
    /// discovered by it, so this is a lower bound.
    pub known_remote_sessions: usize,
    /// Whether the floors that apply to this topic still tell its subscribers apart.
    pub floor_state: RevocationFloorState,
}

/// Why a live [`MeshControl`] transport operation was refused (`B11`).
#[derive(Debug, thiserror::Error)]
pub enum MeshControlError {
    /// Endpoint probe timeout must be strictly positive.
    #[error("endpoint probe timeout must be non-zero")]
    ZeroProbeTimeout,
    /// Underlying transport session refused the endpoint operation (for example, closed session).
    #[error("mesh transport session refused endpoint control operation")]
    Transport(#[source] Box<dyn core::error::Error + Send + Sync>),
}

/// Cloneable runtime control handle for an application's live mTLS mesh (`B11`).
///
/// Obtained via [`OpenApp::mesh_control`](crate::OpenApp::mesh_control); it stays valid while
/// the application runs.
pub struct MeshControl<Id: MeshIdentity> {
    mesh: Arc<Mesh<Id>>,
}

impl<Id: MeshIdentity> Clone for MeshControl<Id> {
    fn clone(&self) -> Self {
        Self {
            mesh: Arc::clone(&self.mesh),
        }
    }
}

impl<Id: MeshIdentity> fmt::Debug for MeshControl<Id> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MeshControl")
            .field("node", self.mesh.identity_ref().node_aid())
            .field("deployment", self.mesh.identity_ref().deployment())
            .finish_non_exhaustive()
    }
}

impl<Id: MeshIdentity> MeshControl<Id> {
    /// Standard probe timeout for endpoint reachability and migration (`2 s`).
    pub const DEFAULT_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

    pub(crate) const fn new(mesh: Arc<Mesh<Id>>) -> Self {
        Self { mesh }
    }

    /// Probe higher-priority configured endpoints in [`ConnectStrategy::PriorityFailover`](super::super::ConnectStrategy::PriorityFailover)
    /// using [`Self::DEFAULT_PROBE_TIMEOUT`] and migrate cleanly if reachable.
    ///
    /// # Errors
    /// Returns [`MeshControlError::Transport`] if the underlying mesh session is closed.
    pub async fn reprobe_preferred_endpoints(
        &self,
    ) -> Result<EndpointSelectionReport, MeshControlError> {
        self.reprobe_preferred_endpoints_with_timeout(Self::DEFAULT_PROBE_TIMEOUT)
            .await
    }

    /// Probe higher-priority configured endpoints with an explicit `probe_timeout`
    /// and migrate cleanly if reachable while preserving runtime identity and
    /// active declarations.
    ///
    /// # Errors
    /// Returns [`MeshControlError::ZeroProbeTimeout`] when `probe_timeout` is zero,
    /// or [`MeshControlError::Transport`] if the underlying mesh session refuses the probe.
    pub async fn reprobe_preferred_endpoints_with_timeout(
        &self,
        probe_timeout: Duration,
    ) -> Result<EndpointSelectionReport, MeshControlError> {
        if probe_timeout.is_zero() {
            return Err(MeshControlError::ZeroProbeTimeout);
        }
        let outcome = self
            .mesh
            .session_ref()
            .native()
            .reprobe_preferred_endpoints(probe_timeout)
            .await
            .map_err(MeshControlError::Transport)?;
        Ok(match outcome {
            EndpointReprobeOutcome::AlreadyPreferred { endpoint } => {
                EndpointSelectionReport::AlreadyPreferred {
                    endpoint: strip_tls_scheme(&endpoint),
                }
            }
            EndpointReprobeOutcome::Migrated { previous, selected } => {
                EndpointSelectionReport::Migrated {
                    previous: previous.as_deref().map(strip_tls_scheme),
                    selected: strip_tls_scheme(&selected),
                }
            }
            EndpointReprobeOutcome::NoPreferredReachable { current } => {
                EndpointSelectionReport::NoPreferredReachable {
                    current: current.as_deref().map(strip_tls_scheme),
                }
            }
        })
    }

    /// Replace configured mTLS connect addresses at runtime with pre-validated
    /// [`ConnectEndpoints`] using [`Self::DEFAULT_PROBE_TIMEOUT`], returning
    /// the active connected endpoint address when connected.
    ///
    /// # Errors
    /// Returns [`MeshControlError::Transport`] if the session refuses the update.
    pub async fn update_connect_endpoints(
        &self,
        endpoints: ConnectEndpoints,
    ) -> Result<Option<Box<str>>, MeshControlError> {
        self.update_connect_endpoints_with_timeout(endpoints, Self::DEFAULT_PROBE_TIMEOUT)
            .await
    }

    /// Replace configured mTLS connect addresses at runtime with pre-validated
    /// [`ConnectEndpoints`] and an explicit `probe_timeout`.
    ///
    /// # Errors
    /// Returns [`MeshControlError::ZeroProbeTimeout`] or [`MeshControlError::Transport`].
    pub async fn update_connect_endpoints_with_timeout(
        &self,
        endpoints: ConnectEndpoints,
        probe_timeout: Duration,
    ) -> Result<Option<Box<str>>, MeshControlError> {
        if probe_timeout.is_zero() {
            return Err(MeshControlError::ZeroProbeTimeout);
        }
        let selected = self
            .mesh
            .session_ref()
            .native()
            .update_connect_endpoints(endpoints.into_locator_strings(), probe_timeout)
            .await
            .map_err(MeshControlError::Transport)?;
        Ok(selected.as_deref().map(strip_tls_scheme))
    }

    /// Immediately purge replay-window sessions, cached discovery routes,
    /// targeted peer discovery subscriptions, and active topic handles for
    /// `revoked`, while recording a monotonic `min_authority_revision` floor
    /// that blocks any inbound RPC, topic admission, or topic publication from
    /// `revoked` carrying `authority_revision < min_authority_revision` (`B11`).
    ///
    /// Remote sessions that a topic admission below the floor let in stop receiving that
    /// topic at once, as for [`Self::evict_topic_subscriber`]. A session that subscribed
    /// without asking this node for admission keeps receiving. End it with that method
    /// first, because this one also forgets the sessions that it would look up.
    ///
    /// The node keeps a bounded number of floors. See
    /// [`RevocationFloorState::Saturated`] for what it refuses beyond that bound, and
    /// [`Self::replay_floor_state`] to watch for it.
    ///
    /// A finite floor does not touch the links of `revoked`, which carry no revision. A
    /// permanent one does ([`Self::evict_principal_permanently`]). When `revoked` issues this
    /// mesh's admission grants, any floor cuts off every member that it admitted.
    ///
    /// Floors live in memory and start empty when the node restarts. Your identity
    /// provider must therefore refuse revoked authority on its own; an eviction only
    /// makes a running node refuse it at once.
    pub async fn evict_principal(
        &self,
        revoked: PrincipalAid,
        min_authority_revision: AuthorityRevision,
    ) -> EvictionReport {
        self.mesh
            .evict_principal(&revoked, AuthorityFloor::AtLeast(min_authority_revision))
            .await
    }

    /// Permanently evict `revoked` on this running node, refusing every authority
    /// revision including `AuthorityRevision::new(u64::MAX)` (`AuthorityFloor::Revoked`).
    ///
    /// If `revoked` is a node, this node also refuses its next TLS handshake and drops every
    /// frame it sends over a link that is already open. It gets no signed denial: its calls
    /// end without a reply.
    ///
    /// Floors are bounded to 4,096 distinct principals per node; finite floors are
    /// displaced before permanent ones, and if every slot holds a permanent revocation
    /// an additional displacement saturates `overflow_floor` to [`AuthorityFloor::Revoked`]
    /// (failing closed until node restart). Check [`EvictionReport::floor_state`] and
    /// ensure your identity provider enforces durable revocation across restarts.
    pub async fn evict_principal_permanently(&self, revoked: PrincipalAid) -> EvictionReport {
        self.mesh
            .evict_principal(&revoked, AuthorityFloor::Revoked)
            .await
    }

    /// Revoke `subscriber` on `topic` only (`B18`).
    ///
    /// Local subscriber handles that rest on this authority below
    /// `min_authority_revision` end with `Revoked(Stale)`, and their transport
    /// subscriptions are undeclared before this returns. From then on this node
    /// refuses to open such a handle, and answers a peer's admission or replay
    /// request below the floor with a signed denial. A subscriber acting under
    /// another principal's grant carries no revision of its own, so any non-zero
    /// floor refuses it.
    ///
    /// RPC, publishers and every other topic keep working. This node also stops sending
    /// `topic` to every remote session it knows for `subscriber`, whether or not that
    /// session closes its own subscription. Publications already being sent can still
    /// arrive. Delivery resumes when this node admits the session on `topic` again at the
    /// floor or above, which needs an open publisher with a verified
    /// [`TopicSubscriberGate`](crate::ports::topic::TopicSubscriberGate).
    ///
    /// Two kinds of session are not cut: one that reaches this node through a router,
    /// which only an eviction on that router can cut, and one that this node does not know
    /// yet, such as a new session after the subscriber restarted. Evict again once it is
    /// known. A session that has already called this node at the floor or above, on its
    /// own authority, needs no cut and keeps receiving unless its admission on `topic` is
    /// older than the floor.
    ///
    /// A cut enforces the revocation against honest and stale peers, not against one that
    /// lies about its runtime. [`CallerSession::runtime`] is what the caller declares, and
    /// nothing binds it to the transport link the request came over. So that a revoked
    /// caller cannot get another peer cut, this node never cuts a runtime that a second
    /// principal has also called as or advertised. That spares a revoked session too when
    /// another principal names its runtime, or when its own principal differs from the
    /// AID of the discovered node it runs on. An admitted principal that names a cut
    /// runtime also resumes its delivery. Recovery through this node needs
    /// [`TopicSubscriberGate::Verified`].
    ///
    /// [`CallerSession::runtime`]: crate::ports::identity::CallerSession::runtime
    /// [`TopicSubscriberGate::Verified`]: crate::ports::topic::TopicSubscriberGate::Verified
    ///
    /// Each topic keeps its own bounded floors, so revocations on one topic never make
    /// another refuse anyone. Only topics beyond the first 256 revoked on share floors
    /// with each other. [`Self::topic_subscriber_floor_state`] reports saturation.
    ///
    /// Floors live in memory and start empty when the node restarts. Your identity
    /// provider must therefore refuse revoked authority on its own; an eviction only
    /// makes a running node refuse it at once.
    pub async fn evict_topic_subscriber(
        &self,
        topic: TopicName,
        subscriber: PrincipalAid,
        min_authority_revision: AuthorityRevision,
    ) -> TopicSubscriberEvictionReport {
        self.mesh
            .evict_topic_subscriber(
                &topic,
                &subscriber,
                AuthorityFloor::AtLeast(min_authority_revision),
            )
            .await
    }

    /// Permanently revoke `subscriber` on `topic`, refusing every authority revision
    /// including `u64::MAX` and cutting live delivery (`AuthorityFloor::Revoked`).
    ///
    /// Per-topic subscriber floors are bounded to 1,024 entries (with topics beyond the
    /// first 256 sharing one bounded table). Finite floors are displaced before permanent
    /// ones; if every slot holds a permanent revocation, saturation fails closed to
    /// [`AuthorityFloor::Revoked`] until node restart. Check
    /// [`TopicSubscriberEvictionReport::floor_state`] and enforce durable revocation in
    /// your identity provider.
    pub async fn evict_topic_subscriber_permanently(
        &self,
        topic: TopicName,
        subscriber: PrincipalAid,
    ) -> TopicSubscriberEvictionReport {
        self.mesh
            .evict_topic_subscriber(&topic, &subscriber, AuthorityFloor::Revoked)
            .await
    }

    /// This run of the node, as its peers name it.
    #[cfg(all(test, not(bombay_layer_check)))]
    pub(crate) fn runtime(&self) -> &RuntimeSessionId {
        self.mesh.runtime_ref()
    }

    /// The worker that sends each job to the peer `resolver` names, over this
    /// application's mesh.
    #[must_use]
    pub fn job_transport<Resolver>(&self, resolver: Resolver) -> ZenohJobTransport<Id, Resolver> {
        ZenohJobTransport::new(Arc::clone(&self.mesh), resolver)
    }

    /// Let peers send jobs of `queue` to `responder` over this application's mesh.
    ///
    /// # Errors
    /// Returns [`MeshStartupError::NotReady`] before the application runs, or why the route
    /// was not declared.
    pub async fn expose_jobs<R: JobResponder>(
        &self,
        queue: &JobQueueName,
        responder: R,
    ) -> Result<JobExposure<Id>, MeshStartupError> {
        self.mesh.expose_jobs(queue, responder).await
    }

    /// Filter the exposed protocols by this node's authority again and publish the signed
    /// discovery advertisement anew.
    ///
    /// # Errors
    /// Returns [`MeshStartupError`] if signing or publishing the advertisement fails.
    pub async fn republish_discovery(&self) -> Result<(), MeshStartupError> {
        self.mesh.republish_discovery().await
    }

    /// Query a publisher node's signed topic subscriber admission & replay gate (`B6`).
    ///
    /// # Errors
    /// Returns [`RemoteCallError`] if the peer is unreachable, denies admission, or times out.
    pub async fn request_topic_subscription_admission(
        &self,
        publisher: &NodeAid,
        topic: &TopicName,
        after_sequence: Option<u64>,
        timeout: Duration,
    ) -> Result<TopicSubscriptionAdmission, RemoteCallError> {
        Arc::clone(&self.mesh)
            .request_topic_subscription_admission(publisher, topic, after_sequence, timeout)
            .await
    }

    /// Whether the node-wide floors of [`Self::evict_principal`] still tell principals
    /// apart (`B11`). Only a restart leaves [`RevocationFloorState::Saturated`], and it
    /// also forgets every floor.
    pub fn replay_floor_state(&self) -> RevocationFloorState {
        self.mesh.replay_floor_state()
    }

    /// Whether the floors of [`Self::evict_topic_subscriber`] that apply to `topic` still
    /// tell its subscribers apart (`B18`). Only a restart leaves
    /// [`RevocationFloorState::Saturated`], and it also forgets every floor. A closed node
    /// keeps no topic floors and reports [`RevocationFloorState::Exact`].
    pub fn topic_subscriber_floor_state(&self, topic: &TopicName) -> RevocationFloorState {
        self.mesh.topic_subscriber_floor_state(topic)
    }
}

fn strip_tls_scheme(endpoint: &str) -> Box<str> {
    endpoint.strip_prefix("tls/").unwrap_or(endpoint).into()
}

pub(crate) fn check_request_authority_revision(
    replay: &ReplayWindow,
    binding: &RequestBinding,
    claims: &EvidenceClaims,
) -> Result<(), AuthorizationRefusal> {
    check_request_floors(
        replay.revocation_floors(),
        binding,
        claims,
        PrincipalAid::clone,
    )
}

/// Check every principal that `binding` draws authority from against `floors`,
/// where `key_of` names the floor that applies to a principal.
pub(crate) fn check_request_floors<Key: Ord + Clone>(
    floors: &RevocationFloors<Key>,
    binding: &RequestBinding,
    claims: &EvidenceClaims,
    key_of: impl Fn(&PrincipalAid) -> Key,
) -> Result<(), AuthorizationRefusal> {
    floors.check(
        &key_of(&binding.grant_issuer),
        AuthorityRevision::new(binding.authority_revision),
    )?;
    if let ProofEvidence::Request { delegation, .. } = &claims.proof {
        for grant in delegation.grants() {
            floors.check(
                &key_of(&grant.issuer),
                AuthorityRevision::new(grant.issuer_revision),
            )?;
        }
    }
    if binding.caller.principal != binding.grant_issuer
        && floors.is_evicted(&key_of(&binding.caller.principal))
    {
        return Err(AuthorizationRefusal::Stale);
    }
    if let Some(provenance) = &binding.forwarding {
        for hop in provenance.hops() {
            if floors.is_evicted(&key_of(&PrincipalAid::from(hop.gateway.clone()))) {
                return Err(AuthorizationRefusal::Stale);
            }
        }
    }
    Ok(())
}

impl<Id: MeshIdentity> Mesh<Id> {
    pub(crate) fn check_topic_publication_revision(
        &self,
        binding: &TopicPublicationBinding,
    ) -> Result<(), AuthorizationRefusal> {
        let replay = self
            .replay_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        replay.check_authority_revision(
            &binding.grant_issuer,
            AuthorityRevision::new(binding.authority_revision),
        )?;
        let publisher_node = PrincipalAid::from(binding.publisher.node.clone());
        for principal in [
            &binding.publisher.principal,
            &publisher_node,
            &binding.publisher.actor.controller,
        ] {
            if principal != &binding.grant_issuer && replay.is_principal_evicted(principal) {
                return Err(AuthorizationRefusal::Stale);
            }
        }
        Ok(())
    }

    /// Whether this node itself revoked an identifier that `request` would publish under.
    ///
    /// A finite floor leaves the decision to the peers that receive a publication, and to the
    /// next eviction, which ends the handles below the floor.
    pub(crate) fn check_publish_authority(
        &self,
        request: &TopicAuthorityRequest,
    ) -> Result<(), AuthorizationRefusal> {
        let node = PrincipalAid::from(self.identity_ref().node_aid().clone());
        let revoked = self.revocations().reader.with(|revocations| {
            [
                &request.grant_issuer,
                &request.principal,
                &request.actor.controller,
                &node,
            ]
            .into_iter()
            .any(|principal| revocations.is_revoked(principal))
        });
        if revoked {
            Err(AuthorizationRefusal::Stale)
        } else {
            Ok(())
        }
    }

    pub(crate) async fn evict_principal(
        &self,
        revoked: &PrincipalAid,
        floor: impl Into<AuthorityFloor>,
    ) -> EvictionReport {
        let floor = floor.into();
        let PrincipalEviction {
            evicted_sessions,
            effective_floor,
        } = {
            let mut replay = self
                .replay_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let eviction = replay.evict_principal_floor(revoked, floor);
            // Published under the lock, so that a slower eviction never hides a newer one.
            self.revocations()
                .writer
                .publish(replay.revocation_floors().view());
            eviction
        };
        if effective_floor == AuthorityFloor::Revoked {
            self.dialed_ref().retire_node(revoked).await;
        }
        // Members keep no place in a mesh whose issuer is no longer trusted to admit them.
        let mut cut_off = self.links_ref().admitted_by(revoked);
        cut_off.push(revoked.clone());
        let evicted_nodes: Vec<_> = {
            let mut routes = self
                .route_cache_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            cut_off
                .iter()
                .filter_map(|principal| routes.evict_principal(principal))
                .collect()
        };
        let evicted_routes = evicted_nodes.len();
        for node in evicted_nodes {
            self.retire_peer_subscription_if_evicted_await(&node).await;
        }
        // An earlier or displaced floor can be higher than this call's.
        let evicted_topic_handles = self.evict_topic_tasks_for_principal(revoked, effective_floor);
        EvictionReport {
            evicted_replay_sessions: evicted_sessions,
            evicted_routes,
            evicted_topic_handles,
            floor_state: self.replay_floor_state(),
        }
    }

    pub(crate) fn replay_floor_state(&self) -> RevocationFloorState {
        self.replay_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .revocation_floors()
            .state()
    }
}
