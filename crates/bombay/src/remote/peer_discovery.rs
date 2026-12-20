//! Authenticated AID-anchored peer discovery, targeted per-peer subscriptions,
//! signed withdrawals, gateway discovery bundles, and bounded [`RouteCache`]
//! wiring for [`Mesh`] (`DISC-02, 05..08`).

use core::fmt;
use core::num::NonZeroU64;
use core::time::Duration;
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::{MutexGuard, mpsc, oneshot};
use zenoh::qos::CongestionControl;
use zenoh::query::{ConsolidationMode, Query, QueryTarget};

pub(crate) use super::envelope::SignedDiscovery;
#[cfg(all(test, not(bombay_layer_check)))]
pub(crate) use super::envelope::encode_gateway_discovery_bundle;
use super::envelope::{
    DiscoveredForwardRoute, decode_gateway_discovery_bundle, max_gateway_discovery_bundle_bytes,
};
use super::forwarding::gateway_discover_key;
use super::ingress::Charged;
use super::key::{self, QueryKey};
use super::mesh::{
    Exposure, Mesh, MeshCloseError, MeshIdentity, MeshStartupError, RemoteCallError, RemoteRefusal,
    Retaining, RouteCompleteness, node_key, retaining,
};
pub(crate) use super::peer_subscriptions::PeerSubscriptions;
use super::{discovery, json};
use crate::domain::auth::ConcreteSegmentError;
use crate::ports::identity::{
    AdvertisedProtocol, AdvertisementEndpoint, AdvertisementLimits, AdvertisementRoute,
    AdvertisementRouteInput, AdvertisementVersion, AdvertisementWithdrawal, AuthorityTime,
    CompatibilityRefusal, CompatibilityRequirement, DeploymentId, DiscoveryEpoch,
    ForwardingSupport, IdentityStartupError, NodeAdvertisement, NodeAdvertisementInput, NodeAid,
    ProofEvidence, ProofSubject, ProtectionInput, RouteCache, RouteResolution, RouteTime,
    RouteUpdateOutcome, RuntimeSessionId, VerificationContext, VerificationInput,
    check_compatibility, check_gateway_compatibility,
};

/// Default discovery advertisement hint TTL (30 seconds).
pub const DEFAULT_DISCOVERY_TTL_MILLIS: NonZeroU64 =
    const { NonZeroU64::new(30_000).expect("positive discovery ttl") };

const DISCOVERY_PUSH_PREFIX: &str = "bombay/v1-disc";

/// Why a discovery withdrawal could not be prepared or published during teardown.
#[derive(Debug)]
enum WithdrawalError {
    Assurance,
    SequenceExhausted,
    Encode(serde_json::Error),
    WireLimits(json::Error),
    Key(key::Error),
}

impl fmt::Display for WithdrawalError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Assurance => {
                formatter.write_str("identity assurance changed before discovery withdrawal")
            }
            Self::SequenceExhausted => {
                formatter.write_str("discovery advertisement sequence exhausted before withdrawal")
            }
            Self::Encode(_) => formatter.write_str("discovery withdrawal could not be encoded"),
            Self::WireLimits(_) => {
                formatter.write_str("discovery withdrawal exceeded configured wire limits")
            }
            Self::Key(_) => formatter.write_str("discovery withdrawal route key was refused"),
        }
    }
}

impl std::error::Error for WithdrawalError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Assurance | Self::SequenceExhausted => None,
            Self::Encode(cause) => Some(cause),
            Self::WireLimits(cause) => Some(cause),
            Self::Key(cause) => Some(cause),
        }
    }
}

/// Concrete Zenoh key for targeted per-peer discovery pushes and withdrawals:
/// `bombay/v1-disc/<deployment>/<node>`.
pub(crate) fn discovery_push_key(
    deployment: &DeploymentId,
    node: &NodeAid,
) -> Result<QueryKey, key::Error> {
    QueryKey::try_from(format!(
        "{DISCOVERY_PUSH_PREFIX}/{}/{}",
        deployment.as_str(),
        node.to_qb64()
    ))
}

/// Authorized and signed local node advertisement ready for Phase C publication.
#[derive(Debug)]
pub(crate) struct PreparedDiscovery {
    pub(crate) advertisement: NodeAdvertisement,
    pub(crate) signed: SignedDiscovery,
}

/// Why a discovery publication update was refused after shutdown withdrawal.
#[derive(Debug)]
pub(super) struct DiscoveryWithdrawnError;

impl fmt::Display for DiscoveryWithdrawnError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("node discovery has already been withdrawn")
    }
}

impl std::error::Error for DiscoveryWithdrawnError {}

/// Lifecycle state of this node's own discovery publication.
pub(crate) enum DiscoveryPublication {
    Unpublished,
    Published {
        advertisement: Box<NodeAdvertisement>,
        signed: Arc<Mutex<SignedDiscovery>>,
        exposure: Exposure,
    },
    Withdrawn,
}

/// Resolved remote call target `(node, runtime, target_epoch)` cloned out of [`RouteCache`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct ResolvedTarget {
    pub(super) node: NodeAid,
    pub(super) runtime: RuntimeSessionId,
    pub(super) target_epoch: DiscoveryEpoch,
    /// Cached addressed and intermediate redirect hops, invalidated with a stale target (`PLACE-11`).
    pub(super) redirect_hops: Vec<ResolvedRedirectHop>,
}

/// One cached redirect hop's node and the runtime its active advertisement named.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct ResolvedRedirectHop {
    pub(super) node: NodeAid,
    pub(super) runtime: RuntimeSessionId,
}

/// The addressed node and every intermediate hop before the redirect target, with active runtimes.
fn redirect_hops(
    cache: &RouteCache,
    addressed: &NodeAid,
    redirect_path: &[NodeAid],
) -> Vec<ResolvedRedirectHop> {
    let Some((_target, intermediate)) = redirect_path.split_last() else {
        return Vec::new();
    };
    core::iter::once(addressed)
        .chain(intermediate)
        .filter_map(|node| {
            cache
                .active_runtime(node)
                .map(|runtime| ResolvedRedirectHop {
                    node: node.clone(),
                    runtime: runtime.clone(),
                })
        })
        .collect()
}

/// Verified discovery message and its proof expiry bound.
pub(super) struct VerifiedDiscovery {
    pub(super) message: discovery::DiscoveryMessage,
    pub(super) proof_expires_at: AuthorityTime,
}

enum DirectResolveStep {
    Ready {
        target: ResolvedTarget,
        redirect_path: Box<[NodeAid]>,
    },
    Pull {
        node: NodeAid,
        redirect_path: Box<[NodeAid]>,
    },
    Incompatible(CompatibilityRefusal),
    RedirectLoop,
    RedirectLimitExceeded,
}

#[derive(Debug)]
pub(super) enum GatewayBundleAdmission {
    Ready(DiscoveredForwardRoute),
    Incompatible(CompatibilityRefusal),
    Ignore,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PullAdmission {
    Admitted,
    NotAdmitted,
}

struct PullIngest {
    admission: PullAdmission,
    evicted: Option<NodeAid>,
}

struct VerifiedAdvertisement {
    advertisement: NodeAdvertisement,
    expires_at: AuthorityTime,
}

struct GatewayCacheCommit {
    both_fresh: bool,
    evicted_first: Option<NodeAid>,
    evicted_second: Option<NodeAid>,
}

const fn is_fresh_update(outcome: RouteUpdateOutcome) -> bool {
    matches!(
        outcome,
        RouteUpdateOutcome::Accepted | RouteUpdateOutcome::Refreshed
    )
}

const fn segment_error_to_key_error(cause: ConcreteSegmentError) -> key::Error {
    match cause {
        ConcreteSegmentError::TooLong => key::Error::TooLong,
        ConcreteSegmentError::EmptySegment => key::Error::EmptySegment,
        ConcreteSegmentError::TraversalSegment => key::Error::TraversalSegment,
        ConcreteSegmentError::Wildcard => key::Error::Wildcard,
        ConcreteSegmentError::ReservedCharacter => key::Error::ReservedCharacter,
    }
}

impl<Id: MeshIdentity> Mesh<Id> {
    pub(super) fn route_time(&self) -> RouteTime {
        RouteTime {
            monotonic_millis: u64::try_from(self.started_at_ref().elapsed().as_millis())
                .unwrap_or(u64::MAX),
            authority: self.identity_ref().authority_time(),
        }
    }

    /// Clone the currently published signed discovery advertisement, if live.
    pub(super) fn current_signed_discovery(&self) -> Option<SignedDiscovery> {
        let slot = self
            .discovery_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match &*slot {
            DiscoveryPublication::Published { signed, .. } => Some(
                signed
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone(),
            ),
            DiscoveryPublication::Unpublished | DiscoveryPublication::Withdrawn => None,
        }
    }

    /// Authorize, encode, and sign this node's [`NodeAdvertisement`] at sequence `0` before any
    /// actor, gateway, or discovery Zenoh route is declared (`DISC-02`).
    pub(crate) async fn prepare_advertisement(
        &self,
        protocols: Vec<AdvertisedProtocol>,
        forwarding: ForwardingSupport,
    ) -> Result<PreparedDiscovery, MeshStartupError> {
        self.prepare_advertisement_with_version(
            protocols,
            forwarding,
            AdvertisementVersion {
                epoch: self.identity_ref().discovery_epoch(),
                sequence: 0,
            },
        )
        .await
    }

    /// Authorize, encode, and sign this node's [`NodeAdvertisement`] at an explicit
    /// [`AdvertisementVersion`] (`DISC-02`, dynamic outbox exposure/withdrawal).
    pub(super) async fn prepare_advertisement_with_version(
        &self,
        protocols: Vec<AdvertisedProtocol>,
        forwarding: ForwardingSupport,
        version: AdvertisementVersion,
    ) -> Result<PreparedDiscovery, MeshStartupError> {
        if !self.assurance_matches() {
            return Err(MeshStartupError::Identity(IdentityStartupError::Assurance));
        }
        let identity = self.identity_ref();
        let endpoint_key =
            node_key(identity.deployment(), identity.node_aid()).map_err(MeshStartupError::Key)?;
        let endpoint =
            AdvertisementEndpoint::try_from(Box::<str>::from(String::from(endpoint_key)))
                .map_err(|cause| MeshStartupError::Key(segment_error_to_key_error(cause)))?;
        let advertisement = NodeAdvertisement::new(
            NodeAdvertisementInput {
                deployment: identity.deployment().clone(),
                tenant: identity.tenant().clone(),
                node: identity.node_aid().clone(),
                runtime: self.runtime_ref().clone(),
                version,
                wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
                route: AdvertisementRouteInput::Direct {
                    endpoints: vec![endpoint],
                    protocols,
                    forwarding,
                },
                ttl_millis: identity.discovery_ttl_millis(),
                expires_at: identity.advertisement_expires_at(),
            },
            AdvertisementLimits::standard(),
        )
        .map_err(MeshStartupError::Advertisement)?;
        identity
            .authorize_advertisement(&advertisement)
            .map_err(MeshStartupError::AdvertisementDenied)?;
        let protected = discovery::encode_advertisement(&advertisement)
            .map_err(|cause| MeshStartupError::Declaration(Box::new(cause)))?;
        if protected.len() > self.limits_ref().input_bytes.get() {
            return Err(MeshStartupError::AdvertisementWireLimits(
                json::Error::InputBytes,
            ));
        }
        let proof = identity
            .protect(ProtectionInput {
                protected: &protected,
                subject: ProofSubject::NodeAdvertisement(&advertisement),
            })
            .await
            .map_err(|cause| MeshStartupError::AdvertisementProtection(Box::new(cause)))?;
        json::check(&protected, &proof, self.limits_ref())
            .map_err(MeshStartupError::AdvertisementWireLimits)?;
        Ok(PreparedDiscovery {
            advertisement,
            signed: SignedDiscovery {
                protected: Arc::from(protected),
                proof: Arc::from(proof),
            },
        })
    }

    /// Ensure this node has a live signed discovery advertisement so peer
    /// runtime-session lookups succeed even on topic-only nodes (`B6`).
    pub(crate) async fn ensure_discovery_published(&self) -> Result<(), MeshStartupError> {
        let guard = self.discovery_update_ref().lock().await;
        let unpublished = {
            let slot = self
                .discovery_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            matches!(&*slot, DiscoveryPublication::Unpublished)
        };
        if !unpublished {
            return Ok(());
        }
        let prepared = self
            .prepare_advertisement(Vec::new(), ForwardingSupport::Disabled)
            .await?;
        self.publish_discovery_locked(&guard, prepared).await
    }

    /// Declare this node's discovery pull queryable (or atomically update it in place) and
    /// publish its signed advertisement on the targeted push channel (`DISC-02`, `DISC-07`).
    pub(crate) async fn publish_discovery(
        &self,
        prepared: PreparedDiscovery,
    ) -> Result<(), MeshStartupError> {
        let guard = self.discovery_update_ref().lock().await;
        self.publish_discovery_locked(&guard, prepared).await
    }

    async fn update_published_discovery(
        &self,
        push_route: QueryKey,
        prepared: PreparedDiscovery,
    ) -> Result<(), MeshStartupError> {
        self.session_ref()
            .native()
            .put(String::from(push_route), prepared.signed.protected.as_ref())
            .attachment(prepared.signed.proof.as_ref())
            .congestion_control(CongestionControl::Drop)
            .await
            .map_err(MeshStartupError::Declaration)?;
        let mut slot = self
            .discovery_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let DiscoveryPublication::Published {
            advertisement,
            signed,
            ..
        } = &mut *slot
        else {
            return Err(MeshStartupError::Declaration(Box::new(
                DiscoveryWithdrawnError,
            )));
        };
        *signed.lock().unwrap_or_else(PoisonError::into_inner) = prepared.signed;
        **advertisement = prepared.advertisement;
        Ok(())
    }

    /// Serialized discovery publication under `Mesh::discovery_update`.
    ///
    /// When already `Published`, pushes on the targeted channel FIRST and swaps the shared
    /// `SignedDiscovery` cell in place only after the push succeeds (zero overlapping pull
    /// queryables, atomic rollback on push error). Refuses `Withdrawn`.
    pub(super) async fn publish_discovery_locked(
        &self,
        _guard: &MutexGuard<'_, ()>,
        prepared: PreparedDiscovery,
    ) -> Result<(), MeshStartupError> {
        if !self.assurance_matches() {
            return Err(MeshStartupError::Identity(IdentityStartupError::Assurance));
        }
        let already_published = {
            let slot = self
                .discovery_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match &*slot {
                DiscoveryPublication::Unpublished => false,
                DiscoveryPublication::Published { .. } => true,
                DiscoveryPublication::Withdrawn => {
                    return Err(MeshStartupError::Declaration(Box::new(
                        DiscoveryWithdrawnError,
                    )));
                }
            }
        };
        let identity = self.identity_ref();
        let push_route = discovery_push_key(identity.deployment(), identity.node_aid())
            .map_err(MeshStartupError::Key)?;

        if already_published {
            return self.update_published_discovery(push_route, prepared).await;
        }

        let pull_route =
            node_key(identity.deployment(), identity.node_aid()).map_err(MeshStartupError::Key)?;
        let Retaining { queryable, queue } = retaining(
            self.session_ref(),
            pull_route,
            RouteCompleteness::Incomplete,
        )
        .await?;
        let signed = Arc::new(Mutex::new(prepared.signed.clone()));
        let (stop, stopped) = oneshot::channel();
        let serving = tokio::spawn(serve_discovery_pulls(Arc::clone(&signed), queue, stopped));
        let exposure = Exposure::new(queryable, stop, serving);

        if let Err(error) = self
            .session_ref()
            .native()
            .put(String::from(push_route), prepared.signed.protected.as_ref())
            .attachment(prepared.signed.proof.as_ref())
            .congestion_control(CongestionControl::Drop)
            .await
        {
            let _rolled_back = exposure.withdraw().await;
            return Err(MeshStartupError::Declaration(error));
        }

        let installed = {
            let mut slot = self
                .discovery_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if matches!(*slot, DiscoveryPublication::Withdrawn) {
                Err(exposure)
            } else {
                Ok(core::mem::replace(
                    &mut *slot,
                    DiscoveryPublication::Published {
                        advertisement: Box::new(prepared.advertisement),
                        signed,
                        exposure,
                    },
                ))
            }
        };
        match installed {
            Ok(DiscoveryPublication::Published {
                exposure: prior, ..
            }) => {
                let _retired = prior.withdraw().await;
                Ok(())
            }
            Ok(_) => Ok(()),
            Err(uninstalled) => {
                let _rolled_back = uninstalled.withdraw().await;
                Err(MeshStartupError::Declaration(Box::new(
                    DiscoveryWithdrawnError,
                )))
            }
        }
    }

    /// Withdraw this node's discovery pull queryable and publish a signed
    /// [`AdvertisementWithdrawal`] on the targeted per-peer channel (`DISC-07`).
    ///
    /// Idempotent when discovery was never published or was already withdrawn; transitions
    /// [`DiscoveryPublication`] permanently to `Withdrawn`.
    pub(crate) async fn withdraw_discovery(&self) -> Result<(), MeshCloseError> {
        let guard = self.discovery_update_ref().lock().await;
        self.withdraw_discovery_locked(&guard).await
    }

    /// Serialized discovery withdrawal under `Mesh::discovery_update`.
    pub(super) async fn withdraw_discovery_locked(
        &self,
        _guard: &MutexGuard<'_, ()>,
    ) -> Result<(), MeshCloseError> {
        let publication = {
            let mut slot = self
                .discovery_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            core::mem::replace(&mut *slot, DiscoveryPublication::Withdrawn)
        };
        let DiscoveryPublication::Published {
            advertisement,
            exposure,
            ..
        } = publication
        else {
            return Ok(());
        };
        let mut failure = None;
        if let Err(error) = exposure.withdraw().await {
            MeshCloseError::combine(&mut failure, error);
        }
        if let Err(error) = self.publish_signed_withdrawal(&advertisement).await {
            MeshCloseError::combine(&mut failure, error);
        }
        failure.map_or(Ok(()), Err)
    }

    async fn publish_signed_withdrawal(
        &self,
        advertisement: &NodeAdvertisement,
    ) -> Result<(), MeshCloseError> {
        if !self.assurance_matches() {
            return Err(MeshCloseError::Withdraw(Box::new(
                WithdrawalError::Assurance,
            )));
        }
        let Some(next_version) = advertisement.version().next_sequence() else {
            return Err(MeshCloseError::Withdraw(Box::new(
                WithdrawalError::SequenceExhausted,
            )));
        };
        let identity = self.identity_ref();
        let withdrawal = AdvertisementWithdrawal {
            deployment: advertisement.deployment().clone(),
            tenant: advertisement.tenant().clone(),
            node: advertisement.node().clone(),
            runtime: advertisement.runtime().clone(),
            version: next_version,
            expires_at: identity.advertisement_expires_at(),
        };
        let protected = discovery::encode_withdrawal(&withdrawal)
            .map_err(|cause| MeshCloseError::Withdraw(Box::new(WithdrawalError::Encode(cause))))?;
        if protected.len() > self.limits_ref().input_bytes.get() {
            return Err(MeshCloseError::Withdraw(Box::new(
                WithdrawalError::WireLimits(json::Error::InputBytes),
            )));
        }
        let proof = identity
            .protect(ProtectionInput {
                protected: &protected,
                subject: ProofSubject::AdvertisementWithdrawal(&withdrawal),
            })
            .await
            .map_err(|cause| MeshCloseError::Withdraw(Box::new(cause)))?;
        json::check(&protected, &proof, self.limits_ref()).map_err(|cause| {
            MeshCloseError::Withdraw(Box::new(WithdrawalError::WireLimits(cause)))
        })?;
        let push_route = discovery_push_key(identity.deployment(), identity.node_aid())
            .map_err(|cause| MeshCloseError::Withdraw(Box::new(WithdrawalError::Key(cause))))?;
        self.session_ref()
            .native()
            .put(String::from(push_route), protected)
            .attachment(proof.into_vec())
            .congestion_control(CongestionControl::Drop)
            .await
            .map_err(MeshCloseError::Withdraw)
    }

    /// Unified discovery verification helper shared by direct pull, targeted push
    /// subscriber, gateway server, and gateway client ingress paths (`DISC-07`).
    pub(super) async fn verify_discovery_message(
        &self,
        expected_peer: &NodeAid,
        payload: &[u8],
        proof: &[u8],
    ) -> Option<VerifiedDiscovery> {
        if !self.assurance_matches() {
            return None;
        }
        let limits = self.limits_ref();
        if payload.len() > limits.input_bytes.get() || proof.len() > limits.proof_bytes.get() {
            return None;
        }
        json::check(payload, proof, limits).ok()?;
        let decoded =
            discovery::decode_discovery_message(payload, AdvertisementLimits::standard()).ok()?;
        let deployment = self.identity_ref().deployment();
        match &decoded {
            discovery::DiscoveryMessage::Advertisement(advertisement) => {
                if advertisement.node() != expected_peer || advertisement.deployment() != deployment
                {
                    return None;
                }
            }
            discovery::DiscoveryMessage::Withdrawal(withdrawal) => {
                if &withdrawal.node != expected_peer || &withdrawal.deployment != deployment {
                    return None;
                }
            }
        }
        let context = match &decoded {
            discovery::DiscoveryMessage::Advertisement(_) => {
                VerificationContext::InboundAdvertisement {
                    deployment,
                    expected_node: Some(expected_peer),
                }
            }
            discovery::DiscoveryMessage::Withdrawal(_) => VerificationContext::InboundWithdrawal {
                deployment,
                expected_node: Some(expected_peer),
            },
        };
        let claims = self
            .identity_ref()
            .verify(VerificationInput {
                protected: payload,
                proof,
                context,
            })
            .await
            .ok()?;
        if claims.deployment() != deployment {
            return None;
        }
        let message_expires_at = match &decoded {
            discovery::DiscoveryMessage::Advertisement(advertisement) => advertisement.expires_at(),
            discovery::DiscoveryMessage::Withdrawal(withdrawal) => withdrawal.expires_at,
        };
        let effective_expires_at = message_expires_at.min(claims.expires_at);
        if self.identity_ref().authority_time().0 >= effective_expires_at.0 {
            return None;
        }
        match (&decoded, &claims.proof) {
            (
                discovery::DiscoveryMessage::Advertisement(advertisement),
                ProofEvidence::NodeAdvertisement(claimed),
            ) if claimed == advertisement => {
                if let AdvertisementRoute::Direct(direct) = advertisement.route() {
                    let expected_endpoint = node_key(deployment, advertisement.node()).ok()?;
                    let expected_text = expected_endpoint.as_str();
                    if !direct
                        .endpoints()
                        .iter()
                        .any(|endpoint| endpoint.as_str() == expected_text)
                    {
                        return None;
                    }
                }
            }
            (
                discovery::DiscoveryMessage::Withdrawal(withdrawal),
                ProofEvidence::AdvertisementWithdrawal(claimed),
            ) if claimed == withdrawal => {}
            _ => return None,
        }
        Some(VerifiedDiscovery {
            message: decoded,
            proof_expires_at: effective_expires_at,
        })
    }

    /// Invalidate cached routes after an `Uncertain` call outcome.
    pub(super) fn invalidate_route(
        &self,
        target: &NodeAid,
        stale_runtime: &RuntimeSessionId,
        stale_forwarding: Option<&crate::ports::identity::ForwardingProvenance>,
    ) {
        let mut cache = self
            .route_cache_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        cache.invalidate(target, stale_runtime);
        if let Some(provenance) = stale_forwarding {
            let hop = provenance.last_hop();
            cache.invalidate(&hop.gateway, &hop.runtime);
        }
    }

    /// Invalidate every cached redirect hop that led to a stale target (`PLACE-11`).
    pub(super) fn invalidate_redirect_hops(&self, hops: &[ResolvedRedirectHop]) {
        let mut cache = self
            .route_cache_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for hop in hops {
            cache.invalidate(&hop.node, &hop.runtime);
        }
    }

    /// Resolve a direct or redirected target using [`RouteCache`], enforcing
    /// pre-send compatibility and pre-pull per-hop default-deny redirect policy.
    pub(super) async fn resolve_direct_target(
        self: &Arc<Self>,
        addressed: &NodeAid,
        requirement: &CompatibilityRequirement<'_>,
        timeout: Duration,
    ) -> Result<ResolvedTarget, RemoteCallError<Id::Error>> {
        let max_pulls = self
            .identity_ref()
            .route_cache_config()
            .max_redirects
            .get()
            .saturating_add(1);
        let mut pulled = BTreeSet::new();

        loop {
            let now = self.route_time();
            let step = {
                let cache = self
                    .route_cache_ref()
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                match cache.resolve(addressed, requirement, now) {
                    RouteResolution::Ready {
                        advertisement,
                        redirect_path,
                    } => DirectResolveStep::Ready {
                        target: ResolvedTarget {
                            node: advertisement.node().clone(),
                            runtime: advertisement.runtime().clone(),
                            target_epoch: advertisement.version().epoch,
                            redirect_hops: redirect_hops(&cache, addressed, &redirect_path),
                        },
                        redirect_path,
                    },
                    RouteResolution::Redirect {
                        target,
                        redirect_path,
                        ..
                    }
                    | RouteResolution::StaleRoute {
                        node: target,
                        redirect_path,
                    } => DirectResolveStep::Pull {
                        node: target.clone(),
                        redirect_path,
                    },
                    RouteResolution::Unavailable => DirectResolveStep::Pull {
                        node: addressed.clone(),
                        redirect_path: Box::default(),
                    },
                    RouteResolution::Incompatible(refusal) => {
                        DirectResolveStep::Incompatible(refusal)
                    }
                    RouteResolution::RedirectLoop { .. } => DirectResolveStep::RedirectLoop,
                    RouteResolution::RedirectLimitExceeded { .. } => {
                        DirectResolveStep::RedirectLimitExceeded
                    }
                }
            };

            match step {
                DirectResolveStep::Ready {
                    target,
                    redirect_path,
                } => {
                    self.authorize_redirect_path(addressed, &redirect_path)?;
                    return Ok(target);
                }
                DirectResolveStep::Incompatible(refusal) => {
                    return Err(RemoteCallError::Refused(RemoteRefusal::Incompatible(
                        refusal,
                    )));
                }
                DirectResolveStep::RedirectLoop => {
                    return Err(RemoteCallError::Refused(RemoteRefusal::RedirectLoop));
                }
                DirectResolveStep::RedirectLimitExceeded => {
                    return Err(RemoteCallError::Refused(
                        RemoteRefusal::RedirectLimitExceeded,
                    ));
                }
                DirectResolveStep::Pull {
                    node,
                    redirect_path,
                } => {
                    if !redirect_path.is_empty() {
                        self.authorize_redirect_path(addressed, &redirect_path)?;
                    }
                    if pulled.contains(&node) {
                        return Err(RemoteCallError::Refused(RemoteRefusal::Unreachable));
                    }
                    if pulled.len() >= max_pulls {
                        return Err(RemoteCallError::Refused(
                            RemoteRefusal::RedirectLimitExceeded,
                        ));
                    }
                    pulled.insert(node.clone());
                    let _admission = self.pull_peer_advertisement(&node, timeout).await?;
                }
            }
        }
    }

    fn authorize_redirect_path(
        &self,
        addressed: &NodeAid,
        redirect_path: &[NodeAid],
    ) -> Result<(), RemoteCallError<Id::Error>> {
        let identity = self.identity_ref();
        let mut previous = addressed;
        for hop in redirect_path {
            identity
                .authorize_redirect(previous, hop)
                .map_err(|refusal| {
                    RemoteCallError::Refused(RemoteRefusal::RedirectDenied(refusal))
                })?;
            if previous != addressed {
                identity
                    .authorize_redirect(addressed, hop)
                    .map_err(|refusal| {
                        RemoteCallError::Refused(RemoteRefusal::RedirectDenied(refusal))
                    })?;
            }
            previous = hop;
        }
        Ok(())
    }

    async fn pull_peer_advertisement(
        self: &Arc<Self>,
        target: &NodeAid,
        timeout: Duration,
    ) -> Result<PullAdmission, RemoteCallError<Id::Error>> {
        let route = node_key(self.identity_ref().deployment(), target)
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Key(cause)))?;
        let guard = self.acquire_pull_subscription(target).await;
        let outcome = self.run_peer_discovery_pull(&route, target, timeout).await;
        guard.finish().await;
        outcome
    }

    async fn run_peer_discovery_pull(
        &self,
        route: &QueryKey,
        target: &NodeAid,
        timeout: Duration,
    ) -> Result<PullAdmission, RemoteCallError<Id::Error>> {
        let replies = self
            .session_ref()
            .native()
            .get(route.as_str())
            .target(QueryTarget::BestMatching)
            .consolidation(ConsolidationMode::None)
            .congestion_control(CongestionControl::Drop)
            .timeout(timeout)
            .await
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Transport(cause)))?;
        let limits = *self.limits_ref();
        let max_replies = self
            .identity_ref()
            .query_limits()
            .max_replies_per_query
            .get();
        let mut inspected = 0_usize;
        while let Ok(reply) = replies.recv_async().await {
            inspected = inspected.saturating_add(1);
            if inspected > max_replies {
                return Ok(PullAdmission::NotAdmitted);
            }
            let Ok(sample) = reply.result() else {
                continue;
            };
            let Some(proof) = sample.attachment() else {
                continue;
            };
            if sample.payload().len() > limits.input_bytes.get()
                || proof.len() > limits.proof_bytes.get()
            {
                continue;
            }
            let payload = sample.payload().to_bytes();
            let proof_bytes = proof.to_bytes();
            let Some(verified) = self
                .verify_discovery_message(target, &payload, &proof_bytes)
                .await
            else {
                continue;
            };
            let ingest = self.ingest_verified_discovery(verified);
            if let Some(evicted_aid) = ingest.evicted {
                self.retire_peer_subscription_if_evicted_await(&evicted_aid)
                    .await;
            }
            if ingest.admission == PullAdmission::Admitted {
                return Ok(PullAdmission::Admitted);
            }
        }
        Ok(PullAdmission::NotAdmitted)
    }

    fn ingest_verified_discovery(&self, verified: VerifiedDiscovery) -> PullIngest {
        let now = self.route_time();
        let mut cache = self
            .route_cache_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match verified.message {
            discovery::DiscoveryMessage::Advertisement(advertisement) => {
                let update =
                    cache.apply_advertisement(advertisement, verified.proof_expires_at, now);
                PullIngest {
                    admission: if is_fresh_update(update.outcome) {
                        PullAdmission::Admitted
                    } else {
                        PullAdmission::NotAdmitted
                    },
                    evicted: update.evicted,
                }
            }
            discovery::DiscoveryMessage::Withdrawal(withdrawal) => {
                let update = cache.apply_withdrawal(withdrawal, verified.proof_expires_at, now);
                PullIngest {
                    admission: PullAdmission::NotAdmitted,
                    evicted: update.evicted,
                }
            }
        }
    }

    /// Resolve a forwarded `(gateway, target)` pair from [`RouteCache`] or via
    /// authenticated two-advertisement gateway discovery (`DISC-03`, `DISC-07`).
    pub(super) async fn resolve_forwarded_target(
        self: &Arc<Self>,
        gateway: &NodeAid,
        target: &NodeAid,
        requirement: &CompatibilityRequirement<'_>,
        timeout: Duration,
    ) -> Result<DiscoveredForwardRoute, RemoteCallError<Id::Error>> {
        let now = self.route_time();
        let cached = {
            let cache = self
                .route_cache_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let gateway_res =
                cache.resolve_gateway(gateway, discovery::DEFAULT_RPC_WIRE_VERSION, now);
            let target_res = cache.resolve_direct(target, requirement, now);
            match (gateway_res, target_res) {
                (RouteResolution::Incompatible(refusal), _)
                | (_, RouteResolution::Incompatible(refusal)) => {
                    GatewayBundleAdmission::Incompatible(refusal)
                }
                (
                    RouteResolution::Ready {
                        advertisement: gw_adv,
                        ..
                    },
                    RouteResolution::Ready {
                        advertisement: tgt_adv,
                        ..
                    },
                ) if gw_adv.runtime() != tgt_adv.runtime()
                    && gw_adv.runtime() != self.runtime_ref() =>
                {
                    GatewayBundleAdmission::Ready(DiscoveredForwardRoute {
                        gateway_runtime: gw_adv.runtime().clone(),
                        target_runtime: tgt_adv.runtime().clone(),
                        target_epoch: tgt_adv.version().epoch,
                    })
                }
                _ => GatewayBundleAdmission::Ignore,
            }
        };
        match cached {
            GatewayBundleAdmission::Ready(route) => Ok(route),
            GatewayBundleAdmission::Incompatible(refusal) => Err(RemoteCallError::Refused(
                RemoteRefusal::Incompatible(refusal),
            )),
            GatewayBundleAdmission::Ignore => {
                self.discover_via_gateway(gateway, target, requirement, timeout)
                    .await
            }
        }
    }

    /// Fetch, verify, and cache both the gateway's and target's signed
    /// [`NodeAdvertisement`]s atomically through `gateway`.
    pub(super) async fn discover_via_gateway(
        self: &Arc<Self>,
        gateway: &NodeAid,
        target: &NodeAid,
        requirement: &CompatibilityRequirement<'_>,
        timeout: Duration,
    ) -> Result<DiscoveredForwardRoute, RemoteCallError<Id::Error>> {
        let route = gateway_discover_key(self.identity_ref().deployment(), gateway)
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Key(cause)))?;
        let gw_guard = self.acquire_pull_subscription(gateway).await;
        let tgt_guard = self.acquire_pull_subscription(target).await;
        let outcome = self
            .run_gateway_discovery_query(&route, gateway, target, requirement, timeout)
            .await;
        gw_guard.finish().await;
        tgt_guard.finish().await;
        outcome
    }

    async fn run_gateway_discovery_query(
        &self,
        route: &QueryKey,
        gateway: &NodeAid,
        target: &NodeAid,
        requirement: &CompatibilityRequirement<'_>,
        timeout: Duration,
    ) -> Result<DiscoveredForwardRoute, RemoteCallError<Id::Error>> {
        let replies = self
            .session_ref()
            .native()
            .get(route.as_str())
            .payload(target.to_qb64().into_bytes())
            .target(QueryTarget::BestMatching)
            .consolidation(ConsolidationMode::None)
            .congestion_control(CongestionControl::Drop)
            .timeout(timeout)
            .await
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Transport(cause)))?;
        let max_bundle_bytes = max_gateway_discovery_bundle_bytes(self.limits_ref());
        let max_replies = self
            .identity_ref()
            .query_limits()
            .max_replies_per_query
            .get();
        let mut inspected = 0_usize;
        let mut first_incompatible = None;
        while let Ok(reply) = replies.recv_async().await {
            inspected = inspected.saturating_add(1);
            if inspected > max_replies {
                break;
            }
            let Ok(sample) = reply.result() else {
                continue;
            };
            if sample.payload().len() > max_bundle_bytes {
                continue;
            }
            let bytes = sample.payload().to_bytes();
            match self
                .admit_gateway_discovery_bundle(gateway, target, requirement, &bytes)
                .await
            {
                GatewayBundleAdmission::Ready(route) => return Ok(route),
                GatewayBundleAdmission::Incompatible(refusal) => {
                    first_incompatible.get_or_insert(refusal);
                }
                GatewayBundleAdmission::Ignore => {}
            }
        }
        Err(RemoteCallError::Refused(first_incompatible.map_or(
            RemoteRefusal::Unreachable,
            RemoteRefusal::Incompatible,
        )))
    }

    fn commit_gateway_bundle_to_cache(
        &self,
        gateway: &NodeAid,
        target: &NodeAid,
        gw: &VerifiedAdvertisement,
        tgt: &VerifiedAdvertisement,
    ) -> GatewayCacheCommit {
        let now = self.route_time();
        let mut cache = self
            .route_cache_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // Apply any peer already present in RouteCache FIRST so a full cache never evicts
        // an existing Fenced/withdrawn watermark before rejecting a stale replay for it.
        if cache.contains_node(target) && !cache.contains_node(gateway) {
            let tgt_update =
                cache.apply_advertisement(tgt.advertisement.clone(), tgt.expires_at, now);
            if !is_fresh_update(tgt_update.outcome) {
                return GatewayCacheCommit {
                    both_fresh: false,
                    evicted_first: tgt_update.evicted,
                    evicted_second: None,
                };
            }
            let gw_update = cache.apply_advertisement(gw.advertisement.clone(), gw.expires_at, now);
            GatewayCacheCommit {
                both_fresh: is_fresh_update(gw_update.outcome),
                evicted_first: tgt_update.evicted,
                evicted_second: gw_update.evicted,
            }
        } else {
            let gw_update = cache.apply_advertisement(gw.advertisement.clone(), gw.expires_at, now);
            if !is_fresh_update(gw_update.outcome) {
                return GatewayCacheCommit {
                    both_fresh: false,
                    evicted_first: gw_update.evicted,
                    evicted_second: None,
                };
            }
            let tgt_update =
                cache.apply_advertisement(tgt.advertisement.clone(), tgt.expires_at, now);
            GatewayCacheCommit {
                both_fresh: is_fresh_update(tgt_update.outcome),
                evicted_first: gw_update.evicted,
                evicted_second: tgt_update.evicted,
            }
        }
    }

    pub(super) async fn admit_gateway_discovery_bundle(
        &self,
        gateway: &NodeAid,
        target: &NodeAid,
        requirement: &CompatibilityRequirement<'_>,
        bytes: &[u8],
    ) -> GatewayBundleAdmission {
        let Ok(bundle) = decode_gateway_discovery_bundle(bytes) else {
            return GatewayBundleAdmission::Ignore;
        };
        let Some(VerifiedDiscovery {
            message: discovery::DiscoveryMessage::Advertisement(gw_adv),
            proof_expires_at: gw_expires,
        }) = self
            .verify_discovery_message(gateway, bundle.gateway_protected, bundle.gateway_proof)
            .await
        else {
            return GatewayBundleAdmission::Ignore;
        };
        let Some(VerifiedDiscovery {
            message: discovery::DiscoveryMessage::Advertisement(tgt_adv),
            proof_expires_at: tgt_expires,
        }) = self
            .verify_discovery_message(target, bundle.target_protected, bundle.target_proof)
            .await
        else {
            return GatewayBundleAdmission::Ignore;
        };
        if gw_adv.runtime() == tgt_adv.runtime() || gw_adv.runtime() == self.runtime_ref() {
            return GatewayBundleAdmission::Ignore;
        }
        let gw_verified = VerifiedAdvertisement {
            advertisement: gw_adv,
            expires_at: gw_expires,
        };
        let tgt_verified = VerifiedAdvertisement {
            advertisement: tgt_adv,
            expires_at: tgt_expires,
        };
        let commit =
            self.commit_gateway_bundle_to_cache(gateway, target, &gw_verified, &tgt_verified);
        if let Some(evicted) = commit.evicted_first {
            self.retire_peer_subscription_if_evicted_await(&evicted)
                .await;
        }
        if let Some(evicted) = commit.evicted_second {
            self.retire_peer_subscription_if_evicted_await(&evicted)
                .await;
        }
        // Gate compatibility checking and route acceptance on fresh/accepted updates for
        // BOTH advertisements so stale or retired replays never surface as Incompatible.
        if !commit.both_fresh {
            return GatewayBundleAdmission::Ignore;
        }
        if let Err(refusal) = check_gateway_compatibility(
            &gw_verified.advertisement,
            requirement.deployment,
            requirement.tenant,
            discovery::DEFAULT_RPC_WIRE_VERSION,
        ) {
            return GatewayBundleAdmission::Incompatible(refusal);
        }
        if let Err(refusal) = check_compatibility(&tgt_verified.advertisement, requirement) {
            return GatewayBundleAdmission::Incompatible(refusal);
        }
        GatewayBundleAdmission::Ready(DiscoveredForwardRoute {
            gateway_runtime: gw_verified.advertisement.runtime().clone(),
            target_runtime: tgt_verified.advertisement.runtime().clone(),
            target_epoch: tgt_verified.advertisement.version().epoch,
        })
    }
}

async fn serve_discovery_pulls(
    signed: Arc<Mutex<SignedDiscovery>>,
    mut queue: mpsc::Receiver<Charged<Query>>,
    mut stopped: oneshot::Receiver<()>,
) {
    loop {
        tokio::select! {
            _withdrawn = &mut stopped => break,
            received = queue.recv() => {
                let Some(retained) = received else { break };
                let current = signed.lock().unwrap_or_else(PoisonError::into_inner).clone();
                reply_signed_discovery(&retained, &current).await;
            }
        }
    }
    queue.close();
    while let Ok(retained) = queue.try_recv() {
        let current = signed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        reply_signed_discovery(&retained, &current).await;
    }
}

async fn reply_signed_discovery(retained: &Charged<Query>, signed: &SignedDiscovery) {
    let query = &retained.original;
    // A lost discovery reply leaves the caller refused, never uncertain.
    drop(
        query
            .reply(query.key_expr().clone(), signed.protected.as_ref())
            .attachment(signed.proof.as_ref())
            .await,
    );
}
