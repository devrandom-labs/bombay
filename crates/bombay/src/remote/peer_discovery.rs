//! Authenticated AID-anchored peer discovery, targeted per-peer subscriptions,
//! signed withdrawals, gateway discovery bundles, and bounded [`RouteCache`]
//! wiring for [`Mesh`] (`DISC-02, 05..08`).

use core::fmt;
use core::num::NonZeroU64;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, PoisonError, Weak};

use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use zenoh::pubsub::Subscriber;
use zenoh::qos::CongestionControl;
use zenoh::query::{ConsolidationMode, Query, QueryTarget};

use super::envelope::{DiscoveredForwardRoute, EnvelopeError};
use super::forwarding::gateway_discover_key;
use super::ingress::Charged;
use super::key::{self, QueryKey};
use super::mesh::{
    Exposure, IN_FLIGHT, Mesh, MeshCloseError, MeshIdentity, MeshStartupError, RemoteCallError,
    RemoteRefusal, Retaining, node_key, retaining,
};
use super::{discovery, json};
use crate::ports::identity::{
    AdvertisedProtocol, AdvertisementEndpoint, AdvertisementLimits, AdvertisementRoute,
    AdvertisementRouteInput, AdvertisementVersion, AdvertisementWithdrawal, AuthorityTime,
    CompatibilityRefusal, CompatibilityRequirement, DeploymentId, ForwardingSupport,
    IdentityStartupError, NodeAdvertisement, NodeAdvertisementInput, NodeAid, ProofEvidence,
    ProofSubject, ProtectionInput, RouteResolution, RouteTime, RouteUpdateOutcome,
    RuntimeSessionId, VerificationContext, VerificationInput, check_compatibility,
    check_gateway_compatibility,
};

/// Default discovery advertisement hint TTL (30 seconds).
pub const DEFAULT_DISCOVERY_TTL_MILLIS: NonZeroU64 =
    const { NonZeroU64::new(30_000).expect("positive discovery ttl") };

const DISCOVERY_PUSH_PREFIX: &str = "bombay/v1-disc";
const GATEWAY_DISCOVERY_BUNDLE_VERSION: u8 = 1;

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

/// Signed discovery payload and proof pair shared across pull replies, push
/// publications, and gateway discovery bundles.
#[derive(Clone, Debug)]
pub(crate) struct SignedDiscovery {
    pub(crate) protected: Arc<[u8]>,
    pub(crate) proof: Arc<[u8]>,
}

/// Authorized and signed local node advertisement ready for Phase C publication.
#[derive(Debug)]
pub(crate) struct PreparedDiscovery {
    pub(crate) advertisement: NodeAdvertisement,
    pub(crate) signed: SignedDiscovery,
}

/// Lifecycle state of this node's own discovery publication.
pub(crate) enum DiscoveryPublication {
    Unpublished,
    Published {
        advertisement: Box<NodeAdvertisement>,
        exposure: Exposure,
    },
}

/// One active targeted per-peer discovery subscriber task.
pub(crate) struct PeerSubscription {
    stop: oneshot::Sender<()>,
    serving: JoinHandle<Result<(), MeshCloseError>>,
}

/// Lifecycle state of all targeted per-peer discovery subscriptions owned by one [`Mesh`].
pub(crate) enum PeerSubscriptions {
    Open {
        active: BTreeMap<NodeAid, PeerSubscription>,
        retiring: Vec<JoinHandle<Result<(), MeshCloseError>>>,
    },
    Closed,
}

impl PeerSubscriptions {
    pub(crate) const fn open() -> Self {
        Self::Open {
            active: BTreeMap::new(),
            retiring: Vec::new(),
        }
    }
}

/// Resolved remote call target `(node, runtime)` cloned out of [`RouteCache`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct ResolvedTarget {
    pub(super) node: NodeAid,
    pub(super) runtime: RuntimeSessionId,
}

/// Verified discovery message and its proof expiry bound.
pub(super) struct VerifiedDiscovery {
    pub(super) message: discovery::DiscoveryMessage,
    pub(super) proof_expires_at: AuthorityTime,
}

/// Borrowed 4-slice authenticated gateway discovery bundle:
/// `[1u8, u32_be(gw_adv.len), gw_adv, u32_be(gw_proof.len), gw_proof, u32_be(tgt_adv.len), tgt_adv, u32_be(tgt_proof.len), tgt_proof]`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct GatewayDiscoveryBundle<'a> {
    pub(crate) gateway_protected: &'a [u8],
    pub(crate) gateway_proof: &'a [u8],
    pub(crate) target_protected: &'a [u8],
    pub(crate) target_proof: &'a [u8],
}

/// Pre-copy byte bound for one 4-slice framed [`GatewayDiscoveryBundle`].
#[must_use]
pub(crate) const fn max_gateway_discovery_bundle_bytes(limits: &json::Limits) -> usize {
    17_usize.saturating_add(
        2_usize.saturating_mul(
            limits
                .input_bytes
                .get()
                .saturating_add(limits.proof_bytes.get()),
        ),
    )
}

fn non_empty_u32_len(slice: &[u8]) -> Result<u32, EnvelopeError> {
    if slice.is_empty() {
        return Err(EnvelopeError::ProofFrame);
    }
    u32::try_from(slice.len()).map_err(|_overflow| EnvelopeError::ProofFrame)
}

fn take_framed_slice<'a>(cursor: &mut &'a [u8]) -> Result<&'a [u8], EnvelopeError> {
    let (len_bytes, rest) = cursor
        .split_at_checked(4)
        .ok_or(EnvelopeError::ProofFrame)?;
    let len_array: [u8; 4] = len_bytes
        .try_into()
        .map_err(|_slice| EnvelopeError::ProofFrame)?;
    let len = usize::try_from(u32::from_be_bytes(len_array))
        .map_err(|_overflow| EnvelopeError::ProofFrame)?;
    if len == 0 {
        return Err(EnvelopeError::ProofFrame);
    }
    let (slice, tail) = rest
        .split_at_checked(len)
        .ok_or(EnvelopeError::ProofFrame)?;
    *cursor = tail;
    Ok(slice)
}

/// Encode two signed advertisements (`gateway`, `target`) into one framed bundle.
pub(crate) fn encode_gateway_discovery_bundle(
    gateway: &SignedDiscovery,
    target: &SignedDiscovery,
) -> Result<Vec<u8>, EnvelopeError> {
    let gw_adv_len = non_empty_u32_len(&gateway.protected)?;
    let gw_proof_len = non_empty_u32_len(&gateway.proof)?;
    let tgt_adv_len = non_empty_u32_len(&target.protected)?;
    let tgt_proof_len = non_empty_u32_len(&target.proof)?;
    let capacity = 17_usize
        .checked_add(gateway.protected.len())
        .and_then(|total| total.checked_add(gateway.proof.len()))
        .and_then(|total| total.checked_add(target.protected.len()))
        .and_then(|total| total.checked_add(target.proof.len()))
        .ok_or(EnvelopeError::ProofFrame)?;
    let mut out = Vec::with_capacity(capacity);
    out.push(GATEWAY_DISCOVERY_BUNDLE_VERSION);
    out.extend_from_slice(&gw_adv_len.to_be_bytes());
    out.extend_from_slice(&gateway.protected);
    out.extend_from_slice(&gw_proof_len.to_be_bytes());
    out.extend_from_slice(&gateway.proof);
    out.extend_from_slice(&tgt_adv_len.to_be_bytes());
    out.extend_from_slice(&target.protected);
    out.extend_from_slice(&tgt_proof_len.to_be_bytes());
    out.extend_from_slice(&target.proof);
    Ok(out)
}

/// Decode a framed [`GatewayDiscoveryBundle`] without copying its four slices.
pub(crate) fn decode_gateway_discovery_bundle(
    bytes: &[u8],
) -> Result<GatewayDiscoveryBundle<'_>, EnvelopeError> {
    let (version, mut cursor) = bytes.split_at_checked(1).ok_or(EnvelopeError::ProofFrame)?;
    if version != [GATEWAY_DISCOVERY_BUNDLE_VERSION] {
        return Err(EnvelopeError::ProofFrame);
    }
    let gateway_protected = take_framed_slice(&mut cursor)?;
    let gateway_proof = take_framed_slice(&mut cursor)?;
    let target_protected = take_framed_slice(&mut cursor)?;
    let target_proof = take_framed_slice(&mut cursor)?;
    if !cursor.is_empty() {
        return Err(EnvelopeError::ProofFrame);
    }
    Ok(GatewayDiscoveryBundle {
        gateway_protected,
        gateway_proof,
        target_protected,
        target_proof,
    })
}

struct RawDiscoveryPush {
    payload: Vec<u8>,
    proof: Vec<u8>,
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

enum GatewayBundleAdmission {
    Ready(DiscoveredForwardRoute),
    Incompatible(CompatibilityRefusal),
    Ignore,
}

struct PullIngest {
    admitted_advertisement: bool,
    evicted: Option<NodeAid>,
}

impl<Id: MeshIdentity> Mesh<Id> {
    pub(super) fn route_time(&self) -> RouteTime {
        RouteTime {
            monotonic_millis: u64::try_from(self.started_at_ref().elapsed().as_millis())
                .unwrap_or(u64::MAX),
            authority: self.identity_ref().authority_time(),
        }
    }

    /// Authorize, encode, and sign this node's [`NodeAdvertisement`] before any
    /// actor, gateway, or discovery Zenoh route is declared (`DISC-02`).
    pub(crate) async fn prepare_advertisement(
        &self,
        protocols: Vec<AdvertisedProtocol>,
        forwarding: ForwardingSupport,
    ) -> Result<PreparedDiscovery, MeshStartupError> {
        if !self.assurance_matches() {
            return Err(MeshStartupError::Identity(IdentityStartupError::Assurance));
        }
        let identity = self.identity_ref();
        let endpoint_key =
            node_key(identity.deployment(), identity.node_aid()).map_err(MeshStartupError::Key)?;
        let endpoint = AdvertisementEndpoint::try_from(Box::<str>::from(String::from(
            endpoint_key,
        )))
        .map_err(|_segment| {
            MeshStartupError::Advertisement(
                crate::ports::identity::AdvertisementError::EmptyEndpoints,
            )
        })?;
        let advertisement = NodeAdvertisement::new(
            NodeAdvertisementInput {
                deployment: identity.deployment().clone(),
                tenant: identity.tenant().clone(),
                node: identity.node_aid().clone(),
                runtime: self.runtime_ref().clone(),
                version: AdvertisementVersion {
                    epoch: identity.discovery_epoch(),
                    sequence: 0,
                },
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

    /// Declare this node's discovery pull queryable and publish its signed
    /// advertisement once on the targeted push channel (`DISC-02`, `DISC-07`).
    pub(crate) async fn publish_discovery(
        &self,
        prepared: PreparedDiscovery,
    ) -> Result<(), MeshStartupError> {
        if !self.assurance_matches() {
            return Err(MeshStartupError::Identity(IdentityStartupError::Assurance));
        }
        let identity = self.identity_ref();
        let pull_route =
            node_key(identity.deployment(), identity.node_aid()).map_err(MeshStartupError::Key)?;
        let push_route = discovery_push_key(identity.deployment(), identity.node_aid())
            .map_err(MeshStartupError::Key)?;
        let Retaining { queryable, queue } = retaining(self.session_ref(), pull_route).await?;
        let (stop, stopped) = oneshot::channel();
        let serving = tokio::spawn(serve_discovery_pulls(
            prepared.signed.clone(),
            queue,
            stopped,
        ));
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

        let previous = {
            let mut slot = self
                .discovery_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            core::mem::replace(
                &mut *slot,
                DiscoveryPublication::Published {
                    advertisement: Box::new(prepared.advertisement),
                    exposure,
                },
            )
        };
        if let DiscoveryPublication::Published {
            exposure: prior, ..
        } = previous
        {
            let _retired = prior.withdraw().await;
        }
        Ok(())
    }

    /// Withdraw this node's discovery pull queryable and publish a signed
    /// [`AdvertisementWithdrawal`] on the targeted per-peer channel (`DISC-07`).
    ///
    /// Idempotent when discovery was never published or was already withdrawn.
    pub(crate) async fn withdraw_discovery(&self) -> Result<(), MeshCloseError> {
        let publication = {
            let mut slot = self
                .discovery_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            core::mem::replace(&mut *slot, DiscoveryPublication::Unpublished)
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
        if self.identity_ref().authority_time().0 >= claims.expires_at.0 {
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
            proof_expires_at: claims.expires_at,
        })
    }

    /// Ensure a targeted per-peer Zenoh subscriber exists for `target` while
    /// [`PeerSubscriptions`] is open.
    pub(super) async fn ensure_peer_subscription(self: &Arc<Self>, target: &NodeAid) {
        if target == self.identity_ref().node_aid() {
            return;
        }
        let should_subscribe = {
            let guard = self
                .peer_subscriptions_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match &*guard {
                PeerSubscriptions::Open { active, .. } => !active.contains_key(target),
                PeerSubscriptions::Closed => false,
            }
        };
        if !should_subscribe {
            return;
        }
        let Ok(push_route) = discovery_push_key(self.identity_ref().deployment(), target) else {
            return;
        };
        let limits = *self.limits_ref();
        let (ingress, queue) = mpsc::channel(IN_FLIGHT);
        let Ok(subscriber) = self
            .session_ref()
            .native()
            .declare_subscriber(String::from(push_route))
            .callback(move |sample| {
                let Some(attachment) = sample.attachment() else {
                    return;
                };
                if sample.payload().len() > limits.input_bytes.get()
                    || attachment.len() > limits.proof_bytes.get()
                {
                    return;
                }
                let push = RawDiscoveryPush {
                    payload: sample.payload().to_bytes().into_owned(),
                    proof: attachment.to_bytes().into_owned(),
                };
                drop(ingress.try_send(push));
            })
            .await
        else {
            return;
        };
        let (stop, stopped) = oneshot::channel();
        let serving = tokio::spawn(run_peer_subscription(
            Arc::downgrade(self),
            target.clone(),
            subscriber,
            queue,
            stopped,
        ));
        let redundant = {
            let mut guard = self
                .peer_subscriptions_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match &mut *guard {
                PeerSubscriptions::Open { active, retiring } => {
                    retiring.retain(|handle| !handle.is_finished());
                    if active.contains_key(target) {
                        Some(PeerSubscription { stop, serving })
                    } else {
                        active.insert(target.clone(), PeerSubscription { stop, serving });
                        None
                    }
                }
                PeerSubscriptions::Closed => Some(PeerSubscription { stop, serving }),
            }
        };
        if let Some(sub) = redundant {
            let _ended: Result<(), ()> = sub.stop.send(());
            let _joined = sub.serving.await;
        }
    }

    /// Non-blocking eviction retirement safe to invoke from subscriber tasks
    /// (zero mutual-join AB-BA deadlock).
    pub(super) fn retire_peer_subscription_nonblocking(&self, evicted: &NodeAid) {
        let mut guard = self
            .peer_subscriptions_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let PeerSubscriptions::Open { active, retiring } = &mut *guard {
            retiring.retain(|handle| !handle.is_finished());
            if let Some(sub) = active.remove(evicted) {
                let _ended: Result<(), ()> = sub.stop.send(());
                retiring.push(sub.serving);
            }
        }
    }

    /// Caller-task eviction cleanup that signals and joins the evicted subscriber
    /// outside the lock.
    pub(super) async fn retire_peer_subscription_await(&self, evicted: &NodeAid) {
        let removed = {
            let mut guard = self
                .peer_subscriptions_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match &mut *guard {
                PeerSubscriptions::Open { active, retiring } => {
                    retiring.retain(|handle| !handle.is_finished());
                    active.remove(evicted)
                }
                PeerSubscriptions::Closed => None,
            }
        };
        if let Some(sub) = removed {
            let _ended: Result<(), ()> = sub.stop.send(());
            let _joined = sub.serving.await;
        }
    }

    /// Remove and join a targeted peer subscription if an initial pull failed to
    /// admit `target` into [`RouteCache`], preventing offline-target leaks.
    pub(super) async fn cleanup_unadmitted_subscription(&self, target: &NodeAid) {
        let admitted = {
            let cache = self
                .route_cache_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            cache.contains_node(target)
        };
        if !admitted {
            self.retire_peer_subscription_await(target).await;
        }
    }

    /// Fence new peer subscriptions and join every active and retiring subscriber.
    pub(crate) async fn close_peer_subscriptions(&self) -> Result<(), MeshCloseError> {
        let previous = {
            let mut guard = self
                .peer_subscriptions_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            core::mem::replace(&mut *guard, PeerSubscriptions::Closed)
        };
        let PeerSubscriptions::Open { active, retiring } = previous else {
            return Ok(());
        };
        let mut handles = Vec::with_capacity(active.len().saturating_add(retiring.len()));
        for sub in active.into_values() {
            let _ended: Result<(), ()> = sub.stop.send(());
            handles.push(sub.serving);
        }
        handles.extend(retiring);
        let mut failure = None;
        for handle in handles {
            match handle.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => MeshCloseError::combine(&mut failure, error),
                Err(error) => MeshCloseError::combine(&mut failure, MeshCloseError::Serving(error)),
            }
        }
        failure.map_or(Ok(()), Err)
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
                    let admitted = self.pull_peer_advertisement(&node, timeout).await?;
                    if !admitted {
                        self.cleanup_unadmitted_subscription(&node).await;
                    }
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
    ) -> Result<bool, RemoteCallError<Id::Error>> {
        self.ensure_peer_subscription(target).await;
        let route = node_key(self.identity_ref().deployment(), target)
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Key(cause)))?;
        let replies = self
            .session_ref()
            .native()
            .get(String::from(route))
            .target(QueryTarget::BestMatching)
            .consolidation(ConsolidationMode::None)
            .congestion_control(CongestionControl::Drop)
            .timeout(timeout)
            .await
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Transport(cause)))?;
        let limits = *self.limits_ref();
        while let Ok(reply) = replies.recv_async().await {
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
                self.retire_peer_subscription_await(&evicted_aid).await;
            }
            if ingest.admitted_advertisement {
                return Ok(true);
            }
        }
        Ok(false)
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
                    admitted_advertisement: matches!(
                        update.outcome,
                        RouteUpdateOutcome::Accepted | RouteUpdateOutcome::Refreshed
                    ),
                    evicted: update.evicted,
                }
            }
            discovery::DiscoveryMessage::Withdrawal(withdrawal) => {
                let update = cache.apply_withdrawal(withdrawal, verified.proof_expires_at, now);
                PullIngest {
                    admitted_advertisement: false,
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
        self.ensure_peer_subscription(gateway).await;
        self.ensure_peer_subscription(target).await;
        let route = gateway_discover_key(self.identity_ref().deployment(), gateway)
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Key(cause)))?;
        let replies = self
            .session_ref()
            .native()
            .get(String::from(route))
            .payload(target.to_qb64().into_bytes())
            .target(QueryTarget::BestMatching)
            .consolidation(ConsolidationMode::None)
            .congestion_control(CongestionControl::Drop)
            .timeout(timeout)
            .await
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Transport(cause)))?;
        let max_bundle_bytes = max_gateway_discovery_bundle_bytes(self.limits_ref());
        let mut first_incompatible = None;
        while let Ok(reply) = replies.recv_async().await {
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
        self.cleanup_unadmitted_subscription(gateway).await;
        self.cleanup_unadmitted_subscription(target).await;
        Err(RemoteCallError::Refused(first_incompatible.map_or(
            RemoteRefusal::Unreachable,
            RemoteRefusal::Incompatible,
        )))
    }

    async fn admit_gateway_discovery_bundle(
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
        let now = self.route_time();
        let (gw_update, tgt_update) = {
            let mut cache = self
                .route_cache_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let gw_update = cache.apply_advertisement(gw_adv.clone(), gw_expires, now);
            let tgt_update = cache.apply_advertisement(tgt_adv.clone(), tgt_expires, now);
            (gw_update, tgt_update)
        };
        if let Some(evicted) = gw_update.evicted {
            self.retire_peer_subscription_await(&evicted).await;
        }
        if let Some(evicted) = tgt_update.evicted {
            self.retire_peer_subscription_await(&evicted).await;
        }
        // Gate compatibility checking and route acceptance on fresh/accepted updates for
        // BOTH advertisements so stale or retired replays never surface as Incompatible.
        let both_fresh = matches!(
            gw_update.outcome,
            RouteUpdateOutcome::Accepted | RouteUpdateOutcome::Refreshed
        ) && matches!(
            tgt_update.outcome,
            RouteUpdateOutcome::Accepted | RouteUpdateOutcome::Refreshed
        );
        if !both_fresh {
            return GatewayBundleAdmission::Ignore;
        }
        if let Err(refusal) = check_gateway_compatibility(
            &gw_adv,
            requirement.deployment,
            requirement.tenant,
            discovery::DEFAULT_RPC_WIRE_VERSION,
        ) {
            return GatewayBundleAdmission::Incompatible(refusal);
        }
        if let Err(refusal) = check_compatibility(&tgt_adv, requirement) {
            return GatewayBundleAdmission::Incompatible(refusal);
        }
        GatewayBundleAdmission::Ready(DiscoveredForwardRoute {
            gateway_runtime: gw_adv.runtime().clone(),
            target_runtime: tgt_adv.runtime().clone(),
        })
    }
}

async fn serve_discovery_pulls(
    signed: SignedDiscovery,
    mut queue: mpsc::Receiver<Charged<Query>>,
    mut stopped: oneshot::Receiver<()>,
) {
    loop {
        tokio::select! {
            _withdrawn = &mut stopped => break,
            received = queue.recv() => {
                let Some(retained) = received else { break };
                reply_signed_discovery(&retained, &signed).await;
            }
        }
    }
    queue.close();
    while let Ok(retained) = queue.try_recv() {
        reply_signed_discovery(&retained, &signed).await;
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

async fn run_peer_subscription<Id: MeshIdentity>(
    mesh: Weak<Mesh<Id>>,
    target: NodeAid,
    subscriber: Subscriber<()>,
    mut queue: mpsc::Receiver<RawDiscoveryPush>,
    mut stopped: oneshot::Receiver<()>,
) -> Result<(), MeshCloseError> {
    'serve: loop {
        let push = tokio::select! {
            biased;
            _stop = &mut stopped => break 'serve,
            received = queue.recv() => {
                let Some(push) = received else { break 'serve };
                push
            }
        };
        let Some(live_mesh) = mesh.upgrade() else {
            break 'serve;
        };
        let verified = tokio::select! {
            biased;
            _stop = &mut stopped => break 'serve,
            outcome = live_mesh.verify_discovery_message(&target, &push.payload, &push.proof) => {
                outcome
            }
        };
        if let Some(verified) = verified {
            let now = live_mesh.route_time();
            let evicted = {
                let mut cache = live_mesh
                    .route_cache_ref()
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                match verified.message {
                    discovery::DiscoveryMessage::Advertisement(advertisement) => {
                        cache
                            .apply_advertisement(advertisement, verified.proof_expires_at, now)
                            .evicted
                    }
                    discovery::DiscoveryMessage::Withdrawal(withdrawal) => {
                        cache
                            .apply_withdrawal(withdrawal, verified.proof_expires_at, now)
                            .evicted
                    }
                }
            };
            if let Some(evicted_aid) = evicted {
                live_mesh.retire_peer_subscription_nonblocking(&evicted_aid);
            }
        }
    }
    queue.close();
    subscriber
        .undeclare()
        .await
        .map_err(MeshCloseError::Withdraw)
}
