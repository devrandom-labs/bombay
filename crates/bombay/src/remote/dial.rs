//! Point-to-point links to one node of another mesh, and what that node tells its dialers.
//!
//! A dialed session is a client of its own: it declares nothing, shares no route with this
//! node's mesh, and its TLS policy accepts only the node it was dialed to.

use core::fmt;
use core::num::{NonZeroU64, NonZeroUsize};
use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use arc_swap::{ArcSwap, ArcSwapOption};
use tokio::sync::{Semaphore, SemaphorePermit};
use zenoh::Session;
use zenoh::qos::CongestionControl;
use zenoh::query::{ConsolidationMode, Query, QueryTarget};

use super::key;
use super::keys::federated_discovery_key;
use super::mesh::{Mesh, MeshCloseError, MeshIdentity, RemoteCallError, RemoteRefusal};
use super::network::{ConnectStrategy, ConnectionEndpoints, Network, NetworkLayout};
use super::session::{SessionName, TransportSession};
use super::tls::{CarrierError, CarrierRefusal, PinnedPeer};
use super::{TransportStartupError, discovery};
use crate::domain::wire::query::ResponderGrantRefusal;
use crate::ports::identity::{
    AdvertisedProtocol, AdvertisementVersion, CallerSession, CompatibilityRequirement,
    DeploymentId, ForwardingSupport, IdentityNameError, NodeAdvertisement, NodeAid, PrincipalAid,
    ProtocolName, check_compatibility,
};

/// Calls one dialed session may run at once, far above what a pool runs.
const MAX_CALLS: u16 = u16::MAX;

/// Why a node was not dialed.
#[derive(Debug, thiserror::Error)]
pub enum DialError {
    /// This application has no identity, so it has no mesh to dial from.
    #[error("this application has no mesh identity")]
    NoIdentity,
    /// The application of this node has closed its mesh.
    #[error("the mesh of this node has closed")]
    Closed,
    /// This node has evicted the target permanently.
    #[error("the authority of node {node} is revoked")]
    Revoked { node: NodeAid },
    /// No TLS carrier could be issued for the dialed session.
    #[error("the TLS carrier of the dialed session was not issued")]
    Carrier(#[from] CarrierError),
    /// Another node answered, or the node's transport binding was refused.
    #[error("the node at the dialed address was refused")]
    Refused(#[source] Arc<CarrierRefusal>),
    /// The address is invalid, nothing answered there, or the node refused the link.
    #[error("no link to the dialed address could be opened")]
    Transport(#[source] TransportStartupError),
    /// The link closed before the dialed node was confirmed on it.
    #[error("the dialed link closed while it was opened")]
    Unlinked,
    /// The session id is not a valid identity name.
    #[error("the dialed session id is invalid: {cause:?}")]
    SessionName { cause: IdentityNameError },
}

/// What a dialed node said about one of its federated actors.
pub(super) struct AdvertisedActor {
    pub(super) advertisement: NodeAdvertisement,
    /// `None` when the clock cannot represent it.
    fresh_until: Option<Instant>,
}

/// One open link to the federated exposures of one node.
pub(crate) struct DialedSession {
    key: DialKey,
    session: TransportSession,
    /// One permit per running call, and none left once the session is closing.
    calls: Semaphore,
    peer: Arc<PinnedPeer>,
    caller: CallerSession,
    advertised: ArcSwap<BTreeMap<ProtocolName, Arc<AdvertisedActor>>>,
    last_used_tick: AtomicU64,
}

impl DialedSession {
    /// The node that this session leads to, proven in its TLS handshake.
    pub(crate) fn node(&self) -> &NodeAid {
        self.peer.node()
    }

    /// The deployment the dialed node proved, once linked.
    pub(super) fn deployment(&self) -> Option<&DeploymentId> {
        self.peer.deployment()
    }

    /// Who this node's calls over the session come from.
    pub(super) const fn caller(&self) -> &CallerSession {
        &self.caller
    }

    pub(super) const fn native(&self) -> &Session {
        self.session.native()
    }

    /// Ask the node again before the next call to `protocol`, which may have moved to a
    /// new runtime.
    pub(super) fn forget(&self, protocol: &ProtocolName) {
        self.advertised.rcu(|known| {
            let mut known = BTreeMap::clone(known);
            known.remove(protocol);
            known
        });
    }

    fn known(&self, protocol: &ProtocolName) -> Option<Arc<AdvertisedActor>> {
        self.advertised
            .load()
            .get(protocol)
            .filter(|actor| {
                actor
                    .fresh_until
                    .is_some_and(|until| Instant::now() < until)
            })
            .cloned()
    }

    fn remember(&self, protocol: &ProtocolName, actor: AdvertisedActor) -> Arc<AdvertisedActor> {
        let actor = Arc::new(actor);
        self.advertised.rcu(|known| {
            let mut known = BTreeMap::clone(known);
            known.insert(protocol.clone(), Arc::clone(&actor));
            known
        });
        actor
    }

    /// Whether no call runs, in which case none can start any more.
    fn retire_if_idle(&self) -> bool {
        self.calls
            .try_acquire_many(u32::from(MAX_CALLS))
            .map(SemaphorePermit::forget)
            .is_ok()
    }

    fn touch(&self, clock: &AtomicU64) {
        let tick = clock.fetch_add(1, Ordering::Relaxed) + 1;
        self.last_used_tick.store(tick, Ordering::Relaxed);
    }

    fn last_used(&self) -> u64 {
        self.last_used_tick.load(Ordering::Relaxed)
    }

    async fn is_linked(&self) -> bool {
        !self
            .session
            .proven_runtimes(&self.node().to_qb64())
            .await
            .is_empty()
    }
}

impl fmt::Debug for DialedSession {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DialedSession")
            .field("node", self.node())
            .field("caller", &self.caller)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct DialKey {
    address: Box<str>,
    /// The expected node as qualified Base64.
    node: Box<str>,
}

type SessionCache = BTreeMap<DialKey, Arc<DialedSession>>;

/// The open dialed sessions of one mesh.
#[derive(Clone)]
struct OpenSessions {
    /// Active sessions keyed by target, evicted by monotonic `last_used_tick`.
    kept: SessionCache,
    /// Sessions that made room while calls were still running over them.
    displaced: Vec<Arc<DialedSession>>,
}

/// The dialed sessions of one mesh, and the dials that open them.
pub(super) struct DialedSessions {
    max: NonZeroUsize,
    /// `None` once the mesh has closed.
    open: ArcSwapOption<OpenSessions>,
    /// Monotonic access counter avoiding `OpenSessions` clones on read/call hits.
    use_tick: AtomicU64,
    /// One permit per dialed key, held while a session to it is opened and closed when
    /// that failed.
    dialing: ArcSwap<BTreeMap<DialKey, Arc<Semaphore>>>,
}

impl DialedSessions {
    pub(super) fn open(max: NonZeroUsize) -> Self {
        Self {
            max,
            open: ArcSwapOption::from_pointee(OpenSessions {
                kept: SessionCache::new(),
                displaced: Vec::new(),
            }),
            use_tick: AtomicU64::new(0),
            dialing: ArcSwap::default(),
        }
    }

    fn is_closed(&self) -> bool {
        self.open.load().is_none()
    }

    /// Look up a session and mark it as the one used last without cloning `OpenSessions`.
    fn find(&self, key: &DialKey) -> Option<Arc<DialedSession>> {
        let guard = self.open.load();
        let session = guard.as_ref()?.kept.get(key).cloned()?;
        session.touch(&self.use_tick);
        Some(session)
    }

    /// Mark `dialed` as the session used last, and keep it open until the returned permit
    /// is dropped. `None` once it is closing, when its transport refuses the call.
    pub(super) fn call<'session>(
        &self,
        dialed: &'session Arc<DialedSession>,
    ) -> Option<SemaphorePermit<'session>> {
        dialed.touch(&self.use_tick);
        dialed.calls.try_acquire().ok()
    }

    /// The turn to open a session to `key`, which concurrent dials of it take one by one.
    fn turn(&self, key: &DialKey) -> Arc<Semaphore> {
        let fresh = Arc::new(Semaphore::new(1));
        let mut turn = Arc::clone(&fresh);
        self.dialing.rcu(|dialing| {
            let mut next = BTreeMap::clone(dialing);
            next.retain(|dialed, turn| {
                !turn.is_closed() && (dialed == key || turn.available_permits() == 0)
            });
            turn = Arc::clone(
                next.entry(key.clone())
                    .or_insert_with(|| Arc::clone(&fresh)),
            );
            next
        });
        turn
    }

    /// Keep `fresh` unless its key already has a session, and return the one kept. `None`
    /// after closing.
    fn keep(&self, fresh: &Arc<DialedSession>) -> Option<Arc<DialedSession>> {
        fresh.touch(&self.use_tick);
        let mut kept = None;
        self.open.rcu(|open| {
            kept = None;
            open.as_ref().map(|open| {
                let mut next = OpenSessions::clone(open);
                let session = if let Some(earlier) = next.kept.get(&fresh.key) {
                    earlier.touch(&self.use_tick);
                    Arc::clone(earlier)
                } else {
                    if next.kept.len() >= self.max.get()
                        && let Some(oldest_key) = next
                            .kept
                            .iter()
                            .min_by_key(|(_, candidate)| candidate.last_used())
                            .map(|(candidate_key, _)| candidate_key.clone())
                        && let Some(displaced) = next.kept.remove(&oldest_key)
                    {
                        next.displaced.push(displaced);
                    }
                    next.kept.insert(fresh.key.clone(), Arc::clone(fresh));
                    Arc::clone(fresh)
                };
                kept = Some(session);
                Arc::new(next)
            })
        });
        kept
    }

    /// Take out every session that `retired` selects.
    fn take(&self, retired: impl Fn(&Arc<DialedSession>) -> bool) -> Vec<Arc<DialedSession>> {
        let mut taken = Vec::new();
        self.open.rcu(|open| {
            taken.clear();
            open.as_ref().map(|open| {
                let mut next = OpenSessions {
                    kept: SessionCache::new(),
                    displaced: Vec::new(),
                };
                for (key, session) in &open.kept {
                    if retired(session) {
                        taken.push(Arc::clone(session));
                    } else {
                        next.kept.insert(key.clone(), Arc::clone(session));
                    }
                }
                for session in &open.displaced {
                    if retired(session) {
                        taken.push(Arc::clone(session));
                    } else {
                        next.displaced.push(Arc::clone(session));
                    }
                }
                Arc::new(next)
            })
        });
        taken
    }

    /// Close each displaced session whose last call has ended.
    pub(super) async fn close_idle(&self) {
        let idle: Vec<_> = self
            .open
            .load()
            .iter()
            .flat_map(|open| &open.displaced)
            .filter(|session| session.retire_if_idle())
            .cloned()
            .collect();
        for session in idle {
            let _closed = session.session.close().await;
            // Only now, so that closing the mesh still finds a session whose close was dropped.
            drop(self.take(|candidate| Arc::ptr_eq(candidate, &session)));
        }
    }

    /// Close every session to `node`, which this node revoked.
    pub(super) async fn retire_node(&self, node: &PrincipalAid) {
        let retired = self.take(|session| session.node().as_ref() == node.as_ref());
        for session in retired {
            let _closed = session.session.close().await;
        }
    }

    /// Refuse later dials and close every open session.
    pub(super) async fn close(&self) -> Result<(), MeshCloseError> {
        let mut failure = None;
        if let Some(open) = self.open.swap(None) {
            for dialed in open.kept.values().chain(&open.displaced) {
                if let Err(error) = dialed.session.close().await {
                    MeshCloseError::combine(&mut failure, MeshCloseError::Close(error));
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

impl<Id: MeshIdentity> Mesh<Id> {
    /// Link with the node `expected` at `locator` (`host:port`, with or without `tls/`), or
    /// return the open session to it.
    ///
    /// The handshake succeeds only with the holder of `expected`, and concurrent dials of one
    /// node at one address share it. The node keeps a bounded number of dialed sessions. To
    /// make room it closes the least recently used one once the calls running over it have
    /// ended, so a caller that still holds that one has to dial again.
    pub(crate) async fn dial(
        self: &Arc<Self>,
        locator: &str,
        expected: NodeAid,
    ) -> Result<Arc<DialedSession>, DialError> {
        if self.has_revoked(&expected) {
            return Err(DialError::Revoked { node: expected });
        }
        if self.dialed_ref().is_closed() {
            return Err(DialError::Closed);
        }
        let key = DialKey {
            address: locator.strip_prefix("tls/").unwrap_or(locator).into(),
            node: expected.to_qb64().into(),
        };
        if let Some(session) = self.linked_session(&key).await {
            return Ok(session);
        }
        let turn = self.dialed_ref().turn(&key);
        // The turn closes when the dial that held it failed. Those that waited for it then
        // dial on their own, so that each learns its own refusal without waiting in line.
        let _leading = turn.acquire().await;
        if let Some(session) = self.linked_session(&key).await {
            return Ok(session);
        }
        let dialed = self.dial_fresh(key, expected).await;
        if dialed.is_err() {
            turn.close();
        }
        dialed
    }

    /// The open session to `key`. One whose link was lost is closed instead.
    async fn linked_session(&self, key: &DialKey) -> Option<Arc<DialedSession>> {
        let session = self.dialed_ref().find(key)?;
        if session.is_linked().await {
            return Some(session);
        }
        let lost = self
            .dialed_ref()
            .take(|candidate| Arc::ptr_eq(candidate, &session));
        for session in lost {
            let _closed = session.session.close().await;
        }
        None
    }

    async fn dial_fresh(
        &self,
        key: DialKey,
        expected: NodeAid,
    ) -> Result<Arc<DialedSession>, DialError> {
        let fresh = Arc::new(self.open_dialed(key, expected).await?);
        let Some(session) = self.dialed_ref().keep(&fresh) else {
            let _closed = fresh.session.close().await;
            return Err(DialError::Closed);
        };
        if !Arc::ptr_eq(&session, &fresh) {
            let _closed = fresh.session.close().await;
        }
        self.dialed_ref().close_idle().await;
        // An eviction publishes its revocation before it closes the kept sessions. One that
        // came during the handshake missed this session, so it is seen here.
        let node = session.node();
        if self.has_revoked(node) {
            let principal = PrincipalAid::from(node.clone());
            self.dialed_ref().retire_node(&principal).await;
            return Err(DialError::Revoked { node: node.clone() });
        }
        Ok(session)
    }

    fn has_revoked(&self, node: &NodeAid) -> bool {
        self.revocations()
            .reader
            .with(|view| view.is_revoked(&PrincipalAid::from(node.clone())))
    }

    async fn open_dialed(
        &self,
        key: DialKey,
        expected: NodeAid,
    ) -> Result<DialedSession, DialError> {
        let name = SessionName::generate().map_err(|cause| DialError::SessionName { cause })?;
        let peer = Arc::new(PinnedPeer::new(expected));
        let credentials =
            self.links_ref()
                .dialed_credentials(self.shared_identity(), &name, &peer)?;
        // The other transport bounds carry over: they fit this node's wire limits.
        let network = Network {
            layout: NetworkLayout::Client {
                connect: ConnectionEndpoints::new(vec![String::from(&*key.address)]),
                strategy: ConnectStrategy::All,
            },
            ..self.identity_ref().network().clone()
        };
        let session = TransportSession::open(&network, credentials)
            .await
            .map_err(|cause| {
                peer.refusal()
                    .map_or(DialError::Transport(cause), DialError::Refused)
            })?;
        let dialed = DialedSession {
            key,
            session,
            calls: Semaphore::new(usize::from(MAX_CALLS)),
            peer,
            caller: CallerSession {
                principal: self.caller_ref().principal.clone(),
                runtime: name.runtime,
            },
            advertised: ArcSwap::default(),
            last_used_tick: AtomicU64::new(0),
        };
        if dialed.is_linked().await {
            Ok(dialed)
        } else {
            let _closed = dialed.session.close().await;
            Err(DialError::Unlinked)
        }
    }

    /// The signed advertisement of `protocol` at the dialed node, pulled again once it is
    /// out of date.
    pub(super) async fn resolve_dialed_target(
        &self,
        dialed: &DialedSession,
        requirement: DialedRequirement<'_>,
        timeout: Duration,
    ) -> Result<Arc<AdvertisedActor>, RemoteCallError> {
        let node = dialed.node();
        if self.has_revoked(node) {
            return Err(RemoteCallError::Refused(RemoteRefusal::ResponderGrant(
                ResponderGrantRefusal::UnauthorizedHost,
            )));
        }
        let protocol = requirement.protocol;
        let actor = if let Some(actor) = dialed.known(protocol) {
            actor
        } else {
            let pulled = self
                .pull_dialed_advertisement(dialed, protocol, timeout)
                .await?
                .ok_or(RemoteCallError::Refused(RemoteRefusal::Unreachable))?;
            dialed.remember(protocol, pulled)
        };
        let advertisement = &actor.advertisement;
        // The caller cannot know the tenant of another domain: the node states it.
        check_compatibility(
            advertisement,
            &CompatibilityRequirement {
                deployment: advertisement.deployment(),
                tenant: advertisement.tenant(),
                wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
                protocol,
                schema_version: requirement.schema_version,
            },
        )
        .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Incompatible(cause)))?;
        Ok(actor)
    }

    async fn pull_dialed_advertisement(
        &self,
        dialed: &DialedSession,
        protocol: &ProtocolName,
        timeout: Duration,
    ) -> Result<Option<AdvertisedActor>, RemoteCallError> {
        let Some(deployment) = dialed.deployment() else {
            return Ok(None);
        };
        let route = federated_discovery_key(dialed.node(), protocol.as_str())
            .map_err(|cause: key::Error| RemoteCallError::Refused(RemoteRefusal::Key(cause)))?;
        let replies = dialed
            .native()
            .get(String::from(route))
            .target(QueryTarget::BestMatching)
            .consolidation(ConsolidationMode::None)
            .congestion_control(CongestionControl::Drop)
            .timeout(timeout)
            .await
            .map_err(|cause| RemoteCallError::Refused(RemoteRefusal::Transport(cause)))?;
        let mut inspected = 0..self
            .identity_ref()
            .query_limits()
            .max_replies_per_query
            .get();
        while inspected.next().is_some() {
            let Ok(reply) = replies.recv_async().await else {
                break;
            };
            let Ok(sample) = reply.result() else {
                continue;
            };
            let Some(proof) = sample.attachment() else {
                continue;
            };
            let verified = self
                .verify_discovery_from(
                    deployment,
                    dialed.node(),
                    &sample.payload().to_bytes(),
                    &proof.to_bytes(),
                )
                .await;
            if let Some(discovery::DiscoveryMessage::Advertisement(advertisement)) =
                verified.map(|verified| verified.message)
            {
                let lifetime = Duration::from_millis(advertisement.ttl_millis().get());
                return Ok(Some(AdvertisedActor {
                    advertisement,
                    fresh_until: Instant::now().checked_add(lifetime),
                }));
            }
        }
        Ok(None)
    }

    /// Tell a dialer which runtime, tenant and schema version serve `protocol`.
    ///
    /// The answer names that one protocol only, so the node never lists its actors to
    /// another domain. A lost or refused answer leaves the dialer without a route.
    pub(super) async fn answer_federated_discovery(&self, protocol: &ProtocolName, query: &Query) {
        let schema_version = self
            .declared_discovery_ref()
            .get()
            .and_then(|declared| {
                declared
                    .protocols
                    .iter()
                    .find(|entry| entry.protocol == *protocol)
            })
            .map_or(discovery::DEFAULT_RPC_WIRE_VERSION, |entry| {
                entry.schema_version
            });
        let version = AdvertisementVersion {
            epoch: self.identity_ref().discovery_epoch(),
            sequence: 0,
        };
        let advertised = vec![AdvertisedProtocol {
            protocol: protocol.clone(),
            schema_version,
        }];
        let Ok(prepared) = self
            .prepare_advertisement_with_version(advertised, ForwardingSupport::Disabled, version)
            .await
        else {
            return;
        };
        drop(
            query
                .reply(query.key_expr().clone(), prepared.signed.protected.as_ref())
                .attachment(prepared.signed.proof.as_ref())
                .await,
        );
    }
}

/// What a call needs from the dialed node.
#[derive(Clone, Copy)]
pub(super) struct DialedRequirement<'a> {
    pub(super) protocol: &'a ProtocolName,
    pub(super) schema_version: NonZeroU64,
}
