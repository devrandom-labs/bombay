//! Targeted per-peer Zenoh discovery subscriber lifecycle (`DISC-07`).

use std::collections::BTreeMap;
use std::sync::{Arc, PoisonError, Weak};

use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use zenoh::pubsub::Subscriber;

use super::discovery;
use super::exposure::IN_FLIGHT;
use super::keys::discovery_push_key;
use super::mesh::{Mesh, MeshCloseError, MeshIdentity};
use crate::ports::identity::NodeAid;

/// One active targeted per-peer discovery subscriber task.
pub(crate) struct PeerSubscription {
    stop: oneshot::Sender<()>,
    serving: JoinHandle<Result<(), MeshCloseError>>,
    in_flight_pulls: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PullGuardState {
    Armed,
    Released,
}

/// Scoped pull reservation on one targeted peer discovery subscription.
///
/// Tracks `in_flight_pulls` so concurrent callers cannot prematurely tear down a
/// shared subscription while another pull for the same peer is still in flight,
/// and cleans up unadmitted subscriptions on every normal, error, or cancelled exit.
pub(super) struct PullSubscriptionGuard<'a, Id: MeshIdentity> {
    mesh: &'a Mesh<Id>,
    target: NodeAid,
    state: PullGuardState,
}

impl<Id: MeshIdentity> PullSubscriptionGuard<'_, Id> {
    pub(super) async fn finish(mut self) {
        if self.state != PullGuardState::Armed {
            return;
        }
        self.state = PullGuardState::Released;
        let removed = self.mesh.release_pull_subscription_slot(&self.target);
        if let Some(sub) = removed {
            let _ended: Result<(), ()> = sub.stop.send(());
            let _joined = sub.serving.await;
        }
    }
}

impl<Id: MeshIdentity> Drop for PullSubscriptionGuard<'_, Id> {
    fn drop(&mut self) {
        if self.state != PullGuardState::Armed {
            return;
        }
        self.state = PullGuardState::Released;
        self.mesh
            .release_pull_subscription_nonblocking(&self.target);
    }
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

struct RawDiscoveryPush {
    payload: Vec<u8>,
    proof: Vec<u8>,
}

impl<Id: MeshIdentity> Mesh<Id> {
    fn pull_guard<'a>(
        &'a self,
        target: &NodeAid,
        state: PullGuardState,
    ) -> PullSubscriptionGuard<'a, Id> {
        PullSubscriptionGuard {
            mesh: self,
            target: target.clone(),
            state,
        }
    }

    async fn declare_peer_subscriber(
        self: &Arc<Self>,
        target: &NodeAid,
    ) -> Option<PeerSubscription> {
        let push_route = discovery_push_key(target).ok()?;
        let limits = *self.limits_ref();
        let (ingress, queue) = mpsc::channel(IN_FLIGHT);
        let subscriber = self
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
                let Ok(permit) = ingress.try_reserve() else {
                    return;
                };
                let push = RawDiscoveryPush {
                    payload: sample.payload().to_bytes().into_owned(),
                    proof: attachment.to_bytes().into_owned(),
                };
                permit.send(push);
            })
            .await
            .ok()?;
        let (stop, stopped) = oneshot::channel();
        let serving = tokio::spawn(run_peer_subscription(
            Arc::downgrade(self),
            target.clone(),
            subscriber,
            queue,
            stopped,
        ));
        Some(PeerSubscription {
            stop,
            serving,
            in_flight_pulls: 1,
        })
    }

    /// Acquire a pull reservation on a targeted per-peer Zenoh subscriber for
    /// `target` while [`PeerSubscriptions`] is open.
    pub(super) async fn acquire_pull_subscription<'a>(
        self: &'a Arc<Self>,
        target: &NodeAid,
    ) -> PullSubscriptionGuard<'a, Id> {
        if target == self.identity_ref().node_aid() {
            return self.pull_guard(target, PullGuardState::Released);
        }
        let fast_path = {
            let mut guard = self
                .peer_subscriptions_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match &mut *guard {
                PeerSubscriptions::Open { active, .. } => {
                    if let Some(sub) = active.get_mut(target) {
                        sub.in_flight_pulls = sub.in_flight_pulls.saturating_add(1);
                        Some(PullGuardState::Armed)
                    } else {
                        None
                    }
                }
                PeerSubscriptions::Closed => Some(PullGuardState::Released),
            }
        };
        if let Some(state) = fast_path {
            return self.pull_guard(target, state);
        }
        let Some(candidate) = self.declare_peer_subscriber(target).await else {
            return self.pull_guard(target, PullGuardState::Released);
        };
        let (state, redundant) = {
            let mut guard = self
                .peer_subscriptions_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match &mut *guard {
                PeerSubscriptions::Open { active, retiring } => {
                    retiring.retain(|handle| !handle.is_finished());
                    if let Some(existing) = active.get_mut(target) {
                        existing.in_flight_pulls = existing.in_flight_pulls.saturating_add(1);
                        (PullGuardState::Armed, Some(candidate))
                    } else {
                        active.insert(target.clone(), candidate);
                        (PullGuardState::Armed, None)
                    }
                }
                PeerSubscriptions::Closed => (PullGuardState::Released, Some(candidate)),
            }
        };
        // Before the wait below, whose cancellation would otherwise leak the reservation.
        let reservation = self.pull_guard(target, state);
        if let Some(sub) = redundant {
            let _ended: Result<(), ()> = sub.stop.send(());
            let _joined = sub.serving.await;
        }
        reservation
    }

    /// Release one pull reservation and return the subscriber for awaiting if
    /// no pulls remain in flight and `target` is absent from `RouteCache`.
    ///
    /// Lock order: `route_cache` -> `peer_subscriptions`.
    fn release_pull_subscription_slot(&self, target: &NodeAid) -> Option<PeerSubscription> {
        let cache = self
            .route_cache_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let in_cache = cache.contains_node(target);
        let mut guard = self
            .peer_subscriptions_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let PeerSubscriptions::Open { active, retiring } = &mut *guard else {
            return None;
        };
        retiring.retain(|handle| !handle.is_finished());
        let should_remove = active.get_mut(target).is_some_and(|sub| {
            sub.in_flight_pulls = sub.in_flight_pulls.saturating_sub(1);
            sub.in_flight_pulls == 0 && !in_cache
        });
        if should_remove {
            active.remove(target)
        } else {
            None
        }
    }

    /// Non-blocking drop fallback for cancelled/early-dropped pulls.
    ///
    /// Lock order: `route_cache` -> `peer_subscriptions`.
    fn release_pull_subscription_nonblocking(&self, target: &NodeAid) {
        let cache = self
            .route_cache_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let in_cache = cache.contains_node(target);
        let mut guard = self
            .peer_subscriptions_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let PeerSubscriptions::Open { active, retiring } = &mut *guard {
            retiring.retain(|handle| !handle.is_finished());
            let should_remove = active.get_mut(target).is_some_and(|sub| {
                sub.in_flight_pulls = sub.in_flight_pulls.saturating_sub(1);
                sub.in_flight_pulls == 0 && !in_cache
            });
            if should_remove && let Some(sub) = active.remove(target) {
                let _ended: Result<(), ()> = sub.stop.send(());
                retiring.push(sub.serving);
            }
        }
    }

    /// Non-blocking eviction retirement safe to invoke from subscriber tasks
    /// (zero mutual-join AB-BA deadlock). Never retires a peer that is still in
    /// `RouteCache` or has active in-flight pulls.
    ///
    /// Lock order: `route_cache` -> `peer_subscriptions`.
    pub(super) fn retire_peer_subscription_if_evicted_nonblocking(&self, evicted: &NodeAid) {
        let cache = self
            .route_cache_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if cache.contains_node(evicted) {
            return;
        }
        let mut guard = self
            .peer_subscriptions_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let PeerSubscriptions::Open { active, retiring } = &mut *guard {
            retiring.retain(|handle| !handle.is_finished());
            let idle = active
                .get(evicted)
                .is_some_and(|sub| sub.in_flight_pulls == 0);
            if idle && let Some(sub) = active.remove(evicted) {
                let _ended: Result<(), ()> = sub.stop.send(());
                retiring.push(sub.serving);
            }
        }
    }

    /// Caller-task eviction cleanup that signals and joins the evicted subscriber
    /// outside the lock iff it is absent from `RouteCache` and has no in-flight pulls.
    ///
    /// Lock order: `route_cache` -> `peer_subscriptions`.
    pub(super) async fn retire_peer_subscription_if_evicted_await(&self, evicted: &NodeAid) {
        let removed = {
            let cache = self
                .route_cache_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if cache.contains_node(evicted) {
                None
            } else {
                let mut guard = self
                    .peer_subscriptions_ref()
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                match &mut *guard {
                    PeerSubscriptions::Open { active, retiring } => {
                        retiring.retain(|handle| !handle.is_finished());
                        let idle = active
                            .get(evicted)
                            .is_some_and(|sub| sub.in_flight_pulls == 0);
                        if idle { active.remove(evicted) } else { None }
                    }
                    PeerSubscriptions::Closed => None,
                }
            }
        };
        if let Some(sub) = removed {
            let _ended: Result<(), ()> = sub.stop.send(());
            let _joined = sub.serving.await;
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
                live_mesh.retire_peer_subscription_if_evicted_nonblocking(&evicted_aid);
            }
        }
    }
    queue.close();
    subscriber
        .undeclare()
        .await
        .map_err(MeshCloseError::Withdraw)
}
