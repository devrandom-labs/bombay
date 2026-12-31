//! Layer 3 authorized Zenoh pub/sub topic adapter (`TOPIC-01..05`).
//!
//! Owns actor-scoped [`TopicPublisher`], compile-time contract-separated
//! [`TopicSubscriber`] (`NoCheckpoint` vs [`TopicCheckpointPort`]), and the
//! wired [`TopicCapabilityService`] bridging pure `Behavior` `OwnedItem`
//! effects onto the live mTLS Zenoh mesh.

mod admission;
mod effects;
mod eviction;
mod publisher;
mod subscriber;
mod subscriber_ingress;

use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::mesh::{Mesh, MeshCloseError, MeshIdentity};
use crate::address::MailAddr;
use crate::domain::auth::{RequestSequence, SequenceExhausted};
use crate::observe::Observation;
use crate::ports::topic::{
    AuthorizationRefusal, ScopedActorId, TopicAuthorityRequest, TopicContract, TopicIngressState,
    TopicName, TopicOperation,
};
use crate::termination::Termination;

pub use admission::{
    TopicPublisherMeta, TopicReplayCompleteness, TopicReplayedFrame, TopicSubscriptionAdmission,
};
pub use effects::TopicCapabilityService;
use eviction::{RemoteTopicSubscribers, TopicSubscriberFloors};
pub(crate) use publisher::DeferredTopicGate;
use publisher::TopicPublisherInner;
pub use publisher::{TopicMatchError, TopicPublishError, TopicPublisher, TopicSubscriberMatch};
pub(crate) use subscriber::{CheckpointCommit, TopicSubscriberOpenRequest, commit_advance};
pub use subscriber::{
    NoCheckpoint, TopicCheckpointCommitError, TopicDelivery, TopicHealingLimits, TopicPullSource,
    TopicRecv, TopicReplayError, TopicSubscribeError, TopicSubscriber,
};
use subscriber_ingress::TopicIngressShared;

/// Composite sequence key preserving strictly monotonic publication sequences
/// per `(topic, actor)` across publisher handle close and reopen within one
/// runtime session (`TOPIC-04`).
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct TopicSequenceKey {
    topic: TopicName,
    actor: ScopedActorId,
}

/// The sequence of one `(topic, actor)` and the turn to assign its next number.
struct TopicSequence {
    sequence: RequestSequence,
    /// The number the last turn read and did not issue.
    unissued: Option<u64>,
    /// One permit, held from reading the next number through signing, replay
    /// buffering, and transport handoff (or until dropped unissued).
    turn: Arc<Semaphore>,
}

/// Per-`(topic, actor)` monotonic publication sequence table owned by [`Mesh`].
#[derive(Default)]
pub(super) struct TopicSequences(Mutex<BTreeMap<TopicSequenceKey, TopicSequence>>);

impl Default for TopicSequence {
    fn default() -> Self {
        Self {
            sequence: RequestSequence::default(),
            unissued: None,
            turn: Arc::new(Semaphore::new(1)),
        }
    }
}

/// Move-once claim to issue `next` for one `(topic, actor)`.
pub(super) struct TopicSequenceClaim {
    key: TopicSequenceKey,
    next: u64,
}

/// Per-`(topic, actor)` serialization permit held through transport handoff so
/// wire submission order matches issued sequence order.
#[must_use = "keep the topic turn permit alive until transport handoff finishes"]
pub(super) struct TopicTurnPermit(
    #[expect(dead_code, reason = "held for Drop")] OwnedSemaphorePermit,
);

/// The right to issue `next`, the next sequence of one `(topic, actor)`. Dropped
/// unissued, it leaves `next` to the publication after it.
#[must_use = "a dropped turn issues nothing"]
pub(super) struct TopicSequenceTurn {
    claim: TopicSequenceClaim,
    permit: TopicTurnPermit,
}

impl TopicSequenceTurn {
    pub(super) const fn next(&self) -> u64 {
        self.claim.next
    }

    pub(super) fn into_claim_and_permit(self) -> (TopicSequenceClaim, TopicTurnPermit) {
        (self.claim, self.permit)
    }
}

enum TopicRevocationTarget {
    Subscriber(Arc<TopicIngressShared>),
    Publisher(Arc<TopicPublisherInner>),
}

impl TopicRevocationTarget {
    fn revoke(&self) {
        match self {
            Self::Subscriber(shared) => {
                let _ended =
                    shared.latch_terminal(TopicIngressState::Revoked(AuthorizationRefusal::Stale));
            }
            Self::Publisher(inner) => {
                inner.revoke_stale();
            }
        }
    }
}

struct TopicTaskOwner {
    // The request this handle was opened with: its topic and whose authority it uses.
    authority: TopicAuthorityRequest,
    target: TopicRevocationTarget,
}

pub(super) struct TopicLifecycleEntry {
    owner: TopicTaskOwner,
    pub(super) stop: oneshot::Sender<()>,
    pub(super) task: JoinHandle<Result<(), MeshCloseError>>,
}

/// Lifecycle registry tracking every active and retiring topic monitor/watchdog
/// task owned by one [`Mesh`], with the per-topic subscriber floors (`B18`).
pub(crate) enum TopicLifecycleRegistry {
    Open {
        next_id: u64,
        active: BTreeMap<u64, TopicLifecycleEntry>,
        retiring: Vec<JoinHandle<Result<(), MeshCloseError>>>,
        subscriber_floors: TopicSubscriberFloors,
        remote_subscribers: RemoteTopicSubscribers,
    },
    Closed,
}

impl TopicLifecycleRegistry {
    pub(crate) fn open() -> Self {
        Self::Open {
            next_id: 1,
            active: BTreeMap::new(),
            retiring: Vec::new(),
            subscriber_floors: TopicSubscriberFloors::new(),
            remote_subscribers: RemoteTopicSubscribers::default(),
        }
    }
}

pub(super) enum TopicRegistrationError {
    MeshClosed,
    OwnerRetired,
    Revoked(AuthorizationRefusal),
}

pub(super) struct RejectedTopicTask {
    pub(super) reason: TopicRegistrationError,
    pub(super) entry: Box<TopicLifecycleEntry>,
}

impl TopicSequences {
    /// Wait for the turn to issue the next strictly monotonic sequence of
    /// `(topic, actor)`.
    ///
    /// A signed publication names its sequence before anyone knows that it may go out.
    /// One publication at a time therefore reads the next number, and issues it only
    /// once nothing can refuse the publication: a refused one leaves no gap.
    pub(super) async fn turn(
        &self,
        topic: &TopicName,
        actor: &ScopedActorId,
    ) -> Result<TopicSequenceTurn, SequenceExhausted> {
        let key = TopicSequenceKey {
            topic: topic.clone(),
            actor: actor.clone(),
        };
        let turns = {
            let mut sequences = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            Arc::clone(&sequences.entry(key.clone()).or_default().turn)
        };
        let turn = turns
            .acquire_owned()
            .await
            .expect("nothing closes the turn of a topic sequence");
        let next = {
            let mut sequences = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            let TopicSequence {
                sequence, unissued, ..
            } = sequences.entry(key.clone()).or_default();
            match *unissued {
                Some(next) => next,
                None => *unissued.insert(sequence.issue()?),
            }
        };
        Ok(TopicSequenceTurn {
            claim: TopicSequenceClaim { key, next },
            permit: TopicTurnPermit(turn),
        })
    }

    /// Consume the move-once `claim` to issue its assigned sequence number.
    pub(super) fn issue(&self, claim: TopicSequenceClaim) -> Result<u64, SequenceExhausted> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(claim.key)
            .or_default()
            .unissued
            .take()
            .ok_or(SequenceExhausted)
    }
}

impl<Id: MeshIdentity> Mesh<Id> {
    pub(super) fn is_topics_closed(&self) -> bool {
        let registry = self
            .topics_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        matches!(*registry, TopicLifecycleRegistry::Closed)
    }

    /// Register one active topic monitor/watchdog task while atomically checking
    /// `TopicLifecycleRegistry::Closed`, `owner_termination` and the revocation floors
    /// (post-await open-vs-close and open-vs-evict TOCTOU fence).
    fn register_topic_task(
        &self,
        owner_termination: &Observation<Termination<MailAddr>>,
        owner: TopicTaskOwner,
        stop: oneshot::Sender<()>,
        task: JoinHandle<Result<(), MeshCloseError>>,
    ) -> Result<u64, RejectedTopicTask> {
        let mut registry = self
            .topics_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let TopicLifecycleRegistry::Open {
            next_id,
            active,
            retiring,
            subscriber_floors,
            ..
        } = &mut *registry
        else {
            return Err(RejectedTopicTask {
                reason: TopicRegistrationError::MeshClosed,
                entry: Box::new(TopicLifecycleEntry { owner, stop, task }),
            });
        };
        reap_finished(retiring);
        if owner_termination.try_get().is_some() {
            return Err(RejectedTopicTask {
                reason: TopicRegistrationError::OwnerRetired,
                entry: Box::new(TopicLifecycleEntry { owner, stop, task }),
            });
        }
        // An eviction publishes its floor before it ends the handles registered here, so one
        // that misses this handle is seen by the check.
        let standing = match owner.target {
            TopicRevocationTarget::Subscriber(_) => subscriber_floors.check_local(&owner.authority),
            TopicRevocationTarget::Publisher(_) => self
                .check_publish_authority(&owner.authority)
                .map_err(TopicRegistrationError::Revoked),
        };
        if let Err(reason) = standing {
            return Err(RejectedTopicTask {
                reason,
                entry: Box::new(TopicLifecycleEntry { owner, stop, task }),
            });
        }
        let id = *next_id;
        *next_id = next_id.saturating_add(1);
        active.insert(id, TopicLifecycleEntry { owner, stop, task });
        Ok(id)
    }

    /// The open publishers of `topic` on this node that keep a replay history.
    ///
    /// Each of them has a gate on the same key and only one of the gates answers a query, so
    /// that one answers for all.
    fn replaying_publishers(&self, topic: &TopicName) -> Vec<Arc<TopicPublisherInner>> {
        let registry = self
            .topics_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let TopicLifecycleRegistry::Open { active, .. } = &*registry else {
            return Vec::new();
        };
        active
            .values()
            .filter_map(|entry| match &entry.owner.target {
                TopicRevocationTarget::Publisher(inner) if inner.replays(topic) => {
                    Some(Arc::clone(inner))
                }
                TopicRevocationTarget::Publisher(_) | TopicRevocationTarget::Subscriber(_) => None,
            })
            .collect()
    }

    /// Remove an active topic task for explicit async `close(self)`.
    pub(super) fn take_topic_task(&self, id: u64) -> Option<TopicLifecycleEntry> {
        let mut registry = self
            .topics_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let TopicLifecycleRegistry::Open {
            active, retiring, ..
        } = &mut *registry
        else {
            return None;
        };
        reap_finished(retiring);
        active.remove(&id)
    }

    /// Non-blocking `Drop` path: signal stop and move the task into `retiring`
    /// so `Mesh::close` joins it cleanly without blocking in `Drop`.
    pub(super) fn retire_topic_task_nonblocking(&self, id: u64) {
        let mut registry = self
            .topics_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let TopicLifecycleRegistry::Open {
            active, retiring, ..
        } = &mut *registry
        else {
            return;
        };
        reap_finished(retiring);
        if let Some(entry) = active.remove(&id) {
            let _already_stopped: Result<(), ()> = entry.stop.send(());
            retiring.push(entry.task);
        }
    }

    /// Signal stop to every active topic monitor/watchdog task and join all
    /// active and retiring tasks, combining any teardown failures in order.
    pub(crate) async fn close_topics(&self) -> Result<(), MeshCloseError> {
        let previous = {
            let mut registry = self
                .topics_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            core::mem::replace(&mut *registry, TopicLifecycleRegistry::Closed)
        };
        let TopicLifecycleRegistry::Open {
            active, retiring, ..
        } = previous
        else {
            return Ok(());
        };
        let mut tasks = Vec::with_capacity(active.len().saturating_add(retiring.len()));
        for entry in active.into_values() {
            let _already_stopped: Result<(), ()> = entry.stop.send(());
            tasks.push(entry.task);
        }
        tasks.extend(retiring);
        let mut failure = None;
        for task in tasks {
            match task.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => MeshCloseError::combine(&mut failure, error),
                Err(error) => MeshCloseError::combine(&mut failure, MeshCloseError::Serving(error)),
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

fn reap_finished(retiring: &mut Vec<JoinHandle<Result<(), MeshCloseError>>>) {
    retiring.retain(|handle| !handle.is_finished());
}

/// Refresh a local [`TopicAuthorityRequest`] from live [`MeshIdentity`] state.
pub(super) fn build_topic_authority_request<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    topic: &TopicName,
    contract: TopicContract,
    operation: TopicOperation,
    actor: &ScopedActorId,
) -> TopicAuthorityRequest {
    let identity = mesh.identity_ref();
    TopicAuthorityRequest {
        deployment: identity.deployment().clone(),
        tenant: identity.tenant().clone(),
        topic: topic.clone(),
        contract,
        operation,
        actor: actor.clone(),
        principal: identity.principal(),
        grant_issuer: identity.topic_grant_issuer(topic),
        authority_revision: identity.topic_authority_revision(topic),
    }
}

const MAX_DEADLINE_HORIZON: Duration = Duration::from_hours(87_600);

/// Compute a non-panicking [`Instant`] deadline even when `timeout` approaches
/// `Duration::MAX`.
pub(super) fn bounded_deadline(timeout: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(timeout)
        .unwrap_or_else(|| now + MAX_DEADLINE_HORIZON)
}

/// Join one removed monitor/watchdog task cleanly, conserving teardown errors.
pub(super) async fn join_topic_entry(entry: TopicLifecycleEntry) -> Result<(), MeshCloseError> {
    let _already_stopped: Result<(), ()> = entry.stop.send(());
    match entry.task.await {
        Ok(result) => result,
        Err(error) => Err(MeshCloseError::Serving(error)),
    }
}

#[cfg(test)]
mod tests {
    use core::convert::Infallible;
    use core::future::poll_fn;
    use core::num::NonZeroU64;
    use core::pin::pin;
    use core::task::Poll;

    use behavior::MessageProtocol;

    use super::*;
    use crate::local::topic_checkpoints::InMemoryTopicCheckpoints;
    use crate::ports::identity::{
        ActorHost, ActorName, AuthorityTime, CallerSession, DeploymentId, DiscoveryEpoch, NodeAid,
        Operation, OperationName, OperationPermission, PrincipalAid, ProtocolName, RequestBinding,
        RequestScope, RuntimeSessionId, TenantId,
    };
    use crate::ports::topic::{TopicEffectEvent, TopicPublicationBinding, TopicPublisherId};

    /// The session the publisher of [`subscribe_binding`] answers for.
    pub(super) fn session() -> TopicPublicationBinding {
        let request = subscribe_binding("subscriber-rt");
        TopicPublicationBinding {
            deployment: request.deployment,
            tenant: request.scope.tenant,
            topic: TopicName::try_from(Box::from("events/orders")).expect("valid topic"),
            contract: TopicContract::ReplayableHistory,
            schema_version: NonZeroU64::MIN,
            publisher: TopicPublisherId {
                principal: PrincipalAid::from(request.target.node.clone()),
                node: request.target.node,
                runtime: request.target.runtime,
                actor: request.scope.actor,
            },
            epoch: DiscoveryEpoch::Volatile,
            sequence: 0,
            grant_issuer: request.grant_issuer,
            authority_revision: 3,
            expires_at: AuthorityTime(900),
        }
    }

    /// One remote subscriber's admission request, sent from `runtime`.
    pub(super) fn subscribe_binding(runtime: &str) -> RequestBinding {
        let subscriber: PrincipalAid = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("valid subscriber AID");
        let publisher: NodeAid = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("valid publisher AID");
        RequestBinding {
            caller: CallerSession {
                principal: subscriber.clone(),
                runtime: RuntimeSessionId::try_from(Box::from(runtime)).expect("valid runtime"),
            },
            deployment: DeploymentId::try_from(Box::from("prod")).expect("valid deployment"),
            scope: RequestScope {
                tenant: TenantId::default(),
                actor: ScopedActorId {
                    controller: PrincipalAid::from(publisher.clone()),
                    name: ActorName::try_from(Box::from("topic-sub")).expect("valid actor"),
                },
                protocol: ProtocolName::try_from(Box::from("topic-sub")).expect("valid protocol"),
                operation: Operation {
                    name: OperationName::try_from(Box::from("subscribe")).expect("valid operation"),
                    permission: OperationPermission::Send,
                },
            },
            target: ActorHost {
                node: publisher,
                runtime: RuntimeSessionId::try_from(Box::from("publisher-rt"))
                    .expect("valid runtime"),
                generation: 0,
            },
            sequence: 0,
            grant_issuer: subscriber,
            authority_revision: 0,
            forwarding: None,
        }
    }

    fn assert_boundary_traits<T: Send + Sync + Unpin + 'static>() {}

    fn check_generic<Id: MeshIdentity>() {
        assert_boundary_traits::<TopicPublisher<u64, Id>>();
        assert_boundary_traits::<TopicSubscriber<u64, Id>>();
        assert_boundary_traits::<TopicSubscriber<u64, Id, InMemoryTopicCheckpoints>>();
        assert_boundary_traits::<
            TopicCapabilityService<Id, MessageProtocol<MailAddr, TopicEffectEvent>>,
        >();
        assert_boundary_traits::<
            TopicCapabilityService<
                Id,
                MessageProtocol<MailAddr, TopicEffectEvent<Infallible>>,
                InMemoryTopicCheckpoints,
            >,
        >();
    }

    #[test]
    fn public_topic_adapter_types_are_send_sync_unpin() {
        assert_boundary_traits::<NoCheckpoint>();
        assert_boundary_traits::<TopicSubscriberMatch>();
        assert_boundary_traits::<TopicMatchError>();
        assert_boundary_traits::<TopicPublishError<Infallible>>();
        assert_boundary_traits::<TopicSubscribeError<Infallible, Infallible>>();
        assert_boundary_traits::<TopicCheckpointCommitError<Infallible>>();
        assert_boundary_traits::<TopicDelivery<u64>>();
        assert_boundary_traits::<TopicRecv<u64, Infallible>>();
        let _ = check_generic::<DummyIdentity>;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn issued_topic_sequence_holds_turn_permit_until_handoff_completes() {
        let table = TopicSequences::default();
        let binding = session();
        let topic = &binding.topic;
        let actor = &binding.publisher.actor;

        // Dropping a pre-submission turn unissued leaves sequence 0 for the next caller.
        let unissued = table.turn(topic, actor).await.expect("first turn acquired");
        assert_eq!(unissued.next(), 0);
        drop(unissued);

        let first = table
            .turn(topic, actor)
            .await
            .expect("turn re-acquired at gap-free sequence 0");
        assert_eq!(first.next(), 0);
        let (claim, turn_permit) = first.into_claim_and_permit();
        let issued = table.issue(claim).expect("sequence 0 issued");
        assert_eq!(issued, 0);

        // Forced-schedule check: while `turn_permit` is still held across transport
        // `put()`, a second publisher on `(topic, actor)` must remain `Pending`
        // so sequence 1 cannot overtake sequence 0 onto the wire.
        let mut second = pin!(table.turn(topic, actor));
        let while_held = poll_fn(|cx| Poll::Ready(second.as_mut().poll(cx))).await;
        assert!(
            while_held.is_pending(),
            "second publisher must wait until transport handoff drops turn_permit"
        );

        drop(turn_permit);
        let second_turn = second
            .await
            .expect("second turn unblocks once handoff completes");
        assert_eq!(second_turn.next(), 1);
    }

    struct DummyIdentity;

    impl MeshIdentity for DummyIdentity {
        type Error = Infallible;

        fn node_aid(&self) -> &crate::ports::identity::NodeAid {
            unimplemented!()
        }

        fn deployment(&self) -> &crate::ports::identity::DeploymentId {
            unimplemented!()
        }

        fn tenant(&self) -> &crate::ports::identity::TenantId {
            unimplemented!()
        }

        fn network(&self) -> &super::super::Network {
            unimplemented!()
        }

        fn assurance(&self) -> crate::ports::identity::IdentityAssurance {
            unimplemented!()
        }

        async fn protect<'a>(
            &'a self,
            _input: crate::ports::identity::ProtectionInput<'a>,
        ) -> Result<Box<[u8]>, Self::Error> {
            unimplemented!()
        }

        async fn verify<'a>(
            &'a self,
            _input: crate::ports::identity::VerificationInput<'a>,
        ) -> Result<
            std::sync::Arc<crate::ports::identity::EvidenceClaims>,
            crate::ports::identity::VerificationFailure<Self::Error>,
        > {
            unimplemented!()
        }
    }
}
