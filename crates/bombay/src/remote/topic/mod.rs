//! Layer 3 authorized Zenoh pub/sub topic adapter (`TOPIC-01..05`).
//!
//! Owns actor-scoped [`TopicPublisher`], compile-time contract-separated
//! [`TopicSubscriber`] (`NoCheckpoint` vs [`TopicCheckpointPort`]), and the
//! wired [`TopicCapabilityService`] bridging pure `Behavior` `OwnedItem`
//! effects onto the live mTLS Zenoh mesh.

mod admission;
mod effects;
mod publisher;
mod subscriber;
mod subscriber_ingress;

use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::PoisonError;

use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::mesh::{Mesh, MeshCloseError, MeshIdentity};
use crate::address::MailAddr;
use crate::domain::auth::{RequestSequence, SequenceExhausted};
use crate::observe::Observation;
use crate::ports::topic::{
    ScopedActorId, TopicAuthorityRequest, TopicContract, TopicName, TopicOperation,
};
use crate::termination::Termination;

pub use admission::{TopicReplayedFrame, TopicSubscriptionAdmission};
pub use effects::TopicCapabilityService;
pub use publisher::{TopicMatchError, TopicPublishError, TopicPublisher, TopicSubscriberMatch};
pub(crate) use subscriber::TopicSubscriberOpenRequest;
pub use subscriber::{
    NoCheckpoint, TopicCheckpointCommitError, TopicDelivery, TopicRecv, TopicSubscribeError,
    TopicSubscriber,
};

/// Composite sequence key preserving strictly monotonic publication sequences
/// per `(topic, actor)` across publisher handle close and reopen within one
/// runtime session (`TOPIC-04`).
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(super) struct TopicSequenceKey {
    pub(super) topic: TopicName,
    pub(super) actor: ScopedActorId,
}

pub(super) struct TopicLifecycleEntry {
    pub(super) stop: oneshot::Sender<()>,
    pub(super) task: JoinHandle<Result<(), MeshCloseError>>,
}

/// Lifecycle registry tracking every active and retiring topic monitor/watchdog
/// task owned by one [`Mesh`].
pub(crate) enum TopicLifecycleRegistry {
    Open {
        next_id: u64,
        active: BTreeMap<u64, TopicLifecycleEntry>,
        retiring: Vec<JoinHandle<Result<(), MeshCloseError>>>,
    },
    Closed,
}

impl TopicLifecycleRegistry {
    pub(crate) const fn open() -> Self {
        Self::Open {
            next_id: 1,
            active: BTreeMap::new(),
            retiring: Vec::new(),
        }
    }
}

pub(super) enum TopicRegistrationError {
    MeshClosed,
    OwnerRetired,
}

impl<Id: MeshIdentity> Mesh<Id> {
    /// Allocate the next strictly monotonic sequence number for `(topic, actor)`.
    pub(super) fn issue_topic_sequence(
        &self,
        topic: &TopicName,
        actor: &ScopedActorId,
    ) -> Result<u64, SequenceExhausted> {
        let key = TopicSequenceKey {
            topic: topic.clone(),
            actor: actor.clone(),
        };
        let mut sequences = self
            .topic_sequences_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(sequence) = sequences.get_mut(&key) {
            return sequence.issue();
        }
        let mut sequence = RequestSequence::default();
        let issued = sequence.issue();
        sequences.insert(key, sequence);
        issued
    }

    pub(super) fn is_topics_closed(&self) -> bool {
        let registry = self
            .topics_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        matches!(*registry, TopicLifecycleRegistry::Closed)
    }

    /// Register one active topic monitor/watchdog task while atomically checking
    /// both `TopicLifecycleRegistry::Closed` and `owner_termination` (post-await
    /// open-vs-close TOCTOU fence).
    pub(super) fn register_topic_task(
        &self,
        owner_termination: &Observation<Termination<MailAddr>>,
        stop: oneshot::Sender<()>,
        task: JoinHandle<Result<(), MeshCloseError>>,
    ) -> Result<u64, (TopicRegistrationError, TopicLifecycleEntry)> {
        let mut registry = self
            .topics_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let TopicLifecycleRegistry::Open {
            next_id,
            active,
            retiring,
        } = &mut *registry
        else {
            return Err((
                TopicRegistrationError::MeshClosed,
                TopicLifecycleEntry { stop, task },
            ));
        };
        reap_finished(retiring);
        if owner_termination.try_get().is_some() {
            return Err((
                TopicRegistrationError::OwnerRetired,
                TopicLifecycleEntry { stop, task },
            ));
        }
        let id = *next_id;
        *next_id = next_id.saturating_add(1);
        active.insert(id, TopicLifecycleEntry { stop, task });
        Ok(id)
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

    use behavior::MessageProtocol;

    use super::*;
    use crate::ports::topic::{InMemoryTopicCheckpoints, TopicEffectEvent};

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
