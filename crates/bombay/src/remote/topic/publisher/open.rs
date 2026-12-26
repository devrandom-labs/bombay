//! Opening a [`TopicPublisher`], its authority monitor and its subscriber admission gate.

use core::future::IntoFuture as _;
use core::marker::PhantomData;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;
use std::collections::VecDeque;
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use tokio::sync::{RwLock, mpsc, oneshot, watch};
use tokio::time::MissedTickBehavior;
use zenoh::qos::CongestionControl;

use super::super::super::ingress::Charged;
use super::super::super::mesh::{
    Mesh, MeshCloseError, MeshIdentity, MeshStartupError, Retaining, RouteCompleteness, retaining,
};
use super::super::admission::{
    TopicReplayedFrame, answer_topic_admission_query, topic_admission_key, topic_admission_protocol,
};
use super::super::{
    RejectedTopicTask, TopicRegistrationError, TopicRevocationTarget, TopicTaskOwner,
    bounded_deadline, build_topic_authority_request, join_topic_entry,
};
use super::{
    TopicPublishError, TopicPublisher, TopicPublisherInner, TopicPublisherLifecycle,
    TopicPublisherState,
};
use crate::address::MailAddr;
use crate::domain::wire::topic as wire_topic;
use crate::observe::Observation;
use crate::ports::identity::{AuthorizationRefusal, ProtocolName};
use crate::ports::topic::{
    ScopedActorId, TopicName, TopicOperation, TopicPublisherConfig, TopicSubscriberGate,
};
use crate::termination::Termination;

async fn next_publisher_recheck(ticker: &mut Option<tokio::time::Interval>) {
    match ticker {
        Some(interval) => {
            let _tick = interval.tick().await;
        }
        None => core::future::pending::<()>().await,
    }
}

/// The sequence slot of the session metadata an admission reply carries: a
/// reply describes the session, and each replayed frame names its own
/// sequence.
const SESSION_SEQUENCE: u64 = 0;

enum PublisherGateRoute {
    Pending(mpsc::Receiver<Retaining>),
    Active(Retaining),
}

struct PublisherAdmissionGate {
    route: PublisherGateRoute,
    gate_protocol: ProtocolName,
    replay_rx: Option<mpsc::Receiver<TopicReplayedFrame>>,
    replay_capacity: usize,
    replay_buffer: VecDeque<TopicReplayedFrame>,
}

/// Handle returned when a declarative [`App::topic_publisher`](crate::App::topic_publisher)
/// opens with `TopicSubscriberGate::Verified`, deferring Zenoh admission-gate declaration
/// until [`PreparedApp::expose_mesh`](crate::PreparedApp::expose_mesh).
pub(crate) struct DeferredTopicGate {
    topic: TopicName,
    activate_tx: mpsc::Sender<Retaining>,
    activated: AtomicBool,
}

impl DeferredTopicGate {
    /// Declare the admission-gate queryable on `mesh` and hand it to the running
    /// publisher monitor task.
    pub(crate) async fn activate<Id: MeshIdentity>(
        &self,
        mesh: &Arc<Mesh<Id>>,
    ) -> Result<(), MeshStartupError> {
        if self.activated.swap(true, Ordering::AcqRel) {
            return Err(MeshStartupError::Declaration(Box::new(
                std::io::Error::other("deferred topic admission gate already activated"),
            )));
        }
        let identity = mesh.identity_ref();
        let gate_key = topic_admission_key(identity.deployment(), identity.node_aid(), &self.topic)
            .map_err(MeshStartupError::Key)?;
        let retained =
            retaining(mesh.session_ref(), gate_key, RouteCompleteness::Incomplete).await?;
        if let Err(
            mpsc::error::TrySendError::Full(retained) | mpsc::error::TrySendError::Closed(retained),
        ) = self.activate_tx.try_send(retained)
        {
            drop(retained.queryable.undeclare().await);
            return Err(MeshStartupError::Declaration(Box::new(
                std::io::Error::other(
                    "topic publisher monitor stopped before deferred admission gate activated",
                ),
            )));
        }
        Ok(())
    }
}

/// Opened declarative topic publisher plus its optional deferred admission gate.
pub(crate) struct OpenedDeferredTopicPublisher<Payload, Id: MeshIdentity> {
    pub(crate) publisher: TopicPublisher<Payload, Id>,
    pub(crate) gate: Option<DeferredTopicGate>,
}

enum GateActivationMode {
    Immediate,
    DeferredUntilExpose,
}

struct OpenedPublisherGate {
    gate: Option<PublisherAdmissionGate>,
    replay_tx: Option<mpsc::Sender<TopicReplayedFrame>>,
    deferred: Option<DeferredTopicGate>,
}

enum PublisherGateEvent {
    Replay(TopicReplayedFrame),
    Activated(Retaining),
    Query(Charged<zenoh::query::Query>),
}

async fn recv_optional_replay(
    rx: &mut Option<mpsc::Receiver<TopicReplayedFrame>>,
) -> Option<TopicReplayedFrame> {
    match rx.as_mut() {
        Some(receiver) => receiver.recv().await,
        None => core::future::pending().await,
    }
}

async fn next_publisher_gate_event(
    gate: &mut Option<PublisherAdmissionGate>,
) -> Option<PublisherGateEvent> {
    let Some(active) = gate.as_mut() else {
        return core::future::pending().await;
    };
    match &mut active.route {
        PublisherGateRoute::Pending(activate_rx) => {
            tokio::select! {
                Some(frame) = recv_optional_replay(&mut active.replay_rx) => Some(PublisherGateEvent::Replay(frame)),
                Some(retained) = activate_rx.recv() => Some(PublisherGateEvent::Activated(retained)),
                else => None,
            }
        }
        PublisherGateRoute::Active(retaining) => {
            tokio::select! {
                Some(frame) = recv_optional_replay(&mut active.replay_rx) => Some(PublisherGateEvent::Replay(frame)),
                Some(retained) = retaining.queue.recv() => Some(PublisherGateEvent::Query(retained)),
                else => None,
            }
        }
    }
}

/// Retain `frame` in the bounded replay ring, ordered by sequence.
///
/// Concurrent `publish(&self)` calls finish protecting their payloads in any
/// order, so frames arrive out of sequence. A replay answer carries a prefix
/// of this ring, and a subscriber resumes after the last sequence it read: a
/// ring in arrival order would let that prefix skip an earlier sequence for
/// good. A full ring keeps its highest sequences.
fn push_replay_frame(
    replay_buffer: &mut VecDeque<TopicReplayedFrame>,
    replay_capacity: usize,
    frame: TopicReplayedFrame,
) {
    if replay_capacity == 0 {
        return;
    }
    if replay_buffer.len() >= replay_capacity {
        let older_than_all_retained = replay_buffer
            .front()
            .is_some_and(|oldest| frame.sequence < oldest.sequence);
        if older_than_all_retained {
            return;
        }
        let _evicted = replay_buffer.pop_front();
    }
    let in_arrival_order = replay_buffer
        .back()
        .is_none_or(|newest| newest.sequence < frame.sequence);
    if in_arrival_order {
        replay_buffer.push_back(frame);
    } else {
        let position = replay_buffer.partition_point(|held| held.sequence < frame.sequence);
        replay_buffer.insert(position, frame);
    }
}

fn check_publisher_authority<Id: MeshIdentity>(
    mesh: &Weak<Mesh<Id>>,
    inner: &TopicPublisherInner,
) -> Option<TopicPublisherLifecycle> {
    let Some(mesh) = mesh.upgrade() else {
        return Some(TopicPublisherLifecycle::Closed);
    };
    if !mesh.assurance_matches() {
        return Some(TopicPublisherLifecycle::AssuranceLost);
    }
    let request = build_topic_authority_request(
        &mesh,
        &inner.topic,
        inner.contract,
        TopicOperation::Publish,
        &inner.actor,
    );
    mesh.identity_ref()
        .authorize_topic(&request)
        .err()
        .map(TopicPublisherLifecycle::Revoked)
}

async fn handle_publisher_gate_event<Id: MeshIdentity>(
    mesh: &Weak<Mesh<Id>>,
    inner: &TopicPublisherInner,
    gate: &mut Option<PublisherAdmissionGate>,
    event: PublisherGateEvent,
) {
    let Some(active) = gate.as_mut() else {
        return;
    };
    match event {
        PublisherGateEvent::Replay(frame) => {
            push_replay_frame(&mut active.replay_buffer, active.replay_capacity, frame);
        }
        PublisherGateEvent::Activated(retained) => {
            active.route = PublisherGateRoute::Active(retained);
        }
        PublisherGateEvent::Query(retained) => {
            if let Some(rx) = active.replay_rx.as_mut() {
                while let Ok(frame) = rx.try_recv() {
                    push_replay_frame(&mut active.replay_buffer, active.replay_capacity, frame);
                }
            }
            if let Some(live_mesh) = mesh.upgrade() {
                answer_topic_admission_query(
                    &live_mesh,
                    &inner.binding(&live_mesh, SESSION_SEQUENCE),
                    &active.gate_protocol,
                    &active.replay_buffer,
                    retained,
                )
                .await;
            }
        }
    }
}

async fn finish_publisher_monitor(
    inner: &TopicPublisherInner,
    gate: Option<PublisherAdmissionGate>,
    reason: TopicPublisherLifecycle,
) -> Result<(), MeshCloseError> {
    let mut failure = None;
    if let Some(active_gate) = gate {
        match active_gate.route {
            PublisherGateRoute::Active(retaining) => {
                if let Err(cause) = retaining.queryable.undeclare().await {
                    MeshCloseError::combine(&mut failure, MeshCloseError::Withdraw(cause));
                }
            }
            PublisherGateRoute::Pending(mut activate_rx) => {
                activate_rx.close();
                while let Ok(retaining) = activate_rx.try_recv() {
                    if let Err(cause) = retaining.queryable.undeclare().await {
                        MeshCloseError::combine(&mut failure, MeshCloseError::Withdraw(cause));
                    }
                }
            }
        }
    }
    if let Err(cause) = inner.teardown_with(reason).await {
        MeshCloseError::combine(&mut failure, cause);
    }
    failure.map_or(Ok(()), Err)
}

async fn run_publisher_monitor<Id: MeshIdentity>(
    mesh: Weak<Mesh<Id>>,
    inner: Arc<TopicPublisherInner>,
    mut stop: oneshot::Receiver<()>,
    recheck_interval: Option<Duration>,
    mut gate: Option<PublisherAdmissionGate>,
) -> Result<(), MeshCloseError> {
    let owner_retired = inner.owner_termination.clone().into_future();
    tokio::pin!(owner_retired);
    let mut lifecycle_rx = inner.lifecycle_tx.subscribe();
    let mut ticker = recheck_interval.map(|duration| {
        let mut interval = tokio::time::interval_at(bounded_deadline(duration), duration);
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        interval
    });
    let reason = loop {
        if inner.owner_termination.try_get().is_some() {
            break TopicPublisherLifecycle::OwnerRetired;
        }
        let current_lifecycle = *lifecycle_rx.borrow();
        if current_lifecycle != TopicPublisherLifecycle::Active {
            break current_lifecycle;
        }
        tokio::select! {
            _stopped = &mut stop => break TopicPublisherLifecycle::Closed,
            _retired = &mut owner_retired => break TopicPublisherLifecycle::OwnerRetired,
            changed = lifecycle_rx.changed() => {
                drop(changed);
                let updated = *lifecycle_rx.borrow();
                if updated != TopicPublisherLifecycle::Active {
                    break updated;
                }
            }
            Some(event) = next_publisher_gate_event(&mut gate) => {
                handle_publisher_gate_event(&mesh, &inner, &mut gate, event).await;
            }
            () = next_publisher_recheck(&mut ticker) => {
                if let Some(terminal) = check_publisher_authority(&mesh, &inner) {
                    break terminal;
                }
            }
        }
    };
    finish_publisher_monitor(&inner, gate, reason).await
}

impl<Id: MeshIdentity> Mesh<Id> {
    async fn open_publisher_admission_gate(
        &self,
        topic: &TopicName,
        gate: TopicSubscriberGate,
        activation: GateActivationMode,
    ) -> Result<OpenedPublisherGate, TopicPublishError<Id::Error>> {
        let TopicSubscriberGate::Verified { replay_capacity } = gate else {
            return Ok(OpenedPublisherGate {
                gate: None,
                replay_tx: None,
                deferred: None,
            });
        };
        let identity = self.identity_ref();
        let gate_protocol =
            topic_admission_protocol(topic).map_err(TopicPublishError::InvalidActorName)?;
        let Ok(gate_key) = topic_admission_key(identity.deployment(), identity.node_aid(), topic)
        else {
            return Err(TopicPublishError::Declaration(Box::new(
                std::io::Error::other("invalid topic admission gate route key"),
            )));
        };
        let (route, deferred) = match activation {
            GateActivationMode::Immediate => {
                if self.is_exposure_deferred() {
                    return Err(TopicPublishError::Revoked(AuthorizationRefusal::Hosting));
                }
                let retained =
                    retaining(self.session_ref(), gate_key, RouteCompleteness::Incomplete)
                        .await
                        .map_err(|err| match err {
                            MeshStartupError::Declaration(cause) => {
                                TopicPublishError::Declaration(cause)
                            }
                            other => TopicPublishError::Declaration(Box::new(other)),
                        })?;
                if let Err(cause) = self.ensure_discovery_published().await {
                    drop(retained.queryable.undeclare().await);
                    return Err(TopicPublishError::Declaration(Box::new(cause)));
                }
                (PublisherGateRoute::Active(retained), None)
            }
            GateActivationMode::DeferredUntilExpose => {
                let (activate_tx, activate_rx) = mpsc::channel(1);
                (
                    PublisherGateRoute::Pending(activate_rx),
                    Some(DeferredTopicGate {
                        topic: topic.clone(),
                        activate_tx,
                        activated: AtomicBool::new(false),
                    }),
                )
            }
        };
        let max_frames = replay_capacity.map_or(0, crate::ports::topic::TopicReplayCapacity::get);
        let (replay_tx, replay_rx) = if max_frames > 0 {
            let (tx, rx) = mpsc::channel(max_frames.clamp(16, 1024));
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        Ok(OpenedPublisherGate {
            gate: Some(PublisherAdmissionGate {
                route,
                gate_protocol,
                replay_rx,
                replay_capacity: max_frames,
                replay_buffer: VecDeque::with_capacity(max_frames.min(256)),
            }),
            replay_tx,
            deferred,
        })
    }

    /// Open one authorized, actor-scoped [`TopicPublisher`] on this mesh.
    pub(crate) async fn open_topic_publisher<Payload>(
        self: &Arc<Self>,
        topic: TopicName,
        config: TopicPublisherConfig,
        actor: ScopedActorId,
        owner_termination: Observation<Termination<MailAddr>>,
    ) -> Result<TopicPublisher<Payload, Id>, TopicPublishError<Id::Error>> {
        let opened = self
            .open_topic_publisher_with_mode(
                topic,
                config,
                actor,
                owner_termination,
                GateActivationMode::Immediate,
            )
            .await?;
        Ok(opened.publisher)
    }

    /// Open one authorized declarative [`TopicPublisher`] whose verified admission
    /// gate is deferred until [`PreparedApp::expose_mesh`](crate::PreparedApp::expose_mesh).
    pub(crate) async fn open_topic_publisher_deferred<Payload>(
        self: &Arc<Self>,
        topic: TopicName,
        config: TopicPublisherConfig,
        actor: ScopedActorId,
        owner_termination: Observation<Termination<MailAddr>>,
    ) -> Result<OpenedDeferredTopicPublisher<Payload, Id>, TopicPublishError<Id::Error>> {
        self.open_topic_publisher_with_mode(
            topic,
            config,
            actor,
            owner_termination,
            GateActivationMode::DeferredUntilExpose,
        )
        .await
    }

    async fn open_topic_publisher_with_mode<Payload>(
        self: &Arc<Self>,
        topic: TopicName,
        config: TopicPublisherConfig,
        actor: ScopedActorId,
        owner_termination: Observation<Termination<MailAddr>>,
        activation: GateActivationMode,
    ) -> Result<OpenedDeferredTopicPublisher<Payload, Id>, TopicPublishError<Id::Error>> {
        if owner_termination.try_get().is_some() {
            return Err(TopicPublishError::OwnerRetired);
        }
        if self.is_topics_closed() {
            return Err(TopicPublishError::MeshClosed);
        }
        if !self.assurance_matches() {
            return Err(TopicPublishError::Assurance);
        }
        let identity = self.identity_ref();
        let route_key = wire_topic::topic_key(identity.deployment(), identity.tenant(), &topic)
            .map_err(TopicPublishError::InvalidKey)?;
        let request = build_topic_authority_request(
            self,
            &topic,
            config.contract(),
            TopicOperation::Publish,
            &actor,
        );
        identity
            .authorize_topic(&request)
            .map_err(TopicPublishError::Revoked)?;

        let OpenedPublisherGate {
            gate,
            replay_tx,
            deferred,
        } = self
            .open_publisher_admission_gate(&topic, config.subscriber_gate(), activation)
            .await?;

        let publisher = match self
            .session_ref()
            .native()
            .declare_publisher(String::from(route_key))
            .congestion_control(CongestionControl::Drop)
            .await
        {
            Ok(publisher) => publisher,
            Err(cause) => {
                if let Some(active_gate) = gate
                    && let PublisherGateRoute::Active(retaining) = active_gate.route
                {
                    drop(retaining.queryable.undeclare().await);
                }
                return Err(TopicPublishError::Declaration(cause));
            }
        };

        let (lifecycle_tx, _lifecycle_rx) = watch::channel(TopicPublisherLifecycle::Active);
        let inner = Arc::new(TopicPublisherInner {
            topic,
            contract: config.contract(),
            schema_version: config.schema_version(),
            actor,
            owner_termination: owner_termination.clone(),
            lifecycle_tx,
            state: RwLock::new(TopicPublisherState::Active(publisher)),
            teardown_error: Mutex::new(None),
        });
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(run_publisher_monitor(
            Arc::downgrade(self),
            Arc::clone(&inner),
            stopped,
            config.authority_recheck_interval(),
            gate,
        ));
        let owner = TopicTaskOwner {
            authority: request,
            target: TopicRevocationTarget::Publisher(Arc::clone(&inner)),
        };
        let registration_id = match self.register_topic_task(&owner_termination, owner, stop, task)
        {
            Ok(id) => id,
            Err(RejectedTopicTask { reason, entry }) => {
                drop(join_topic_entry(*entry).await);
                return Err(match reason {
                    TopicRegistrationError::MeshClosed => TopicPublishError::MeshClosed,
                    TopicRegistrationError::OwnerRetired => TopicPublishError::OwnerRetired,
                    TopicRegistrationError::Revoked(refusal) => TopicPublishError::Revoked(refusal),
                });
            }
        };
        Ok(OpenedDeferredTopicPublisher {
            publisher: TopicPublisher {
                mesh: Arc::clone(self),
                registration_id: Some(registration_id),
                inner,
                replay_tx,
                _payload: PhantomData,
            },
            gate: deferred,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use super::{TopicReplayedFrame, push_replay_frame};

    fn frame(sequence: u64) -> TopicReplayedFrame {
        TopicReplayedFrame {
            sequence,
            payload_json: Box::from("null"),
        }
    }

    fn retained(capacity: usize, arrivals: &[u64]) -> Vec<u64> {
        let mut ring = VecDeque::new();
        for sequence in arrivals {
            push_replay_frame(&mut ring, capacity, frame(*sequence));
        }
        ring.iter().map(|held| held.sequence).collect()
    }

    #[test]
    fn frames_completing_out_of_order_are_retained_in_sequence_order() {
        assert_eq!(retained(8, &[6, 5]), [5, 6]);
        assert_eq!(retained(8, &[3, 1, 2]), [1, 2, 3]);
        assert_eq!(retained(8, &[1, 4, 2, 5, 3]), [1, 2, 3, 4, 5]);
    }

    #[test]
    fn frames_arriving_in_order_keep_their_order() {
        assert_eq!(retained(8, &[1, 2, 3]), [1, 2, 3]);
    }

    #[test]
    fn a_full_ring_keeps_its_highest_sequences_in_order() {
        assert_eq!(retained(2, &[5, 7, 6]), [6, 7]);
        assert_eq!(retained(3, &[1, 2, 3, 4]), [2, 3, 4]);
    }

    #[test]
    fn a_frame_older_than_a_full_ring_is_not_retained() {
        assert_eq!(retained(2, &[6, 7, 5]), [6, 7]);
    }

    #[test]
    fn a_ring_without_capacity_retains_nothing() {
        assert_eq!(retained(0, &[1, 2]), Vec::<u64>::new());
    }
}
