//! Deterministic Layer 2b `ClusterSimulator` witnesses for `TOPIC-01..05`
//! (zero Tokio runtime). They need `remote`, whose in-memory checkpoint store
//! they run on.
#![cfg(feature = "remote")]

use core::convert::Infallible;
use core::num::{NonZeroU64, NonZeroUsize};
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::pin::pin;
use std::sync::Arc;

use bombay::ports::identity::{
    ActorName, AuthorizationRefusal, DeploymentId, DiscoveryEpoch, NodeAid, PrincipalAid,
    ScopedActorId, TenantId,
};
use bombay::ports::topic::{
    BoundedTopicIngress, SubscriberOverflowNotice, SubscriberOverflowPolicy,
    TopicCheckpointAdvance, TopicCheckpointExpectation, TopicCheckpointKey, TopicCheckpointPort,
    TopicCheckpointRevisionState, TopicCheckpointScope, TopicContract, TopicIngressPush,
    TopicIngressState, TopicName, TopicProvenanceConfig, TopicProvenanceTracker, TopicPublisherId,
    TopicSequenceProvenance,
};
use bombay::ports::transport::{Datagram, Endpoint, Handoff, TransportPort};
use bombay::remote::InMemoryTopicCheckpoints;
use bombay::testing::sim::{
    ClusterSimulator, HostId, HostInput, HostStep, PacketAction, PacketId, ScenarioEvent,
    ScenarioInput, SimHost,
};

const PUBLISHER_HOST: HostId = HostId::new(0);
const SUBSCRIBER_HOST: HostId = HostId::new(1);
const SPLIT_BRAIN_HOST: HostId = HostId::new(2);
const PACKET_LIMIT: NonZeroUsize = NonZeroUsize::new(64).expect("positive packet limit");

fn poll_ready<F: core::future::Future>(future: F) -> F::Output {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    match pin!(future).poll(&mut cx) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("in-memory checkpoint future must complete synchronously"),
    }
}

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("sim-topic")).expect("valid deployment")
}

fn topic_name(name: &str) -> TopicName {
    TopicName::try_from(name).expect("valid topic")
}

fn scoped_actor(endpoint: &Endpoint, name: &str) -> ScopedActorId {
    ScopedActorId {
        controller: PrincipalAid::from(endpoint.node().clone()),
        name: ActorName::try_from(Box::from(name)).expect("valid actor"),
    }
}

/// Compact `sans-IO` binary frame for Layer 2b SIM (`--no-default-features`, zero serde):
/// `[contract: 1B][epoch_tag: 1B][epoch_val: 8B][seq: 8B][payload: 8B]`.
fn encode_frame(
    contract: TopicContract,
    epoch: DiscoveryEpoch,
    seq: u64,
    payload: u64,
) -> Datagram {
    let mut bytes = Vec::with_capacity(26);
    bytes.push(match contract {
        TopicContract::Ephemeral => 0,
        TopicContract::ReplayableHistory => 1,
    });
    match epoch {
        DiscoveryEpoch::Volatile => {
            bytes.push(0);
            bytes.extend_from_slice(&0_u64.to_be_bytes());
        }
        DiscoveryEpoch::Fenced(value) => {
            bytes.push(1);
            bytes.extend_from_slice(&value.get().to_be_bytes());
        }
    }
    bytes.extend_from_slice(&seq.to_be_bytes());
    bytes.extend_from_slice(&payload.to_be_bytes());
    Datagram::new(Arc::from(bytes), Arc::from(&b"sim-proof"[..]))
}

struct DecodedFrame {
    contract: TopicContract,
    epoch: DiscoveryEpoch,
    seq: u64,
    payload: u64,
}

fn decode_frame(datagram: &Datagram) -> Option<DecodedFrame> {
    let raw = datagram.protected();
    if raw.len() != 26 {
        return None;
    }
    let contract = match raw[0] {
        0 => TopicContract::Ephemeral,
        1 => TopicContract::ReplayableHistory,
        _ => return None,
    };
    let epoch_val = u64::from_be_bytes(raw[2..10].try_into().ok()?);
    let epoch = match raw[1] {
        0 => DiscoveryEpoch::Volatile,
        1 => DiscoveryEpoch::Fenced(NonZeroU64::new(epoch_val)?),
        _ => return None,
    };
    let seq = u64::from_be_bytes(raw[10..18].try_into().ok()?);
    let payload = u64::from_be_bytes(raw[18..26].try_into().ok()?);
    Some(DecodedFrame {
        contract,
        epoch,
        seq,
        payload,
    })
}

#[derive(Clone)]
struct SimTopicConfig {
    contract: TopicContract,
    capacity: NonZeroUsize,
    policy: SubscriberOverflowPolicy,
    checkpoints: Option<Arc<InMemoryTopicCheckpoints>>,
    override_publisher_node: Option<NodeAid>,
}

enum SimTopicInput {
    Publish {
        to: Endpoint,
        contract: TopicContract,
        epoch: DiscoveryEpoch,
        seq: u64,
        payload: u64,
    },
    ConsumeOne,
    Revoke(AuthorizationRefusal),
    RetireOwner,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum SimTopicObservation {
    Delivered {
        seq: u64,
        payload: u64,
        provenance: TopicSequenceProvenance,
        overflow: Option<SubscriberOverflowNotice>,
    },
    RejectedProvenance {
        seq: u64,
        provenance: TopicSequenceProvenance,
    },
    Ended(TopicIngressState),
    DrainedCount(usize),
}

struct QueuedFrame {
    from: Endpoint,
    datagram: Datagram,
}

struct SimTopicHost {
    endpoint: Endpoint,
    contract: TopicContract,
    ingress: BoundedTopicIngress<QueuedFrame>,
    tracker: TopicProvenanceTracker,
    checkpoints: Option<Arc<InMemoryTopicCheckpoints>>,
    override_publisher_node: Option<NodeAid>,
}

impl SimTopicHost {
    fn consume_one(&mut self, step: &mut HostStep<'_, SimTopicObservation>) {
        if self.ingress.state() != TopicIngressState::Active {
            step.observe(SimTopicObservation::Ended(self.ingress.state()));
            return;
        }
        let Some(frame) = self.ingress.pop() else {
            return;
        };
        let Some(decoded) = decode_frame(&frame.datagram) else {
            return;
        };
        if decoded.contract != self.contract {
            return;
        }
        let logical_node = self
            .override_publisher_node
            .clone()
            .unwrap_or_else(|| frame.from.node().clone());
        let publisher = TopicPublisherId {
            node: logical_node.clone(),
            principal: PrincipalAid::from(logical_node.clone()),
            runtime: frame.from.session().clone(),
            actor: ScopedActorId {
                controller: PrincipalAid::from(logical_node),
                name: ActorName::try_from(Box::from("pub")).expect("valid"),
            },
        };
        let provenance = self
            .tracker
            .observe(&publisher, decoded.epoch, decoded.seq)
            .expect("valid sequence");
        if provenance.is_rejected() {
            step.observe(SimTopicObservation::RejectedProvenance {
                seq: decoded.seq,
                provenance,
            });
            return;
        }
        let overflow = self.ingress.take_overflow_notice();
        if self.contract == TopicContract::ReplayableHistory && provenance.advances_high_water() {
            self.commit_checkpoint(&publisher, decoded.epoch, decoded.seq);
        }
        step.observe(SimTopicObservation::Delivered {
            seq: decoded.seq,
            payload: decoded.payload,
            provenance,
            overflow,
        });
    }

    fn commit_checkpoint(&mut self, publisher: &TopicPublisherId, epoch: DiscoveryEpoch, seq: u64) {
        let Some(store) = &self.checkpoints else {
            return;
        };
        let pub_key = publisher.key();
        let cp_key = TopicCheckpointKey {
            deployment: deployment(),
            tenant: TenantId::default(),
            subscriber: scoped_actor(&self.endpoint, "sub"),
            topic: topic_name("orders/events"),
            publisher: pub_key.clone(),
        };
        let expected = match self.tracker.checkpoint_revision(&pub_key) {
            Some(TopicCheckpointRevisionState::Known(rev)) => {
                TopicCheckpointExpectation::Revision(rev)
            }
            _ => TopicCheckpointExpectation::Initial,
        };
        let advance = TopicCheckpointAdvance::new(cp_key, epoch, publisher.runtime.clone(), seq)
            .expect("valid advance");
        let committed =
            poll_ready(store.commit(expected, advance)).expect("checkpoint commit succeeds");
        self.tracker.set_checkpoint_revision(
            &pub_key,
            TopicCheckpointRevisionState::Known(committed.revision),
        );
    }
}

impl SimHost for SimTopicHost {
    type Config = SimTopicConfig;
    type Input = SimTopicInput;
    type Observation = SimTopicObservation;
    type StartupError = Infallible;

    fn boot(
        config: &Self::Config,
        endpoint: &Endpoint,
        _now: Duration,
    ) -> Result<Self, Self::StartupError> {
        let mut tracker = TopicProvenanceTracker::new(TopicProvenanceConfig::standard());
        if config.contract == TopicContract::ReplayableHistory
            && let Some(store) = &config.checkpoints
        {
            let deployment = deployment();
            let tenant = TenantId::default();
            let subscriber = scoped_actor(endpoint, "sub");
            let topic = topic_name("orders/events");
            let scope = TopicCheckpointScope {
                deployment: &deployment,
                tenant: &tenant,
                subscriber: &subscriber,
                topic: &topic,
            };
            let loaded = poll_ready(store.load_topic(
                scope,
                TopicProvenanceConfig::standard().max_tracked_publishers,
            ))
            .expect("in-memory load_topic cannot fail");
            for checkpoint in loaded {
                tracker
                    .seed_checkpoint(
                        checkpoint.key.publisher,
                        checkpoint.epoch,
                        checkpoint.publisher_runtime,
                        checkpoint.last_sequence,
                        TopicCheckpointRevisionState::Known(checkpoint.revision),
                    )
                    .expect("seeded sequence valid");
            }
        }
        Ok(Self {
            endpoint: endpoint.clone(),
            contract: config.contract,
            ingress: BoundedTopicIngress::new(config.capacity, config.policy),
            tracker,
            checkpoints: config.checkpoints.clone(),
            override_publisher_node: config.override_publisher_node.clone(),
        })
    }

    fn advance(
        &mut self,
        input: HostInput<Self::Input>,
        step: &mut HostStep<'_, Self::Observation>,
    ) {
        match input {
            HostInput::Tick(_) => {}
            HostInput::Packet { from, datagram } => {
                match self.ingress.push(QueuedFrame { from, datagram }) {
                    TopicIngressPush::TrippedOverflow { drained, .. } => {
                        step.observe(SimTopicObservation::DrainedCount(drained.len()));
                        step.observe(SimTopicObservation::Ended(self.ingress.state()));
                    }
                    TopicIngressPush::Admitted
                    | TopicIngressPush::EvictedOldest { .. }
                    | TopicIngressPush::DroppedNewest { .. }
                    | TopicIngressPush::RejectedTerminal(_) => {}
                }
            }
            HostInput::Local(SimTopicInput::Publish {
                to,
                contract,
                epoch,
                seq,
                payload,
            }) => {
                let handoff = step.try_send(&to, encode_frame(contract, epoch, seq, payload));
                assert!(matches!(handoff, Handoff::Enqueued));
            }
            HostInput::Local(SimTopicInput::Revoke(refusal)) => {
                let drained = self.ingress.terminate(TopicIngressState::Revoked(refusal));
                step.observe(SimTopicObservation::DrainedCount(drained.len()));
                step.observe(SimTopicObservation::Ended(self.ingress.state()));
            }
            HostInput::Local(SimTopicInput::RetireOwner) => {
                let drained = self.ingress.terminate(TopicIngressState::OwnerRetired);
                step.observe(SimTopicObservation::DrainedCount(drained.len()));
                step.observe(SimTopicObservation::Ended(self.ingress.state()));
            }
            HostInput::Local(SimTopicInput::ConsumeOne) => self.consume_one(step),
        }
    }
}

fn start_host(sim: &mut ClusterSimulator<SimTopicHost>, host: HostId) -> Endpoint {
    let events = sim
        .advance(ScenarioInput::Start(host))
        .expect("host starts");
    events
        .into_iter()
        .find_map(|event| match event {
            ScenarioEvent::Started { endpoint, .. } => Some(endpoint),
            _ => None,
        })
        .expect("start event includes endpoint")
}

fn observations(events: &[ScenarioEvent<SimTopicObservation>]) -> Vec<SimTopicObservation> {
    events
        .iter()
        .filter_map(|event| match event {
            ScenarioEvent::Observed { observation, .. } => Some(observation.clone()),
            _ => None,
        })
        .collect()
}

fn enqueued_packets(events: &[ScenarioEvent<SimTopicObservation>]) -> Vec<PacketId> {
    events
        .iter()
        .filter_map(|event| match event {
            ScenarioEvent::Enqueued { packet, .. } => Some(*packet),
            _ => None,
        })
        .collect()
}

#[test]
fn sim_replayable_checkpoint_resume_deduplicates_and_detects_gaps() {
    let checkpoints = Arc::new(InMemoryTopicCheckpoints::standard());
    let config = SimTopicConfig {
        contract: TopicContract::ReplayableHistory,
        capacity: NonZeroUsize::new(8).expect("non-zero"),
        policy: SubscriberOverflowPolicy::DropNewest,
        checkpoints: Some(Arc::clone(&checkpoints)),
        override_publisher_node: None,
    };
    let mut sim = ClusterSimulator::<SimTopicHost>::new(vec![config.clone(), config], PACKET_LIMIT)
        .expect("sim boots");
    let _pub_ep = start_host(&mut sim, PUBLISHER_HOST);
    let sub_ep = start_host(&mut sim, SUBSCRIBER_HOST);
    let fenced_1 = DiscoveryEpoch::Fenced(NonZeroU64::MIN);

    // Publish seq 0 and seq 1, deliver and checkpoint both.
    for seq in 0..=1 {
        let ev = sim
            .advance(ScenarioInput::Local {
                host: PUBLISHER_HOST,
                input: SimTopicInput::Publish {
                    to: sub_ep.clone(),
                    contract: TopicContract::ReplayableHistory,
                    epoch: fenced_1,
                    seq,
                    payload: 100 + seq,
                },
            })
            .expect("publish");
        let pkt = enqueued_packets(&ev)[0];
        sim.advance(ScenarioInput::Packet {
            id: pkt,
            action: PacketAction::Deliver,
        })
        .expect("deliver");
        let consumed = sim
            .advance(ScenarioInput::Local {
                host: SUBSCRIBER_HOST,
                input: SimTopicInput::ConsumeOne,
            })
            .expect("consume");
        assert_eq!(observations(&consumed).len(), 1);
    }
    assert_eq!(checkpoints.len(), 1);

    // Crash and restart subscriber host; durable checkpoints seed tracker with `seen = u64::MAX`.
    sim.advance(ScenarioInput::Crash(SUBSCRIBER_HOST))
        .expect("crash");
    let restarted_sub = start_host(&mut sim, SUBSCRIBER_HOST);

    // Redeliver seq 1 (Duplicate), deliver seq 2 (InOrder), skip 3 and deliver seq 4 (Gap).
    for (seq, expected_prov) in [
        (1_u64, TopicSequenceProvenance::Duplicate { sequence: 1 }),
        (2_u64, TopicSequenceProvenance::InOrder),
        (
            4_u64,
            TopicSequenceProvenance::Gap {
                expected: 3,
                observed: 4,
                missed: 1,
            },
        ),
    ] {
        let ev = sim
            .advance(ScenarioInput::Local {
                host: PUBLISHER_HOST,
                input: SimTopicInput::Publish {
                    to: restarted_sub.clone(),
                    contract: TopicContract::ReplayableHistory,
                    epoch: fenced_1,
                    seq,
                    payload: 200 + seq,
                },
            })
            .expect("publish");
        let pkt = enqueued_packets(&ev)[0];
        sim.advance(ScenarioInput::Packet {
            id: pkt,
            action: PacketAction::Deliver,
        })
        .expect("deliver");
        let consumed = sim
            .advance(ScenarioInput::Local {
                host: SUBSCRIBER_HOST,
                input: SimTopicInput::ConsumeOne,
            })
            .expect("consume");
        assert_eq!(
            observations(&consumed),
            vec![SimTopicObservation::Delivered {
                seq,
                payload: 200 + seq,
                provenance: expected_prov,
                overflow: None,
            }]
        );
    }
}

fn consume_one(sim: &mut ClusterSimulator<SimTopicHost>) -> Vec<SimTopicObservation> {
    observations(
        &sim.advance(ScenarioInput::Local {
            host: SUBSCRIBER_HOST,
            input: SimTopicInput::ConsumeOne,
        })
        .expect("consume"),
    )
}

fn publish_packet(
    sim: &mut ClusterSimulator<SimTopicHost>,
    host: HostId,
    to: &Endpoint,
    epoch: DiscoveryEpoch,
    seq: u64,
) -> PacketId {
    let ev = sim
        .advance(ScenarioInput::Local {
            host,
            input: SimTopicInput::Publish {
                to: to.clone(),
                contract: TopicContract::Ephemeral,
                epoch,
                seq,
                payload: seq,
            },
        })
        .expect("publish");
    enqueued_packets(&ev)[0]
}

fn assert_sim_overflow_outcome(
    policy: SubscriberOverflowPolicy,
    tripped: bool,
    sim: &mut ClusterSimulator<SimTopicHost>,
) {
    match policy {
        SubscriberOverflowPolicy::DropNewest => {
            let first = consume_one(sim);
            assert_eq!(
                first,
                vec![SimTopicObservation::Delivered {
                    seq: 0,
                    payload: 0,
                    provenance: TopicSequenceProvenance::Initial { sequence: 0 },
                    overflow: Some(SubscriberOverflowNotice {
                        policy: SubscriberOverflowPolicy::DropNewest,
                        dropped_count: 3,
                    }),
                }]
            );
        }
        SubscriberOverflowPolicy::DropOldest => {
            let first = consume_one(sim);
            assert_eq!(
                first,
                vec![SimTopicObservation::Delivered {
                    seq: 3,
                    payload: 3,
                    provenance: TopicSequenceProvenance::Initial { sequence: 3 },
                    overflow: Some(SubscriberOverflowNotice {
                        policy: SubscriberOverflowPolicy::DropOldest,
                        dropped_count: 3,
                    }),
                }]
            );
            let second = consume_one(sim);
            assert_eq!(
                second,
                vec![SimTopicObservation::Delivered {
                    seq: 4,
                    payload: 4,
                    provenance: TopicSequenceProvenance::InOrder,
                    overflow: None,
                }]
            );
        }
        SubscriberOverflowPolicy::FailSubscription => {
            assert!(tripped, "FailSubscription must latch Overflowed on burst");
            let ended = consume_one(sim);
            assert_eq!(
                ended,
                vec![SimTopicObservation::Ended(TopicIngressState::Overflowed {
                    dropped: 1,
                })]
            );
        }
    }
}

#[test]
fn sim_overflow_policies_drop_newest_drop_oldest_and_fail_subscription() {
    for policy in [
        SubscriberOverflowPolicy::DropNewest,
        SubscriberOverflowPolicy::DropOldest,
        SubscriberOverflowPolicy::FailSubscription,
    ] {
        let config = SimTopicConfig {
            contract: TopicContract::Ephemeral,
            capacity: NonZeroUsize::new(2).expect("non-zero"),
            policy,
            checkpoints: None,
            override_publisher_node: None,
        };
        let mut sim =
            ClusterSimulator::<SimTopicHost>::new(vec![config.clone(), config], PACKET_LIMIT)
                .expect("sim boots");
        let _pub_ep = start_host(&mut sim, PUBLISHER_HOST);
        let sub_ep = start_host(&mut sim, SUBSCRIBER_HOST);

        let mut tripped = false;
        for seq in 0..5_u64 {
            let pkt = publish_packet(
                &mut sim,
                PUBLISHER_HOST,
                &sub_ep,
                DiscoveryEpoch::Volatile,
                seq,
            );
            let delivered = sim
                .advance(ScenarioInput::Packet {
                    id: pkt,
                    action: PacketAction::Deliver,
                })
                .expect("deliver");
            if observations(&delivered).iter().any(|o| {
                matches!(
                    o,
                    SimTopicObservation::Ended(TopicIngressState::Overflowed { .. })
                )
            }) {
                tripped = true;
            }
        }
        assert_sim_overflow_outcome(policy, tripped, &mut sim);
    }
}

fn deliver_packet(sim: &mut ClusterSimulator<SimTopicHost>, id: PacketId) {
    sim.advance(ScenarioInput::Packet {
        id,
        action: PacketAction::Deliver,
    })
    .expect("deliver");
}

#[test]
fn sim_duplication_reordering_epoch_advance_and_split_brain_fencing() {
    let base_config = SimTopicConfig {
        contract: TopicContract::Ephemeral,
        capacity: NonZeroUsize::new(16).expect("non-zero"),
        policy: SubscriberOverflowPolicy::DropNewest,
        checkpoints: None,
        override_publisher_node: None,
    };
    let mut probe = ClusterSimulator::<SimTopicHost>::new(
        vec![base_config.clone(), base_config.clone(), base_config],
        PACKET_LIMIT,
    )
    .expect("probe sim");
    let pub_node = start_host(&mut probe, PUBLISHER_HOST).node().clone();

    let sub_config = SimTopicConfig {
        contract: TopicContract::Ephemeral,
        capacity: NonZeroUsize::new(16).expect("non-zero"),
        policy: SubscriberOverflowPolicy::DropNewest,
        checkpoints: None,
        override_publisher_node: Some(pub_node),
    };
    let pub_config = SimTopicConfig {
        override_publisher_node: None,
        ..sub_config.clone()
    };
    let mut sim = ClusterSimulator::<SimTopicHost>::new(
        vec![pub_config.clone(), sub_config.clone(), pub_config.clone()],
        PACKET_LIMIT,
    )
    .expect("sim boots");
    let _pub_ep = start_host(&mut sim, PUBLISHER_HOST);
    let sub_ep = start_host(&mut sim, SUBSCRIBER_HOST);
    let _split_ep = start_host(&mut sim, SPLIT_BRAIN_HOST);
    let epoch_2 = DiscoveryEpoch::Fenced(NonZeroU64::new(2).expect("non-zero"));
    let epoch_1 = DiscoveryEpoch::Fenced(NonZeroU64::MIN);

    let pkts: Vec<_> = (0..=2_u64)
        .map(|seq| publish_packet(&mut sim, PUBLISHER_HOST, &sub_ep, epoch_2, seq))
        .collect();
    let dup_ev = sim
        .advance(ScenarioInput::Packet {
            id: pkts[0],
            action: PacketAction::Duplicate,
        })
        .expect("duplicate");
    let dup_pkt = dup_ev
        .iter()
        .find_map(|event| match event {
            ScenarioEvent::Duplicated { copy, .. } => Some(*copy),
            _ => None,
        })
        .expect("duplicate copy id");
    for pkt in [pkts[0], pkts[2], pkts[1], dup_pkt] {
        deliver_packet(&mut sim, pkt);
    }
    for prov in [
        TopicSequenceProvenance::Initial { sequence: 0 },
        TopicSequenceProvenance::Gap {
            expected: 1,
            observed: 2,
            missed: 1,
        },
        TopicSequenceProvenance::OutOfOrder {
            sequence: 1,
            highest: 2,
        },
        TopicSequenceProvenance::Duplicate { sequence: 0 },
    ] {
        let obs = consume_one(&mut sim);
        assert!(matches!(
            obs.as_slice(),
            [SimTopicObservation::Delivered { provenance, .. }] if *provenance == prov
        ));
    }

    let stale_pkt = publish_packet(&mut sim, PUBLISHER_HOST, &sub_ep, epoch_1, 99);
    deliver_packet(&mut sim, stale_pkt);
    let stale_obs = consume_one(&mut sim);
    assert_eq!(
        stale_obs,
        vec![SimTopicObservation::RejectedProvenance {
            seq: 99,
            provenance: TopicSequenceProvenance::StaleEpoch {
                observed: epoch_1,
                current: epoch_2,
            },
        }]
    );

    let conflict_pkt = publish_packet(&mut sim, SPLIT_BRAIN_HOST, &sub_ep, epoch_2, 3);
    deliver_packet(&mut sim, conflict_pkt);
    let conflict_obs = consume_one(&mut sim);
    assert!(matches!(
        conflict_obs.as_slice(),
        [SimTopicObservation::RejectedProvenance {
            seq: 3,
            provenance: TopicSequenceProvenance::EpochConflict { epoch, .. },
        }] if *epoch == epoch_2
    ));

    assert_volatile_session_reset_and_stale_session(pub_config, sub_config);
}

fn assert_volatile_session_reset_and_stale_session(
    pub_config: SimTopicConfig,
    sub_config: SimTopicConfig,
) {
    // Separate volatile-epoch simulation proves SessionReset followed by StaleSession rejection.
    let mut volatile_sim = ClusterSimulator::<SimTopicHost>::new(
        vec![pub_config.clone(), sub_config, pub_config],
        PACKET_LIMIT,
    )
    .expect("volatile sim boots");
    let _v_pub_ep = start_host(&mut volatile_sim, PUBLISHER_HOST);
    let v_sub_ep = start_host(&mut volatile_sim, SUBSCRIBER_HOST);
    let _v_new_ep = start_host(&mut volatile_sim, SPLIT_BRAIN_HOST);

    let first_runtime_pkt = publish_packet(
        &mut volatile_sim,
        PUBLISHER_HOST,
        &v_sub_ep,
        DiscoveryEpoch::Volatile,
        1,
    );
    let delayed_old_runtime_pkt = publish_packet(
        &mut volatile_sim,
        PUBLISHER_HOST,
        &v_sub_ep,
        DiscoveryEpoch::Volatile,
        2,
    );
    let restarted_runtime_pkt = publish_packet(
        &mut volatile_sim,
        SPLIT_BRAIN_HOST,
        &v_sub_ep,
        DiscoveryEpoch::Volatile,
        1,
    );

    deliver_packet(&mut volatile_sim, first_runtime_pkt);
    let initial_obs = consume_one(&mut volatile_sim);
    assert!(matches!(
        initial_obs.as_slice(),
        [SimTopicObservation::Delivered {
            seq: 1,
            provenance: TopicSequenceProvenance::Initial { sequence: 1 },
            ..
        }]
    ));

    deliver_packet(&mut volatile_sim, restarted_runtime_pkt);
    let reset_obs = consume_one(&mut volatile_sim);
    assert!(matches!(
        reset_obs.as_slice(),
        [SimTopicObservation::Delivered {
            seq: 1,
            provenance: TopicSequenceProvenance::SessionReset { sequence: 1, .. },
            ..
        }]
    ));

    deliver_packet(&mut volatile_sim, delayed_old_runtime_pkt);
    let stale_session_obs = consume_one(&mut volatile_sim);
    assert!(matches!(
        stale_session_obs.as_slice(),
        [SimTopicObservation::RejectedProvenance {
            seq: 2,
            provenance: TopicSequenceProvenance::StaleSession { .. },
        }]
    ));
}

#[test]
fn sim_revocation_and_retirement_drain_buffered_ingress() {
    for (trigger, expected_state) in [
        (
            SimTopicInput::Revoke(AuthorizationRefusal::Hosting),
            TopicIngressState::Revoked(AuthorizationRefusal::Hosting),
        ),
        (SimTopicInput::RetireOwner, TopicIngressState::OwnerRetired),
    ] {
        let config = SimTopicConfig {
            contract: TopicContract::Ephemeral,
            capacity: NonZeroUsize::new(4).expect("non-zero"),
            policy: SubscriberOverflowPolicy::DropNewest,
            checkpoints: None,
            override_publisher_node: None,
        };
        let mut sim =
            ClusterSimulator::<SimTopicHost>::new(vec![config.clone(), config], PACKET_LIMIT)
                .expect("sim boots");
        let _pub_ep = start_host(&mut sim, PUBLISHER_HOST);
        let sub_ep = start_host(&mut sim, SUBSCRIBER_HOST);

        for seq in 0..2_u64 {
            let ev = sim
                .advance(ScenarioInput::Local {
                    host: PUBLISHER_HOST,
                    input: SimTopicInput::Publish {
                        to: sub_ep.clone(),
                        contract: TopicContract::Ephemeral,
                        epoch: DiscoveryEpoch::Volatile,
                        seq,
                        payload: seq,
                    },
                })
                .expect("publish");
            sim.advance(ScenarioInput::Packet {
                id: enqueued_packets(&ev)[0],
                action: PacketAction::Deliver,
            })
            .expect("deliver");
        }
        let terminated = observations(
            &sim.advance(ScenarioInput::Local {
                host: SUBSCRIBER_HOST,
                input: trigger,
            })
            .expect("terminate"),
        );
        assert_eq!(
            terminated,
            vec![
                SimTopicObservation::DrainedCount(2),
                SimTopicObservation::Ended(expected_state),
            ]
        );
    }
}
