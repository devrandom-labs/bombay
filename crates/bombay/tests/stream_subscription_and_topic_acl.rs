//! Integration and defect-inversion tests for `B6`:
//! - Credit-paced `StreamSubscription` over `ChannelStreamSource` and `MnesisStreamSource`
//!   (`GenStage` demand pacing, zero-credit `ReachedLiveTail`, stream ID reuse after
//!   completion, and `D-RETIRE-1` retirement cancellation).
//! - Publisher-boundary `TopicSubscriberGate::Verified` enforcing
//!   `MeshIdentity::authorize_topic_subscribe` before admission or replay.
//!
//! `B18`: `MeshControl::evict_topic_subscriber` ends one subscriber on one topic,
//! locally and at the publisher boundary, and leaves everything else running.

mod application_support;
#[cfg(feature = "remote")]
mod network_support;

use core::marker::PhantomData;
use core::num::NonZeroU32;
use core::time::Duration;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use application_support::within;
use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EventLayer, InterpreterRequests,
    MessageProtocol, Never, NoBirths, User,
};
use bombay::ports::stream::{
    StreamCommand, StreamEndReason, StreamEvent, StreamSource, StreamStep,
};
use bombay::prelude::*;
use tokio::sync::mpsc;
use tokio::time::sleep;

// =============================================================================
// B6 StreamSubscription Actor Fixture
// =============================================================================

enum StreamActorCommand<Source> {
    Open {
        id: u64,
        source: Source,
        credit: NonZeroU32,
    },
    Grant {
        id: u64,
        items: NonZeroU32,
    },
    Cancel {
        id: u64,
    },
}

struct StreamConsumer<Source: StreamSource> {
    observed: mpsc::Sender<StreamEvent<u64, Source::Item>>,
    _source: PhantomData<fn() -> Source>,
}

impl<Source: StreamSource> BehaviorBase for StreamConsumer<Source> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Source: StreamSource> Behavior for StreamConsumer<Source> {
    type Protocol = MessageProtocol<MailAddr, StreamActorCommand<Source>>;
    type Event =
        EventLayer<StreamEvent<u64, Source::Item>, User<MailAddr, StreamActorCommand<Source>>>;
    type Sends = InterpreterRequests<StreamCommand<u64, Source>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Owned(stream_event) => {
                let _full = self.observed.try_send(stream_event);
                Ok(Actions::cont())
            }
            EventLayer::Inner(User { message, .. }) => match message {
                StreamActorCommand::Open { id, source, credit } => Ok(Actions::send(
                    InterpreterRequests::one(StreamCommand::Open {
                        id,
                        source,
                        initial_credit: credit,
                    }),
                )),
                StreamActorCommand::Grant { id, items } => Ok(Actions::send(
                    InterpreterRequests::one(StreamCommand::GrantCredit { id, items }),
                )),
                StreamActorCommand::Cancel { id } => Ok(Actions::send(InterpreterRequests::one(
                    StreamCommand::Cancel { id },
                ))),
            },
        }
    }
}

struct DropSignallingSource {
    inner: ChannelStreamSource<u64>,
    dropped: Arc<AtomicBool>,
}

impl Drop for DropSignallingSource {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::Release);
    }
}

impl StreamSource for DropSignallingSource {
    type Item = u64;
    type Error = core::convert::Infallible;

    async fn next_step(&mut self) -> StreamStep<Self::Item, Self::Error> {
        self.inner.next_step().await
    }
}

#[tokio::test(flavor = "current_thread")]
async fn stream_subscription_enforces_credit_pacing_live_tail_reuse_and_retirement_drop() {
    let (obs_tx, mut obs_rx) = mpsc::channel(32);
    let mut app = within(App::begin().open())
        .await
        .expect("stream app starts");
    let sender = within(
        app.actor(
            StreamConsumer::<DropSignallingSource> {
                observed: obs_tx,
                _source: PhantomData,
            }
            .stop_on_shutdown()
            .with_interpreter(StreamSubscription::<u64, DropSignallingSource>::factory()),
        ),
    )
    .await
    .expect("stream app starts");
    let app = within(app.ready()).await.expect("stream app starts");
    let local = calls::local(&sender);

    let (src_tx, src_rx) = mpsc::channel(8);
    let dropped = Arc::new(AtomicBool::new(false));
    src_tx.send(StreamStep::Item(10)).await.unwrap();
    src_tx.send(StreamStep::ReachedLiveTail).await.unwrap();
    src_tx.send(StreamStep::Item(20)).await.unwrap();
    src_tx.send(StreamStep::Item(30)).await.unwrap();
    src_tx.send(StreamStep::Completed).await.unwrap();

    local
        .send(StreamActorCommand::Open {
            id: 1,
            source: DropSignallingSource {
                inner: ChannelStreamSource::new(src_rx),
                dropped: Arc::clone(&dropped),
            },
            credit: NonZeroU32::new(2).unwrap(),
        })
        .await
        .expect("open command sent");

    // Credit=2 delivers item 10, zero-credit ReachedLiveTail, and item 20 — NOT item 30.
    assert_eq!(
        within(obs_rx.recv()).await,
        Some(StreamEvent::Item { id: 1, item: 10 })
    );
    assert_eq!(
        within(obs_rx.recv()).await,
        Some(StreamEvent::ReachedLiveTail { id: 1 })
    );
    assert_eq!(
        within(obs_rx.recv()).await,
        Some(StreamEvent::Item { id: 1, item: 20 })
    );
    sleep(Duration::from_millis(40)).await;
    assert!(
        obs_rx.try_recv().is_err(),
        "item 30 must remain paused while item credit is zero"
    );

    // Grant 2 more credits -> item 30 + Completed; source drops cleanly.
    local
        .send(StreamActorCommand::Grant {
            id: 1,
            items: NonZeroU32::new(2).unwrap(),
        })
        .await
        .expect("grant command sent");
    assert_eq!(
        within(obs_rx.recv()).await,
        Some(StreamEvent::Item { id: 1, item: 30 })
    );
    assert_eq!(
        within(obs_rx.recv()).await,
        Some(StreamEvent::Ended {
            id: 1,
            reason: StreamEndReason::Completed,
        })
    );

    let live_dropped = verify_cancel_and_reopen_id(local, &mut obs_rx).await;

    within(app.shutdown()).await.expect("clean shutdown");
    assert!(
        live_dropped.load(Ordering::Acquire),
        "D-RETIRE-1 retirement must cancel and drop open StreamSource"
    );
}

async fn verify_cancel_and_reopen_id(
    local: &bombay::LocalClient<StopOnShutdown<StreamConsumer<DropSignallingSource>>>,
    obs_rx: &mut mpsc::Receiver<StreamEvent<u64, u64>>,
) -> Arc<AtomicBool> {
    let (_cancel_tx, cancel_rx) = mpsc::channel(4);
    local
        .send(StreamActorCommand::Open {
            id: 2,
            source: DropSignallingSource {
                inner: ChannelStreamSource::new(cancel_rx),
                dropped: Arc::new(AtomicBool::new(false)),
            },
            credit: NonZeroU32::MIN,
        })
        .await
        .expect("open stream 2");
    local
        .send(StreamActorCommand::Cancel { id: 2 })
        .await
        .expect("cancel stream 2");
    assert_eq!(
        within(obs_rx.recv()).await,
        Some(StreamEvent::Ended {
            id: 2,
            reason: StreamEndReason::Cancelled,
        })
    );

    // Re-open the SAME stream ID `1` after completion (proves finished-entry cleanup)
    // and verify D-RETIRE-1 shutdown drops the live source promptly.
    let (_hold_tx, hold_rx) = mpsc::channel(4);
    let live_dropped = Arc::new(AtomicBool::new(false));
    local
        .send(StreamActorCommand::Open {
            id: 1,
            source: DropSignallingSource {
                inner: ChannelStreamSource::new(hold_rx),
                dropped: Arc::clone(&live_dropped),
            },
            credit: NonZeroU32::MIN,
        })
        .await
        .expect("reopen command sent");
    sleep(Duration::from_millis(30)).await;
    assert!(!live_dropped.load(Ordering::Acquire));
    live_dropped
}

#[cfg(feature = "durable")]
mod durable_stream {
    use bombay::ports::stream::{StreamSource, StreamStep};
    use bombay::prelude::*;
    use bombay_durable_drivers::memory::InMemoryStore;
    use mnesis::Version;
    use mnesis_store::{
        PendingBatch, RawEventStore, SchemaVersion, Store, StreamKey, Subscription,
        pending_envelope,
    };

    use super::application_support::within;

    #[tokio::test(flavor = "current_thread")]
    async fn mnesis_stream_source_bridges_catchup_and_live_tail_under_credit() {
        let store = Store::new(InMemoryStore::new());
        let stream = StreamKey::from_slice(b"orders/1");
        let first_env = pending_envelope(Version::INITIAL)
            .event_type("Created")
            .payload(Bytes::from_static(b"{}"))
            .schema_version(SchemaVersion::INITIAL)
            .build()
            .expect("valid pending envelope");
        let _ = store
            .raw()
            .append(&stream, None, PendingBatch::from_parts(&first_env, &[]))
            .await
            .expect("append historical event");

        let subscription = Subscription::new(&store)
            .subscribe_all(None)
            .expect("subscribe_all opens");
        let mut source = MnesisStreamSource::new(subscription);

        let first = within(source.next_step()).await;
        assert!(matches!(
            first,
            StreamStep::Item((_pos, _key, env)) if env.version() == Version::INITIAL
        ));
        let caught_up = within(source.next_step()).await;
        assert!(matches!(caught_up, StreamStep::ReachedLiveTail));

        let second_env = pending_envelope(Version::new(2).unwrap())
            .event_type("Updated")
            .payload(Bytes::from_static(b"{}"))
            .schema_version(SchemaVersion::INITIAL)
            .build()
            .expect("valid pending envelope");
        let _ = store
            .raw()
            .append(
                &stream,
                Some(Version::INITIAL),
                PendingBatch::from_parts(&second_env, &[]),
            )
            .await
            .expect("append live event");

        let live = within(source.next_step()).await;
        assert!(matches!(
            live,
            StreamStep::Item((_pos, _key, env)) if env.version() == Version::new(2).unwrap()
        ));
    }
}

#[cfg(feature = "remote")]
mod topic_subscriber_acl {
    use core::future::{Future as _, poll_fn};
    use core::pin::pin;
    use core::task::Poll;
    use core::time::Duration;
    use std::sync::{Arc, Barrier};

    use bombay::ports::identity::{
        AuthorityRevision, AuthorizationDenial, AuthorizationRefusal, DeploymentId, NodeAid,
        PrincipalAid, RevocationFloorState,
    };
    use bombay::ports::topic::{
        TopicContract, TopicName, TopicPublisherConfig, TopicReplayCapacity, TopicSubscriberConfig,
        TopicSubscriberGate, TopicSubscriptionEnd,
    };
    use bombay::prelude::*;
    use bombay::remote::{
        MeshControl, MeshTopics, RemoteCallError, TopicPublisher, TopicRecv,
        TopicReplayCompleteness, TopicSubscribeError, TopicSubscriber,
        TopicSubscriberEvictionReport, TopicSubscriberMatch,
    };
    use bombay::testing::{SimulatedMeshIdentity, SimulatedTopicAuthority};
    use serde::{Deserialize, Serialize};
    use tokio::sync::oneshot;
    use tokio::time::timeout;

    use super::network_support::network::{
        EndpointRole, configuration, reserve_localhost_addresses,
    };

    const PUBLISHER_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const SUBSCRIBER_AID: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const SECRET: u64 = 0x5eed;
    const BOUND: Duration = Duration::from_secs(15);

    #[derive(Clone, Debug, Default)]
    struct GateOwner;

    #[bombay::actor]
    impl GateOwner {
        const fn ping(&self) -> u64 {
            1
        }
    }

    #[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
    struct LedgerNotice {
        seq: u64,
        blob: String,
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[allow(
        clippy::too_many_lines,
        reason = "keep the complete test scenario and its assertions together"
    )]
    async fn topic_subscriber_gate_enforces_publisher_boundary_acl_and_replay() {
        timeout(BOUND, async {
            let deployment = DeploymentId::try_from(Box::<str>::from("b6-acl-test")).unwrap();
            let topic = TopicName::try_from("events/orders").unwrap();
            let publisher_aid: NodeAid = PUBLISHER_AID.parse().unwrap();
            let subscriber_aid: NodeAid = SUBSCRIBER_AID.parse().unwrap();
            let authority = SimulatedTopicAuthority::new();
            authority.deny_subscriber(
                topic.clone(),
                PrincipalAid::from(subscriber_aid.clone()),
                AuthorizationDenial::Forbidden,
            );

            let [listen_addr] = reserve_localhost_addresses::<1>();
            let tls_addr = format!("tls/{listen_addr}");

            let sub_identity = SimulatedMeshIdentity::new(
                subscriber_aid.clone(),
                deployment.clone(),
                configuration(&tls_addr, &EndpointRole::Receiver),
                SECRET,
            )
            .with_topic_authority(authority.clone());
            let mut sub_app = App::begin()
                .test_identity(sub_identity)
                .open()
                .await
                .expect("subscriber app starts");
            let sub_owner = sub_app
                .actor(GateOwner)
                .await
                .expect("subscriber app starts");
            let sub_mesh = sub_app.mesh_control();
            let sub_topics = sub_app.topics();
            let sub_app = sub_app.ready().await.expect("subscriber app starts");

            // M1 defect inversion: `TopicSubscriber` open must evaluate `authorize_topic_subscribe` locally too!
            let open_denied = sub_topics
                .subscriber::<GateOwner, LedgerNotice>(
                    &sub_owner,
                    topic.clone(),
                    TopicSubscriberConfig::standard(),
                )
                .await;
            assert!(
                matches!(open_denied, Err(TopicSubscribeError::Revoked(_))),
                "unauthorized local TopicSubscriber open must be refused"
            );

            let pub_identity = SimulatedMeshIdentity::new(
                publisher_aid.clone(),
                deployment,
                configuration(&tls_addr, &EndpointRole::Caller),
                SECRET,
            )
            .with_topic_authority(authority.clone());
            let mut pub_app = App::begin()
                .test_identity(pub_identity)
                .open()
                .await
                .expect("publisher app starts");
            let pub_owner = pub_app
                .actor(GateOwner)
                .await
                .expect("publisher app starts");
            let pub_topics = pub_app.topics();
            let pub_app = pub_app.ready().await.expect("publisher app starts");

            let publisher = pub_topics
                .publisher::<GateOwner, LedgerNotice>(
                    &pub_owner,
                    topic.clone(),
                    TopicPublisherConfig::standard()
                        .with_contract(TopicContract::ReplayableHistory)
                        .with_subscriber_gate(TopicSubscriberGate::verified_with_replay(
                            TopicReplayCapacity::new(32).expect("valid capacity"),
                        )),
                )
                .await
                .expect("publisher opens with subscriber gate");

            let (first_seq, expected_seqs) = seed_large_replay_batch(&publisher).await;
            assert_unauthorized_admission_denied(&sub_mesh, &publisher_aid, &topic).await;

            // Grant subscriber ACL -> subscriber open succeeds, and > 13 KiB replay buffer paginates cleanly (`M2`)!
            authority.allow_subscriber(&topic, &PrincipalAid::from(subscriber_aid.clone()));
            let mut live_sub = sub_topics
                .subscriber::<GateOwner, LedgerNotice>(
                    &sub_owner,
                    topic.clone(),
                    TopicSubscriberConfig::standard(),
                )
                .await
                .expect("authorized subscriber opens");

            assert_paginated_replay(&sub_mesh, &publisher_aid, &topic, first_seq, &expected_seqs)
                .await;

            // M1 defect inversion: revoking subscriber ACL causes `recheck_authority` to latch `Revoked`.
            authority.deny_subscriber(
                topic.clone(),
                PrincipalAid::from(subscriber_aid),
                AuthorizationDenial::Forbidden,
            );
            assert!(
                live_sub.recheck_authority().await.is_err(),
                "recheck_authority must immediately detect subscriber ACL revocation"
            );

            drop(publisher);
            sub_app.shutdown().await.expect("subscriber shuts down");
            pub_app.shutdown().await.expect("publisher shuts down");
        })
        .await
        .expect("test completes within bound");
    }

    async fn assert_unauthorized_admission_denied(
        mesh: &MeshControl<SimulatedMeshIdentity>,
        publisher_aid: &NodeAid,
        topic: &TopicName,
    ) {
        let denied = mesh
            .request_topic_subscription_admission(
                publisher_aid,
                topic,
                None,
                Duration::from_secs(5),
            )
            .await;
        assert!(
            matches!(
                denied,
                Err(RemoteCallError::Denied(AuthorizationDenial::Forbidden))
            ),
            "unauthorized subscriber must be denied at publisher boundary, got: {denied:?}"
        );
    }

    async fn seed_large_replay_batch(
        publisher: &bombay::remote::TopicPublisher<LedgerNotice, SimulatedMeshIdentity>,
    ) -> (u64, Vec<u64>) {
        let r1 = publisher
            .publish(&LedgerNotice {
                seq: 1,
                blob: "a".repeat(900),
            })
            .await
            .expect("publication 1 succeeds");
        let mut expected_seqs = Vec::new();
        for seq in 2..=16 {
            let receipt = publisher
                .publish(&LedgerNotice {
                    seq,
                    blob: "x".repeat(900),
                })
                .await
                .expect("publication succeeds");
            expected_seqs.push(receipt.sequence);
        }
        (r1.sequence, expected_seqs)
    }

    async fn assert_paginated_replay(
        mesh: &MeshControl<SimulatedMeshIdentity>,
        publisher_aid: &NodeAid,
        topic: &TopicName,
        after_first: u64,
        expected_seqs: &[u64],
    ) {
        let mut cursor = Some(after_first);
        let mut collected_seqs = Vec::new();
        let mut saw_page = false;
        loop {
            let page = mesh
                .request_topic_subscription_admission(
                    publisher_aid,
                    topic,
                    cursor,
                    Duration::from_secs(5),
                )
                .await
                .expect("authorized subscriber admitted with paginated replay");
            assert_eq!(page.topic, "events/orders");
            for frame in &page.replayed {
                let decoded: LedgerNotice = frame.decode().expect("typed replay decode");
                assert_eq!(decoded.blob.len(), 900);
                collected_seqs.push(frame.sequence);
            }
            match page.completeness {
                TopicReplayCompleteness::Complete => break,
                TopicReplayCompleteness::Page {
                    resume_after_sequence,
                } => {
                    saw_page = true;
                    cursor = Some(resume_after_sequence);
                }
                TopicReplayCompleteness::OversizedFrame { sequence } => {
                    panic!("frame {sequence} fits into one reply")
                }
                TopicReplayCompleteness::Truncated { floor } => {
                    panic!("every frame is still buffered, yet the floor is {floor}")
                }
            }
        }
        assert!(
            saw_page,
            "13+ KiB replay buffer must paginate across 8 KiB wire frames"
        );
        assert_eq!(collected_seqs, expected_seqs);
    }

    #[derive(Clone, Default)]
    struct EvictionCounter {
        count: u64,
    }

    #[bombay::actor(remote)]
    impl EvictionCounter {
        fn bump(&mut self) -> u64 {
            self.count += 1;
            self.count
        }
    }

    /// A running node, the counter it exposes and its mesh handles.
    struct EvictionNode {
        app: RunningApp,
        counter: ActorRef<EvictionCounter>,
        mesh: MeshControl<SimulatedMeshIdentity>,
        topics: MeshTopics<SimulatedMeshIdentity>,
    }

    async fn start_eviction_node(
        aid: &str,
        address: &str,
        role: &EndpointRole,
        authority: &SimulatedTopicAuthority,
    ) -> EvictionNode {
        let identity = SimulatedMeshIdentity::new(
            aid.parse().expect("valid node AID"),
            DeploymentId::try_from(Box::<str>::from("b18-eviction")).expect("valid deployment"),
            configuration(address, role),
            SECRET,
        )
        .with_topic_authority(authority.clone());
        let mut app = App::begin()
            .test_identity(identity)
            .open()
            .await
            .expect("node starts");
        let counter = app
            .actor(EvictionCounter::default().expose())
            .await
            .expect("node starts");
        let (mesh, topics) = (app.mesh_control(), app.topics());
        EvictionNode {
            app: app.ready().await.expect("node starts"),
            counter,
            mesh,
            topics,
        }
    }

    fn principal(aid: &str) -> PrincipalAid {
        PrincipalAid::from(aid.parse::<NodeAid>().expect("valid node AID"))
    }

    async fn subscribe(
        node: &EvictionNode,
        topic: &TopicName,
    ) -> Result<
        TopicSubscriber<String, SimulatedMeshIdentity>,
        TopicSubscribeError<<SimulatedMeshIdentity as MeshIdentity>::Error>,
    > {
        node.topics
            .subscriber::<EvictionCounter, String>(
                &node.counter,
                topic.clone(),
                TopicSubscriberConfig::standard(),
            )
            .await
    }

    async fn open_publisher(
        node: &EvictionNode,
        topic: &TopicName,
        config: TopicPublisherConfig,
    ) -> TopicPublisher<String, SimulatedMeshIdentity> {
        node.topics
            .publisher::<EvictionCounter, String>(&node.counter, topic.clone(), config)
            .await
            .expect("publisher opens")
    }

    async fn publish(publisher: &TopicPublisher<String, SimulatedMeshIdentity>, text: &str) {
        let _receipt = publisher
            .publish(&text.to_owned())
            .await
            .expect("publication succeeds");
    }

    /// Receive until `text` arrives, skipping the node's own looped-back publications.
    async fn expect_delivery(
        subscriber: &mut TopicSubscriber<String, SimulatedMeshIdentity>,
        text: &str,
    ) {
        loop {
            match subscriber.recv().await {
                TopicRecv::Delivered(delivery) if delivery.payload() == text => return,
                TopicRecv::Delivered(_) => {}
                other => panic!("expected {text:?}, got {other:?}"),
            }
        }
    }

    async fn assert_revoked(subscriber: &mut TopicSubscriber<String, SimulatedMeshIdentity>) {
        let ended = subscriber.recv().await;
        assert!(
            matches!(
                ended,
                TopicRecv::Ended(TopicSubscriptionEnd::Revoked(AuthorizationRefusal::Stale))
            ),
            "{ended:?}"
        );
    }

    const fn evicted(local: usize, remote: usize) -> TopicSubscriberEvictionReport {
        TopicSubscriberEvictionReport {
            evicted_local_subscribers: local,
            failed_local_teardowns: 0,
            known_remote_sessions: remote,
            floor_state: RevocationFloorState::Exact,
        }
    }

    /// Every handle on the host rests on the peer's grant at revision 1, and the peer
    /// also calls the host at revision 0. An eviction that ignored the topic, the
    /// handle kind or the per-topic scope would therefore end more than one of them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn b18_local_topic_eviction_ends_only_the_matching_subscriber() {
        timeout(BOUND, async {
            let [address] = reserve_localhost_addresses::<1>();
            let address = format!("tls/{address}");
            let [topic_a, topic_b] =
                ["b18/a", "b18/b"].map(|name| TopicName::try_from(name).unwrap());
            let issuer = principal(SUBSCRIBER_AID);
            let host_authority = SimulatedTopicAuthority::new();
            for topic in [&topic_a, &topic_b] {
                host_authority.set_grant_issuer(topic.clone(), issuer.clone(), 1);
            }
            let host = start_eviction_node(
                PUBLISHER_AID,
                &address,
                &EndpointRole::Receiver,
                &host_authority,
            )
            .await;
            let peer = start_eviction_node(
                SUBSCRIBER_AID,
                &address,
                &EndpointRole::Caller,
                &SimulatedTopicAuthority::new(),
            )
            .await;

            let mut host_a = subscribe(&host, &topic_a).await.expect("host opens a");
            let mut host_b = subscribe(&host, &topic_b).await.expect("host opens b");
            let mut peer_a = subscribe(&peer, &topic_a).await.expect("peer opens a");
            let host_pub_a =
                open_publisher(&host, &topic_a, TopicPublisherConfig::standard()).await;
            let peer_pub_a =
                open_publisher(&peer, &topic_a, TopicPublisherConfig::standard()).await;
            let peer_pub_b =
                open_publisher(&peer, &topic_b, TopicPublisherConfig::standard()).await;
            let host_counter = peer
                .app
                .remote::<EvictionCounter>(PUBLISHER_AID.parse().unwrap())
                .with_timeout(Duration::from_secs(5));
            wait_until_connected(&peer_pub_b, &mut host_b).await;
            wait_until_connected(&peer_pub_a, &mut host_a).await;
            wait_until_connected(&host_pub_a, &mut peer_a).await;
            let before = host_counter.bump().await.expect("peer calls host");

            let control = &host.mesh;
            let (report, ()) = tokio::join!(
                control.evict_topic_subscriber(
                    topic_a.clone(),
                    issuer.clone(),
                    AuthorityRevision::new(2),
                ),
                async {
                    for call in 1..=8 {
                        assert_eq!(host_counter.bump().await.unwrap(), before + call);
                    }
                },
            );
            // The peer calls the host as this principal, so its live delivery is cut too.
            assert_eq!(report, evicted(1, 1));

            publish(&peer_pub_a, "after-eviction").await;
            assert_revoked(&mut host_a).await;
            assert_revoked(&mut host_a).await;
            publish(&peer_pub_b, "b-continues").await;
            expect_delivery(&mut host_b, "b-continues").await;
            publish(&host_pub_a, "publisher-continues").await;
            assert_eq!(host_counter.bump().await.unwrap(), before + 9);
            expect_no_delivery(&mut peer_a, "publisher-continues").await;

            // Reopening below the floor is refused, and rotated authority is accepted.
            let refused = subscribe(&host, &topic_a).await;
            assert!(
                matches!(
                    refused,
                    Err(TopicSubscribeError::Revoked(AuthorizationRefusal::Stale))
                ),
                "{refused:?}"
            );
            host_authority.set_grant_issuer(topic_a.clone(), issuer, 2);
            let mut rotated = subscribe(&host, &topic_a).await.expect("revision 2 opens");
            wait_until_connected(&peer_pub_a, &mut rotated).await;

            for publisher in [host_pub_a, peer_pub_a, peer_pub_b] {
                publisher.close().await.expect("publisher closes");
            }
            peer.app.shutdown().await.expect("peer shuts down");
            host.app.shutdown().await.expect("host shuts down");
        })
        .await
        .expect("test completes within bound");
    }

    /// Assert that `text` does not arrive within a bounded wait.
    async fn expect_no_delivery(
        subscriber: &mut TopicSubscriber<String, SimulatedMeshIdentity>,
        text: &str,
    ) {
        let arrived = timeout(
            Duration::from_millis(500),
            expect_delivery(subscriber, text),
        )
        .await;
        assert!(arrived.is_err(), "{text:?} reached a cut subscriber");
    }

    /// The next text to arrive, so that an unexpected earlier one cannot be skipped.
    async fn next_text(subscriber: &mut TopicSubscriber<String, SimulatedMeshIdentity>) -> String {
        match subscriber.recv().await {
            TopicRecv::Delivered(delivery) => delivery.payload().clone(),
            other => panic!("expected a delivery, got {other:?}"),
        }
    }

    /// One topic from its publisher on the host to its subscriber on the peer.
    struct LiveTopic {
        name: TopicName,
        publisher: TopicPublisher<String, SimulatedMeshIdentity>,
        subscriber: TopicSubscriber<String, SimulatedMeshIdentity>,
    }

    impl LiveTopic {
        /// Open both ends and wait until the peer has received everything sent so far.
        async fn open(host: &EvictionNode, peer: &EvictionNode, name: &str) -> Self {
            let name = TopicName::try_from(name).expect("valid topic");
            let gate = TopicPublisherConfig::standard()
                .with_subscriber_gate(TopicSubscriberGate::verified_no_replay());
            let publisher = open_publisher(host, &name, gate).await;
            let mut subscriber = subscribe(peer, &name).await.expect("subscriber opens");
            wait_until_connected(&publisher, &mut subscriber).await;
            publish(&publisher, "granted").await;
            expect_delivery(&mut subscriber, "granted").await;
            Self {
                name,
                publisher,
                subscriber,
            }
        }

        async fn assert_delivers(&mut self, text: &str) {
            publish(&self.publisher, text).await;
            assert_eq!(next_text(&mut self.subscriber).await, text);
        }

        /// Publish here and then on `live`. Both cross one link in order, so once the
        /// later text has arrived, this one was withheld and is not merely late.
        async fn assert_withheld(&mut self, live: &mut Self) {
            publish(&self.publisher, "withheld").await;
            live.assert_delivers("still live").await;
            let next = timeout(Duration::from_millis(500), self.subscriber.recv()).await;
            assert!(next.is_err(), "{next:?}");
        }

        async fn admission(&self, peer: &EvictionNode) -> Result<(), AuthorizationDenial> {
            let answer = peer
                .mesh
                .request_topic_subscription_admission(
                    &PUBLISHER_AID.parse().expect("valid publisher AID"),
                    &self.name,
                    None,
                    Duration::from_secs(5),
                )
                .await;
            match answer {
                Ok(_admission) => Ok(()),
                Err(RemoteCallError::Denied(denial)) => Err(denial),
                Err(unsettled) => panic!("expected a settled admission, got {unsettled:?}"),
            }
        }
    }

    /// The peer never closes or rechecks a handle here: only the host acts on the eviction.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn b18_eviction_cuts_live_remote_delivery_of_one_topic_until_readmission() {
        timeout(BOUND, async {
            let [address] = reserve_localhost_addresses::<1>();
            let address = format!("tls/{address}");
            let peer_principal = principal(SUBSCRIBER_AID);
            let peer_authority = SimulatedTopicAuthority::new();
            let host = start_eviction_node(
                PUBLISHER_AID,
                &address,
                &EndpointRole::Receiver,
                &SimulatedTopicAuthority::new(),
            )
            .await;
            let peer = start_eviction_node(
                SUBSCRIBER_AID,
                &address,
                &EndpointRole::Caller,
                &peer_authority,
            )
            .await;
            let mut topic_a = LiveTopic::open(&host, &peer, "b18/live/a").await;
            let mut topic_b = LiveTopic::open(&host, &peer, "b18/live/b").await;
            let revoked = topic_a.name.clone();
            let host_counter = peer
                .app
                .remote::<EvictionCounter>(PUBLISHER_AID.parse().unwrap())
                .with_timeout(Duration::from_secs(5));
            let before = host_counter.bump().await.expect("peer calls host");

            let control = &host.mesh;
            let evict = async |floor: u64| {
                control
                    .evict_topic_subscriber(
                        revoked.clone(),
                        peer_principal.clone(),
                        AuthorityRevision::new(floor),
                    )
                    .await
            };
            // A zero floor revokes nothing, even for a caller that holds no admission.
            assert_eq!(evict(0).await, evicted(0, 0));
            topic_a.assert_delivers("not revoked").await;

            peer_authority.set_grant_issuer(revoked.clone(), peer_principal.clone(), 1);
            assert_eq!(topic_a.admission(&peer).await, Ok(()));
            assert_eq!(evict(2).await, evicted(0, 1));
            topic_a.assert_withheld(&mut topic_b).await;
            assert_eq!(host_counter.bump().await.unwrap(), before + 1);

            // A refused admission leaves the cut in place.
            assert_eq!(
                topic_a.admission(&peer).await,
                Err(AuthorizationDenial::Forbidden)
            );
            topic_a.assert_withheld(&mut topic_b).await;

            // The same handle resumes, and nothing withheld arrives late.
            peer_authority.set_grant_issuer(revoked.clone(), peer_principal.clone(), 2);
            assert_eq!(topic_a.admission(&peer).await, Ok(()));
            topic_a.assert_delivers("restored").await;
            // Repeating the eviction does not end the readmitted session.
            assert_eq!(evict(2).await, evicted(0, 0));
            topic_a.assert_delivers("still admitted").await;

            peer.app.shutdown().await.expect("peer shuts down");
            host.app.shutdown().await.expect("host shuts down");
        })
        .await
        .expect("test completes within bound");
    }

    /// The node-wide eviction cuts the topic it had admitted the peer on, and only that one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn b11_principal_eviction_cuts_live_remote_delivery_of_admitted_topics() {
        timeout(BOUND, async {
            let [address] = reserve_localhost_addresses::<1>();
            let address = format!("tls/{address}");
            let peer_principal = principal(SUBSCRIBER_AID);
            let peer_authority = SimulatedTopicAuthority::new();
            let host = start_eviction_node(
                PUBLISHER_AID,
                &address,
                &EndpointRole::Receiver,
                &SimulatedTopicAuthority::new(),
            )
            .await;
            let peer = start_eviction_node(
                SUBSCRIBER_AID,
                &address,
                &EndpointRole::Caller,
                &peer_authority,
            )
            .await;
            let mut admitted = LiveTopic::open(&host, &peer, "b11/admitted").await;
            let mut unadmitted = LiveTopic::open(&host, &peer, "b11/unadmitted").await;
            peer_authority.set_grant_issuer(admitted.name.clone(), peer_principal.clone(), 1);
            assert_eq!(admitted.admission(&peer).await, Ok(()));

            let report = host
                .mesh
                .evict_principal(peer_principal.clone(), AuthorityRevision::new(2))
                .await;
            assert_eq!(report.evicted_replay_sessions, 1);
            admitted.assert_withheld(&mut unadmitted).await;
            assert_eq!(
                admitted.admission(&peer).await,
                Err(AuthorizationDenial::Forbidden)
            );
            admitted.assert_withheld(&mut unadmitted).await;

            peer_authority.set_grant_issuer(admitted.name.clone(), peer_principal, 2);
            assert_eq!(admitted.admission(&peer).await, Ok(()));
            admitted.assert_delivers("restored").await;

            peer.app.shutdown().await.expect("peer shuts down");
            host.app.shutdown().await.expect("host shuts down");
        })
        .await
        .expect("test completes within bound");
    }

    /// Publish until `subscriber` receives, so later publications cannot be lost to discovery.
    async fn wait_until_connected(
        publisher: &TopicPublisher<String, SimulatedMeshIdentity>,
        subscriber: &mut TopicSubscriber<String, SimulatedMeshIdentity>,
    ) {
        let node = publisher.actor().controller.clone();
        let probe = format!("probe-{node:?}");
        loop {
            publish(publisher, &probe).await;
            if timeout(
                Duration::from_millis(100),
                expect_delivery(subscriber, &probe),
            )
            .await
            .is_ok()
            {
                return;
            }
        }
    }

    /// The host is a delegated leaf here: it carries no revision of its own, so any
    /// floor ends it, however recent the issuer's revision is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn b18_eviction_returns_after_a_delegated_subscriber_is_undeclared() {
        timeout(BOUND, async {
            let [address] = reserve_localhost_addresses::<1>();
            let topic = TopicName::try_from("b18/undeclared").unwrap();
            let authority = SimulatedTopicAuthority::new();
            authority.set_grant_issuer(topic.clone(), principal(SUBSCRIBER_AID), 9);
            let host = start_eviction_node(
                PUBLISHER_AID,
                &format!("tls/{address}"),
                &EndpointRole::Receiver,
                &authority,
            )
            .await;
            let publisher = open_publisher(&host, &topic, TopicPublisherConfig::standard()).await;
            let mut subscriber = subscribe(&host, &topic).await.expect("subscriber opens");
            let matched = publisher.wait_for_subscribers(Duration::ZERO).await;
            assert_eq!(matched.unwrap(), TopicSubscriberMatch::Matched);

            // The only worker thread is held, so the subscriber's teardown cannot run yet.
            let release = Arc::new(Barrier::new(2));
            let (occupied, worker_occupied) = oneshot::channel();
            let held = Arc::clone(&release);
            let worker = tokio::spawn(async move {
                let _sent = occupied.send(());
                held.wait();
            });
            worker_occupied.await.expect("the worker is occupied");
            let control = &host.mesh;
            let mut eviction = pin!(control.evict_topic_subscriber(
                topic,
                principal(PUBLISHER_AID),
                AuthorityRevision::new(1),
            ));
            let first_poll = poll_fn(|cx| Poll::Ready(eviction.as_mut().poll(cx))).await;
            release.wait();
            assert!(first_poll.is_pending(), "{first_poll:?}");
            let report = eviction.await;
            worker.await.expect("the worker is released");
            assert_eq!(report, evicted(1, 0));
            let matched = publisher.wait_for_subscribers(Duration::ZERO).await;
            assert_eq!(matched.unwrap(), TopicSubscriberMatch::TimedOut);
            assert_revoked(&mut subscriber).await;

            publisher.close().await.expect("publisher closes");
            host.app.shutdown().await.expect("host shuts down");
        })
        .await
        .expect("test completes within bound");
    }

    /// Ask the publisher boundary for admission and assert its signed answer.
    async fn assert_admission(
        subscriber: &EvictionNode,
        topic: &TopicName,
        expected: Result<&str, AuthorizationDenial>,
    ) {
        let answer = subscriber
            .mesh
            .request_topic_subscription_admission(
                &PUBLISHER_AID.parse().expect("valid publisher AID"),
                topic,
                None,
                Duration::from_secs(5),
            )
            .await;
        match (answer, expected) {
            (Ok(admission), Ok(replayed)) => {
                let texts: Vec<String> = admission
                    .replayed
                    .iter()
                    .map(|frame| frame.decode().expect("replayed text"))
                    .collect();
                assert_eq!(texts, [replayed]);
                assert_eq!(admission.completeness, TopicReplayCompleteness::Complete);
            }
            (Err(RemoteCallError::Denied(denial)), Err(expected)) => assert_eq!(denial, expected),
            (answer, expected) => panic!("expected {expected:?}, got {answer:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn b18_churn_on_one_topic_never_refuses_a_subscriber_of_another() {
        const DENIED: Result<&str, AuthorizationDenial> = Err(AuthorizationDenial::Forbidden);
        const FLOORS_PER_TOPIC: usize = 1_024;
        const TOPICS_WITH_OWN_FLOORS: usize = 256;

        timeout(BOUND, async {
            let [address] = reserve_localhost_addresses::<1>();
            let address = format!("tls/{address}");
            let [busy, quiet] =
                ["b18/busy", "b18/quiet"].map(|name| TopicName::try_from(name).unwrap());
            let caller = principal(SUBSCRIBER_AID);
            let authority = SimulatedTopicAuthority::new();
            for topic in [&busy, &quiet] {
                authority.set_grant_issuer(topic.clone(), caller.clone(), 1);
            }
            let host = start_eviction_node(
                PUBLISHER_AID,
                &address,
                &EndpointRole::Receiver,
                &SimulatedTopicAuthority::new(),
            )
            .await;
            let subscriber =
                start_eviction_node(SUBSCRIBER_AID, &address, &EndpointRole::Caller, &authority)
                    .await;
            let gate = TopicPublisherConfig::standard()
                .with_contract(TopicContract::ReplayableHistory)
                .with_subscriber_gate(TopicSubscriberGate::verified_with_replay(
                    TopicReplayCapacity::new(4).unwrap(),
                ));
            let busy_pub = open_publisher(&host, &busy, gate.clone()).await;
            let quiet_pub = open_publisher(&host, &quiet, gate).await;
            publish(&busy_pub, "busy").await;
            publish(&quiet_pub, "quiet").await;
            assert_admission(&subscriber, &busy, Ok("busy")).await;

            let control = &host.mesh;
            let floor = AuthorityRevision::new(2);
            let evict = async |topic: &TopicName, revoked: PrincipalAid| {
                control
                    .evict_topic_subscriber(topic.clone(), revoked, floor)
                    .await
            };
            for index in 0..=FLOORS_PER_TOPIC {
                assert_eq!(
                    control.topic_subscriber_floor_state(&busy),
                    RevocationFloorState::Exact
                );
                let _report = evict(&busy, principal(&format!("DA{index:A>42}"))).await;
            }
            assert_eq!(
                control.topic_subscriber_floor_state(&busy),
                RevocationFloorState::Saturated {
                    overflow_floor: bombay::remote::AuthorityFloor::AtLeast(floor)
                }
            );
            assert_admission(&subscriber, &busy, DENIED).await;
            assert_eq!(
                control.topic_subscriber_floor_state(&quiet),
                RevocationFloorState::Exact
            );
            assert_eq!(control.replay_floor_state(), RevocationFloorState::Exact);
            assert_admission(&subscriber, &quiet, Ok("quiet")).await;

            // Once every own set of floors is taken, `quiet` still gets a shared one.
            for index in 1..TOPICS_WITH_OWN_FLOORS {
                let other = TopicName::try_from(format!("b18/other/{index}").as_str()).unwrap();
                let _report = evict(&other, principal(PUBLISHER_AID)).await;
            }
            assert_eq!(evict(&quiet, caller).await, evicted(0, 1));
            assert_admission(&subscriber, &quiet, DENIED).await;

            busy_pub.close().await.expect("publisher closes");
            quiet_pub.close().await.expect("publisher closes");
            subscriber
                .app
                .shutdown()
                .await
                .expect("subscriber shuts down");
            host.app.shutdown().await.expect("host shuts down");
        })
        .await
        .expect("test completes within bound");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn b18_publisher_boundary_denies_evicted_direct_and_delegated_subscribers() {
        const DENIED: Result<&str, AuthorizationDenial> = Err(AuthorizationDenial::Forbidden);
        const ISSUER_AID: &str = "EHJvdXRlcmEAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

        timeout(BOUND, async {
            let [address] = reserve_localhost_addresses::<1>();
            let address = format!("tls/{address}");
            let [direct, delegated] =
                ["b18/direct", "b18/delegated"].map(|name| TopicName::try_from(name).unwrap());
            let caller = principal(SUBSCRIBER_AID);
            let issuer = principal(ISSUER_AID);
            let authority = SimulatedTopicAuthority::new();
            authority.set_grant_issuer(direct.clone(), caller.clone(), 1);
            authority.set_grant_issuer(delegated.clone(), issuer.clone(), 5);
            let host = start_eviction_node(
                PUBLISHER_AID,
                &address,
                &EndpointRole::Receiver,
                &SimulatedTopicAuthority::new(),
            )
            .await;
            let subscriber =
                start_eviction_node(SUBSCRIBER_AID, &address, &EndpointRole::Caller, &authority)
                    .await;
            let gate = TopicPublisherConfig::standard()
                .with_contract(TopicContract::ReplayableHistory)
                .with_subscriber_gate(TopicSubscriberGate::verified_with_replay(
                    TopicReplayCapacity::new(4).unwrap(),
                ));
            let direct_pub = open_publisher(&host, &direct, gate.clone()).await;
            let delegated_pub = open_publisher(&host, &delegated, gate).await;
            publish(&direct_pub, "direct").await;
            publish(&delegated_pub, "delegated").await;
            assert_admission(&subscriber, &direct, Ok("direct")).await;
            assert_admission(&subscriber, &delegated, Ok("delegated")).await;

            let control = &host.mesh;
            let evict = async |topic: &TopicName, revoked: &PrincipalAid, floor: u64| {
                control
                    .evict_topic_subscriber(
                        topic.clone(),
                        revoked.clone(),
                        AuthorityRevision::new(floor),
                    )
                    .await
            };

            // Direct caller: refused below the floor, on this topic only.
            assert_eq!(evict(&direct, &caller, 2).await, evicted(0, 1));
            assert_admission(&subscriber, &direct, DENIED).await;
            assert_admission(&subscriber, &delegated, Ok("delegated")).await;
            authority.set_grant_issuer(direct.clone(), caller.clone(), 2);
            assert_admission(&subscriber, &direct, Ok("direct")).await;
            // Repeated and lower evictions neither end the rotated session nor lower the floor.
            assert_eq!(evict(&direct, &caller, 2).await, evicted(0, 0));
            assert_eq!(evict(&direct, &caller, 1).await, evicted(0, 0));
            assert_admission(&subscriber, &direct, Ok("direct")).await;
            authority.set_grant_issuer(direct.clone(), caller.clone(), 1);
            assert_admission(&subscriber, &direct, DENIED).await;

            // Grant issuer: its revision fences the delegated caller.
            assert_eq!(evict(&delegated, &issuer, 6).await, evicted(0, 1));
            assert_admission(&subscriber, &delegated, DENIED).await;
            authority.set_grant_issuer(delegated.clone(), issuer.clone(), 6);
            assert_admission(&subscriber, &delegated, Ok("delegated")).await;

            // Delegated leaf: the issuer's revision cannot vouch for an evicted caller.
            assert_eq!(evict(&delegated, &caller, 1).await, evicted(0, 1));
            assert_admission(&subscriber, &delegated, DENIED).await;
            // The same caller acting for itself does carry a revision, and 1 meets the floor.
            authority.set_grant_issuer(delegated.clone(), caller.clone(), 1);
            assert_admission(&subscriber, &delegated, Ok("delegated")).await;

            direct_pub.close().await.expect("publisher closes");
            delegated_pub.close().await.expect("publisher closes");
            subscriber
                .app
                .shutdown()
                .await
                .expect("subscriber shuts down");
            host.app.shutdown().await.expect("host shuts down");
        })
        .await
        .expect("test completes within bound");
    }
}
