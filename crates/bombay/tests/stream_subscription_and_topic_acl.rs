//! Integration and defect-inversion tests for `B6`:
//! - Credit-paced `StreamSubscription` over `ChannelStreamSource` and `MnesisStreamSource`
//!   (`GenStage` demand pacing, zero-credit `ReachedLiveTail`, stream ID reuse after
//!   completion, and `D-RETIRE-1` retirement cancellation).
//! - Publisher-boundary `TopicSubscriberGate::Verified` enforcing
//!   `MeshIdentity::authorize_topic_subscribe` before admission or replay.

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
    let app = within(
        App::new()
            .actor(
                StreamConsumer::<DropSignallingSource> {
                    observed: obs_tx,
                    _source: PhantomData,
                }
                .stop_on_shutdown()
                .with_interpreter(StreamSubscription::<u64, DropSignallingSource>::factory()),
            )
            .start(),
    )
    .await
    .expect("stream app starts");
    let sender = app.actor::<StopOnShutdown<StreamConsumer<DropSignallingSource>>, _>();
    let local = ActorRef::local(&sender);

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
    use core::time::Duration;

    use bombay::ports::identity::{AuthorizationDenial, DeploymentId, NodeAid, PrincipalAid};
    use bombay::ports::topic::{
        TopicContract, TopicName, TopicPublisherConfig, TopicReplayCapacity, TopicSubscriberConfig,
        TopicSubscriberGate,
    };
    use bombay::prelude::*;
    use bombay::remote::{RemoteCallError, TopicReplayCompleteness, TopicSubscribeError};
    use bombay::testing::{SimulatedMeshIdentity, SimulatedTopicAuthority};
    use serde::{Deserialize, Serialize};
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
            let sub_app = App::new()
                .test_identity(sub_identity)
                .actor(GateOwner)
                .start()
                .await
                .expect("subscriber app starts");

            // M1 defect inversion: `TopicSubscriber` open must evaluate `authorize_topic_subscribe` locally too!
            let open_denied = sub_app
                .topic_subscriber::<GateOwner, LedgerNotice, _>(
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
            let pub_app = App::new()
                .test_identity(pub_identity)
                .actor(GateOwner)
                .start()
                .await
                .expect("publisher app starts");

            let publisher = pub_app
                .topic_publisher::<GateOwner, LedgerNotice, _>(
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
            assert_unauthorized_admission_denied(&sub_app, &publisher_aid, &topic).await;

            // Grant subscriber ACL -> subscriber open succeeds, and > 13 KiB replay buffer paginates cleanly (`M2`)!
            authority.allow_subscriber(&topic, &PrincipalAid::from(subscriber_aid.clone()));
            let mut live_sub = sub_app
                .topic_subscriber::<GateOwner, LedgerNotice, _>(
                    topic.clone(),
                    TopicSubscriberConfig::standard(),
                )
                .await
                .expect("authorized subscriber opens");

            assert_paginated_replay(&sub_app, &publisher_aid, &topic, first_seq, &expected_seqs)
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
        sub_app: &RunningApp<
            (GateOwner, ()),
            (),
            bombay::remote::ConfiguredIdentity<SimulatedMeshIdentity>,
        >,
        publisher_aid: &NodeAid,
        topic: &TopicName,
    ) {
        let denied = sub_app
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
        sub_app: &RunningApp<
            (GateOwner, ()),
            (),
            bombay::remote::ConfiguredIdentity<SimulatedMeshIdentity>,
        >,
        publisher_aid: &NodeAid,
        topic: &TopicName,
        after_first: u64,
        expected_seqs: &[u64],
    ) {
        let mut cursor = Some(after_first);
        let mut collected_seqs = Vec::new();
        let mut saw_page = false;
        loop {
            let page = sub_app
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
            }
        }
        assert!(
            saw_page,
            "13+ KiB replay buffer must paginate across 8 KiB wire frames"
        );
        assert_eq!(collected_seqs, expected_seqs);
    }
}
