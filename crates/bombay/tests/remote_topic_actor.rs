//! Live mTLS Zenoh suite for [`TopicActor`]: deliveries between calls, one
//! publication pulled at a time, checkpoints stored only after the delivery's
//! whole answer ended, missed publications fetched before the one that
//! revealed them, and a restarted actor caught up from its stored checkpoints
//! while its publisher stays quiet.
#![cfg(feature = "remote")]

mod network_support;

use core::error::Error;
use core::future::Future;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use bombay::StartupError;
use bombay::ports::identity::{AuthorizationDenial, DeploymentId, NodeAid, PrincipalAid};
use bombay::ports::topic::{
    SubscriberOverflowPolicy, TopicCheckpoint, TopicCheckpointAdvance, TopicCheckpointError,
    TopicCheckpointExpectation, TopicCheckpointKey, TopicCheckpointPort, TopicCheckpointScope,
    TopicContract, TopicName, TopicPublisherConfig, TopicReplayCapacity, TopicSequenceProvenance,
    TopicSubscriberConfig, TopicSubscriberGate, TopicSubscriptionEnd,
};
use bombay::prelude::*;
use bombay::remote::{
    InMemoryTopicCheckpoints, TopicCheckpointCommitError, TopicDelivery, TopicNotice,
    TopicPublisher, TopicSubscribeError, TopicSubscriberMatch,
};
use bombay::testing::{SimulatedMeshIdentity, SimulatedTopicAuthority};
use network_support::network::{EndpointRole, configuration, reserve_localhost_addresses};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};

const PUBLISHER_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SUBSCRIBER_AID: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECRET: u64 = 0x5eed;
const BOUND: Duration = Duration::from_secs(40);
const STEP_BOUND: Duration = Duration::from_secs(20);
/// Consecutive panics of one delivery the default restart limit recovers from.
const PANICS: u64 = 3;
const SETTLE: Duration = Duration::from_millis(150);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Note {
    number: u64,
}

/// Why the scripted checkpoint store failed one commit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Failure {
    /// The checkpoint was stored, and the store reported an uncertain outcome.
    Uncertain,
    /// Nothing was stored, and the store reported the revision it holds.
    Conflict,
}

/// What the ledger and its checkpoint store did, in the order they did it.
#[derive(Clone, Debug, Eq, PartialEq)]
enum Step {
    Message {
        sequence: u64,
        provenance: TopicSequenceProvenance,
    },
    Continued(u64),
    Loaded,
    Committed(u64),
    CommitFailed {
        sequence: u64,
        failure: Failure,
    },
    Noticed {
        sequence: u64,
        failure: Failure,
    },
    Ended(TopicSubscriptionEnd),
    Unexpected(String),
}

#[derive(Clone, Debug, Default)]
struct Journal(Arc<Mutex<Vec<Step>>>);

impl Journal {
    fn record(&self, step: Step) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(step);
    }

    fn steps(&self) -> Vec<Step> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The journal once `done` holds for it.
    async fn until(&self, done: impl Fn(&[Step]) -> bool) -> Vec<Step> {
        let reached = timeout(STEP_BOUND, async {
            loop {
                let steps = self.steps();
                if done(&steps) {
                    return steps;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        match reached {
            Ok(steps) => steps,
            Err(elapsed) => panic!("the journal stopped short ({elapsed}): {:#?}", self.steps()),
        }
    }
}

fn message(sequence: u64, provenance: TopicSequenceProvenance) -> Step {
    Step::Message {
        sequence,
        provenance,
    }
}

/// The steps of one in-order delivery whose publisher's revision is cached.
fn in_order(sequence: u64) -> [Step; 3] {
    [
        message(sequence, TopicSequenceProvenance::InOrder),
        Step::Continued(sequence),
        Step::Committed(sequence),
    ]
}

/// Which step of a held delivery's answer waits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HeldStep {
    /// The step before the delivery is folded into the ledger.
    First,
    /// The step after that fold, the answer's last.
    Last,
}

/// One step of one payload number's answer waits here until released.
#[derive(Clone, Debug)]
struct Hold {
    number: u64,
    step: HeldStep,
    release: Arc<Notify>,
}

impl Hold {
    /// Wait for the release when `held` names this `step`.
    async fn wait(held: Option<Self>, step: HeldStep) {
        if let Some(hold) = held.filter(|hold| hold.step == step) {
            hold.release.notified().await;
        }
    }
}

#[derive(Clone, Debug)]
struct Ledger {
    journal: Journal,
    numbers: Vec<u64>,
    hold: Option<Hold>,
    /// The payload number whose continuation panics.
    poisoned: Option<u64>,
    /// How many more times that continuation panics, across restarts.
    panics_left: Arc<AtomicU64>,
}

#[bombay::actor(remote)]
impl Ledger {
    fn numbers(&self) -> Vec<u64> {
        self.numbers.clone()
    }
}

impl Ledger {
    fn new(journal: &Journal) -> Self {
        Self {
            journal: journal.clone(),
            numbers: Vec::new(),
            hold: None,
            poisoned: None,
            panics_left: Arc::new(AtomicU64::new(0)),
        }
    }

    fn holding(mut self, number: u64, step: HeldStep, release: &Arc<Notify>) -> Self {
        self.hold = Some(Hold {
            number,
            step,
            release: Arc::clone(release),
        });
        self
    }

    fn poisoned_at(mut self, number: u64, panics: u64) -> Self {
        self.poisoned = Some(number);
        self.panics_left.store(panics, Ordering::Release);
        self
    }

    /// A three-step answer: the delivery is journaled now, folded into the
    /// ledger by a continuation, and ended by a second continuation.
    fn on_note(&mut self, delivery: TopicDelivery<Note>) -> ActorAnswer<Self> {
        let sequence = delivery.binding().sequence;
        self.journal
            .record(message(sequence, delivery.provenance().clone()));
        let number = delivery.into_payload().number;
        let held = self.hold.clone().filter(|hold| hold.number == number);
        let held_last = held.clone();
        Answer::then(
            Hold::wait(held, HeldStep::First),
            move |ledger: &mut Self, ()| {
                let panics = ledger.poisoned == Some(number)
                    && ledger
                        .panics_left
                        .try_update(Ordering::AcqRel, Ordering::Acquire, |left| {
                            left.checked_sub(1)
                        })
                        .is_ok();
                assert!(!panics, "note {number} is poisoned");
                ledger.journal.record(Step::Continued(sequence));
                ledger.numbers.push(number);
                Answer::then(
                    Hold::wait(held_last, HeldStep::Last),
                    |_ledger: &mut Self, ()| {},
                )
            },
        )
    }

    fn on_notice<CheckpointError>(&mut self, notice: TopicNotice<CheckpointError>)
    where
        CheckpointError: Error + Send + Sync + 'static,
    {
        self.journal.record(match notice {
            TopicNotice::CheckpointCommitFailed {
                binding,
                error: TopicCheckpointCommitError::Store(TopicCheckpointError::Uncertain(_)),
            } => Step::Noticed {
                sequence: binding.sequence,
                failure: Failure::Uncertain,
            },
            TopicNotice::CheckpointCommitFailed {
                binding,
                error: TopicCheckpointCommitError::Store(TopicCheckpointError::Conflict { .. }),
            } => Step::Noticed {
                sequence: binding.sequence,
                failure: Failure::Conflict,
            },
            TopicNotice::Ended(ended) => Step::Ended(ended),
            other => Step::Unexpected(format!("{other:?}")),
        });
    }
}

#[derive(Debug, thiserror::Error)]
#[error("scripted checkpoint store fault")]
struct StoreFault;

/// An in-memory checkpoint store that journals what it is asked and fails
/// the commits its script names.
#[derive(Debug)]
struct ScriptedCheckpoints {
    stored: InMemoryTopicCheckpoints,
    journal: Journal,
    /// The failure of each commit, counted from one.
    failures: BTreeMap<usize, Failure>,
    commits: AtomicUsize,
    /// The checkpoint the last successful commit stored.
    latest: Mutex<Option<TopicCheckpoint>>,
}

impl ScriptedCheckpoints {
    fn new(journal: &Journal, failures: impl IntoIterator<Item = (usize, Failure)>) -> Arc<Self> {
        Arc::new(Self {
            stored: InMemoryTopicCheckpoints::standard(),
            journal: journal.clone(),
            failures: failures.into_iter().collect(),
            commits: AtomicUsize::new(0),
            latest: Mutex::new(None),
        })
    }

    /// Move the latest stored checkpoint on to `last_sequence` without a
    /// delivery, as another instance of the same subscriber would.
    async fn store_past_latest(&self, last_sequence: u64) {
        let latest = self
            .latest
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .expect("a checkpoint was stored");
        let advance = TopicCheckpointAdvance::new(
            latest.key,
            latest.epoch,
            latest.publisher_runtime,
            last_sequence,
        )
        .expect("a sequence below the maximum");
        let _stored = self
            .stored
            .commit(
                TopicCheckpointExpectation::Revision(latest.revision),
                advance,
            )
            .await
            .expect("the stored checkpoint advances");
    }
}

fn scripted<Value>(
    result: Result<Value, TopicCheckpointError>,
) -> Result<Value, TopicCheckpointError<StoreFault>> {
    result.map_err(|error| match error {
        TopicCheckpointError::Conflict { expected, stored } => {
            TopicCheckpointError::Conflict { expected, stored }
        }
        TopicCheckpointError::Regression => TopicCheckpointError::Regression,
        TopicCheckpointError::RevisionExhausted => TopicCheckpointError::RevisionExhausted,
        TopicCheckpointError::CapacityExhausted => TopicCheckpointError::CapacityExhausted,
        TopicCheckpointError::Unavailable(never) | TopicCheckpointError::Uncertain(never) => {
            match never {}
        }
        TopicCheckpointError::TimedOut { within } => TopicCheckpointError::TimedOut { within },
    })
}

impl TopicCheckpointPort for ScriptedCheckpoints {
    type Error = StoreFault;

    async fn load_topic<'a>(
        &'a self,
        scope: TopicCheckpointScope<'a>,
        limit: NonZeroUsize,
    ) -> Result<Vec<TopicCheckpoint>, TopicCheckpointError<StoreFault>> {
        scripted(self.stored.load_topic(scope, limit).await)
    }

    async fn load<'a>(
        &'a self,
        key: &'a TopicCheckpointKey,
    ) -> Result<Option<TopicCheckpoint>, TopicCheckpointError<StoreFault>> {
        self.journal.record(Step::Loaded);
        scripted(self.stored.load(key).await)
    }

    async fn commit(
        &self,
        expected: TopicCheckpointExpectation,
        advance: TopicCheckpointAdvance,
    ) -> Result<TopicCheckpoint, TopicCheckpointError<StoreFault>> {
        let sequence = advance.last_sequence();
        let attempt = self.commits.fetch_add(1, Ordering::AcqRel) + 1;
        match self.failures.get(&attempt).copied() {
            Some(failure @ Failure::Uncertain) => {
                let _stored = scripted(self.stored.commit(expected, advance).await)?;
                self.journal
                    .record(Step::CommitFailed { sequence, failure });
                Err(TopicCheckpointError::Uncertain(StoreFault))
            }
            Some(failure @ Failure::Conflict) => {
                let stored = scripted(self.stored.load(advance.key()).await)?
                    .map(|checkpoint| checkpoint.revision);
                self.journal
                    .record(Step::CommitFailed { sequence, failure });
                Err(TopicCheckpointError::Conflict { expected, stored })
            }
            None => {
                let committed = scripted(self.stored.commit(expected, advance).await)?;
                *self.latest.lock().unwrap_or_else(PoisonError::into_inner) =
                    Some(committed.clone());
                self.journal.record(Step::Committed(sequence));
                Ok(committed)
            }
        }
    }
}

#[derive(Clone, Debug, Default)]
struct Feed;

#[bombay::actor]
impl Feed {
    const fn ping(&self) -> u64 {
        1
    }
}

/// One publisher node and the address its subscribers connect to.
struct Deployment {
    address: String,
    authority: SimulatedTopicAuthority,
}

impl Deployment {
    fn new() -> Self {
        let [listen] = reserve_localhost_addresses::<1>();
        Self {
            address: format!("tls/{listen}"),
            authority: SimulatedTopicAuthority::new(),
        }
    }

    fn node(&self, aid: &str, role: &EndpointRole) -> SimulatedMeshIdentity {
        SimulatedMeshIdentity::new(
            aid.parse().expect("valid node AID"),
            DeploymentId::try_from(Box::<str>::from("topic-actor")).expect("valid deployment"),
            configuration(&self.address, role),
            SECRET,
        )
        .with_topic_authority(self.authority.clone())
    }

    fn subscriber(&self) -> SimulatedMeshIdentity {
        self.node(SUBSCRIBER_AID, &EndpointRole::Caller)
    }

    /// Start the listening publisher node and open its publisher of `topic()`.
    async fn feed(
        &self,
        contract: TopicContract,
    ) -> (RunningApp, TopicPublisher<Note, SimulatedMeshIdentity>) {
        let mut feed = App::begin()
            .test_identity(self.node(PUBLISHER_AID, &EndpointRole::Receiver))
            .open()
            .await
            .expect("the publisher node starts");
        let owner = feed.actor(Feed).await.expect("the publisher node starts");
        let topics = feed.topics();
        let feed = feed.ready().await.expect("the publisher node starts");
        let publisher = topics
            .publisher::<Feed, Note>(
                &owner,
                topic(),
                TopicPublisherConfig::standard()
                    .with_contract(contract)
                    .with_subscriber_gate(TopicSubscriberGate::verified_with_replay(
                        TopicReplayCapacity::new(64).expect("valid replay capacity"),
                    )),
            )
            .await
            .expect("the publisher opens");
        (feed, publisher)
    }
}

fn topic() -> TopicName {
    TopicName::try_from("events/notes").expect("valid topic")
}

fn subscriber_principal() -> PrincipalAid {
    PrincipalAid::from(SUBSCRIBER_AID.parse::<NodeAid>().expect("valid node AID"))
}

async fn matched(publisher: &TopicPublisher<Note, SimulatedMeshIdentity>) {
    let matched = publisher
        .wait_for_subscribers(Duration::from_secs(10))
        .await
        .expect("the publisher waits for a subscriber");
    assert_eq!(matched, TopicSubscriberMatch::Matched);
}

async fn unmatched(publisher: &TopicPublisher<Note, SimulatedMeshIdentity>) {
    loop {
        let matched = publisher
            .wait_for_subscribers(Duration::from_millis(40))
            .await
            .expect("the publisher waits for a subscriber");
        if matched == TopicSubscriberMatch::TimedOut {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
}

/// Publish one note per number and return each publication's sequence.
async fn publish(
    publisher: &TopicPublisher<Note, SimulatedMeshIdentity>,
    numbers: impl IntoIterator<Item = u64>,
) -> Vec<u64> {
    let mut sequences = Vec::new();
    for number in numbers {
        let receipt = publisher
            .publish(&Note { number })
            .await
            .expect("the publication succeeds");
        sequences.push(receipt.sequence);
    }
    sequences
}

fn bounded<Test: Future>(test: Test) -> impl Future<Output = Test::Output> {
    // A two-node test body is tens of kilobytes: it lives on the heap, not in the caller's frame.
    let test = Box::pin(test);
    async move {
        timeout(BOUND, test)
            .await
            .expect("the test finishes within its bound")
    }
}

fn last_is(step: &Step) -> impl Fn(&[Step]) -> bool + '_ {
    move |steps| steps.last() == Some(step)
}

/// The deliveries among `steps`, in order.
fn deliveries(steps: &[Step]) -> Vec<Step> {
    steps
        .iter()
        .filter(|step| matches!(step, Step::Message { .. }))
        .cloned()
        .collect()
}

/// The sequences among `steps` whose checkpoint was stored, in order.
fn stored(steps: &[Step]) -> Vec<u64> {
    steps
        .iter()
        .filter_map(|step| match step {
            Step::Committed(sequence) => Some(*sequence),
            _ => None,
        })
        .collect()
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn a_replayable_topic_actor_commits_after_each_answer_and_fetches_what_it_missed() {
    bounded(async {
        let deployment = Deployment::new();
        let (feed, publisher) = deployment.feed(TopicContract::ReplayableHistory).await;
        let journal = Journal::default();
        let checkpoints = ScriptedCheckpoints::new(&journal, []);
        let release = Arc::new(Notify::new());

        let mut first = App::begin()
            .test_identity(deployment.subscriber())
            .open()
            .await
            .expect("the first subscriber starts");
        first
            .actor(
                Ledger::new(&journal)
                    .holding(4, HeldStep::First, &release)
                    .on_replayable_topic(
                        topic(),
                        TopicSubscriberConfig::standard(),
                        Arc::clone(&checkpoints),
                        Ledger::on_note,
                    )
                    .on_notice(Ledger::on_notice)
                    // Stopped by the shutdown itself, not by a supervisor: the
                    // answer in flight then runs to its end.
                    .unsupervised(),
            )
            .await
            .expect("the first subscriber starts");
        let first = first.ready().await.expect("the first subscriber starts");
        matched(&publisher).await;
        let sent = publish(&publisher, 1..=4).await;

        // Each checkpoint follows its delivery's continuation, and the next
        // publication is pulled only after that checkpoint.
        let mut expected = vec![
            Step::Loaded,
            message(
                sent[0],
                TopicSequenceProvenance::Initial { sequence: sent[0] },
            ),
            Step::Continued(sent[0]),
            Step::Loaded,
            Step::Committed(sent[0]),
        ];
        expected.extend(in_order(sent[1]));
        expected.extend(in_order(sent[2]));
        let held = message(sent[3], TopicSequenceProvenance::InOrder);
        expected.push(held.clone());
        let journaled = journal.until(last_is(&held)).await;
        assert_eq!(journaled, expected);

        // A graceful shutdown waits for the held answer and stores its
        // checkpoint, which the next subscriber resumes from.
        let mut shutdown = pin!(first.shutdown());
        tokio::select! {
            ended = &mut shutdown => panic!("shutdown ended before the held answer: {ended:?}"),
            () = sleep(SETTLE) => {}
        }
        assert_eq!(journal.steps(), expected, "nothing is stored mid-answer");
        release.notify_one();
        shutdown.await.expect("the first subscriber shuts down");
        expected.extend([Step::Continued(sent[3]), Step::Committed(sent[3])]);
        assert_eq!(journal.steps(), expected);

        // Five publications nobody receives, then one a restarted subscriber
        // does: the five are fetched and delivered first, each in order.
        unmatched(&publisher).await;
        let missed = publish(&publisher, 5..=9).await;
        let mut second = App::begin()
            .test_identity(deployment.subscriber())
            .open()
            .await
            .expect("the second subscriber starts");
        let ledger = second
            .actor(
                Ledger::new(&journal)
                    .on_replayable_topic(
                        topic(),
                        TopicSubscriberConfig::standard(),
                        Arc::clone(&checkpoints),
                        Ledger::on_note,
                    )
                    .on_notice(Ledger::on_notice),
            )
            .await
            .expect("the second subscriber starts");
        let second = second.ready().await.expect("the second subscriber starts");
        matched(&publisher).await;
        let live = publish(&publisher, [10]).await;

        expected.extend([
            message(missed[0], TopicSequenceProvenance::InOrder),
            Step::Continued(missed[0]),
            Step::Loaded,
            Step::Committed(missed[0]),
        ]);
        for sequence in missed[1..].iter().chain(&live) {
            expected.extend(in_order(*sequence));
        }
        let journaled = journal.until(last_is(&Step::Committed(live[0]))).await;
        assert_eq!(journaled, expected);
        let numbers = ledger.numbers().await.expect("the ledger answers");
        assert_eq!(numbers, [5, 6, 7, 8, 9, 10]);

        second
            .shutdown()
            .await
            .expect("the second subscriber stops");
        drop(publisher);
        feed.shutdown().await.expect("the publisher node stops");
    })
    .await;
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn a_delivery_whose_continuation_panics_stores_nothing_and_is_delivered_again() {
    bounded(async {
        let deployment = Deployment::new();
        let (feed, publisher) = deployment.feed(TopicContract::ReplayableHistory).await;
        let journal = Journal::default();
        let checkpoints = ScriptedCheckpoints::new(&journal, []);
        let mut subscriber = App::begin()
            .test_identity(deployment.subscriber())
            .open()
            .await
            .expect("the subscriber starts");
        let ledger = subscriber
            .actor(
                Ledger::new(&journal)
                    .poisoned_at(2, PANICS)
                    .on_replayable_topic(
                        topic(),
                        TopicSubscriberConfig::standard(),
                        Arc::clone(&checkpoints),
                        Ledger::on_note,
                    )
                    .on_notice(Ledger::on_notice),
            )
            .await
            .expect("the subscriber starts");
        let subscriber = subscriber.ready().await.expect("the subscriber starts");
        matched(&publisher).await;

        let mut sent = publish(&publisher, [1]).await;
        let _first = journal.until(last_is(&Step::Committed(sent[0]))).await;
        sent.extend(publish(&publisher, [2]).await);

        // After each panic the supervisor restarts the ledger with a fresh
        // subscription, which resumes from the stored checkpoint: the
        // poisoned publication is fetched and delivered again, with no
        // further publication, until its continuation stops panicking.
        let _recovered = journal.until(last_is(&Step::Committed(sent[1]))).await;
        sent.extend(publish(&publisher, [3]).await);
        let steps = journal.until(last_is(&Step::Committed(sent[2]))).await;

        let poisoned = message(sent[1], TopicSequenceProvenance::InOrder);
        let mut redelivered = vec![message(
            sent[0],
            TopicSequenceProvenance::Initial { sequence: sent[0] },
        )];
        redelivered.extend((0..=PANICS).map(|_delivery| poisoned.clone()));
        redelivered.push(message(sent[2], TopicSequenceProvenance::InOrder));
        assert_eq!(
            deliveries(&steps),
            redelivered,
            "the poisoned publication is delivered once per panic and once more, \
             everything else once, in order"
        );
        assert_eq!(
            stored(&steps),
            sent,
            "each checkpoint is stored once, after its own delivery"
        );
        let last_delivery = steps
            .iter()
            .rposition(|step| step == &poisoned)
            .expect("the poisoned publication was delivered again");
        let checkpointed = steps
            .iter()
            .position(|step| step == &Step::Committed(sent[1]))
            .expect("the poisoned publication was checkpointed");
        assert!(
            last_delivery < checkpointed,
            "nothing is stored for a delivery whose answer panicked"
        );
        let numbers = ledger
            .numbers()
            .await
            .expect("the restarted ledger answers");
        assert_eq!(numbers, [2, 3]);

        // The report carries the panic the supervisor recovered from.
        drop(subscriber.shutdown_with_report().await);
        drop(publisher);
        feed.shutdown().await.expect("the publisher node stops");
    })
    .await;
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn a_restarted_replayable_topic_actor_catches_up_while_its_publisher_stays_quiet() {
    bounded(async {
        let deployment = Deployment::new();
        let (feed, publisher) = deployment.feed(TopicContract::ReplayableHistory).await;
        let journal = Journal::default();
        let checkpoints = ScriptedCheckpoints::new(&journal, []);
        let mut first = App::begin()
            .test_identity(deployment.subscriber())
            .open()
            .await
            .expect("the first subscriber starts");
        first
            .actor(
                Ledger::new(&journal)
                    .on_replayable_topic(
                        topic(),
                        TopicSubscriberConfig::standard(),
                        Arc::clone(&checkpoints),
                        Ledger::on_note,
                    )
                    .on_notice(Ledger::on_notice),
            )
            .await
            .expect("the first subscriber starts");
        let first = first.ready().await.expect("the first subscriber starts");
        matched(&publisher).await;
        let mut sent = publish(&publisher, [1]).await;
        let _stored = journal.until(last_is(&Step::Committed(sent[0]))).await;
        first.shutdown().await.expect("the first subscriber stops");
        unmatched(&publisher).await;
        let mut expected = journal.steps();

        // Two publications nobody receives, and then the publisher says
        // nothing more: no later publication reveals them.
        sent.extend(publish(&publisher, 2..=3).await);
        let mut second = App::begin()
            .test_identity(deployment.subscriber())
            .open()
            .await
            .expect("the second subscriber starts");
        let ledger = second
            .actor(
                Ledger::new(&journal)
                    .on_replayable_topic(
                        topic(),
                        TopicSubscriberConfig::standard(),
                        Arc::clone(&checkpoints),
                        Ledger::on_note,
                    )
                    .on_notice(Ledger::on_notice),
            )
            .await
            .expect("the second subscriber starts");
        let second = second.ready().await.expect("the second subscriber starts");

        expected.extend([
            message(sent[1], TopicSequenceProvenance::InOrder),
            Step::Continued(sent[1]),
            Step::Loaded,
            Step::Committed(sent[1]),
        ]);
        expected.extend(in_order(sent[2]));
        let caught_up = journal.until(last_is(&Step::Committed(sent[2]))).await;
        assert_eq!(caught_up, expected);
        let numbers = ledger.numbers().await.expect("the ledger answers");
        assert_eq!(numbers, [2, 3]);

        second
            .shutdown()
            .await
            .expect("the second subscriber stops");
        drop(publisher);
        feed.shutdown().await.expect("the publisher node stops");
    })
    .await;
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn a_first_delivery_that_panics_is_fetched_again_ahead_of_the_next_publication() {
    bounded(async {
        let deployment = Deployment::new();
        let (feed, publisher) = deployment.feed(TopicContract::ReplayableHistory).await;
        let journal = Journal::default();
        let checkpoints = ScriptedCheckpoints::new(&journal, []);
        let mut subscriber = App::begin()
            .test_identity(deployment.subscriber())
            .open()
            .await
            .expect("the subscriber starts");
        let ledger = subscriber
            .actor(
                Ledger::new(&journal)
                    .poisoned_at(1, 1)
                    .on_replayable_topic(
                        topic(),
                        TopicSubscriberConfig::standard(),
                        Arc::clone(&checkpoints),
                        Ledger::on_note,
                    )
                    .on_notice(Ledger::on_notice),
            )
            .await
            .expect("the subscriber starts");
        let subscriber = subscriber.ready().await.expect("the subscriber starts");
        matched(&publisher).await;

        let mut sent = publish(&publisher, [1]).await;
        let poisoned = message(
            sent[0],
            TopicSequenceProvenance::Initial { sequence: sent[0] },
        );
        let _failed = journal.until(last_is(&poisoned)).await;

        // Nothing was stored for the publisher's very first publication, so
        // the restarted ledger resumes from no checkpoint at all. The next
        // publication it receives is not the session's first: everything
        // before it is fetched and delivered first.
        let mut number = 1;
        while !journal.steps().contains(&Step::Committed(sent[0])) {
            assert!(
                number < 30,
                "the poisoned first publication was never stored: {:#?}",
                journal.steps()
            );
            number += 1;
            sent.extend(publish(&publisher, [number]).await);
            sleep(SETTLE).await;
        }
        let last = *sent.last().expect("a publication was sent");
        let steps = journal.until(last_is(&Step::Committed(last))).await;

        let mut redelivered = vec![poisoned.clone(), poisoned];
        redelivered.extend(
            sent[1..]
                .iter()
                .map(|sequence| message(*sequence, TopicSequenceProvenance::InOrder)),
        );
        assert_eq!(
            deliveries(&steps),
            redelivered,
            "the poisoned first publication is delivered again, then the rest once, in order"
        );
        assert_eq!(
            stored(&steps),
            sent,
            "each checkpoint is stored once, after its own delivery"
        );
        let numbers = ledger
            .numbers()
            .await
            .expect("the restarted ledger answers");
        assert_eq!(numbers, (1..=number).collect::<Vec<_>>());

        // The report carries the panic the supervisor recovered from.
        drop(subscriber.shutdown_with_report().await);
        drop(publisher);
        feed.shutdown().await.expect("the publisher node stops");
    })
    .await;
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn a_publication_a_stored_checkpoint_already_covers_is_not_delivered_again() {
    bounded(async {
        let deployment = Deployment::new();
        let (feed, publisher) = deployment.feed(TopicContract::ReplayableHistory).await;
        let journal = Journal::default();
        let checkpoints = ScriptedCheckpoints::new(&journal, []);
        let mut first = App::begin()
            .test_identity(deployment.subscriber())
            .open()
            .await
            .expect("the first subscriber starts");
        first
            .actor(
                Ledger::new(&journal)
                    .on_replayable_topic(
                        topic(),
                        TopicSubscriberConfig::standard(),
                        Arc::clone(&checkpoints),
                        Ledger::on_note,
                    )
                    .on_notice(Ledger::on_notice),
            )
            .await
            .expect("the first subscriber starts");
        let first = first.ready().await.expect("the first subscriber starts");
        matched(&publisher).await;
        let mut sent = publish(&publisher, [1]).await;
        let _stored = journal.until(last_is(&Step::Committed(sent[0]))).await;
        first.shutdown().await.expect("the first subscriber stops");
        unmatched(&publisher).await;
        let mut expected = journal.steps();

        // The store already holds the place after the next two publications.
        let covered = sent[0] + 2;
        checkpoints.store_past_latest(covered).await;
        let mut second = App::begin()
            .test_identity(deployment.subscriber())
            .open()
            .await
            .expect("the second subscriber starts");
        let ledger = second
            .actor(
                Ledger::new(&journal)
                    .on_replayable_topic(
                        topic(),
                        TopicSubscriberConfig::standard(),
                        Arc::clone(&checkpoints),
                        Ledger::on_note,
                    )
                    .on_notice(Ledger::on_notice),
            )
            .await
            .expect("the second subscriber starts");
        let second = second.ready().await.expect("the second subscriber starts");
        matched(&publisher).await;
        sent.extend(publish(&publisher, 2..=4).await);
        assert_eq!(sent[1..3], [covered - 1, covered]);

        // Only the publication past the stored place is delivered.
        expected.extend([
            message(sent[3], TopicSequenceProvenance::InOrder),
            Step::Continued(sent[3]),
            Step::Loaded,
            Step::Committed(sent[3]),
        ]);
        let resumed = journal.until(last_is(&Step::Committed(sent[3]))).await;
        assert_eq!(resumed, expected);
        let numbers = ledger.numbers().await.expect("the ledger answers");
        assert_eq!(numbers, [4]);

        second
            .shutdown()
            .await
            .expect("the second subscriber stops");
        drop(publisher);
        feed.shutdown().await.expect("the publisher node stops");
    })
    .await;
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn a_failed_checkpoint_reaches_the_notice_and_the_next_commit_recovers() {
    bounded(async {
        let deployment = Deployment::new();
        let (feed, publisher) = deployment.feed(TopicContract::ReplayableHistory).await;
        let journal = Journal::default();
        let checkpoints =
            ScriptedCheckpoints::new(&journal, [(2, Failure::Uncertain), (4, Failure::Conflict)]);
        let mut subscriber = App::begin()
            .test_identity(deployment.subscriber())
            .open()
            .await
            .expect("the subscriber starts");
        subscriber
            .actor(
                Ledger::new(&journal)
                    .on_replayable_topic(
                        topic(),
                        TopicSubscriberConfig::standard(),
                        Arc::clone(&checkpoints),
                        Ledger::on_note,
                    )
                    .on_notice(Ledger::on_notice),
            )
            .await
            .expect("the subscriber starts");
        let subscriber = subscriber.ready().await.expect("the subscriber starts");
        matched(&publisher).await;
        let sent = publish(&publisher, 1..=5).await;

        let mut expected = vec![
            Step::Loaded,
            message(
                sent[0],
                TopicSequenceProvenance::Initial { sequence: sent[0] },
            ),
            Step::Continued(sent[0]),
            Step::Loaded,
            Step::Committed(sent[0]),
            // The store kept this checkpoint and reported an uncertain outcome.
            message(sent[1], TopicSequenceProvenance::InOrder),
            Step::Continued(sent[1]),
            Step::CommitFailed {
                sequence: sent[1],
                failure: Failure::Uncertain,
            },
            Step::Noticed {
                sequence: sent[1],
                failure: Failure::Uncertain,
            },
            // So the next commit reloads the stored revision before it writes.
            message(sent[2], TopicSequenceProvenance::InOrder),
            Step::Continued(sent[2]),
            Step::Loaded,
            Step::Committed(sent[2]),
            // A conflict names the stored revision: nothing is reloaded after it.
            message(sent[3], TopicSequenceProvenance::InOrder),
            Step::Continued(sent[3]),
            Step::CommitFailed {
                sequence: sent[3],
                failure: Failure::Conflict,
            },
            Step::Noticed {
                sequence: sent[3],
                failure: Failure::Conflict,
            },
        ];
        expected.extend(in_order(sent[4]));
        let journaled = journal.until(last_is(&Step::Committed(sent[4]))).await;
        assert_eq!(journaled, expected);

        subscriber.shutdown().await.expect("the subscriber stops");
        drop(publisher);
        feed.shutdown().await.expect("the publisher node stops");
    })
    .await;
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn an_ephemeral_topic_actor_delivers_between_calls_and_stays_callable_by_peers() {
    bounded(async {
        let deployment = Deployment::new();
        let (feed, publisher) = deployment.feed(TopicContract::Ephemeral).await;
        let journal = Journal::default();
        let mut subscriber = App::begin()
            .test_identity(deployment.subscriber())
            .open()
            .await
            .expect("the subscriber starts");
        let local = subscriber
            .actor(
                Ledger::new(&journal)
                    .on_topic(topic(), TopicSubscriberConfig::standard(), Ledger::on_note)
                    .expose(),
            )
            .await
            .expect("the subscriber starts");
        let subscriber = subscriber.ready().await.expect("the subscriber starts");
        matched(&publisher).await;
        let sent = publish(&publisher, 1..=3).await;

        let expected = vec![
            message(
                sent[0],
                TopicSequenceProvenance::Initial { sequence: sent[0] },
            ),
            Step::Continued(sent[0]),
            message(sent[1], TopicSequenceProvenance::InOrder),
            Step::Continued(sent[1]),
            message(sent[2], TopicSequenceProvenance::InOrder),
            Step::Continued(sent[2]),
        ];
        let journaled = journal.until(last_is(&Step::Continued(sent[2]))).await;
        assert_eq!(
            journaled, expected,
            "an ephemeral subscription stores no checkpoint"
        );
        let numbers = local.numbers().await.expect("a local call");
        assert_eq!(numbers, [1, 2, 3]);
        let peer = feed.remote::<Ledger>(SUBSCRIBER_AID.parse().expect("valid node AID"));
        let numbers = peer.numbers().await.expect("a peer's call");
        assert_eq!(numbers, [1, 2, 3]);

        subscriber.shutdown().await.expect("the subscriber stops");
        drop(publisher);
        feed.shutdown().await.expect("the publisher node stops");
    })
    .await;
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn an_answer_in_flight_leaves_later_publications_in_the_bounded_buffer() {
    bounded(async {
        let deployment = Deployment::new();
        let (feed, publisher) = deployment.feed(TopicContract::Ephemeral).await;
        let journal = Journal::default();
        let release = Arc::new(Notify::new());
        let buffered = NonZeroUsize::new(2).expect("a positive capacity");
        let mut subscriber = App::begin()
            .test_identity(deployment.subscriber())
            .open()
            .await
            .expect("the subscriber starts");
        let ledger = subscriber
            .actor(
                Ledger::new(&journal)
                    .holding(1, HeldStep::Last, &release)
                    .on_topic(
                        topic(),
                        TopicSubscriberConfig::standard()
                            .with_capacity(buffered)
                            .with_overflow_policy(SubscriberOverflowPolicy::FailSubscription),
                        Ledger::on_note,
                    )
                    .on_notice(Ledger::on_notice),
            )
            .await
            .expect("the subscriber starts");
        let subscriber = subscriber.ready().await.expect("the subscriber starts");
        matched(&publisher).await;
        let mut sent = publish(&publisher, [1]).await;
        let held = [
            message(
                sent[0],
                TopicSequenceProvenance::Initial { sequence: sent[0] },
            ),
            Step::Continued(sent[0]),
        ];
        let journaled = journal.until(last_is(&held[1])).await;
        assert_eq!(journaled, held);

        // Nothing is pulled while the first answer's last step is held: two
        // publications fill the buffer and the third overflows it, which
        // undeclares the subscription. A publication pulled ahead would have
        // left the buffer during the pause, and all three would fit.
        sent.extend(publish(&publisher, [2]).await);
        sleep(SETTLE).await;
        sent.extend(publish(&publisher, 3..=4).await);
        unmatched(&publisher).await;
        assert_eq!(journal.steps(), held);

        release.notify_one();
        let ended = Step::Ended(TopicSubscriptionEnd::Overflowed { dropped: 1 });
        let [delivered, continued] = held;
        let journaled = journal.until(last_is(&ended)).await;
        assert_eq!(journaled, [delivered, continued, ended]);
        let numbers = ledger.numbers().await.expect("the ledger answers");
        assert_eq!(numbers, [1]);

        subscriber.shutdown().await.expect("the subscriber stops");
        drop(publisher);
        feed.shutdown().await.expect("the publisher node stops");
    })
    .await;
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn a_subscription_the_identity_refuses_fails_the_start() {
    bounded(async {
        let deployment = Deployment::new();
        deployment.authority.deny_subscriber(
            topic(),
            subscriber_principal(),
            AuthorizationDenial::Forbidden,
        );
        let journal = Journal::default();
        let mut subscriber = App::begin()
            .test_identity(deployment.subscriber())
            .open()
            .await
            .expect("the subscriber node opens");
        let refused = subscriber
            .actor(Ledger::new(&journal).on_topic(
                topic(),
                TopicSubscriberConfig::standard(),
                Ledger::on_note,
            ))
            .await;
        let Err(StartupError::TopicSubscriber {
            topic: refused_topic,
            error,
            ..
        }) = refused
        else {
            panic!("a refused subscription fails the start");
        };
        assert_eq!(refused_topic, topic());
        let refusal = error
            .downcast_ref::<TopicSubscribeError<<SimulatedMeshIdentity as MeshIdentity>::Error>>()
            .expect("the cause is the subscription's own refusal");
        assert!(
            matches!(refusal, TopicSubscribeError::Revoked(_)),
            "the identity's refusal is conserved, got {refusal:?}"
        );
    })
    .await;
}

#[bombay::test(multi_thread, worker_threads = 2)]
async fn a_subscription_that_ends_later_reaches_the_notice_and_leaves_the_actor_callable() {
    bounded(async {
        let deployment = Deployment::new();
        let (feed, publisher) = deployment.feed(TopicContract::Ephemeral).await;
        let journal = Journal::default();
        let mut subscriber = App::begin()
            .test_identity(deployment.subscriber())
            .open()
            .await
            .expect("the subscriber starts");
        let ledger = subscriber
            .actor(
                Ledger::new(&journal)
                    .on_topic(
                        topic(),
                        TopicSubscriberConfig::standard()
                            .with_authority_recheck_interval(Some(Duration::from_millis(50)))
                            .expect("a positive recheck interval"),
                        Ledger::on_note,
                    )
                    .on_notice(Ledger::on_notice),
            )
            .await
            .expect("the subscriber starts");
        let subscriber = subscriber.ready().await.expect("the subscriber starts");
        matched(&publisher).await;
        let sent = publish(&publisher, [1]).await;
        let _delivered = journal.until(last_is(&Step::Continued(sent[0]))).await;

        deployment.authority.deny_subscriber(
            topic(),
            subscriber_principal(),
            AuthorizationDenial::Forbidden,
        );
        let steps = journal
            .until(|steps| matches!(steps.last(), Some(Step::Ended(_))))
            .await;
        assert!(
            matches!(
                steps.last(),
                Some(Step::Ended(TopicSubscriptionEnd::Revoked(_)))
            ),
            "the exact end reaches the notice, got {steps:?}"
        );
        let numbers = ledger.numbers().await.expect("the ledger answers");
        assert_eq!(numbers, [1]);

        subscriber.shutdown().await.expect("the subscriber stops");
        drop(publisher);
        feed.shutdown().await.expect("the publisher node stops");
    })
    .await;
}

#[test]
fn a_replayable_topic_actor_recovers_gaps_and_restarts_on_a_constrained_worker_stack() {
    let workers = NonZeroUsize::new(2).expect("positive worker count");
    let stack = NonZeroUsize::new(1536 * 1024).expect("1.5 MiB worker stack");
    let config = bombay::RuntimeConfig::worker_threads(workers).with_thread_stack_size(stack);
    bombay::run_test_with(config, async {
        bounded(async {
            let deployment = Deployment::new();
            let (feed, publisher) = deployment.feed(TopicContract::ReplayableHistory).await;
            let journal = Journal::default();
            let checkpoints = ScriptedCheckpoints::new(&journal, []);
            let mut first = App::begin()
                .test_identity(deployment.subscriber())
                .open()
                .await
                .expect("the first subscriber starts");
            first
                .actor(
                    Ledger::new(&journal)
                        .on_replayable_topic(
                            topic(),
                            TopicSubscriberConfig::standard(),
                            Arc::clone(&checkpoints),
                            Ledger::on_note,
                        )
                        .on_notice(Ledger::on_notice),
                )
                .await
                .expect("the first subscriber starts");
            let first = first.ready().await.expect("the first subscriber starts");
            matched(&publisher).await;
            let sent_first = publish(&publisher, [1]).await;
            let _stored = journal
                .until(last_is(&Step::Committed(sent_first[0])))
                .await;
            first.shutdown().await.expect("the first subscriber stops");
            unmatched(&publisher).await;

            let missed = publish(&publisher, 2..=3).await;
            let mut second = App::begin()
                .test_identity(deployment.subscriber())
                .open()
                .await
                .expect("the second subscriber starts");
            let ledger = second
                .actor(
                    Ledger::new(&journal)
                        .poisoned_at(4, 1)
                        .on_replayable_topic(
                            topic(),
                            TopicSubscriberConfig::standard(),
                            Arc::clone(&checkpoints),
                            Ledger::on_note,
                        )
                        .on_notice(Ledger::on_notice),
                )
                .await
                .expect("the second subscriber starts");
            let second = second.ready().await.expect("the second subscriber starts");
            matched(&publisher).await;
            let _caught_up = journal.until(last_is(&Step::Committed(missed[1]))).await;
            let live = publish(&publisher, 4..=5).await;
            let _recovered = journal.until(last_is(&Step::Committed(live[1]))).await;
            let numbers = ledger.numbers().await.expect("the ledger answers");
            assert_eq!(numbers, [4, 5]);

            drop(second.shutdown_with_report().await);
            drop(publisher);
            feed.shutdown().await.expect("the publisher node stops");
        })
        .await;
    });
}
