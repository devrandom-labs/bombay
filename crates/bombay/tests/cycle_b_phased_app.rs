//! The phases of an application: `App::begin()`, `OpenApp` and `RunningApp`.
//!
//! Registrations start one by one, each with the handles of the earlier ones. Whatever ends
//! an application before `ready()` retires its actors in reverse order, and gives the TLS
//! port and the store directory back.
#![cfg(all(feature = "durable", feature = "remote"))]
#![allow(
    clippy::unwrap_used,
    reason = "test fixtures assert successful setup and acquired results"
)]

mod application_support;

use core::any::type_name;
use core::convert::Infallible;
use core::future::{Future, poll_fn};
use core::num::NonZeroU32;
use core::pin::pin;
use core::sync::atomic::{AtomicU64, Ordering};
use core::task::Poll;
use core::time::Duration;
use std::path::Path;
use std::sync::Arc;

use application_support::{answered, retired_after_recovery, retired_clean, within};
use bombay::behavior::InterpreterRequests;
use bombay::prelude::*;
use bombay::remote::{
    ConnectionEndpoints, DeploymentId, Network, NodeAid, RemoteCallError, RemoteRefusal,
};
use bombay::testing::SimulatedMeshIdentity;
use bombay::{LaunchPhase, RetiredActor, RunningApp, ShutdownReport, StartupError};
use bombay_durable_drivers::fjall::FjallStore;
use bombay_durable_drivers::memory::InMemoryStore;
use bombay_durable_drivers::tempdir;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc::{Receiver, Sender, channel};
use tokio::time::sleep;

const NODE: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const PROOF_SECRET: u64 = 0x5eed;
const LOOPBACK: &str = "127.0.0.1:0";
/// More than any test here reports.
const REPORTS: usize = 64;

fn node() -> NodeAid {
    NODE.parse().unwrap()
}

/// A node that listens on `address`.
fn listening_on(address: &str) -> SimulatedMeshIdentity {
    let deployment = DeploymentId::try_from(Box::<str>::from("phased")).unwrap();
    let address = ConnectionEndpoints::new(vec![address.to_owned()]);
    let network = Network::peer(Some(address), None);
    SimulatedMeshIdentity::new(node(), deployment, network, PROOF_SECRET)
}

/// An actor that reports when it is dropped.
struct Traced<const STAGE: u8> {
    retired: Sender<u8>,
}

#[bombay::actor]
impl<const STAGE: u8> Traced<STAGE> {
    const fn stage(&self) -> u8 {
        STAGE
    }
}

impl<const STAGE: u8> Drop for Traced<STAGE> {
    fn drop(&mut self) {
        let _nobody_asks = self.retired.try_send(STAGE);
    }
}

const fn traced<const STAGE: u8>(retired: Sender<u8>) -> Traced<STAGE> {
    Traced { retired }
}

/// Everything `reports` carries until its last sender is gone.
async fn all<T>(mut reports: Receiver<T>) -> Vec<T> {
    within(async {
        let mut received = Vec::new();
        while let Some(report) = reports.recv().await {
            received.push(report);
        }
        received
    })
    .await
}

#[derive(Debug, thiserror::Error)]
#[error("the actor refuses to start")]
struct Refusal;

struct Refuser;

#[bombay::actor(message = Never, error = Refusal)]
impl Refuser {
    fn init(&mut self) -> BehaviorActed<Self> {
        Err(Refusal)
    }
}

/// How often something was counted.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
struct Tally(u64);

impl DurableState for Tally {
    const NAME: &'static str = "tallies";
    type Id = u64;
    type Error = Infallible;

    fn key(id: &u64) -> TableKey {
        TableKey::try_from(id.to_be_bytes().as_slice()).unwrap()
    }
}

struct Count;

impl StateCommand<Tally> for Count {
    type Reply = u64;

    fn decide(self, stored: Option<&Tally>) -> Result<StateEffect<Tally, u64>, Infallible> {
        let counted = stored.map_or(0, |tally| tally.0) + 1;
        Ok(StateEffect::persist(Tally(counted), counted))
    }
}

// =============================================================================
// D-INIT-1: one registration after the other
// =============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Initialized(u8),
    Registered(u8),
}

struct Stage<const N: u8> {
    steps: Sender<Step>,
}

#[bombay::actor(message = Never)]
impl<const N: u8> Stage<N> {
    #[expect(
        clippy::unnecessary_wraps,
        reason = "an initializer returns the behavior's fallible result"
    )]
    fn init(&mut self) -> BehaviorActed<Self> {
        self.steps.try_send(Step::Initialized(N)).unwrap();
        Ok(Actions::cont())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_registration_initializes_its_actor_before_the_next_one_begins() {
    let (steps, taken) = channel(REPORTS);
    let mut app = App::begin().open().await.unwrap();
    let first = Stage::<1> {
        steps: steps.clone(),
    };
    app.actor(first.stop_on_shutdown()).await.unwrap();
    steps.try_send(Step::Registered(1)).unwrap();
    let second = Stage::<2> {
        steps: steps.clone(),
    };
    app.actor(second.stop_on_shutdown()).await.unwrap();
    steps.try_send(Step::Registered(2)).unwrap();
    let third = Stage::<3> {
        steps: steps.clone(),
    };
    app.actor(third.stop_on_shutdown()).await.unwrap();
    steps.try_send(Step::Registered(3)).unwrap();

    drop(steps);
    let report = retired_clean(app.ready().await.unwrap()).await;
    assert_eq!(
        retired_names(&report),
        [
            type_name::<StopOnShutdown<Stage<1>>>(),
            type_name::<StopOnShutdown<Stage<2>>>(),
            type_name::<StopOnShutdown<Stage<3>>>(),
        ]
    );
    assert_eq!(
        all(taken).await,
        [
            Step::Initialized(1),
            Step::Registered(1),
            Step::Initialized(2),
            Step::Registered(2),
            Step::Initialized(3),
            Step::Registered(3),
        ]
    );
}

fn retired_names(report: &ShutdownReport) -> Vec<&'static str> {
    report.actors().iter().map(RetiredActor::actor).collect()
}

/// Counts what it is asked to record.
#[derive(Clone, Default)]
struct Ledger {
    entries: u64,
}

#[bombay::actor(remote)]
impl Ledger {
    const fn record(&mut self) -> u64 {
        self.entries += 1;
        self.entries
    }
}

/// Records on a ledger it was built with.
#[derive(Clone)]
struct Clerk {
    ledger: ActorRef<Ledger>,
}

#[bombay::actor]
impl Clerk {
    async fn file(&self) -> Result<u64, LocalCallError> {
        self.ledger.record().await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_later_registration_uses_the_earlier_ones_and_peers_wait_for_ready() {
    let mut app = App::begin()
        .test_identity(listening_on(LOOPBACK))
        .open()
        .await
        .unwrap();
    let ledger = app.actor(Ledger::default().expose()).await.unwrap();
    let clerk = app
        .actor(Clerk {
            ledger: ledger.clone(),
        })
        .await
        .unwrap();
    // The actors run while the application is still open.
    assert_eq!(clerk.file().await.unwrap().unwrap(), 1);
    assert_eq!(ledger.record().await.unwrap(), 2);

    // The exposed route does not exist before every registration is done.
    let own = app.remote::<Ledger>(node());
    let early = within(own.record()).await;
    assert!(
        matches!(
            early,
            Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
        ),
        "{early:?}"
    );
    let app = app.ready().await.unwrap();
    assert_eq!(within(own.record()).await.unwrap(), 3);
    let _report = retired_clean(app).await;
}

// =============================================================================
// Rollback
// =============================================================================

/// Open an application on `address` and `directory`, register two actors and a durable
/// state, and let the last registration fail.
async fn refused_start(
    address: &str,
    directory: &Path,
    retired: Sender<u8>,
    bound: &mut Vec<String>,
) -> Result<RunningApp, StartupError> {
    let store = FjallStore::builder(directory).open().unwrap();
    let mut app = App::begin()
        .store(store)
        .test_identity(listening_on(address))
        .open()
        .await?;
    *bound = app.bound_locators();
    let first = app.actor(traced::<1>(retired.clone())).await?;
    let second = app.actor(traced::<2>(retired)).await?;
    let tallies = app
        .durable_state(DurableStateHosting::<Tally>::new())
        .await?;
    assert_eq!(first.stage().await.unwrap(), 1);
    assert_eq!(second.stage().await.unwrap(), 2);
    assert_eq!(tallies.get(7_u64).ask(Count).await.unwrap(), 1);
    app.actor(Refuser.stop_on_shutdown()).await?;
    app.ready().await
}

/// Start a new application on the port and the directory of a former one, and return the
/// tally that one left.
async fn successor(address: &str, directory: &Path) -> Result<u64, StartupError> {
    let store = FjallStore::builder(directory).open().unwrap();
    let mut app = App::begin()
        .store(store)
        .test_identity(listening_on(address))
        .open()
        .await?;
    let tallies = app
        .durable_state(DurableStateHosting::<Tally>::new())
        .await?;
    let app = app.ready().await?;
    let counted = tallies.get(7_u64).ask(Count).await.unwrap();
    drop(tallies);
    let _report = retired_clean(app).await;
    Ok(counted)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_registration_returns_after_everything_before_it_was_given_back() {
    let directory = tempdir().unwrap();
    let (retired, order) = channel(REPORTS);
    let mut bound = Vec::new();
    let refused = within(refused_start(
        LOOPBACK,
        directory.path(),
        retired,
        &mut bound,
    ))
    .await;
    let Err(StartupError::Actor {
        actor,
        phase,
        started,
        ..
    }) = refused
    else {
        panic!("the last registration is refused, got {refused:?}");
    };
    assert_eq!(actor, type_name::<StopOnShutdown<Refuser>>());
    assert_eq!(phase, LaunchPhase::InitializationRejected);
    // The evidence keeps the order of registration.
    assert_eq!(
        retired_names(&started),
        [type_name::<Traced<1>>(), type_name::<Traced<2>>()]
    );
    assert_eq!(all(order).await, [2, 1]);

    // Nothing is left to wait for: the port and the directory are free, and what was
    // committed before the refusal is kept.
    let [address] = bound.as_slice() else {
        panic!("the node listens on one address, got {bound:?}");
    };
    let counted = successor(address, directory.path()).await.unwrap();
    assert_eq!(counted, 2);
}

/// Wait until the TLS port and the store directory of a dropped application are free. A
/// drop cannot wait, so the application retires on its runtime.
async fn freed(address: &str, directory: &Path) {
    within(async {
        while FjallStore::builder(directory).open().is_err() {
            sleep(Duration::from_millis(5)).await;
        }
        loop {
            let open = App::begin()
                .test_identity(listening_on(address))
                .open()
                .await;
            if let Ok(app) = open {
                app.shutdown().await.unwrap();
                break;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_an_open_application_retires_it_in_reverse_and_frees_what_it_held() {
    let directory = tempdir().unwrap();
    let (retired, order) = channel(REPORTS);
    let store = FjallStore::builder(directory.path()).open().unwrap();
    let mut app = App::begin()
        .store(store)
        .test_identity(listening_on(LOOPBACK))
        .open()
        .await
        .unwrap();
    let [address] = <[String; 1]>::try_from(app.bound_locators()).unwrap();
    let stopped = app.shutdown_signal();
    let first = app.actor(traced::<1>(retired.clone())).await.unwrap();
    app.actor(traced::<2>(retired.clone())).await.unwrap();
    app.actor(traced::<3>(retired)).await.unwrap();
    // Nobody else gets the port or the directory while the application is open.
    assert!(FjallStore::builder(directory.path()).open().is_err());
    let taken = App::begin()
        .test_identity(listening_on(&address))
        .open()
        .await;
    assert!(
        matches!(taken, Err(StartupError::Mesh { .. })),
        "{:?}",
        taken.err()
    );

    drop(app);

    assert_eq!(all(order).await, [3, 2, 1]);
    within(stopped.wait()).await;
    let gone = first.stage().await;
    assert!(
        matches!(
            gone,
            Err(LocalCallError::Closed | LocalCallError::Unanswered)
        ),
        "{gone:?}"
    );
    freed(&address, directory.path()).await;
}

/// Poll `future` until it completes, or drop it after `polls` pending polls.
async fn dropped_after<Pending: Future>(
    polls: NonZeroU32,
    future: Pending,
) -> Option<Pending::Output> {
    let mut future = pin!(future);
    let mut left = polls.get();
    poll_fn(move |context| {
        if let Poll::Ready(output) = future.as_mut().poll(context) {
            return Poll::Ready(Some(output));
        }
        left -= 1;
        if left == 0 {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_registration_dropped_at_any_await_rolls_the_application_back() {
    let mut interrupted = 0;
    for polls in (1..).filter_map(NonZeroU32::new) {
        let directory = tempdir().unwrap();
        let (retired, order) = channel(REPORTS);
        let store = FjallStore::builder(directory.path()).open().unwrap();
        let mut app = App::begin()
            .store(store)
            .test_identity(listening_on(LOOPBACK))
            .open()
            .await
            .unwrap();
        let [address] = <[String; 1]>::try_from(app.bound_locators()).unwrap();
        app.actor(traced::<1>(retired.clone())).await.unwrap();
        app.actor(traced::<2>(retired.clone())).await.unwrap();
        let group = SupervisorGroup::one_for_all()
            .actor(Member::<0>::default())
            .actor(Member::<1>::default());
        let started = dropped_after(polls, app.supervisor(group)).await;
        if let Some(started) = started {
            started.unwrap();
            app.shutdown().await.unwrap();
            break;
        }
        interrupted += 1;

        let later = app.actor(traced::<3>(retired)).await;
        assert!(
            matches!(later, Err(StartupError::RolledBack)),
            "after {polls} polls: {:?}",
            later.err()
        );
        let ready = app.ready().await;
        assert!(
            matches!(ready, Err(StartupError::RolledBack)),
            "after {polls} polls: {ready:?}"
        );
        // The refused third actor never ran, and it is dropped here, not on the runtime.
        let mut order = all(order).await;
        order.retain(|stage| *stage != 3);
        assert_eq!(order, [2, 1], "after {polls} polls");
        freed(&address, directory.path()).await;
    }
    assert!(interrupted > 0, "a group cannot start within one poll");
}

// =============================================================================
// Actors that hold each other, and groups
// =============================================================================

/// One of two actors that count their touches and reach each other.
#[derive(Clone)]
struct Ping {
    other: ActorRef<Pong>,
    touched: u64,
}

#[derive(Clone)]
struct Pong {
    other: ActorRef<Ping>,
    touched: u64,
}

#[bombay::actor]
impl Ping {
    fn touch(&mut self) -> u64 {
        self.touched += 1;
        self.touched
    }

    async fn reach(&self) -> Result<u64, LocalCallError> {
        self.other.touch().await
    }

    fn fail(&mut self) -> u64 {
        panic!("ping fails on request");
    }
}

#[bombay::actor]
impl Pong {
    fn touch(&mut self) -> u64 {
        self.touched += 1;
        self.touched
    }

    async fn reach(&self) -> Result<u64, LocalCallError> {
        self.other.touch().await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_actors_that_hold_each_other_keep_talking_after_one_restarts() {
    let mut app = App::begin().open().await.unwrap();
    let CyclicActors {
        first: left,
        second: right,
    } = app
        .actor_cyclic(
            |other| Ping { other, touched: 0 },
            |other| Pong { other, touched: 0 },
        )
        .await
        .unwrap();
    let app = app.ready().await.unwrap();
    assert_eq!(left.reach().await.unwrap().unwrap(), 1);
    assert_eq!(right.reach().await.unwrap().unwrap(), 1);
    assert_eq!(
        (left.touch().await.ok(), right.touch().await.ok()),
        (Some(2), Some(2))
    );

    let failed = left.fail().await;
    assert!(
        matches!(failed, Err(LocalCallError::Unanswered)),
        "{failed:?}"
    );
    // The replacement starts over behind the same reference. Its peer kept its state and
    // reaches the replacement, as the replacement reaches it.
    assert_eq!(answered(|| left.touch()).await, 1);
    assert_eq!(right.reach().await.unwrap().unwrap(), 2);
    assert_eq!(left.reach().await.unwrap().unwrap(), 3);
    assert_eq!(restarts(&app), [1, 0]);
    retired_after_recovery(app).await;
}

/// How often each member of the application's one group was replaced.
fn restarts(app: &RunningApp) -> Vec<u64> {
    app.supervision_tree()
        .nodes
        .iter()
        .flat_map(|node| &node.members)
        .map(|member| member.restarts)
        .collect()
}

#[derive(Clone, Default)]
struct Member<const N: u8> {
    calls: u64,
}

#[bombay::actor]
impl<const N: u8> Member<N> {
    const fn call(&mut self) -> u64 {
        self.calls += 1;
        self.calls
    }

    fn fail(&mut self) -> u64 {
        panic!("member {N} fails on request");
    }
}

/// Built from the member before it, which it calls.
#[derive(Clone)]
struct Follower {
    leader: ActorRef<Member<1>>,
    built: u64,
}

#[bombay::actor]
impl Follower {
    const fn built(&self) -> u64 {
        self.built
    }

    async fn lead(&self) -> Result<u64, LocalCallError> {
        self.leader.call().await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rest_for_one_group_restarts_the_failed_member_and_those_built_from_it() {
    let builds = Arc::new(AtomicU64::new(0));
    let mut app = App::begin().open().await.unwrap();
    let group = SupervisorGroup::rest_for_one()
        .actor(Member::<0>::default())
        .actor(Member::<1>::default())
        .actor_with(move |group| Follower {
            leader: group.actor::<Member<1>, _>(),
            built: builds.fetch_add(1, Ordering::AcqRel) + 1,
        });
    let group = app.supervisor(group).await.unwrap();
    let before = group.actor::<Member<0>, _>();
    let leader = group.actor::<Member<1>, _>();
    let follower = group.actor::<Follower, _>();
    // Registered after the group, and built from one of its members.
    let outside = app
        .actor(Outsider {
            leader: leader.clone(),
        })
        .await
        .unwrap();
    let app = app.ready().await.unwrap();
    assert_eq!(before.call().await.unwrap(), 1);
    assert_eq!(leader.call().await.unwrap(), 1);
    assert_eq!(follower.lead().await.unwrap().unwrap(), 2);
    assert_eq!(follower.built().await.unwrap(), 1);

    let failed = leader.fail().await;
    assert!(
        matches!(failed, Err(LocalCallError::Unanswered)),
        "{failed:?}"
    );
    within(async {
        while restarts(&app) != [0, 1, 1] {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    assert_eq!(before.call().await.unwrap(), 2);
    assert_eq!(answered(|| follower.built()).await, 2);
    assert_eq!(answered(|| leader.call()).await, 1);
    assert_eq!(follower.lead().await.unwrap().unwrap(), 2);
    assert_eq!(outside.lead().await.unwrap().unwrap(), 3);
    retired_after_recovery(app).await;
}

/// An actor outside the group that calls one of its members.
#[derive(Clone)]
struct Outsider {
    leader: ActorRef<Member<1>>,
}

#[bombay::actor]
impl Outsider {
    async fn lead(&self) -> Result<u64, LocalCallError> {
        self.leader.call().await
    }
}

// =============================================================================
// One running application type
// =============================================================================

/// An application and the actor it was started for.
struct Service {
    app: RunningApp,
    ledger: ActorRef<Ledger>,
}

async fn record_unless_stopped(app: &RunningApp, ledger: &ActorRef<Ledger>) -> Option<u64> {
    if app.shutdown_signal().is_triggered() {
        return None;
    }
    ledger.record().await.ok()
}

async fn finish(app: RunningApp) -> usize {
    app.stop_handle().stop();
    within(app.stopped()).await;
    retired_clean(app).await.actors().len()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plain_functions_take_any_running_application() {
    let mut plain = App::begin().open().await.unwrap();
    let ledger = plain.actor(Ledger::default()).await.unwrap();
    let plain = Service {
        app: plain.ready().await.unwrap(),
        ledger,
    };

    let mut stored = App::begin()
        .store(InMemoryStore::new())
        .open()
        .await
        .unwrap();
    let tallies = stored
        .durable_state(DurableStateHosting::<Tally>::new())
        .await
        .unwrap();
    let ledger = stored.actor(Ledger::default().supervise()).await.unwrap();
    let stored = Service {
        app: stored.ready().await.unwrap(),
        ledger,
    };
    stored
        .app
        .transaction()
        .write(&tallies, &1)
        .run(|rows| rows.put(&tallies, &1, &Tally(40)))
        .await
        .unwrap();
    assert_eq!(tallies.get(1_u64).ask(Count).await.unwrap(), 41);

    let mut meshed = App::begin()
        .store(InMemoryStore::new())
        .test_identity(listening_on(LOOPBACK))
        .open()
        .await
        .unwrap();
    let ledger = meshed.actor(Ledger::default().expose()).await.unwrap();
    meshed
        .actor(Clerk {
            ledger: ledger.clone(),
        })
        .await
        .unwrap();
    let meshed = Service {
        app: meshed.ready().await.unwrap(),
        ledger,
    };

    let mut actors = Vec::new();
    for Service { app, ledger } in [plain, stored, meshed] {
        assert_eq!(record_unless_stopped(&app, &ledger).await, Some(1));
        assert_eq!(record_unless_stopped(&app, &ledger).await, Some(2));
        app.stop_handle().stop();
        assert_eq!(record_unless_stopped(&app, &ledger).await, None);
        actors.push(finish(app).await);
    }
    assert_eq!(actors, [1, 1, 2]);
}

// =============================================================================
// `OpenApp::launch` and `OpenApp::circuit_breaker`
// =============================================================================

const _: fn() = || {
    fn assert_send_sync_unpin<T: Clone + Send + Sync + Unpin + 'static>() {}
    fn assert_value_send_sync<T: Send + Sync + Unpin + 'static>() {}
    assert_value_send_sync::<BreakerHosting>();
    assert_send_sync_unpin::<BreakerRef>();
    assert_value_send_sync::<BreakerPermit>();
};

struct Double {
    value: u32,
    reply: Reply<u32>,
}

struct Doubler;

#[bombay::actor(sends = InterpreterRequests<ReplyToCaller<u32>>)]
impl Doubler {
    fn receive(&mut self, request: Double) -> BehaviorActed<Self> {
        let answer = request.reply.respond(request.value * 2);
        Ok(Actions::send(InterpreterRequests::one(answer)))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_app_launch_starts_multiple_raw_behaviors_and_rolls_back_on_refusal() {
    let mut app = App::begin().open().await.unwrap();
    let first = app.launch(Doubler.stop_on_shutdown()).await.unwrap();
    let second = app.launch(Doubler.stop_on_shutdown()).await.unwrap();
    assert_ne!(first.address(), second.address());
    assert_eq!(app.supervision_tree().nodes.len(), 2);
    assert_eq!(
        app.supervision_tree().nodes[0].kind,
        ActorNodeKind::Launched
    );

    let running = app.ready().await.unwrap();
    let left = running
        .call_to(&first.established_recipient(), |reply| Double {
            value: 6,
            reply,
        })
        .await
        .unwrap();
    let right = running
        .call_to(&second.established_recipient(), |reply| Double {
            value: 21,
            reply,
        })
        .await
        .unwrap();
    assert_eq!((left, right), (12, 42));
    let report = retired_clean(running).await;
    assert_eq!(report.actors().len(), 2);

    // A failed `OpenApp::launch` retires earlier registrations in reverse order and rolls back.
    let (retired, order) = channel(REPORTS);
    let mut failing = App::begin().open().await.unwrap();
    let reader = failing.supervision_tree_reader();
    failing.actor(traced::<1>(retired.clone())).await.unwrap();
    failing.actor(traced::<2>(retired)).await.unwrap();
    let refused = failing.launch(Refuser.stop_on_shutdown()).await;
    let Err(StartupError::Actor {
        actor,
        phase,
        started,
        ..
    }) = refused
    else {
        panic!("expected failed OpenApp::launch to return StartupError::Actor, got {refused:?}");
    };
    assert_eq!(actor, type_name::<StopOnShutdown<Refuser>>());
    assert_eq!(phase, LaunchPhase::InitializationRejected);
    assert_eq!(started.actors().len(), 2);
    assert_eq!(all(order).await, [2, 1]);
    assert_eq!(reader.read().nodes, []);
    assert!(matches!(
        failing.ready().await,
        Err(StartupError::RolledBack)
    ));
}

#[derive(Clone, Copy)]
enum DownstreamOutcome {
    Succeed,
    Fail,
}

#[derive(Clone)]
struct GuardedGateway {
    breaker: BreakerRef,
}

#[bombay::actor]
impl GuardedGateway {
    async fn call_downstream(&self, outcome: DownstreamOutcome) -> Result<u64, BreakerAdmitError> {
        let permit = self.breaker.admit().await?;
        let attempt = permit.attempt().0;
        match outcome {
            DownstreamOutcome::Succeed => permit.succeeded().unwrap(),
            DownstreamOutcome::Fail => permit.failed().unwrap(),
        }
        Ok(attempt)
    }
}

async fn await_probe(gateway: &ActorRef<GuardedGateway>, outcome: DownstreamOutcome) -> u64 {
    within(async {
        loop {
            match gateway.call_downstream(outcome).await.unwrap() {
                Ok(attempt) => break attempt,
                Err(BreakerAdmitError::Rejected(BreakerRejection::Open { .. })) => {
                    sleep(Duration::from_millis(5)).await;
                }
                Err(other) => panic!("unexpected breaker error during probe wait: {other:?}"),
            }
        }
    })
    .await
}

#[test]
fn breaker_hosting_validates_zero_and_ceiling_durations() {
    let two = NonZeroU32::new(2).unwrap();
    assert_eq!(MAX_BREAKER_DURATION, Duration::from_hours(8_760));
    assert_eq!(
        BreakerHosting::new(two, Duration::ZERO),
        Err(BreakerHostingError::ZeroResetDelay)
    );
    assert_eq!(
        BreakerHosting::new(two, MAX_BREAKER_DURATION + Duration::from_nanos(1)),
        Err(BreakerHostingError::ResetDelayTooLong)
    );
    assert_eq!(
        BreakerHosting::new(two, MAX_BREAKER_DURATION)
            .unwrap()
            .reset_after(),
        MAX_BREAKER_DURATION
    );
    assert_eq!(
        BreakerHostingError::from(BreakerConfigError::ZeroResetDelay),
        BreakerHostingError::ZeroResetDelay
    );
    assert_eq!(
        BreakerHostingError::from(BreakerConfigError::ZeroAttemptLease),
        BreakerHostingError::ZeroAttemptLease
    );

    assert_eq!(
        BreakerHosting::new(two, Duration::from_secs(5))
            .unwrap()
            .with_attempt_lease(Duration::ZERO),
        Err(BreakerHostingError::ZeroAttemptLease)
    );
    assert_eq!(
        BreakerHosting::new(two, Duration::from_secs(5))
            .unwrap()
            .with_attempt_lease(MAX_BREAKER_DURATION + Duration::from_nanos(1)),
        Err(BreakerHostingError::AttemptLeaseTooLong)
    );
    assert_eq!(
        BreakerHosting::new(two, Duration::from_secs(5))
            .unwrap()
            .with_attempt_lease(MAX_BREAKER_DURATION)
            .unwrap()
            .attempt_lease(),
        Some(MAX_BREAKER_DURATION)
    );
}

#[test]
fn breaker_hosting_equality_accessors_and_debug_compare_all_fields() {
    let one = NonZeroU32::MIN;
    let two = NonZeroU32::new(2).unwrap();
    let valid = BreakerHosting::new(two, Duration::from_secs(5)).unwrap();
    assert_eq!(valid.threshold(), two);
    assert_eq!(valid.reset_after(), Duration::from_secs(5));
    assert_eq!(valid.attempt_lease(), None);
    assert_eq!(
        valid,
        BreakerHosting::new(two, Duration::from_secs(5)).unwrap()
    );
    assert_ne!(
        valid,
        BreakerHosting::new(one, Duration::from_secs(5)).unwrap()
    );
    assert_ne!(
        valid,
        BreakerHosting::new(two, Duration::from_secs(6)).unwrap()
    );
    assert_ne!(
        valid,
        BreakerHosting::new(two, Duration::from_secs(5))
            .unwrap()
            .with_attempt_lease(Duration::from_secs(10))
            .unwrap()
    );
    assert_eq!(
        format!("{valid:?}"),
        "BreakerHosting { threshold: 2, reset_after: 5s, attempt_lease: None, .. }"
    );
    let leased = valid.with_attempt_lease(Duration::from_millis(25)).unwrap();
    assert_eq!(leased.attempt_lease(), Some(Duration::from_millis(25)));
}

#[tokio::test(flavor = "current_thread")]
async fn admit_cancellation_before_and_after_fold_never_wedges_single_flight_breaker() {
    let mut app = App::begin().open().await.unwrap();
    // `threshold = 1` + 5s `reset_after` + default 30s `attempt_lease`:
    // - pre-fold cancellation must NOT record a failure (circuit stays Closed);
    // - post-fold cancellation (after the actor granted the lease, before the caller resumed)
    //   MUST immediately send `Failed` and open the circuit instead of wedging `Busy` for 30s.
    let breaker = app
        .circuit_breaker(BreakerHosting::new(NonZeroU32::MIN, Duration::from_secs(5)).unwrap())
        .await
        .unwrap();
    let running = app.ready().await.unwrap();

    // 1. Pre-fold cancellation: poll once to enqueue `Admit`, then drop before the actor runs.
    {
        let mut pre_fold = Box::pin(breaker.admit());
        let first_poll = poll_fn(|cx| Poll::Ready(pre_fold.as_mut().poll(cx))).await;
        assert!(first_poll.is_pending());
    }
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    // Circuit is still Closed (`attempt = 0`, zero false failure recorded, zero UnexpectedCompletion crash).
    let healthy = breaker.admit().await.unwrap();
    assert_eq!(healthy.attempt(), BreakerAttempt(0));
    assert_eq!(
        healthy.report_succeeded().await,
        Ok(BreakerCompletion::Closed {
            attempt: BreakerAttempt(0),
        })
    );

    // 2. Post-fold cancellation: poll once to enqueue `Admit`, let the actor fold and grant
    // `attempt = 1` without polling `post_fold` again, then drop `post_fold`.
    {
        let mut post_fold = Box::pin(breaker.admit());
        let first_poll = poll_fn(|cx| Poll::Ready(post_fold.as_mut().poll(cx))).await;
        assert!(first_poll.is_pending());
        sleep(Duration::from_millis(10)).await;
    }
    within(async {
        loop {
            match breaker.admit().await {
                Err(BreakerAdmitError::Rejected(BreakerRejection::Open { .. })) => break,
                Err(BreakerAdmitError::Rejected(BreakerRejection::Busy)) => {
                    tokio::task::yield_now().await;
                }
                other => panic!("expected post-fold drop to release Busy into Open, got {other:?}"),
            }
        }
    })
    .await;

    let _report = retired_clean(running).await;
}

#[tokio::test(flavor = "current_thread")]
async fn try_succeeded_and_try_failed_retain_active_permit_on_high_lane_saturation() {
    let mut app = App::begin()
        .mailbox_capacity(bombay::MailboxCapacity::new(1).unwrap())
        .open()
        .await
        .unwrap();
    let breaker = app
        .circuit_breaker(
            BreakerHosting::new(NonZeroU32::new(2).unwrap(), Duration::from_secs(5)).unwrap(),
        )
        .await
        .unwrap();
    let running = app.ready().await.unwrap();

    let permit = breaker.admit().await.unwrap();
    assert_eq!(permit.attempt(), BreakerAttempt(0));

    // Fill both slots of the `MailboxCapacity(1)` -> 2-slot High lane with `CancelAdmit` before
    // the breaker actor task polls.
    for _ in 0..2 {
        let mut cancelled = Box::pin(breaker.admit());
        let first_poll = poll_fn(|cx| Poll::Ready(cancelled.as_mut().poll(cx))).await;
        assert!(first_poll.is_pending());
    }

    let bombay::BreakerTrySendError::MailboxFull(permit) = permit.try_succeeded().unwrap_err()
    else {
        panic!("expected MailboxFull returning the active BreakerPermit");
    };
    // Active permit was retained across `MailboxFull` and can fall back to `report_succeeded()`.
    assert_eq!(
        permit.report_succeeded().await,
        Ok(BreakerCompletion::Closed {
            attempt: BreakerAttempt(0),
        })
    );

    let fail_permit = breaker.admit().await.unwrap();
    let second_attempt = fail_permit.attempt();
    assert_eq!(second_attempt, BreakerAttempt(1));
    for _ in 0..2 {
        let mut cancelled = Box::pin(breaker.admit());
        let first_poll = poll_fn(|cx| Poll::Ready(cancelled.as_mut().poll(cx))).await;
        assert!(first_poll.is_pending());
    }
    let bombay::BreakerTrySendError::MailboxFull(fail_permit) =
        fail_permit.try_failed().unwrap_err()
    else {
        panic!("expected MailboxFull returning the active BreakerPermit");
    };
    assert_eq!(
        fail_permit.report_failed().await,
        Ok(BreakerCompletion::FailureRecorded {
            attempt: second_attempt,
            consecutive_failures: 1,
        })
    );

    // Consuming `succeeded()` on `MailboxFull` marks settled before drop (leaving `attempt_lease`
    // as backstop rather than falsely queueing `Failed` on drop).
    let lease_breaker_app = {
        let mut second_app = App::begin()
            .mailbox_capacity(bombay::MailboxCapacity::new(1).unwrap())
            .open()
            .await
            .unwrap();
        let lease_breaker = second_app
            .circuit_breaker(
                BreakerHosting::new(NonZeroU32::MIN, Duration::from_secs(5))
                    .unwrap()
                    .with_attempt_lease(Duration::from_millis(25))
                    .unwrap(),
            )
            .await
            .unwrap();
        let second_running = second_app.ready().await.unwrap();
        let consumed = lease_breaker.admit().await.unwrap();
        for _ in 0..2 {
            let mut cancelled = Box::pin(lease_breaker.admit());
            let first_poll = poll_fn(|cx| Poll::Ready(cancelled.as_mut().poll(cx))).await;
            assert!(first_poll.is_pending());
        }
        assert_eq!(consumed.succeeded(), Err(BreakerSendError::MailboxFull));
        second_running
    };
    let _second_report = retired_clean(lease_breaker_app).await;

    let reset = breaker.admit().await.unwrap();
    assert!(reset.try_succeeded().is_ok());

    let direct_fail = breaker.admit().await.unwrap();
    assert!(direct_fail.try_failed().is_ok());

    // After retirement, `try_succeeded` / `try_failed` report `Stopped`.
    let held_after_stop_ok = breaker.admit().await.unwrap();
    let _report = retired_clean(running).await;
    assert!(matches!(
        held_after_stop_ok.try_succeeded(),
        Err(bombay::BreakerTrySendError::Stopped)
    ));
}

#[tokio::test(flavor = "current_thread")]
async fn post_rejection_admit_drops_do_not_enqueue_high_lane_cancellations() {
    let mut app = App::begin()
        .mailbox_capacity(bombay::MailboxCapacity::new(1).unwrap())
        .open()
        .await
        .unwrap();
    let breaker = app
        .circuit_breaker(
            BreakerHosting::new(NonZeroU32::new(2).unwrap(), Duration::from_secs(5)).unwrap(),
        )
        .await
        .unwrap();
    let running = app.ready().await.unwrap();

    // Post-rejection `admit()` drops (after the actor already replied `Busy`) must NOT enqueue
    // `CancelAdmit` onto the 2-slot High lane: poll two admits once, let the breaker reply `Busy`
    // without polling those futures again, drop both WITHOUT yielding, and immediately verify the
    // High lane still has room for `held_busy.try_succeeded()`.
    let held_busy = breaker.admit().await.unwrap();
    let mut rejected_one = Box::pin(breaker.admit());
    let mut rejected_two = Box::pin(breaker.admit());
    assert!(
        poll_fn(|cx| Poll::Ready(rejected_one.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    assert!(
        poll_fn(|cx| Poll::Ready(rejected_two.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;
    drop(rejected_one);
    drop(rejected_two);
    assert!(held_busy.try_succeeded().is_ok());

    let _report = retired_clean(running).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn breaker_permit_drop_cancellation_and_authoritative_completion_reports() {
    let three = NonZeroU32::new(3).unwrap();
    let mut app = App::begin().open().await.unwrap();
    // Default 30s `attempt_lease` + generous 5s `reset_after` so immediate `Drop` release
    // and `BreakerRejection::Open` checks cannot race short timers.
    let breaker = app
        .circuit_breaker(BreakerHosting::new(three, Duration::from_secs(5)).unwrap())
        .await
        .unwrap();
    let short_lease_breaker = app
        .circuit_breaker(
            BreakerHosting::new(NonZeroU32::MIN, Duration::from_secs(5))
                .unwrap()
                .with_attempt_lease(Duration::from_millis(20))
                .unwrap(),
        )
        .await
        .unwrap();
    let running = app.ready().await.unwrap();

    // 1. Cancelling `admit()` mid-poll leaves zero phantom `Busy` lease.
    for polls in (1..=4).filter_map(NonZeroU32::new) {
        if let Some(result) = dropped_after(polls, breaker.admit()).await {
            let permit = result.unwrap();
            let attempt = permit.attempt();
            assert_eq!(
                permit.report_succeeded().await,
                Ok(BreakerCompletion::Closed { attempt })
            );
            break;
        }
    }

    // 2. Dropping an unreported `BreakerPermit` immediately frees `Busy` without waiting
    // for the 30s `attempt_lease`, and increments `consecutive_failures` to 1.
    let dropped_first = breaker.admit().await.unwrap();
    let first_attempt = dropped_first.attempt();
    assert_eq!(
        breaker.admit().await.unwrap_err(),
        BreakerAdmitError::Rejected(BreakerRejection::Busy)
    );
    drop(dropped_first);

    let second = within(async {
        loop {
            match breaker.admit().await {
                Ok(permit) => break permit,
                Err(BreakerAdmitError::Rejected(BreakerRejection::Busy)) => {
                    tokio::task::yield_now().await;
                }
                Err(other) => panic!("unexpected admit error after drop: {other:?}"),
            }
        }
    })
    .await;
    assert_eq!(second.attempt(), BreakerAttempt(first_attempt.0 + 1));
    assert_eq!(
        second.report_failed().await,
        Ok(BreakerCompletion::FailureRecorded {
            attempt: BreakerAttempt(first_attempt.0 + 1),
            consecutive_failures: 2,
        })
    );

    // 3. Third consecutive failure reaches `threshold = 3` and returns `Opened` with a 5s cool-down.
    let third = breaker.admit().await.unwrap();
    let third_attempt = third.attempt();
    assert_eq!(
        third.report_failed().await,
        Ok(BreakerCompletion::Opened {
            attempt: third_attempt,
        })
    );
    assert!(matches!(
        breaker.admit().await,
        Err(BreakerAdmitError::Rejected(BreakerRejection::Open { .. }))
    ));

    // 4. Stale completion after `attempt_lease` elapsed reports `BreakerReportError::StaleAttempt`
    // rather than silently erasing the fact.
    let stale_permit = short_lease_breaker.admit().await.unwrap();
    assert_eq!(
        short_lease_breaker.admit().await.unwrap_err(),
        BreakerAdmitError::Rejected(BreakerRejection::Busy)
    );
    within(async {
        loop {
            if matches!(
                short_lease_breaker.admit().await,
                Err(BreakerAdmitError::Rejected(BreakerRejection::Open { .. }))
            ) {
                break;
            }
            sleep(Duration::from_millis(3)).await;
        }
    })
    .await;
    assert_eq!(
        stale_permit.report_succeeded().await,
        Err(BreakerReportError::StaleAttempt)
    );

    let late_held_breaker = breaker.clone();
    let _report = retired_clean(running).await;
    assert_eq!(
        late_held_breaker.admit().await.unwrap_err(),
        BreakerAdmitError::Stopped
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn circuit_breaker_probe_recovers_after_reset_delay() {
    let two = NonZeroU32::new(2).unwrap();
    let mut app = App::begin().open().await.unwrap();
    let breaker = app
        .circuit_breaker(BreakerHosting::new(two, Duration::from_millis(35)).unwrap())
        .await
        .unwrap();
    assert!(format!("{breaker:?}").starts_with("BreakerRef { breaker: "));
    let gateway = app
        .actor(GuardedGateway {
            breaker: breaker.clone(),
        })
        .await
        .unwrap();
    let running = app.ready().await.unwrap();

    assert_eq!(
        gateway
            .call_downstream(DownstreamOutcome::Fail)
            .await
            .unwrap(),
        Ok(0)
    );
    assert_eq!(
        gateway
            .call_downstream(DownstreamOutcome::Fail)
            .await
            .unwrap(),
        Ok(1)
    );

    let failed_probe = await_probe(&gateway, DownstreamOutcome::Fail).await;
    assert_eq!(failed_probe, 2);

    let recovered_attempt = await_probe(&gateway, DownstreamOutcome::Succeed).await;
    assert_eq!(recovered_attempt, 3);
    assert_eq!(
        gateway
            .call_downstream(DownstreamOutcome::Succeed)
            .await
            .unwrap(),
        Ok(4)
    );

    let held_across_shutdown = breaker.admit().await.unwrap();
    let _report = retired_clean(running).await;
    assert_eq!(
        held_across_shutdown.failed(),
        Err(BreakerSendError::Stopped)
    );
}
