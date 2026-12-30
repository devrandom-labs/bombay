//! Integration and defect-inversion tests for Orleans/OTP Virtual Keyed Actors (`B15`):
//! - `OneForOne` panic containment & restart budget isolation across keys
//! - Raw `Behavior` + `WithStash` per-key mailbox isolation (stashing key X never delays key Y)
//! - Declarative `idle_passivate_after` retirement & transparent reactivation
//! - Key-routed `.expose_keyed()` over the mTLS mesh (`feature = "remote"`).

mod application_support;
#[cfg(feature = "remote")]
mod network_support;

use core::num::NonZeroUsize;
use core::time::Duration;

use application_support::{retired_clean, within};
use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, InterpreterRequests,
    MessageProtocol, Never, NoBirths, User,
};
use behavior_actors::StopOnShutdown;
use behavior_actors::composition::{Stash, StashRoute};
use bombay::prelude::*;
use bombay::{LocalCallError, VirtualActorPolicy, VirtualActorRecovery, VirtualActors};
#[cfg(feature = "remote")]
use network_support::network::endpoints;
#[cfg(feature = "remote")]
use network_support::network::reserve_localhost_addresses;
#[cfg(feature = "remote")]
use serde::{Deserialize, Serialize};

// =============================================================================
// 1. Method Actor: OneForOne Panic Isolation & Idle Passivation
// =============================================================================

#[derive(Default)]
struct KeyedSession {
    counter: u64,
}

#[bombay::actor]
impl KeyedSession {
    fn add(&mut self, delta: u64) -> u64 {
        self.counter = self.counter.saturating_add(delta);
        self.counter
    }

    const fn read(&self) -> u64 {
        self.counter
    }

    fn crash_now(&mut self) -> u64 {
        panic!("simulated per-key actor fold panic")
    }
}

struct RouterActor {
    sessions: VirtualActors<KeyedSession, String>,
}

#[bombay::actor]
impl RouterActor {
    fn add_via_context(&self, key: String, delta: u64, reply: ReplyHandle<u64>) -> Answer {
        let target = self.sessions.for_key(&key);
        calls::forward(&target).add(delta, reply)
    }
}

#[tokio::test]
async fn b15_one_for_one_panic_containment_and_recovery_leaves_siblings_uninterrupted() {
    let policy = VirtualActorPolicy::standard().recovery(VirtualActorRecovery::OneForOne {
        max_restarts: 1,
        window: Duration::from_secs(10),
    });

    let mut app = within(App::begin().open()).await.expect("app starts");
    let sessions = within(app.actor(VirtualActorsSpec::<KeyedSession, String>::new(policy)))
        .await
        .expect("app starts");
    let router = within(app.actor(RouterActor {
        sessions: sessions.clone(),
    }))
    .await
    .expect("app starts");
    let app = within(app.ready()).await.expect("app starts");

    assert_eq!(
        within(sessions.for_key("X").add(10)).await.expect("X=10"),
        10
    );
    assert_eq!(
        within(sessions.for_key("Y").add(20)).await.expect("Y=20"),
        20
    );
    assert_eq!(
        within(router.add_via_context("Z".to_string(), 30))
            .await
            .expect("Z=30 via the router's handle"),
        30
    );
    assert_eq!(sessions.active_count(), 3);

    // Crash key X in its pure fold: X returns Unanswered.
    let crash = within(sessions.for_key("X").crash_now()).await;
    assert!(
        matches!(crash, Err(LocalCallError::Unanswered)),
        "expected Unanswered on panicking virtual actor, got {crash:?}"
    );

    // Siblings Y and Z keep their exact state and respond with zero interruption!
    assert_eq!(
        within(sessions.for_key("Y").read())
            .await
            .expect("Y intact"),
        20
    );
    assert_eq!(
        within(sessions.for_key("Z").read())
            .await
            .expect("Z intact"),
        30
    );
    assert_eq!(
        within(sessions.for_key("Y").add(2)).await.expect("Y=22"),
        22
    );

    // First crash is within `max_restarts: 1`, so X reactivates cleanly on next call!
    assert_eq!(
        within(sessions.for_key("X").add(5))
            .await
            .expect("X restarted fresh"),
        5
    );

    // Second crash exceeds `max_restarts: 1` within the 10s window -> X fails closed immediately
    // with zero sleep (`M5` post-crash retry & bounded ledger), while Y & Z keep running!
    let second_crash = within(sessions.for_key("X").crash_now()).await;
    assert!(matches!(second_crash, Err(LocalCallError::Unanswered)));
    let after_exhausted = within(sessions.for_key("X").read()).await;
    assert!(
        matches!(after_exhausted, Err(LocalCallError::Closed)),
        "exhausted key X must fail closed immediately without sleep, got {after_exhausted:?}"
    );
    assert_eq!(
        within(sessions.for_key("Y").read())
            .await
            .expect("Y still live"),
        22
    );
    assert_eq!(
        within(sessions.for_key("Z").read())
            .await
            .expect("Z still live"),
        30
    );

    let _report = retired_clean(app).await;
}

// =============================================================================
// 2. Defect Inversion: Raw Behavior + WithStash Per-Key Isolation
// =============================================================================

enum GateCommand {
    Unlock,
    Work { tag: u64, reply: Reply<u64> },
}

struct StashingKeyActor {
    unlocked: bool,
}

impl BehaviorBase for StashingKeyActor {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for StashingKeyActor {
    type Protocol = MessageProtocol<MailAddr, GateCommand>;
    type Event = User<MailAddr, GateCommand>;
    type Sends = InterpreterRequests<ReplyToCaller<u64>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {
            GateCommand::Unlock => {
                self.unlocked = true;
                Ok(Actions::cont())
            }
            GateCommand::Work { tag, reply } => Ok(Actions::send(InterpreterRequests::one(
                reply.respond(tag * 10),
            ))),
        }
    }
}

type StashRefusalProtocol = MessageProtocol<MailAddr, User<MailAddr, GateCommand>>;
type StashingVirtualActor =
    StopOnShutdown<Stash<StashingKeyActor, EstablishedRecipient<StashRefusalProtocol>>>;

fn route_gate(actor: &StashingKeyActor, command: &GateCommand) -> StashRoute {
    match command {
        GateCommand::Unlock => StashRoute::Release,
        GateCommand::Work { .. } if !actor.unlocked => StashRoute::Stash,
        GateCommand::Work { .. } => StashRoute::Deliver,
    }
}

#[tokio::test]
async fn b15_stashed_message_in_key_x_never_delays_key_y() {
    let app_builder = App::begin();
    let refused = app_builder
        .external::<StashRefusalProtocol>()
        .expect("refusal mailbox");
    let refused_recipient = refused.recipient();
    let mut app = within(app_builder.open()).await.expect("app starts");
    let actors = within(app.actor(
        VirtualActorsSpec::<StashingVirtualActor, String, _>::with_factory(
            VirtualActorPolicy::standard(),
            move |key: &String| {
                let starts_unlocked = key != "X";
                StashingKeyActor {
                    unlocked: starts_unlocked,
                }
                .with_stash(16, refused_recipient.clone(), route_gate)
                .stop_on_shutdown()
            },
        ),
    ))
    .await
    .expect("app starts");
    let app = within(app.ready()).await.expect("app starts");

    let x_ref = actors.for_key("X");
    let y_ref = actors.for_key("Y");

    // Start a call to locked key X: it will be stashed inside X's private WithStash buffer.
    let x_local = calls::local(&x_ref).clone();
    let x_pending = tokio::spawn(async move {
        x_local
            .call(|reply| GateCommand::Work { tag: 7, reply })
            .await
    });

    // Give X a moment to receive and stash the Work message.
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        !x_pending.is_finished(),
        "key X must keep Work stashed until Unlock arrives"
    );

    // Defect inversion: 10 calls to key Y complete immediately without waiting on X's stash!
    for i in 1..=10 {
        let out = within(calls::local(&y_ref).call(|reply| GateCommand::Work { tag: i, reply }))
            .await
            .expect("key Y responds immediately while key X is stashed");
        assert_eq!(out, i * 10);
    }
    assert!(
        !x_pending.is_finished(),
        "key X must still be stashed after key Y served 10 requests"
    );

    // Unlock X -> its stashed Work message immediately unstashes and settles with 70!
    within(calls::local(&x_ref).send(GateCommand::Unlock))
        .await
        .expect("unlock X");
    let x_out = within(x_pending)
        .await
        .expect("join X")
        .expect("X answered after unstash");
    assert_eq!(x_out, 70);

    let _report = retired_clean(app).await;
}

// =============================================================================
// 3. Idle Passivation & Transparent On-Demand Reactivation
// =============================================================================

#[tokio::test]
async fn b15_idle_passivation_retires_dormant_keys_and_reactivates_on_demand() {
    let policy = VirtualActorPolicy::standard().idle_passivate_after(Duration::from_millis(300));
    let mut app = within(App::begin().open()).await.expect("app starts");
    let sessions = within(app.actor(VirtualActorsSpec::<KeyedSession, String>::new(policy)))
        .await
        .expect("app starts");
    let app = within(app.ready()).await.expect("app starts");

    assert_eq!(
        within(sessions.for_key("hot").add(5)).await.expect("hot"),
        5
    );
    assert_eq!(
        within(sessions.for_key("cold").add(9)).await.expect("cold"),
        9
    );
    assert_eq!(sessions.active_count(), 2);

    // Keep "hot" busy across 400ms (> 300ms idle timeout) while leaving "cold" dormant.
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(80)).await;
        let _ = within(sessions.for_key("hot").add(1))
            .await
            .expect("hot active");
    }

    // Wait for "cold" to finish retirement while keeping "hot" active (< 300ms idle window).
    let passivate_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while sessions.active_count() != 1 && tokio::time::Instant::now() < passivate_deadline {
        tokio::time::sleep(Duration::from_millis(15)).await;
        let hot_value = within(sessions.for_key("hot").read())
            .await
            .expect("hot stays resident while cold passivates");
        assert_eq!(hot_value, 10);
    }
    assert_eq!(
        within(sessions.for_key("hot").read())
            .await
            .expect("hot intact"),
        10
    );
    assert_eq!(
        sessions.active_count(),
        1,
        "dormant key `cold` must have passivated automatically"
    );

    // Accessing `cold` again transparently reactivates a fresh instance (counter resets to 0).
    assert_eq!(
        within(sessions.for_key("cold").read())
            .await
            .expect("cold reactivated fresh"),
        0
    );
    assert_eq!(sessions.active_count(), 2);

    let _report = retired_clean(app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn b15_bounded_capacity_evicts_across_method_actor_epilogue_without_spurious_refusal() {
    let policy =
        VirtualActorPolicy::standard().capacity(NonZeroUsize::new(2).expect("two resident slots"));
    let mut app = within(App::begin().open()).await.expect("app starts");
    let sessions = within(app.actor(VirtualActorsSpec::<KeyedSession, String>::new(policy)))
        .await
        .expect("virtual family starts");
    let running = within(app.ready()).await.expect("app ready");

    let mut tasks = Vec::new();
    for worker in 0..2_u64 {
        let sessions = sessions.clone();
        tasks.push(tokio::spawn(async move {
            for step in 0..50_u64 {
                let key = format!("w{worker}-k{step}");
                let value = within(sessions.for_key(&key).add(step + 1))
                    .await
                    .unwrap_or_else(|err| {
                        panic!("method-actor epilogue turnover refused key {key}: {err:?}")
                    });
                assert_eq!(value, step + 1);
            }
        }));
    }
    for task in tasks {
        within(task).await.expect("worker does not panic");
    }

    let _report = retired_clean(running).await;
}

// =============================================================================
// 4. Remote `.expose_keyed()` on VirtualActorsSpec (`feature = "remote"`)
// =============================================================================

#[cfg(feature = "remote")]
#[derive(Default)]
struct RemoteVirtualLedger {
    balance: u64,
}

#[cfg(feature = "remote")]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct BalanceSummary {
    account: String,
    balance: u64,
}

#[cfg(feature = "remote")]
#[bombay::actor(remote)]
impl RemoteVirtualLedger {
    pub fn credit(&mut self, #[bombay(route_key)] account: String, delta: u64) -> BalanceSummary {
        self.balance = self.balance.saturating_add(delta);
        BalanceSummary {
            account,
            balance: self.balance,
        }
    }
}

#[cfg(feature = "remote")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn b15_virtual_actors_expose_keyed_routes_authenticated_remote_calls() {
    let deployment = bombay::remote::DeploymentId::try_from(Box::<str>::from("b15-virtual-remote"))
        .expect("valid deployment");
    let [address] = reserve_localhost_addresses::<1>();
    let server_net = bombay::remote::Network::peer(Some(endpoints(vec![address.clone()])), None);
    let client_net = bombay::remote::Network::peer(None, Some(endpoints(vec![address])));
    let server_aid = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse::<bombay::remote::NodeAid>()
        .expect("server AID");
    let client_aid = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse::<bombay::remote::NodeAid>()
        .expect("client AID");
    let secret = 0x5eed_u64;

    let mut server = within(
        App::begin()
            .test_identity(bombay::testing::SimulatedMeshIdentity::new(
                server_aid.clone(),
                deployment.clone(),
                server_net,
                secret,
            ))
            .open(),
    )
    .await
    .expect("server starts");
    within(
        server.actor(
            VirtualActorsSpec::<RemoteVirtualLedger, String>::new(VirtualActorPolicy::standard())
                .expose_keyed(),
        ),
    )
    .await
    .expect("server starts");
    let server = within(server.ready()).await.expect("server starts");

    let client = within(
        App::begin()
            .test_identity(bombay::testing::SimulatedMeshIdentity::new(
                client_aid, deployment, client_net, secret,
            ))
            .open(),
    )
    .await
    .expect("client starts");
    let client = within(client.ready()).await.expect("client starts");

    let ledger = client.remote::<RemoteVirtualLedger>(server_aid);
    assert_eq!(
        within(ledger.credit("acct-a".to_string(), 100))
            .await
            .expect("acct-a +100"),
        BalanceSummary {
            account: "acct-a".to_string(),
            balance: 100,
        }
    );
    assert_eq!(
        within(ledger.credit("acct-b".to_string(), 25))
            .await
            .expect("acct-b +25"),
        BalanceSummary {
            account: "acct-b".to_string(),
            balance: 25,
        }
    );
    assert_eq!(
        within(ledger.credit("acct-a".to_string(), 50))
            .await
            .expect("acct-a +50"),
        BalanceSummary {
            account: "acct-a".to_string(),
            balance: 150,
        }
    );

    within(client.shutdown()).await.expect("client shutdown");
    within(server.shutdown()).await.expect("server shutdown");
}
