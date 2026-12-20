//! Integration and defect-inversion tests for Orleans/OTP Virtual Keyed Actors (`B15`):
//! - `OneForOne` panic containment & restart budget isolation across keys
//! - Raw `Behavior` + `WithStash` per-key mailbox isolation (stashing key X never delays key Y)
//! - Declarative `idle_passivate_after` retirement & transparent reactivation + `StartupContext`
//! - Key-routed `.expose_keyed()` over the mTLS mesh (`feature = "remote"`).

mod application_support;
#[cfg(feature = "remote")]
mod network_support;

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
use network_support::certificates::{Holder, deployment_roots, endpoints};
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
        ActorRef::forward(&target).add(delta, reply)
    }
}

#[tokio::test]
async fn b15_one_for_one_panic_containment_and_recovery_leaves_siblings_uninterrupted() {
    let policy = VirtualActorPolicy::standard().recovery(VirtualActorRecovery::OneForOne {
        max_restarts: 1,
        window: Duration::from_secs(10),
    });

    let app = within(
        App::new()
            .virtual_actors::<KeyedSession, String>(policy)
            .actor_with(|ctx| RouterActor {
                sessions: ctx.virtual_actors::<KeyedSession, String, _>(),
            })
            .start(),
    )
    .await
    .expect("app starts");

    let sessions: VirtualActors<KeyedSession, String> = app.virtual_actors();
    let router: ActorRef<RouterActor> = app.actor();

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
            .expect("Z=30 via StartupContext"),
        30
    );
    assert_eq!(within(sessions.active_count()).await.expect("count"), 3);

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

    // Second crash exceeds `max_restarts: 1` within the 10s window -> X fails closed while Y & Z keep running!
    let second_crash = within(sessions.for_key("X").crash_now()).await;
    assert!(matches!(second_crash, Err(LocalCallError::Unanswered)));
    // Wait briefly for retirement watcher to mark X exhausted.
    tokio::time::sleep(Duration::from_millis(25)).await;
    let after_exhausted = within(sessions.for_key("X").read()).await;
    assert!(
        matches!(after_exhausted, Err(LocalCallError::Closed)),
        "exhausted key X must fail closed, got {after_exhausted:?}"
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

    let _ = retired_clean(app).await;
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
    let app_builder = App::new();
    let refused = app_builder
        .external::<StashRefusalProtocol>()
        .expect("refusal mailbox");
    let refused_recipient = refused.recipient();
    let app = within(
        app_builder
            .virtual_actors_with::<StashingVirtualActor, String, _>(
                VirtualActorPolicy::standard(),
                move |key| {
                    let starts_unlocked = key != "X";
                    StashingKeyActor {
                        unlocked: starts_unlocked,
                    }
                    .with_stash(16, refused_recipient.clone(), route_gate)
                    .stop_on_shutdown()
                },
            )
            .start(),
    )
    .await
    .expect("app starts");

    let actors: VirtualActors<StashingVirtualActor, String> = app.virtual_actors();
    let x_ref = actors.for_key("X");
    let y_ref = actors.for_key("Y");

    // Start a call to locked key X: it will be stashed inside X's private WithStash buffer.
    let x_local = ActorRef::local(&x_ref).clone();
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
        let out = within(ActorRef::local(&y_ref).call(|reply| GateCommand::Work { tag: i, reply }))
            .await
            .expect("key Y responds immediately while key X is stashed");
        assert_eq!(out, i * 10);
    }
    assert!(
        !x_pending.is_finished(),
        "key X must still be stashed after key Y served 10 requests"
    );

    // Unlock X -> its stashed Work message immediately unstashes and settles with 70!
    within(ActorRef::local(&x_ref).send(GateCommand::Unlock))
        .await
        .expect("unlock X");
    let x_out = within(x_pending)
        .await
        .expect("join X")
        .expect("X answered after unstash");
    assert_eq!(x_out, 70);

    let _ = retired_clean(app).await;
}

// =============================================================================
// 3. Idle Passivation & Transparent On-Demand Reactivation
// =============================================================================

#[tokio::test]
async fn b15_idle_passivation_retires_dormant_keys_and_reactivates_on_demand() {
    let policy = VirtualActorPolicy::standard().idle_passivate_after(Duration::from_millis(70));
    let app = within(
        App::new()
            .virtual_actors::<KeyedSession, String>(policy)
            .start(),
    )
    .await
    .expect("app starts");

    let sessions: VirtualActors<KeyedSession, String> = app.virtual_actors();
    assert_eq!(
        within(sessions.for_key("hot").add(5)).await.expect("hot"),
        5
    );
    assert_eq!(
        within(sessions.for_key("cold").add(9)).await.expect("cold"),
        9
    );
    assert_eq!(within(sessions.active_count()).await.expect("2 active"), 2);

    // Keep "hot" busy across 120ms (> 70ms idle timeout) while leaving "cold" dormant.
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(25)).await;
        let _ = within(sessions.for_key("hot").add(1))
            .await
            .expect("hot active");
    }

    // Wait slightly so "cold" finishes retirement; "hot" stays resident with counter == 10!
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        within(sessions.for_key("hot").read())
            .await
            .expect("hot intact"),
        10
    );
    assert_eq!(
        within(sessions.active_count())
            .await
            .expect("only hot active"),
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
    assert_eq!(
        within(sessions.active_count())
            .await
            .expect("2 active again"),
        2
    );

    let _ = retired_clean(app).await;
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
    let server_net = bombay::remote::Network::peer(
        Some(endpoints(&Holder::Recipient, vec![address.clone()])),
        None,
        deployment_roots(),
    );
    let client_net = bombay::remote::Network::peer(
        None,
        Some(endpoints(&Holder::Caller, vec![address])),
        deployment_roots(),
    );
    let server_aid = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse::<bombay::remote::NodeAid>()
        .expect("server AID");
    let client_aid = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse::<bombay::remote::NodeAid>()
        .expect("client AID");
    let secret = 0x5eed_u64;

    let server = within(
        App::new()
            .test_identity(bombay::testing::SimulatedMeshIdentity::new(
                server_aid.clone(),
                deployment.clone(),
                server_net,
                secret,
            ))
            .actor(
                VirtualActorsSpec::<RemoteVirtualLedger, String>::new(
                    VirtualActorPolicy::standard(),
                )
                .expose_keyed(),
            )
            .start(),
    )
    .await
    .expect("server starts");

    let client = within(
        App::new()
            .test_identity(bombay::testing::SimulatedMeshIdentity::new(
                client_aid, deployment, client_net, secret,
            ))
            .start(),
    )
    .await
    .expect("client starts");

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
