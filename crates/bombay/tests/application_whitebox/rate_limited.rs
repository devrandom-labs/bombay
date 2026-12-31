//! Whitebox tests of a rate-limited actor registration.

use core::num::{NonZeroU32, NonZeroUsize};
use core::time::Duration;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, InterpreterRequests,
    MessageProtocol, Never, NoBirths, User,
};
use behavior_actors::StopOnShutdown;
use behavior_actors::routing::RatePolicy;

use crate::address::MailAddr;
use crate::application::actor::{
    LocalCallError, LocalClient, MethodCalls as _, RegisteredActor as _,
};
use crate::application::{App, KeyedPoolRef};
use crate::local::reply::{Reply, ReplyToCaller};

/// Longer than any test runs, so no call is admitted by waiting.
const PERIOD: Duration = Duration::from_secs(3_600);

enum LedgerCall {
    Apply { tenant: u8 },
    Read(Reply<u64>),
}

fn tenant(call: &LedgerCall) -> Option<u8> {
    match call {
        LedgerCall::Apply { tenant } => Some(*tenant),
        LedgerCall::Read(_) => None,
    }
}

#[derive(Default)]
struct Ledger {
    applied: u64,
}

impl BehaviorBase for Ledger {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for Ledger {
    type Protocol = MessageProtocol<MailAddr, LedgerCall>;
    type Event = User<MailAddr, LedgerCall>;
    type Sends = InterpreterRequests<ReplyToCaller<u64>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {
            LedgerCall::Apply { .. } => {
                self.applied += 1;
                Ok(Actions::cont())
            }
            LedgerCall::Read(reply) => Ok(Actions::send(InterpreterRequests::one(
                reply.respond(self.applied),
            ))),
        }
    }
}

fn policy(burst: u32) -> RatePolicy {
    let burst = NonZeroU32::new(burst).expect("a positive burst");
    RatePolicy::new(burst, PERIOD).expect("a representable rate")
}

#[tokio::test(flavor = "current_thread")]
async fn each_partition_has_a_budget_of_its_own() {
    let ledger = StopOnShutdown::new(Ledger::default());
    let mut app = App::begin().open().await.expect("the application starts");
    let ledger: LocalClient<StopOnShutdown<Ledger>> = app
        .actor(ledger.rate_limited_by(policy(2), tenant))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    for _call in 0..2 {
        let applied = ledger.send(LedgerCall::Apply { tenant: 1 }).await;
        assert!(applied.is_ok(), "within the burst: {applied:?}");
    }
    let throttled = ledger.send(LedgerCall::Apply { tenant: 1 }).await;
    assert!(
        matches!(
            throttled,
            Err(LocalCallError::Throttled { retry_after })
                if retry_after <= PERIOD && retry_after > PERIOD / 2
        ),
        "expected a wait of about one period, got {throttled:?}"
    );
    assert!(ledger.send(LedgerCall::Apply { tenant: 2 }).await.is_ok());
    let applied = ledger.call(LedgerCall::Read).await;
    assert_eq!(applied.expect("reads have their own partition"), 3);
    app.shutdown().await.expect("the application retires");
}

#[tokio::test(flavor = "current_thread")]
async fn an_attempt_over_the_rate_never_reaches_the_actor() {
    let ledger = StopOnShutdown::new(Ledger::default());
    let mut app = App::begin().open().await.expect("the application starts");
    let ledger: LocalClient<StopOnShutdown<Ledger>> = app
        .actor(ledger.rate_limited_by(policy(2), tenant))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    for _attempt in 0..5 {
        assert!(ledger.try_send(LedgerCall::Apply { tenant: 1 }).is_ok());
    }
    // The limiter decides in arrival order, so the read follows every
    // attempt.
    let applied = ledger.call(LedgerCall::Read).await;
    assert_eq!(applied.expect("the read is within its rate"), 2);
    app.shutdown().await.expect("the application retires");
}

#[tokio::test(flavor = "current_thread")]
async fn a_partition_beyond_the_cap_is_refused_and_a_known_one_is_not() {
    let capped = policy(8).with_max_partitions(NonZeroUsize::new(2).expect("two partitions"));
    let ledger = StopOnShutdown::new(Ledger::default());
    let mut app = App::begin().open().await.expect("the application starts");
    let ledger: LocalClient<StopOnShutdown<Ledger>> = app
        .actor(ledger.rate_limited_by(capped, tenant))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    for tenant in 0..2 {
        assert!(ledger.send(LedgerCall::Apply { tenant }).await.is_ok());
    }
    assert!(matches!(
        ledger.send(LedgerCall::Apply { tenant: 2 }).await,
        Err(LocalCallError::RatePartitionsExhausted)
    ));
    assert!(ledger.send(LedgerCall::Apply { tenant: 1 }).await.is_ok());
    app.shutdown().await.expect("the application retires");
}

#[derive(Clone)]
struct Shard;

#[bombay::actor]
impl Shard {
    const fn ready(&self) -> bool {
        true
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_keyed_pool_shares_its_rate_across_its_keys() {
    let mut app = App::begin().open().await.expect("the application starts");
    let pool: KeyedPoolRef<Shard, u8> = app
        .actor(
            Shard
                .keyed_workers::<u8>(2)
                .rate_limited_by(policy(2), |_call| ()),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    for key in 0..2 {
        assert!(matches!(pool.for_key(key).ready().await, Ok(true)));
    }
    assert!(matches!(
        pool.for_key(2).ready().await,
        Err(LocalCallError::Throttled { .. })
    ));
    app.shutdown().await.expect("the application retires");
}
