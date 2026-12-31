//! Integration & defect-inversion tests for Wave 1A (`B1` `Entities<A>` and handles passed
//! between registrations, and `B10` `DynamicSupervisorRef` + `EndpointRef`).
#![cfg(feature = "durable")]

mod application_support;

use core::convert::Infallible;

use application_support::within;
use bombay::durable::Decision;
use bombay::prelude::*;
use bombay::supervisor::directory::{DynamicStatus, QueryReply};
use bombay_durable_drivers::memory::InMemoryStore;
use mnesis::{AggregateState, DomainEvent, Events, Handle};
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
enum LedgerEvent {
    Credited(u64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct LedgerTotal(u64);

impl AggregateState for LedgerTotal {
    type Event = LedgerEvent;

    fn initial() -> Self {
        Self(0)
    }

    fn apply(self, event: &LedgerEvent) -> Self {
        match event {
            LedgerEvent::Credited(delta) => Self(self.0 + *delta),
        }
    }
}

#[mnesis::aggregate(state = LedgerTotal, error = Infallible, id = String)]
struct Ledger;

struct Credit(u64);

impl Handle<Credit, 1> for Ledger {
    fn handle(
        _state: &LedgerTotal,
        command: Credit,
    ) -> Result<Option<Events<LedgerEvent, 1>>, Infallible> {
        Ok(Some(Events::new(LedgerEvent::Credited(command.0))))
    }
}

#[derive(Clone, Default)]
struct MultiplierWorker {
    factor: u64,
}

#[bombay::actor]
impl MultiplierWorker {
    const fn scale(&self, amount: u64) -> u64 {
        amount * (self.factor + 2)
    }
}

#[derive(Clone, Default)]
struct QuotaShard {
    calls: u64,
}

#[bombay::actor]
impl QuotaShard {
    fn record(&mut self) -> u64 {
        self.calls += 1;
        self.calls
    }
}

#[derive(Clone)]
struct DynamicStep {
    factor: u64,
}

#[bombay::actor]
impl DynamicStep {
    const fn compute(&self, input: u64) -> u64 {
        input * self.factor
    }
}

enum EchoMsg {
    Ask(u64, CallReply<u64>),
}

struct WrappedRawActor {
    bonus: u64,
}

#[bombay::actor(sends = bombay::behavior::InterpreterRequests<bombay::Answer>)]
impl WrappedRawActor {
    fn receive(&mut self, msg: EchoMsg) -> BehaviorActed<Self> {
        match msg {
            EchoMsg::Ask(val, reply) => Ok(Actions::send(
                bombay::behavior::InterpreterRequests::one(reply.respond(val + self.bonus)),
            )),
        }
    }
}

struct Coordinator {
    ledgers: Entities<Ledger>,
    workers: ActorRef<MultiplierWorker>,
    quotas: KeyedPoolRef<QuotaShard, String>,
    supervisor: DynamicSupervisorRef<DynamicStep, String>,
    raw_endpoint: EndpointRef<WrappedRawActor>,
    stop: StopHandle,
}

#[bombay::actor]
impl Coordinator {
    fn ready(&self) -> u64 {
        let _ = &self.stop;
        1
    }

    fn handles(&self) -> CoordinatorHandles {
        CoordinatorHandles {
            ledgers: self.ledgers.clone(),
            workers: self.workers.clone(),
            quotas: self.quotas.clone(),
            supervisor: self.supervisor.clone(),
            raw_endpoint: self.raw_endpoint.clone(),
            stop: self.stop.clone(),
        }
    }
}

#[derive(Clone)]
struct CoordinatorHandles {
    ledgers: Entities<Ledger>,
    workers: ActorRef<MultiplierWorker>,
    quotas: KeyedPoolRef<QuotaShard, String>,
    supervisor: DynamicSupervisorRef<DynamicStep, String>,
    raw_endpoint: EndpointRef<WrappedRawActor>,
    stop: StopHandle,
}

#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn registrations_wire_entities_pools_dynamic_supervisor_and_flat_endpoint() {
    let mut app = App::begin()
        .store(InMemoryStore::new())
        .open()
        .await
        .expect("app starts cleanly");
    let ledgers = app.entity(Ledger).await.expect("app starts cleanly");
    let multiplier_worker = app
        .actor(MultiplierWorker::default().workers(2))
        .await
        .expect("app starts cleanly");
    let quota_shard = app
        .actor(QuotaShard::default().keyed_workers::<String>(2))
        .await
        .expect("app starts cleanly");
    let raw = app
        .actor((WrappedRawActor { bonus: 7 }).stop_on_shutdown())
        .await
        .expect("app starts cleanly");
    let supervisor = app
        .dynamic_supervisor::<DynamicStep, String>(DynamicSupervisorPolicy::standard())
        .await
        .expect("app starts cleanly");
    let coordinator = app
        .actor(Coordinator {
            ledgers: ledgers.clone(),
            workers: multiplier_worker.clone(),
            quotas: quota_shard.clone(),
            supervisor,
            raw_endpoint: calls::endpoint(&raw)
                .expect("single wrapped raw actor exposes flat EndpointRef"),
            stop: app.stop_handle(),
        })
        .await
        .expect("app starts cleanly");
    let app = app.ready().await.expect("app starts cleanly");

    assert_eq!(within(coordinator.ready()).await.expect("ready"), 1);
    let handles = within(coordinator.handles()).await.expect("handles");

    let scaled = within(handles.workers.scale(5)).await.expect("worker pool");
    assert_eq!(scaled, 10);

    let with_bonus = within(
        handles
            .raw_endpoint
            .call_method(|reply| EchoMsg::Ask(scaled, reply)),
    )
    .await
    .expect("flat EndpointRef call succeeds without wrapper types");
    assert_eq!(with_bonus, 17);

    let quota_count = within(handles.quotas.for_key("acct-1").record())
        .await
        .expect("keyed pool");
    assert_eq!(quota_count, 1);

    let started = within(
        handles
            .supervisor
            .start_ready("job-1".to_owned(), DynamicStep { factor: 3 }),
    )
    .await
    .expect("dynamic child starts ready");
    assert_eq!(
        within(started.actor.compute(with_bonus))
            .await
            .expect("dynamic child call"),
        51
    );

    // Replace dynamic child cleanly without killing supervisor (`bombay-behavior#140` regression check).
    let replaced = within(
        handles
            .supervisor
            .replace_ready("job-1".to_owned(), DynamicStep { factor: 4 }),
    )
    .await
    .expect("dynamic child replacement succeeds");
    assert_eq!(
        within(replaced.actor.compute(10))
            .await
            .expect("replaced child call"),
        40
    );
    assert!(matches!(
        within(handles.supervisor.query("job-1".to_owned()))
            .await
            .expect("query"),
        QueryReply::Known {
            status: DynamicStatus::Ready { .. },
            ..
        }
    ));
    let _stopped_key = within(handles.supervisor.stop("job-1".to_owned()))
        .await
        .expect("dynamic child stops cleanly");

    // Mutate and passivate/retire aggregate via cloneable `Entities<Ledger>` handle.
    let decision = within(handles.ledgers.get("acct-1").handle(Credit(40)))
        .await
        .expect("entity handle");
    assert_eq!(decision, Decision::Changed(LedgerTotal(40)));
    let _passivated = handles.ledgers.passivate(&"acct-1".to_owned());
    let _ = within(handles.ledgers.retire(&"acct-1".to_owned()))
        .await
        .expect("entity retires cleanly");
    assert_eq!(
        within(ledgers.get("acct-1").state())
            .await
            .expect("rehydrated state"),
        LedgerTotal(40)
    );

    handles.stop.stop();
    within(app.stopped()).await;
    drop(handles);
    let report = within(app.shutdown_with_report())
        .await
        .expect("clean reverse-order shutdown");
    assert_eq!(report.families().len(), 1);
}

struct FailingInitActor;

#[bombay::actor(error = &'static str)]
impl FailingInitActor {
    fn init(&mut self) -> BehaviorActed<Self> {
        Err("simulated D-INIT-1 failure after its handles were wired")
    }

    fn receive(&mut self, _msg: u8) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

#[tokio::test]
async fn defect_inversion_activation_failure_rolls_back_earlier_registrations() {
    let mut app = App::begin()
        .store(InMemoryStore::new())
        .open()
        .await
        .expect("the application opens");
    let ledgers = app
        .entity(Ledger)
        .await
        .expect("the earlier registrations start");
    let multiplier_worker = app
        .actor(MultiplierWorker::default().workers(2))
        .await
        .expect("the earlier registrations start");
    let outcome = app
        .actor({
            let _entities = ledgers.clone();
            let _workers = multiplier_worker.clone();
            FailingInitActor.stop_on_shutdown()
        })
        .await;

    let Err(StartupError::Actor { started, .. }) = outcome else {
        panic!("expected StartupError::Actor rollback, got {outcome:?}");
    };
    assert!(
        !started.actors().is_empty(),
        "earlier started worker pool must be retired during startup rollback"
    );
    assert_eq!(
        started.families().len(),
        1,
        "earlier aggregate family must be retired during startup rollback"
    );
}

#[derive(Clone, Default)]
struct RootStage;

#[bombay::actor]
impl RootStage {
    fn base(&self) -> u64 {
        1
    }
}

#[derive(Clone)]
struct Stage<const N: usize> {
    root: ActorRef<RootStage>,
    previous_sum: u64,
}

#[bombay::actor]
impl<const N: usize> Stage<N> {
    async fn total(&self) -> u64 {
        let base = self.root.base().await.unwrap_or(0);
        base + self.previous_sum + (N as u64)
    }
}

/// Regression proof that 28 registrations, each holding the handles of earlier ones, compile
/// without exponential `O(2^N)` type nesting (`2^28 = 268,435,456` nested closure nodes
/// previously hung `rustc`).
#[bombay::test]
async fn twenty_eight_chained_stages_compile_linearly_and_resolve_handles() {
    macro_rules! chain_stages {
        ($app:expr, $root:expr; 0 => 1, $($prev:literal => $curr:literal),+ $(,)?) => {{
            let stage = $app
                .actor(Stage::<1> {
                    root: $root.clone(),
                    previous_sum: 0,
                })
                .await
                .expect("28-stage application starts");
            $(
                let _previous: ActorRef<Stage<$prev>> = stage;
                let stage = $app
                    .actor(Stage::<$curr> {
                        root: $root.clone(),
                        previous_sum: $prev,
                    })
                    .await
                    .expect("28-stage application starts");
            )+
            stage
        }};
    }

    let mut app = App::begin()
        .open()
        .await
        .expect("28-stage application starts");
    let root = app
        .actor(RootStage)
        .await
        .expect("28-stage application starts");
    let final_stage: ActorRef<Stage<28>> = chain_stages!(
        app, root;
        0 => 1, 1 => 2, 2 => 3, 3 => 4, 4 => 5, 5 => 6, 6 => 7,
        7 => 8, 8 => 9, 9 => 10, 10 => 11, 11 => 12, 12 => 13, 13 => 14,
        14 => 15, 15 => 16, 16 => 17, 17 => 18, 18 => 19, 19 => 20, 20 => 21,
        21 => 22, 22 => 23, 23 => 24, 24 => 25, 25 => 26, 26 => 27, 27 => 28,
    );
    let running = app.ready().await.expect("28-stage application starts");
    let total = final_stage.total().await.expect("stage 28 answers");
    assert_eq!(total, 1 + 27 + 28);
    running
        .shutdown()
        .await
        .expect("28-stage application retires");
}
