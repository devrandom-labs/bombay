//! Adversarial Red-Team probes for `#1` (`ShutdownStanding` & rolling-deploy signal/HTTP
//! shutdown) and `#1070` cutline seams (`CustodianShutdownOnDrop`, `mnesis_claim`,
//! `ActorNodeKind::CircuitBreaker`).

#![cfg(unix)]

#[cfg(feature = "durable")]
#[macro_use]
#[path = "durable_whitebox/delegated_backend.rs"]
mod delegated_backend;

mod application_support;
#[cfg(feature = "remote")]
mod network_support;

use core::any::type_name;
use core::num::{NonZeroU32, NonZeroUsize};
use core::pin::pin;
use core::time::Duration;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};

use application_support::{answered, poll_once, within};
use bombay::behavior::{ActiveTurn, Behavior, BehaviorBase, InitializationTurn, MessageProtocol};
use bombay::prelude::*;
use bombay::supervisor::directory::{QueryReply, UnexpectedExit};
use bombay::{OsSignal, OsSignalListener, ShutdownBudget, ShutdownTrigger, SignalShutdown};
use tokio::sync::{Mutex, MutexGuard, Notify, Semaphore};

static SIGNAL_TURN: Mutex<()> = Mutex::const_new(());

struct SignalTurn {
    _guard: MutexGuard<'static, ()>,
    listener: OsSignalListener,
}

impl SignalTurn {
    async fn take() -> Self {
        Self {
            _guard: SIGNAL_TURN.lock().await,
            listener: OsSignalListener::bind().expect("process listens for OS signals"),
        }
    }
}

fn raise_signal(signal: i32) {
    // SAFETY: `raise` takes no pointer, and every caller holds `SignalTurn`,
    // whose bound `OsSignalListener` replaced the default signal disposition.
    let rc = unsafe { libc::raise(signal) };
    assert_eq!(rc, 0);
}

#[derive(Clone)]
struct FragileMember<const SLOT: u8 = 0> {
    value: u64,
}

#[bombay::actor]
impl<const SLOT: u8> FragileMember<SLOT> {
    const fn value(&self) -> u64 {
        self.value
    }

    fn explode(&mut self) -> u64 {
        panic!("fragile member {SLOT} panicked on demand");
    }
}

/// Supervised actor whose destructor panics during retirement (`StopOnShutdown` drop).
#[derive(Clone)]
struct RetirementDropBomb {
    armed: Arc<AtomicBool>,
}

impl Drop for RetirementDropBomb {
    fn drop(&mut self) {
        let was_armed = self.armed.swap(false, Ordering::AcqRel);
        assert!(
            !was_armed,
            "supervised actor panicked during retirement drop"
        );
    }
}

#[bombay::actor]
impl RetirementDropBomb {
    fn arm(&self) -> bool {
        self.armed.store(true, Ordering::Release);
        true
    }
}

/// Actor that blocks mid-turn until released, then panics or succeeds.
#[derive(Clone)]
struct GatedWorker {
    entered: Arc<Semaphore>,
    release: Arc<Notify>,
    panic_on_release: Arc<AtomicBool>,
}

#[bombay::actor]
impl GatedWorker {
    async fn hold_clean(&self) -> u64 {
        self.entered.add_permits(1);
        self.release.notified().await;
        7
    }

    async fn hold_then_maybe_panic(&self) -> u64 {
        self.entered.add_permits(1);
        self.release.notified().await;
        assert!(
            !self.panic_on_release.load(Ordering::Acquire),
            "worker panicked mid-turn during retirement drain"
        );
        9
    }

    fn explode_now(&self) -> u64 {
        panic!("worker panicked immediately");
    }
}

/// Raw behavior that panics during `init` when launched at runtime.
struct InitPanicBehavior;

impl BehaviorBase for InitPanicBehavior {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for InitPanicBehavior {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = bombay::behavior::User<MailAddr, Never>;
    type Sends = bombay::behavior::NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = bombay::behavior::NoBirths;

    fn init(&mut self, _turn: InitializationTurn) -> BehaviorActed<Self> {
        panic!("raw launched behavior panicked in init");
    }

    fn transition(&mut self, _turn: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {}
    }
}

/// Actor that refuses to yield its turn until `ShutdownBudget` has already abandoned it.
#[derive(Clone)]
struct HungOnShutdown {
    entered: Arc<Notify>,
    unblock: Arc<Notify>,
}

#[bombay::actor]
impl HungOnShutdown {
    async fn stall(&self) -> u64 {
        self.entered.notify_one();
        self.unblock.notified().await;
        1
    }
}

async fn recovered_group_app() -> RunningApp {
    let mut app = App::begin().open().await.expect("open");
    let group = app
        .supervisor(
            SupervisorGroup::one_for_one()
                .actor(FragileMember::<0> { value: 11 })
                .actor(FragileMember::<1> { value: 22 }),
        )
        .await
        .expect("group starts");
    let app = app.ready().await.expect("ready");
    let member = group.actor::<FragileMember<1>, _>();
    let crashed = within(member.explode()).await;
    assert!(matches!(crashed, Err(LocalCallError::Unanswered)));
    assert_eq!(answered(|| member.value()).await, 22);
    app
}

#[bombay::test(worker_threads = 2)]
async fn supervisor_group_recovered_panic_accepts_os_signal_but_fails_explicit_shutdown() {
    let mut turn = SignalTurn::take().await;

    // 1. Pre-bound `run_until_signal` succeeds on OS signal after SupervisorGroup recovery.
    {
        let app = recovered_group_app().await;
        let mut waiting = pin!(app.run_until_signal(&mut turn.listener));
        let polled = poll_once(&mut waiting).await;
        assert!(polled.is_pending());
        raise_signal(libc::SIGTERM);
        let trigger = within(waiting)
            .await
            .expect("recovered SupervisorGroup panic must succeed on OS signal");
        assert_eq!(trigger, ShutdownTrigger::Signal(OsSignal::Terminate));
    }

    // 2. `run_until_signal_with_report` reports `RecoveredSupervisionFailuresOnly`.
    {
        let app = recovered_group_app().await;
        let mut waiting = pin!(app.run_until_signal_with_report(&mut turn.listener));
        let polled = poll_once(&mut waiting).await;
        assert!(polled.is_pending());
        raise_signal(libc::SIGINT);
        let SignalShutdown { trigger, report } = within(waiting).await.expect("joins cleanly");
        assert_eq!(trigger, ShutdownTrigger::Signal(OsSignal::Interrupt));
        assert_eq!(
            report.standing(),
            ShutdownStanding::RecoveredSupervisionFailuresOnly
        );
        assert_eq!(report.actors().len(), 1);
        assert_eq!(
            report.actors()[0].standing(),
            ShutdownStanding::RecoveredSupervisionFailuresOnly
        );
    }

    // 3. `run_until_signal` on `ApplicationStopped` (internal stop) rejects recovered failures!
    let app = recovered_group_app().await;
    app.stop_handle().stop();
    let stopped_err = within(app.run_until_signal(&mut turn.listener))
        .await
        .expect_err("ApplicationStopped must reject RecoveredSupervisionFailuresOnly");
    let ShutdownError::Unclean { report } = stopped_err else {
        panic!("expected ShutdownError::Unclean, got {stopped_err:?}");
    };
    assert_eq!(
        report.standing(),
        ShutdownStanding::RecoveredSupervisionFailuresOnly
    );

    // 4. Explicit `app.shutdown()` still returns `Err(ShutdownError::Unclean)`.
    let explicit = within(recovered_group_app().await.shutdown())
        .await
        .expect_err("explicit shutdown accepts Clean only");
    let ShutdownError::Unclean { report } = explicit else {
        panic!("expected ShutdownError::Unclean, got {explicit:?}");
    };
    assert_eq!(
        report.standing(),
        ShutdownStanding::RecoveredSupervisionFailuresOnly
    );
}

#[bombay::test(worker_threads = 2)]
async fn unsupervised_panics_and_abandoned_budgets_fail_closed_even_when_os_signal_arrives() {
    let mut turn = SignalTurn::take().await;

    // 1. Unsupervised `InitializationPanicked` via `RunningApp::launch` + OS signal -> Unclean.
    let mut app = App::begin()
        .open()
        .await
        .expect("open")
        .ready()
        .await
        .expect("ready");
    let launch_res = app.launch(InitPanicBehavior.stop_on_shutdown()).await;
    assert!(
        launch_res.is_err(),
        "init panic refuses launch: {launch_res:?}"
    );
    // Test an unsupervised actor whose `Drop` panics during retirement (`retirement_panics` non-empty,
    // `additional_failures` empty) triggered by `SIGTERM` so `ShutdownTrigger::Signal(Terminate)`
    // wins 100% deterministically and fails closed with `ShutdownStanding::Unclean`!
    for check_report in [true, false] {
        let armed = Arc::new(AtomicBool::new(false));
        let mut app = App::begin().open().await.expect("open");
        let actor = app
            .actor(RetirementDropBomb {
                armed: Arc::clone(&armed),
            })
            .await
            .expect("actor starts");
        let app = app.ready().await.expect("ready");
        assert!(within(actor.arm()).await.expect("armed"));

        if check_report {
            let mut waiting = pin!(app.run_until_signal_with_report(&mut turn.listener));
            let polled = poll_once(&mut waiting).await;
            assert!(polled.is_pending());
            raise_signal(libc::SIGTERM);
            let outcome = within(waiting).await.expect("joins");
            assert_eq!(
                outcome.trigger,
                ShutdownTrigger::Signal(OsSignal::Terminate)
            );
            assert_eq!(outcome.report.standing(), ShutdownStanding::Unclean);
        } else {
            let mut waiting = pin!(app.run_until_signal(&mut turn.listener));
            let polled = poll_once(&mut waiting).await;
            assert!(polled.is_pending());
            raise_signal(libc::SIGTERM);
            let err = within(waiting)
                .await
                .expect_err("unsupervised retirement panic must fail closed even on OS signal");
            let ShutdownError::Unclean { report } = err else {
                panic!("expected Unclean, got {err:?}");
            };
            assert_eq!(report.standing(), ShutdownStanding::Unclean);
        }
    }

    // 2. `ShutdownBudget` timeout (`abandoned`) on OS signal -> Unclean.
    let entered = Arc::new(Notify::new());
    let unblock = Arc::new(Notify::new());
    let budget = ShutdownBudget::new(Duration::from_millis(60), Duration::from_millis(20))
        .expect("valid budget");
    let mut app = App::begin()
        .shutdown_budget(budget)
        .open()
        .await
        .expect("open");
    let hung = app
        .actor(HungOnShutdown {
            entered: Arc::clone(&entered),
            unblock: Arc::clone(&unblock),
        })
        .await
        .expect("actor starts");
    let app = app.ready().await.expect("ready");
    let stalled_call = tokio::spawn(async move { hung.stall().await });
    within(entered.notified()).await;
    raise_signal(libc::SIGTERM);
    let budget_err = within(app.run_until_signal(&mut turn.listener))
        .await
        .expect_err("abandoned actor at ShutdownBudget must fail closed on OS signal");
    let ShutdownError::Unclean { report } = budget_err else {
        panic!("expected Unclean on abandoned budget, got {budget_err:?}");
    };
    assert_eq!(report.standing(), ShutdownStanding::Unclean);
    assert_eq!(report.abandoned().len(), 1);
    unblock.notify_one();
    let _settled = within(stalled_call).await;

    // 3. `VirtualActorsSpec` family retiring `Unsettled` (resident panics in `Drop` during retirement)
    //    and `Abandoned` (resident stalls past `ShutdownBudget`) on OS signal -> Unclean!
    let mut app = App::begin().open().await.expect("open");
    let family = app
        .actor(VirtualActorsSpec::<VirtualRetirementDropBomb, String>::new(
            VirtualActorPolicy::standard(),
        ))
        .await
        .expect("virtual family starts");
    let app = app.ready().await.expect("ready");
    assert!(within(family.for_key("bad").arm()).await.expect("armed"));
    raise_signal(libc::SIGTERM);
    let family_err = within(app.run_until_signal(&mut turn.listener))
        .await
        .expect_err("Unsettled virtual-actor family retirement must fail closed on OS signal");
    let ShutdownError::Unclean { report } = family_err else {
        panic!("expected Unclean for Unsettled family, got {family_err:?}");
    };
    assert_eq!(report.standing(), ShutdownStanding::Unclean);
    assert_eq!(report.families().len(), 1);
    assert_eq!(report.families()[0].standing(), ShutdownStanding::Unclean);
}

#[derive(Default)]
struct VirtualRetirementDropBomb {
    armed: bool,
}

impl Drop for VirtualRetirementDropBomb {
    fn drop(&mut self) {
        assert!(
            !self.armed,
            "virtual actor resident panicked in Drop during family retirement"
        );
    }
}

#[bombay::actor]
impl VirtualRetirementDropBomb {
    fn arm(&mut self) -> bool {
        self.armed = true;
        true
    }
}

#[bombay::test]
async fn circuit_breaker_kind_is_accurate_in_open_and_running_supervision_trees() {
    let t1 = NonZeroU32::new(3).expect("positive");
    let t2 = NonZeroU32::new(7).expect("positive");
    let h1 = BreakerHosting::new(t1, Duration::from_millis(125)).expect("valid");
    let h2 = BreakerHosting::new(t2, Duration::from_secs(9)).expect("valid");

    let mut open_app = App::begin().open().await.expect("open");
    let reader = open_app.supervision_tree_reader();
    let _b1 = open_app.circuit_breaker(h1).await.expect("b1 starts");
    let _b2 = open_app.circuit_breaker(h2).await.expect("b2 starts");

    let open_snap = reader.read();
    assert_eq!(open_snap, open_app.supervision_tree());
    assert_eq!(open_snap.nodes.len(), 2);
    assert_eq!(
        open_snap.nodes[0].kind,
        ActorNodeKind::CircuitBreaker {
            threshold: 3,
            reset_after: Duration::from_millis(125),
        }
    );
    assert_eq!(open_snap.nodes[0].status, ActorNodeStatus::Running);
    assert_eq!(
        open_snap.nodes[1].kind,
        ActorNodeKind::CircuitBreaker {
            threshold: 7,
            reset_after: Duration::from_secs(9),
        }
    );
    assert_ne!(open_snap.nodes[0].address, open_snap.nodes[1].address);

    let running = open_app.ready().await.expect("ready");
    let running_snap = running.supervision_tree();
    assert_eq!(running_snap, reader.read());
    assert_eq!(running_snap.nodes, open_snap.nodes);
    within(running.shutdown()).await.expect("clean shutdown");

    // Also verify `InspectableActor::reported` keeps `ActorNodeStatus::Running` while a
    // `SupervisorGroup` that denied recovery is still draining a sibling member, transitioning
    // to `ActorNodeStatus::StoppedFailed` only once the supervisor root itself stops.
    let entered = Arc::new(Semaphore::new(0));
    let release = Arc::new(Notify::new());
    let mut app = App::begin().open().await.expect("open");
    let group = app
        .supervisor(
            SupervisorGroup::one_for_one()
                .restart_limit(core::num::NonZeroUsize::MIN, Duration::from_secs(60))
                .actor(GatedWorker {
                    entered: Arc::clone(&entered),
                    release: Arc::clone(&release),
                    panic_on_release: Arc::new(AtomicBool::new(false)),
                })
                .actor(FragileMember::<0> { value: 1 }),
        )
        .await
        .expect("group starts");
    let app = app.ready().await.expect("ready");
    let held = {
        let gated = group.actor::<GatedWorker, _>();
        tokio::spawn(async move { gated.hold_clean().await })
    };
    within(entered.acquire())
        .await
        .expect("sibling in turn")
        .forget();

    let fragile = group.actor::<FragileMember<0>, _>();
    // First panic uses up the 1 allowed restart; second panic triggers `RecoveryDenied` (`terminal_status = StoppedFailed`).
    assert!(within(fragile.explode()).await.is_err());
    assert_eq!(answered(|| fragile.value()).await, 1);
    assert!(within(fragile.explode()).await.is_err());
    within(async {
        loop {
            let tree = app.supervision_tree();
            if tree.nodes[0].failures == 2 {
                // Supervisor root is STILL running while `GatedWorker` finishes its turn!
                assert_eq!(tree.nodes[0].status, ActorNodeStatus::Running);
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    release.notify_one();
    assert_eq!(within(held).await.expect("join").expect("answered"), 7);
    within(app.stopped()).await;
    assert_eq!(
        app.supervision_tree().nodes[0].status,
        ActorNodeStatus::StoppedFailed
    );
    let end_report = within(app.shutdown_with_report()).await.expect("report");
    assert_eq!(end_report.standing(), ShutdownStanding::Unclean);
}

// ============================================================================
// RED-WITNESS DEFECT-INVERSION TRAPS ON `ShutdownStanding`
// ============================================================================

/// RED WITNESS 1A: A `.supervise()` actor panics inside `Drop` **during retirement**
/// (`StopOnShutdown` / `retirement_panics`) after an OS signal requests shutdown.
/// Supervision never restarted or contained this retirement-time panic, so it MUST
/// fail closed with `ShutdownStanding::Unclean` — NEVER `Ok(ShutdownTrigger::Signal(_))`!
#[bombay::test(worker_threads = 2)]
async fn red_witness_supervised_actor_drop_panic_during_signal_retirement_must_be_unclean() {
    let mut turn = SignalTurn::take().await;
    let armed = Arc::new(AtomicBool::new(false));
    let mut app = App::begin().open().await.expect("open");
    let actor = app
        .actor(
            RetirementDropBomb {
                armed: Arc::clone(&armed),
            }
            .supervise()
            .restart_limit(0, Duration::from_secs(60)),
        )
        .await
        .expect("supervised actor starts");
    let app = app.ready().await.expect("ready");
    assert!(within(actor.arm()).await.expect("armed"));

    let mut running = pin!(app.run_until_signal(&mut turn.listener));
    let polled = poll_once(&mut running).await;
    assert!(polled.is_pending());
    raise_signal(libc::SIGTERM);
    let outcome = within(running).await;
    let Err(ShutdownError::Unclean { report }) = outcome else {
        panic!(
            "RED_WITNESS: supervised actor panicked in Drop DURING retirement (`restarts == 0`), \
             yet `run_until_signal` returned {outcome:?} instead of `Err(ShutdownError::Unclean)`!"
        );
    };
    assert_eq!(report.standing(), ShutdownStanding::Unclean);
}

/// RED WITNESS 1B: Both a `.supervise().restart_limit(0, ...)` actor AND a `SupervisorGroup`
/// with `restart_limit(0, ...)` are mid-turn when an OS signal initiates retirement
/// (`FixedRoster::ShuttingDown`), and then panic during that draining turn without ever being
/// restarted (`restarts == 0`, budget `0`). Both MUST fail closed with `ShutdownStanding::Unclean`!
#[bombay::test(worker_threads = 2)]
async fn red_witness_supervised_actor_inflight_panic_during_signal_retirement_must_be_unclean() {
    let mut turn = SignalTurn::take().await;

    for use_group in [false, true] {
        let entered = Arc::new(Semaphore::new(0));
        let release = Arc::new(Notify::new());
        let panic_on_release = Arc::new(AtomicBool::new(true));
        let worker = GatedWorker {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            panic_on_release: Arc::clone(&panic_on_release),
        };

        let mut app = App::begin().open().await.expect("open");
        let reader = app.supervision_tree_reader();
        let actor = if use_group {
            let max = core::num::NonZeroUsize::new(1).expect("1");
            let group = app
                .supervisor(
                    SupervisorGroup::one_for_one()
                        .restart_limit(max, Duration::from_secs(60))
                        .actor(worker),
                )
                .await
                .expect("group starts");
            group.actor::<GatedWorker, _>()
        } else {
            app.actor(worker.supervise().restart_limit(0, Duration::from_secs(60)))
                .await
                .expect("supervised actor starts")
        };
        let app = app.ready().await.expect("ready");

        let inflight = tokio::spawn(async move { actor.hold_then_maybe_panic().await });
        within(entered.acquire()).await.expect("entered").forget();

        let outcome = {
            let mut running = pin!(app.run_until_signal(&mut turn.listener));
            let polled = poll_once(&mut running).await;
            assert!(polled.is_pending());
            raise_signal(libc::SIGTERM);

            let release_after_stop = async {
                while reader.read().stop_state != ApplicationStopState::StopRequested {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
                release.notify_one();
            };
            let (outcome, ()) = within(async { tokio::join!(running, release_after_stop) }).await;
            outcome
        };
        let call_res = within(inflight).await.expect("caller task joins");
        assert!(matches!(call_res, Err(LocalCallError::Unanswered)));

        let Err(ShutdownError::Unclean { report }) = outcome else {
            panic!(
                "RED_WITNESS (group={use_group}): supervised actor panicked mid-turn DURING \
                 signal shutdown drain (`restarts == 0`), yet `run_until_signal` returned {outcome:?}!"
            );
        };
        assert_eq!(report.standing(), ShutdownStanding::Unclean);
    }
}

/// RED WITNESS 2: Both a supervised 2-worker `Pool` (`.workers(2).restart_limit(0, ...)`) AND
/// a supervised 2-worker `KeyedPool` (`.keyed_workers::<u8>(2).restart_limit(0, ...)`) exhaust
/// their restart budget (`PoolFailureReaction::StopPool`) while a sibling worker is mid-turn,
/// and an OS signal races `ApplicationStopped` before the sibling finishes draining.
/// An exhausted, dying pool MUST NEVER be classified as `RecoveredSupervisionFailuresOnly`!
#[bombay::test(worker_threads = 2)]
async fn red_witness_exhausted_worker_pool_racing_os_signal_must_be_unclean() {
    let mut turn = SignalTurn::take().await;

    for use_keyed in [false, true] {
        let entered = Arc::new(Semaphore::new(0));
        let release = Arc::new(Notify::new());
        let panic_on_release = Arc::new(AtomicBool::new(false));
        let worker = GatedWorker {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            panic_on_release,
        };

        let mut app = App::begin().open().await.expect("open");
        let reader = app.supervision_tree_reader();
        let (hold_handle, crash_handle) = if use_keyed {
            let keyed = app
                .actor(
                    worker
                        .keyed_workers::<u8>(2)
                        .restart_limit(0, Duration::from_secs(60)),
                )
                .await
                .expect("keyed pool starts");
            (None, Some(keyed))
        } else {
            let pool = app
                .actor(worker.workers(2).restart_limit(0, Duration::from_secs(60)))
                .await
                .expect("pool starts");
            (Some(pool), None)
        };
        let app = app.ready().await.expect("ready");

        let held_worker = if let Some(pool) = &hold_handle {
            let pool = pool.clone();
            tokio::spawn(async move { pool.hold_clean().await })
        } else {
            let keyed = crash_handle.as_ref().expect("keyed").clone();
            tokio::spawn(async move { keyed.for_key(0_u8).hold_clean().await })
        };
        within(entered.acquire())
            .await
            .expect("worker 0 busy")
            .forget();

        if let Some(pool) = &hold_handle {
            let crashed = within(pool.explode_now()).await;
            assert!(crashed.is_err(), "worker 1 panicked: {crashed:?}");
        } else {
            let keyed = crash_handle.as_ref().expect("keyed");
            // Find a key routed to the other worker shard (doesn't queue behind held key 0).
            for candidate in 1_u8..64_u8 {
                if let Ok(res) = tokio::time::timeout(
                    Duration::from_millis(40),
                    keyed.for_key(candidate).explode_now(),
                )
                .await
                {
                    assert!(res.is_err(), "keyed worker panicked: {res:?}");
                    break;
                }
            }
        }

        within(async {
            loop {
                let snap = reader.read();
                let pool_node = snap
                    .nodes
                    .iter()
                    .find(|n| n.name == type_name::<GatedWorker>())
                    .expect("pool node present");
                if pool_node.failures == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;

        raise_signal(libc::SIGTERM);
        let releasing = async {
            while reader.read().stop_state != ApplicationStopState::StopRequested {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
            release.notify_one();
        };
        let (outcome, ()) =
            within(async { tokio::join!(app.run_until_signal(&mut turn.listener), releasing) })
                .await;
        assert_eq!(
            within(held_worker)
                .await
                .expect("join")
                .expect("clean worker 0"),
            7
        );

        let Err(ShutdownError::Unclean { report }) = outcome else {
            panic!(
                "RED_WITNESS (keyed={use_keyed}): supervised pool EXHAUSTED its restart budget \
                 (`StopPool`, `failures == 1`, `restarts == 0`), yet racing SIGTERM falsely \
                 classified it as `Ok({outcome:?})`!"
            );
        };
        assert_eq!(report.standing(), ShutdownStanding::Unclean);
    }
}

/// RED WITNESS 3: Explicitly `.unsupervised()` `Pool` (`workers(1).unsupervised()`) and
/// `KeyedPool` (`keyed_workers::<u8>(1).unsupervised()`) whose worker panicked (`restarts == 0`,
/// `retired_roles == 1`, 100% of workers permanently dead!) MUST fail closed with
/// `ShutdownStanding::Unclean` when an OS signal later stops the app!
#[bombay::test(worker_threads = 2)]
async fn red_witness_unsupervised_worker_pool_panic_on_signal_must_be_unclean() {
    let mut turn = SignalTurn::take().await;

    for use_keyed in [false, true] {
        let mut app = App::begin().open().await.expect("open");
        if use_keyed {
            let pool = app
                .actor(
                    FragileMember::<0> { value: 5 }
                        .keyed_workers::<u8>(1)
                        .unsupervised(),
                )
                .await
                .expect("unsupervised keyed pool starts");
            let app = app.ready().await.expect("ready");
            let crashed = within(pool.for_key(1_u8).explode()).await;
            assert!(
                crashed.is_err(),
                "unsupervised keyed worker panicked: {crashed:?}"
            );
            let dead_call = within(pool.for_key(1_u8).value()).await;
            assert!(
                dead_call.is_err(),
                "dead keyed pool cannot serve: {dead_call:?}"
            );

            raise_signal(libc::SIGTERM);
            let outcome = within(app.run_until_signal(&mut turn.listener)).await;
            let Err(ShutdownError::Unclean { report }) = outcome else {
                panic!(
                    "RED_WITNESS: 1-worker `.unsupervised()` KeyedPool panicked and permanently died \
                     (`restarts == 0`, `failures == 1`), yet SIGTERM returned {outcome:?}!"
                );
            };
            assert_eq!(report.standing(), ShutdownStanding::Unclean);
        } else {
            let pool = app
                .actor(FragileMember::<0> { value: 5 }.workers(1).unsupervised())
                .await
                .expect("unsupervised pool starts");
            let app = app.ready().await.expect("ready");
            let crashed = within(pool.explode()).await;
            assert!(
                crashed.is_err(),
                "unsupervised worker panicked: {crashed:?}"
            );
            let dead_call = within(pool.value()).await;
            assert!(dead_call.is_err(), "dead pool cannot serve: {dead_call:?}");

            raise_signal(libc::SIGTERM);
            let outcome = within(app.run_until_signal(&mut turn.listener)).await;
            let Err(ShutdownError::Unclean { report }) = outcome else {
                panic!(
                    "RED_WITNESS: 1-worker `.unsupervised()` Pool panicked and permanently died \
                     (`restarts == 0`, `failures == 1`), yet SIGTERM returned {outcome:?}!"
                );
            };
            assert_eq!(report.standing(), ShutdownStanding::Unclean);
        }
    }
}

/// RED WITNESS 4: A `DynamicSupervisor` (`DynamicSupervisorPolicy::standard()`, which sets
/// `UnexpectedExit::Retire` and does NOT restart crashed children) whose child panicked
/// unrecovered (`restarts == 0`, `failures == 1`) MUST fail closed with `ShutdownStanding::Unclean`!
#[bombay::test(worker_threads = 2)]
async fn red_witness_dynamic_supervisor_unrecovered_child_panic_on_signal_must_be_unclean() {
    let mut turn = SignalTurn::take().await;
    let mut app = App::begin().open().await.expect("open");
    let sup = app
        .dynamic_supervisor::<FragileMember<0>, String>(DynamicSupervisorPolicy::standard())
        .await
        .expect("dynamic supervisor starts");
    let app = app.ready().await.expect("ready");

    let started = within(sup.start_ready("worker-a".to_owned(), FragileMember::<0> { value: 9 }))
        .await
        .expect("dynamic child starts");
    let crashed = within(started.actor.explode()).await;
    assert!(matches!(crashed, Err(LocalCallError::Unanswered)));

    within(async {
        loop {
            let tree = app.supervision_tree();
            let dyn_node = tree
                .nodes
                .iter()
                .find(|n| n.kind == ActorNodeKind::DynamicSupervisor)
                .expect("dynamic supervisor node");
            if dyn_node.failures == 1 && dyn_node.active_children == 0 {
                assert_eq!(dyn_node.restarts, 0);
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;

    raise_signal(libc::SIGTERM);
    let outcome = within(app.run_until_signal(&mut turn.listener)).await;
    let Err(ShutdownError::Unclean { report }) = outcome else {
        panic!(
            "RED_WITNESS: DynamicSupervisor child panicked unrecovered (`restarts == 0`, \
             `failures == 1`), yet SIGTERM returned {outcome:?}!"
        );
    };
    assert_eq!(report.standing(), ShutdownStanding::Unclean);
}

// ============================================================================
// LOOP-2 COMPOUND RE-ATTACK: ONE RECOVERED RESTART MUST NOT LAUNDER A LATER FAILURE
// ============================================================================

/// How long the stop request is given to reach every root before a held turn is released.
const DRAIN_MARGIN: Duration = Duration::from_millis(50);
const RESTART_WINDOW: Duration = Duration::from_secs(60);
const ONE_RESTART: NonZeroU32 = NonZeroU32::MIN;
const THREE_RESTARTS: NonZeroU32 = NonZeroU32::new(3).expect("three is positive");

/// What a test keeps of every [`CompoundWorker`] it builds.
struct CompoundGate {
    entered: Arc<Semaphore>,
    release: Arc<Notify>,
    detonations: Arc<AtomicUsize>,
}

impl CompoundGate {
    fn new() -> Self {
        Self {
            entered: Arc::new(Semaphore::new(0)),
            release: Arc::new(Notify::new()),
            detonations: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn worker(&self) -> CompoundWorker {
        CompoundWorker {
            entered: Arc::clone(&self.entered),
            release: Arc::clone(&self.release),
            detonations: Arc::clone(&self.detonations),
            armed: false,
        }
    }

    /// Wait until one worker blocks inside a held turn.
    async fn worker_entered(&self) {
        within(self.entered.acquire())
            .await
            .expect("the gate stays open")
            .forget();
    }

    /// How many panics happened while the application retired.
    fn detonations(&self) -> usize {
        self.detonations.load(Ordering::Acquire)
    }
}

/// Panics on demand, holds a turn until released, and panics in `Drop` once armed. Only the
/// live instance that served `arm` is armed: the registered restart source never is.
#[derive(Clone)]
struct CompoundWorker {
    entered: Arc<Semaphore>,
    release: Arc<Notify>,
    detonations: Arc<AtomicUsize>,
    armed: bool,
}

impl Drop for CompoundWorker {
    fn drop(&mut self) {
        if self.armed {
            self.detonations.fetch_add(1, Ordering::AcqRel);
            panic!("compound worker panicked in Drop while it retired");
        }
    }
}

#[bombay::actor]
impl CompoundWorker {
    const fn alive(&self) -> u64 {
        5
    }

    fn explode(&self) -> u64 {
        panic!("compound worker panicked on demand");
    }

    fn arm(&mut self) -> bool {
        self.armed = true;
        true
    }

    async fn hold_clean(&self) -> u64 {
        self.entered.add_permits(1);
        self.release.notified().await;
        7
    }

    async fn hold_then_panic(&self) -> u64 {
        self.entered.add_permits(1);
        self.release.notified().await;
        self.detonations.fetch_add(1, Ordering::AcqRel);
        panic!("compound worker panicked mid-turn while the application drained");
    }
}

/// The supervised shapes one recovered restart is tried against.
#[derive(Clone, Copy, Debug)]
enum SupervisedShape {
    Actor,
    Group,
    FifoPool,
    KeyedPool,
}

/// One running application whose only root supervises [`CompoundWorker`].
struct CompoundApp {
    app: RunningApp,
    reader: SupervisionTreeReader,
    /// Calls reach a supervised worker: the keyed pool's by key `0`.
    worker: ActorRef<CompoundWorker>,
    keyed: Option<KeyedPoolRef<CompoundWorker, u8>>,
}

async fn compound_app(
    shape: SupervisedShape,
    gate: &CompoundGate,
    restarts: NonZeroU32,
) -> CompoundApp {
    let mut app = App::begin().open().await.expect("open");
    let reader = app.supervision_tree_reader();
    let (worker, keyed) = match shape {
        SupervisedShape::Actor => {
            let actor = app
                .actor(
                    gate.worker()
                        .supervise()
                        .restart_limit(restarts.get(), RESTART_WINDOW),
                )
                .await
                .expect("supervised actor starts");
            (actor, None)
        }
        SupervisedShape::Group => {
            let max_restarts = NonZeroUsize::try_from(restarts).expect("the limit fits");
            let group = app
                .supervisor(
                    SupervisorGroup::one_for_one()
                        .restart_limit(max_restarts, RESTART_WINDOW)
                        .actor(gate.worker()),
                )
                .await
                .expect("group starts");
            (group.actor::<CompoundWorker, _>(), None)
        }
        SupervisedShape::FifoPool => {
            let pool = app
                .actor(
                    gate.worker()
                        .workers(2)
                        .restart_limit(restarts.get(), RESTART_WINDOW),
                )
                .await
                .expect("pool starts");
            (pool, None)
        }
        SupervisedShape::KeyedPool => {
            let keyed = app
                .actor(
                    gate.worker()
                        .keyed_workers::<u8>(2)
                        .restart_limit(restarts.get(), RESTART_WINDOW),
                )
                .await
                .expect("keyed pool starts");
            (keyed.for_key(0_u8), Some(keyed))
        }
    };
    let app = app.ready().await.expect("ready");
    CompoundApp {
        app,
        reader,
        worker,
        keyed,
    }
}

/// The one root that supervises workers: a pool also registers the settler of its outcomes.
fn supervising_root(tree: &SupervisionTreeSnapshot) -> &ActorNodeSnapshot {
    let mut supervising = tree
        .nodes
        .iter()
        .filter(|node| node.kind != ActorNodeKind::OutcomeSettler);
    let root = supervising
        .next()
        .expect("the application has a supervising root");
    assert!(
        supervising.next().is_none(),
        "the application has one supervising root"
    );
    root
}

/// Wait until the application's supervising root reports what `reached` asks for.
async fn until_supervising_root(
    reader: &SupervisionTreeReader,
    reached: impl Fn(&ActorNodeSnapshot) -> bool,
) {
    within(async {
        while !reached(supervising_root(&reader.read())) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
}

/// Crash one worker and wait until its replacement is counted and answers.
async fn recover_one_crash(reader: &SupervisionTreeReader, worker: &ActorRef<CompoundWorker>) {
    let crashed = within(worker.explode()).await;
    assert!(crashed.is_err(), "the crashed worker answers nothing");
    assert_eq!(answered(|| worker.alive()).await, 5);
    until_supervising_root(reader, |root| root.restarts == 1).await;
}

/// A key the keyed pool routes to a worker other than the one holding key `0`'s turn.
async fn key_off_the_held_worker(keyed: &KeyedPoolRef<CompoundWorker, u8>) -> u8 {
    for candidate in 1_u8..=u8::MAX {
        let probe =
            tokio::time::timeout(Duration::from_millis(40), keyed.for_key(candidate).alive()).await;
        if matches!(probe, Ok(Ok(5))) {
            return candidate;
        }
    }
    panic!("two keyed workers leave a key off the held one");
}

/// Raise `SIGTERM` at a running application and return what its retirement reported.
async fn retired_by_sigterm(
    turn: &mut SignalTurn,
    app: RunningApp,
) -> SignalShutdown<ShutdownReport> {
    let mut running = pin!(app.run_until_signal_with_report(&mut turn.listener));
    let polled = poll_once(&mut running).await;
    assert!(polled.is_pending());
    raise_signal(libc::SIGTERM);
    let ended = within(running).await.expect("the application joins");
    assert_eq!(ended.trigger, ShutdownTrigger::Signal(OsSignal::Terminate));
    ended
}

/// Raise `SIGTERM`, then release the held turn once the stop request reached every root.
async fn retired_by_sigterm_releasing_mid_drain(
    turn: &mut SignalTurn,
    app: RunningApp,
    reader: &SupervisionTreeReader,
    gate: &CompoundGate,
) -> SignalShutdown<ShutdownReport> {
    let mut running = pin!(app.run_until_signal_with_report(&mut turn.listener));
    let polled = poll_once(&mut running).await;
    assert!(polled.is_pending());
    raise_signal(libc::SIGTERM);
    let release_mid_drain = async {
        while reader.read().stop_state != ApplicationStopState::StopRequested {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        tokio::time::sleep(DRAIN_MARGIN).await;
        gate.release.notify_one();
    };
    let (ended, ()) = within(async { tokio::join!(running, release_mid_drain) }).await;
    let ended = ended.expect("the application joins");
    assert_eq!(ended.trigger, ShutdownTrigger::Signal(OsSignal::Terminate));
    ended
}

/// LOOP-2 control: one crash its supervisor replaced, followed by nothing worse than a turn
/// that finishes while `SIGTERM` drains the application, is still a recovered failure in
/// every supervised shape. The compound cases below differ from it by one later failure.
#[bombay::test(worker_threads = 2)]
async fn loop2_one_recovered_restart_and_a_drained_turn_retire_recovered_on_signal() {
    let mut turn = SignalTurn::take().await;

    for shape in [
        SupervisedShape::Actor,
        SupervisedShape::Group,
        SupervisedShape::FifoPool,
        SupervisedShape::KeyedPool,
    ] {
        let gate = CompoundGate::new();
        let CompoundApp {
            app,
            reader,
            worker,
            ..
        } = compound_app(shape, &gate, THREE_RESTARTS).await;
        recover_one_crash(&reader, &worker).await;

        let held = {
            let worker = worker.clone();
            tokio::spawn(async move { worker.hold_clean().await })
        };
        gate.worker_entered().await;

        let ended = retired_by_sigterm_releasing_mid_drain(&mut turn, app, &reader, &gate).await;
        assert_eq!(
            within(held)
                .await
                .expect("the caller joins")
                .expect("the held turn drains"),
            7
        );
        assert_eq!(gate.detonations(), 0);
        assert_eq!(
            ended.report.standing(),
            ShutdownStanding::RecoveredSupervisionFailuresOnly,
            "{shape:?}: the only failure was restarted and nothing failed after it"
        );
    }
}

/// LOOP-2 (a): the first worker panics and IS restarted (`restarts == 1`), then its
/// replacement panics in `Drop` while `SIGTERM` retires it. No supervisor restarted or
/// stopped that second failure, so the one recovered restart must not contain it.
#[bombay::test(worker_threads = 2)]
async fn red_witness_loop2_restart_then_drop_panic_during_signal_retirement_must_be_unclean() {
    let mut turn = SignalTurn::take().await;

    for shape in [
        SupervisedShape::Actor,
        SupervisedShape::Group,
        SupervisedShape::FifoPool,
        SupervisedShape::KeyedPool,
    ] {
        let gate = CompoundGate::new();
        let CompoundApp {
            app,
            reader,
            worker,
            ..
        } = compound_app(shape, &gate, THREE_RESTARTS).await;
        recover_one_crash(&reader, &worker).await;
        assert!(within(worker.arm()).await.expect("a live worker is armed"));

        let ended = retired_by_sigterm(&mut turn, app).await;
        assert_eq!(
            gate.detonations(),
            1,
            "{shape:?}: the armed worker panicked in Drop while it retired"
        );
        assert_eq!(
            ended.report.standing(),
            ShutdownStanding::Unclean,
            "LOOP2_RED_WITNESS ({shape:?}): one worker was restarted (`restarts == 1`), then a \
             worker panicked in Drop DURING SIGTERM retirement, unrestarted and uncontained"
        );
    }
}

/// LOOP-2 (b): the first worker panics and IS restarted (`restarts == 1`), then a worker
/// panics mid-turn while `SIGTERM` drains the application. A budget of one restart is
/// already spent by then; a budget of three still has two left, which shutdown never uses.
#[bombay::test(worker_threads = 2)]
async fn red_witness_loop2_restart_then_inflight_panic_during_signal_drain_must_be_unclean() {
    let mut turn = SignalTurn::take().await;

    for shape in [
        SupervisedShape::Actor,
        SupervisedShape::Group,
        SupervisedShape::FifoPool,
        SupervisedShape::KeyedPool,
    ] {
        for budget in [ONE_RESTART, THREE_RESTARTS] {
            let gate = CompoundGate::new();
            let CompoundApp {
                app,
                reader,
                worker,
                ..
            } = compound_app(shape, &gate, budget).await;
            recover_one_crash(&reader, &worker).await;

            let doomed = {
                let worker = worker.clone();
                tokio::spawn(async move { worker.hold_then_panic().await })
            };
            gate.worker_entered().await;

            let ended =
                retired_by_sigterm_releasing_mid_drain(&mut turn, app, &reader, &gate).await;
            let unanswered = within(doomed).await.expect("the caller joins");
            assert!(
                unanswered.is_err(),
                "the panicked turn answers nothing: {unanswered:?}"
            );
            assert_eq!(
                gate.detonations(),
                1,
                "{shape:?}/{budget}: the held turn panicked while the application drained"
            );
            assert_eq!(
                ended.report.standing(),
                ShutdownStanding::Unclean,
                "LOOP2_RED_WITNESS ({shape:?}, budget {budget}): one worker was restarted \
                 (`restarts == 1`), then a worker panicked mid-turn DURING the SIGTERM drain"
            );
        }
    }
}

/// LOOP-2 (c): a pool allowed one restart recovers its first crash (`restarts == 1`), its
/// second crash spends the budget (`retired_roles == 1`, `StopPool`) while a sibling worker
/// is still in its turn, and `SIGTERM` arrives before that sibling drains.
#[bombay::test(worker_threads = 2)]
async fn red_witness_loop2_pool_restart_then_spent_budget_racing_signal_must_be_unclean() {
    let mut turn = SignalTurn::take().await;

    for shape in [SupervisedShape::FifoPool, SupervisedShape::KeyedPool] {
        let gate = CompoundGate::new();
        let CompoundApp {
            app,
            reader,
            worker,
            keyed,
        } = compound_app(shape, &gate, ONE_RESTART).await;
        recover_one_crash(&reader, &worker).await;
        assert_eq!(supervising_root(&reader.read()).failures, 0);

        let held = {
            let worker = worker.clone();
            tokio::spawn(async move { worker.hold_clean().await })
        };
        gate.worker_entered().await;

        let spent = match &keyed {
            Some(keyed) => keyed.for_key(key_off_the_held_worker(keyed).await),
            None => worker.clone(),
        };
        let crashed = within(spent.explode()).await;
        assert!(crashed.is_err(), "the second crash answers nothing");
        until_supervising_root(&reader, |root| root.failures == 1).await;
        assert_eq!(supervising_root(&reader.read()).restarts, 1);

        let ended = retired_by_sigterm_releasing_mid_drain(&mut turn, app, &reader, &gate).await;
        assert_eq!(
            within(held)
                .await
                .expect("the caller joins")
                .expect("the sibling drains its turn"),
            7
        );
        assert_eq!(
            ended.report.standing(),
            ShutdownStanding::Unclean,
            "LOOP2_RED_WITNESS ({shape:?}): the pool recovered once (`restarts == 1`), then \
             spent its budget (`retired_roles == 1`) while a sibling drained and SIGTERM raced"
        );
    }
}

fn keep_empty() -> DynamicSupervisorPolicy {
    DynamicSupervisorPolicy::standard().unexpected_exit(UnexpectedExit::KeepEmpty)
}

/// LOOP-2 (d), recovery: child `"k1"` panics under `KeepEmpty` and `replace_ready` puts a
/// ready replacement under the same key (`restarts == 1`). Every failure was recovered, so a
/// signal retires the application with `RecoveredSupervisionFailuresOnly` and no error.
#[bombay::test(worker_threads = 2)]
async fn loop2_dynamic_supervisor_that_replaced_its_crashed_child_recovers_on_signal() {
    let mut turn = SignalTurn::take().await;

    for judged_by_report in [true, false] {
        let mut app = App::begin().open().await.expect("open");
        let reader = app.supervision_tree_reader();
        let sup = app
            .dynamic_supervisor::<FragileMember<0>, String>(keep_empty())
            .await
            .expect("dynamic supervisor starts");
        let app = app.ready().await.expect("ready");

        let first = within(sup.start_ready("k1".to_owned(), FragileMember::<0> { value: 9 }))
            .await
            .expect("k1 starts");
        let crashed = within(first.actor.explode()).await;
        assert!(matches!(crashed, Err(LocalCallError::Unanswered)));
        until_supervising_root(&reader, |root| root.failures == 1).await;
        assert_eq!(supervising_root(&reader.read()).restarts, 0);

        let replaced = within(sup.replace_ready("k1".to_owned(), FragileMember::<0> { value: 10 }))
            .await
            .expect("k1 is replaced");
        assert_eq!(
            within(replaced.actor.value())
                .await
                .expect("the replacement answers"),
            10
        );
        until_supervising_root(&reader, |root| root.restarts == 1).await;
        assert_eq!(supervising_root(&reader.read()).failures, 1);

        if judged_by_report {
            let ended = retired_by_sigterm(&mut turn, app).await;
            assert_eq!(
                ended.report.standing(),
                ShutdownStanding::RecoveredSupervisionFailuresOnly
            );
            assert_eq!(
                ended.report.actors()[0].standing(),
                ShutdownStanding::RecoveredSupervisionFailuresOnly
            );
        } else {
            let mut running = pin!(app.run_until_signal(&mut turn.listener));
            let polled = poll_once(&mut running).await;
            assert!(polled.is_pending());
            raise_signal(libc::SIGTERM);
            let trigger = within(running)
                .await
                .expect("a replaced child is no error on a signal");
            assert_eq!(trigger, ShutdownTrigger::Signal(OsSignal::Terminate));
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum HotReplacementOrder {
    ReplaceHealthyFirst,
    CrashOtherFirst,
}

/// LOOP-2 (d), compound case 1: healthy `"k1"` is hot-replaced (`restarts == 1`, no failure)
/// while `"k2"` panics and nothing replaces `"k2"` before `SIGTERM` — in both orders
/// (`ReplaceHealthyFirst` and `CrashOtherFirst`). Replacing `"k1"` must never clear `"k2"`'s
/// unrecovered entry or launder its crash.
#[bombay::test(worker_threads = 2)]
async fn red_witness_loop2_dynamic_hot_replacement_must_not_launder_an_unreplaced_crash() {
    let mut turn = SignalTurn::take().await;

    for exit in [UnexpectedExit::KeepEmpty, UnexpectedExit::Retire] {
        for order in [
            HotReplacementOrder::ReplaceHealthyFirst,
            HotReplacementOrder::CrashOtherFirst,
        ] {
            let mut app = App::begin().open().await.expect("open");
            let reader = app.supervision_tree_reader();
            let sup = app
                .dynamic_supervisor::<FragileMember<0>, String>(
                    DynamicSupervisorPolicy::standard().unexpected_exit(exit),
                )
                .await
                .expect("dynamic supervisor starts");
            let app = app.ready().await.expect("ready");

            let _first = within(sup.start_ready("k1".to_owned(), FragileMember::<0> { value: 1 }))
                .await
                .expect("k1 starts");
            let second = within(sup.start_ready("k2".to_owned(), FragileMember::<0> { value: 2 }))
                .await
                .expect("k2 starts");

            match order {
                HotReplacementOrder::ReplaceHealthyFirst => {
                    let hot = within(
                        sup.replace_ready("k1".to_owned(), FragileMember::<0> { value: 11 }),
                    )
                    .await
                    .expect("healthy k1 is replaced");
                    assert_eq!(
                        within(hot.actor.value())
                            .await
                            .expect("the replacement answers"),
                        11
                    );
                    until_supervising_root(&reader, |root| root.restarts == 1).await;
                    assert_eq!(supervising_root(&reader.read()).failures, 0);

                    let crashed = within(second.actor.explode()).await;
                    assert!(matches!(crashed, Err(LocalCallError::Unanswered)));
                    until_supervising_root(&reader, |root| root.failures == 1).await;
                }
                HotReplacementOrder::CrashOtherFirst => {
                    let crashed = within(second.actor.explode()).await;
                    assert!(matches!(crashed, Err(LocalCallError::Unanswered)));
                    until_supervising_root(&reader, |root| root.failures == 1).await;

                    let hot = within(
                        sup.replace_ready("k1".to_owned(), FragileMember::<0> { value: 11 }),
                    )
                    .await
                    .expect("healthy k1 is replaced");
                    assert_eq!(
                        within(hot.actor.value())
                            .await
                            .expect("the replacement answers"),
                        11
                    );
                    until_supervising_root(&reader, |root| root.restarts == 1).await;
                }
            }
            assert_eq!(supervising_root(&reader.read()).restarts, 1);

            let ended = retired_by_sigterm(&mut turn, app).await;
            assert_eq!(
                ended.report.standing(),
                ShutdownStanding::Unclean,
                "LOOP2_RED_WITNESS ({exit:?}, {order:?}): healthy `k1` was hot-replaced \
                 (`restarts == 1`) while `k2` panicked unreplaced before SIGTERM"
            );
        }
    }
}

/// LOOP-2 (d), compound case 2: `"k1"` panics and recovers (`restarts == 1`), `"k2"` panics
/// under `KeepEmpty` and is explicitly stopped with no replacement before `SIGTERM`.
/// Releasing the emptied key recovers nothing.
#[bombay::test(worker_threads = 2)]
async fn red_witness_loop2_dynamic_stopping_a_crashed_key_must_not_launder_its_failure() {
    let mut turn = SignalTurn::take().await;
    let mut app = App::begin().open().await.expect("open");
    let reader = app.supervision_tree_reader();
    let sup = app
        .dynamic_supervisor::<FragileMember<0>, String>(keep_empty())
        .await
        .expect("dynamic supervisor starts");
    let app = app.ready().await.expect("ready");

    let first = within(sup.start_ready("k1".to_owned(), FragileMember::<0> { value: 1 }))
        .await
        .expect("k1 starts");
    let second = within(sup.start_ready("k2".to_owned(), FragileMember::<0> { value: 2 }))
        .await
        .expect("k2 starts");

    let crashed = within(first.actor.explode()).await;
    assert!(matches!(crashed, Err(LocalCallError::Unanswered)));
    until_supervising_root(&reader, |root| root.failures == 1).await;
    let _recovered = within(sup.replace_ready("k1".to_owned(), FragileMember::<0> { value: 11 }))
        .await
        .expect("k1 is replaced");
    until_supervising_root(&reader, |root| root.restarts == 1).await;

    let crashed = within(second.actor.explode()).await;
    assert!(matches!(crashed, Err(LocalCallError::Unanswered)));
    until_supervising_root(&reader, |root| root.failures == 2).await;
    assert_eq!(
        within(sup.stop("k2".to_owned()))
            .await
            .expect("the emptied key stops"),
        "k2"
    );
    within(async {
        while !matches!(
            sup.query("k2".to_owned()).await,
            Ok(QueryReply::Unknown { .. })
        ) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    assert_eq!(supervising_root(&reader.read()).restarts, 1);

    let ended = retired_by_sigterm(&mut turn, app).await;
    assert_eq!(
        ended.report.standing(),
        ShutdownStanding::Unclean,
        "LOOP2_RED_WITNESS: `k1` recovered (`restarts == 1`), then `k2` panicked under \
         `KeepEmpty` and was stopped without a replacement before SIGTERM"
    );
}

/// How a dynamic child fails while `SIGTERM` retires its supervisor.
#[derive(Clone, Copy, Debug)]
enum RetirementFailure {
    DropPanic,
    InflightPanic,
}

/// LOOP-2 (d), compound case 3: `1` panics and recovers (`restarts == 1`), then its ready
/// replacement fails while `SIGTERM` retires the supervisor: in `Drop`, or mid-turn while the
/// supervisor drains. A supervisor that is shutting down publishes no lifecycle for that
/// stop, and nothing can replace the child any more.
#[bombay::test(worker_threads = 2)]
async fn red_witness_loop2_dynamic_restart_then_child_failure_while_signal_retires_must_be_unclean()
{
    let mut turn = SignalTurn::take().await;

    for failure in [
        RetirementFailure::DropPanic,
        RetirementFailure::InflightPanic,
    ] {
        let gate = CompoundGate::new();
        let mut app = App::begin().open().await.expect("open");
        let reader = app.supervision_tree_reader();
        let sup = app
            .dynamic_supervisor::<CompoundWorker, u8>(keep_empty())
            .await
            .expect("dynamic supervisor starts");
        let app = app.ready().await.expect("ready");

        let first = within(sup.start_ready(1, gate.worker()))
            .await
            .expect("the child starts");
        let crashed = within(first.actor.explode()).await;
        assert!(matches!(crashed, Err(LocalCallError::Unanswered)));
        until_supervising_root(&reader, |root| root.failures == 1).await;
        let replaced = within(sup.replace_ready(1, gate.worker()))
            .await
            .expect("the child is replaced");
        assert_eq!(
            within(replaced.actor.alive())
                .await
                .expect("the replacement answers"),
            5
        );
        until_supervising_root(&reader, |root| root.restarts == 1).await;

        let ended = match failure {
            RetirementFailure::DropPanic => {
                assert!(
                    within(replaced.actor.arm())
                        .await
                        .expect("the replacement is armed")
                );
                retired_by_sigterm(&mut turn, app).await
            }
            RetirementFailure::InflightPanic => {
                let doomed = {
                    let child = replaced.actor.clone();
                    tokio::spawn(async move { child.hold_then_panic().await })
                };
                gate.worker_entered().await;
                let ended =
                    retired_by_sigterm_releasing_mid_drain(&mut turn, app, &reader, &gate).await;
                let unanswered = within(doomed).await.expect("the caller joins");
                assert!(
                    unanswered.is_err(),
                    "the panicked turn answers nothing: {unanswered:?}"
                );
                ended
            }
        };
        assert_eq!(
            gate.detonations(),
            1,
            "{failure:?}: the replacement failed while the supervisor retired"
        );
        assert_eq!(
            ended.report.standing(),
            ShutdownStanding::Unclean,
            "LOOP2_RED_WITNESS ({failure:?}): a dynamic child recovered (`restarts == 1`), then \
             its replacement failed while SIGTERM retired the supervisor"
        );
    }
}

struct MidRecoveryCloneActor {
    hold: Arc<AtomicBool>,
    entered: Arc<Barrier>,
    release: Arc<Barrier>,
}

impl Clone for MidRecoveryCloneActor {
    fn clone(&self) -> Self {
        if self.hold.swap(false, Ordering::AcqRel) {
            self.entered.wait();
            self.release.wait();
        }
        Self {
            hold: Arc::clone(&self.hold),
            entered: Arc::clone(&self.entered),
            release: Arc::clone(&self.release),
        }
    }
}

#[bombay::actor]
impl MidRecoveryCloneActor {
    const fn ping(&self) -> u64 {
        42
    }

    fn crash_now(&mut self) -> u64 {
        panic!("mid-recovery actor crashed");
    }
}

/// If a `.supervise()` actor recovers once (`restarts == 1`), then crashes a second time and
/// `SIGTERM` arrives while `Restart::prepare_next` is still preparing its replacement
/// (`role.admits() == false`), `StopOnShutdown` stops the supervisor before the replacement
/// ever becomes ready. The second crash was never recovered and MUST stand `Unclean`.
#[bombay::test(worker_threads = 4)]
async fn red_witness_loop2_supervised_restart_interrupted_mid_prepare_by_sigterm_must_be_unclean() {
    let mut turn = SignalTurn::take().await;
    let hold_on_clone = Arc::new(AtomicBool::new(false));
    let entered_clone = Arc::new(Barrier::new(2));
    let release_clone = Arc::new(Barrier::new(2));

    let mut app = App::begin().open().await.expect("open");
    let reader = app.supervision_tree_reader();
    let actor = app
        .actor(
            MidRecoveryCloneActor {
                hold: Arc::clone(&hold_on_clone),
                entered: Arc::clone(&entered_clone),
                release: Arc::clone(&release_clone),
            }
            .supervise(),
        )
        .await
        .expect("register supervised actor");
    let app = app.ready().await.expect("ready");

    assert!(actor.crash_now().await.is_err());
    assert_eq!(answered(|| actor.ping()).await, 42);
    until_supervising_root(&reader, |root| root.restarts == 1).await;

    hold_on_clone.store(true, Ordering::Release);
    let entered_for_signal = Arc::clone(&entered_clone);
    let entered_wait = tokio::task::spawn_blocking(move || {
        entered_for_signal.wait();
    });

    let mut running = pin!(app.run_until_signal_with_report(&mut turn.listener));
    let polled = poll_once(&mut running).await;
    assert!(polled.is_pending());

    let actor_for_crash = actor.clone();
    let crasher = tokio::spawn(async move { actor_for_crash.crash_now().await });

    let release_after_stop = async {
        entered_wait.await.expect("entered clone barrier");
        raise_signal(libc::SIGTERM);
        while reader.read().stop_state != ApplicationStopState::StopRequested {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        tokio::time::sleep(DRAIN_MARGIN).await;
        let release_for_signal = Arc::clone(&release_clone);
        tokio::task::spawn_blocking(move || {
            release_for_signal.wait();
        })
        .await
        .expect("release clone barrier");
    };
    let (ended, ()) = within(async { tokio::join!(running, release_after_stop) }).await;
    let ended = ended.expect("the application joins");
    assert!(within(crasher).await.expect("crasher finishes").is_err());
    assert_eq!(ended.trigger, ShutdownTrigger::Signal(OsSignal::Terminate));
    assert_eq!(
        ended.report.standing(),
        ShutdownStanding::Unclean,
        "mid-prepare SIGTERM retired the supervisor before replacement became ready"
    );
}

#[derive(Clone, Copy)]
enum AfterFailedReplace {
    LeaveUnreplaced,
    RecoverWithHealthy,
}
#[derive(Clone, Copy)]
enum RawDynamicInit {
    PanicOnInit,
    ReadyThenNormalStop,
    ReadyThenPanic,
}

struct RawDynamicChild(RawDynamicInit);

impl BehaviorBase for RawDynamicChild {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for RawDynamicChild {
    type Protocol = MessageProtocol<MailAddr, ()>;
    type Event = bombay::behavior::User<MailAddr, ()>;
    type Sends = bombay::behavior::NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = bombay::behavior::NoBirths;

    fn init(&mut self, _: InitializationTurn) -> bombay::behavior::BehaviorActed<Self> {
        match self.0 {
            RawDynamicInit::PanicOnInit => panic!("raw dynamic child panicked in init"),
            RawDynamicInit::ReadyThenNormalStop | RawDynamicInit::ReadyThenPanic => {
                Ok(bombay::behavior::Actions::cont())
            }
        }
    }

    fn transition(
        &mut self,
        _: ActiveTurn,
        _: Self::Event,
    ) -> bombay::behavior::BehaviorActed<Self> {
        match self.0 {
            RawDynamicInit::ReadyThenPanic => panic!("raw dynamic child panicked in turn"),
            RawDynamicInit::PanicOnInit | RawDynamicInit::ReadyThenNormalStop => {
                Ok(bombay::behavior::Actions::stop())
            }
        }
    }
}

/// R3 Council B-2 & B-3 witness:
/// 1. `StartOutcomeRejected` (child panics in `Behavior::init` on `start_ready`) MUST stand
///    `Unclean` on `SIGTERM`.
/// 2. `ReplacementFailed` (healthy child hot-replaced with an `init`-panicking child) MUST stand
///    `Unclean` on `SIGTERM`, unless a subsequent healthy replacement succeeds.
/// 3. A raw behavior child exiting cleanly (`Ok(Actions::stop())` -> `Ok(Exit::Normal)`) MUST NOT
///    poison `ShutdownStanding::RecoveredSupervisionFailuresOnly` of a recovered sibling crash.
#[bombay::test(worker_threads = 2)]
async fn r3_witness_dynamic_supervisor_init_panics_and_normal_exits_preserve_exact_standing() {
    let mut turn = SignalTurn::take().await;

    // 1. `StartOutcomeRejected` on `start_ready` -> `Unclean` on SIGTERM.
    {
        let mut app = App::begin().open().await.expect("open");
        let sup = app
            .dynamic_supervisor::<StopOnShutdown<RawDynamicChild>, u8>(
                DynamicSupervisorPolicy::standard(),
            )
            .await
            .expect("dynamic supervisor starts");
        let app = app.ready().await.expect("ready");
        assert!(
            within(sup.start_ready(
                1,
                StopOnShutdown::new(RawDynamicChild(RawDynamicInit::PanicOnInit))
            ))
            .await
            .is_err()
        );
        let ended = retired_by_sigterm(&mut turn, app).await;
        assert_eq!(ended.report.standing(), ShutdownStanding::Unclean);
    }

    // 2. `ReplacementFailed` on `replace_ready` -> `Unclean` when unreplaced, and
    //    `RecoveredSupervisionFailuresOnly` once a healthy replacement succeeds.
    for follow_up in [
        AfterFailedReplace::LeaveUnreplaced,
        AfterFailedReplace::RecoverWithHealthy,
    ] {
        let mut app = App::begin().open().await.expect("open");
        let sup = app
            .dynamic_supervisor::<StopOnShutdown<RawDynamicChild>, u8>(
                DynamicSupervisorPolicy::standard().unexpected_exit(UnexpectedExit::KeepEmpty),
            )
            .await
            .expect("dynamic supervisor starts");
        let app = app.ready().await.expect("ready");
        let _initial = within(sup.start_ready(
            1,
            StopOnShutdown::new(RawDynamicChild(RawDynamicInit::ReadyThenNormalStop)),
        ))
        .await
        .expect("healthy initial child starts");
        assert!(
            within(sup.replace_ready(
                1,
                StopOnShutdown::new(RawDynamicChild(RawDynamicInit::PanicOnInit)),
            ))
            .await
            .is_err()
        );
        let expected = match follow_up {
            AfterFailedReplace::LeaveUnreplaced => ShutdownStanding::Unclean,
            AfterFailedReplace::RecoverWithHealthy => {
                let _recovered = within(sup.replace_ready(
                    1,
                    StopOnShutdown::new(RawDynamicChild(RawDynamicInit::ReadyThenNormalStop)),
                ))
                .await
                .expect("subsequent healthy replacement recovers key 1");
                ShutdownStanding::RecoveredSupervisionFailuresOnly
            }
        };
        let ended = retired_by_sigterm(&mut turn, app).await;
        assert_eq!(ended.report.standing(), expected);
    }

    // 2b. Crashed predecessor -> failed `init` replacement -> healthy replacement recovers both.
    {
        let mut app = App::begin().open().await.expect("open");
        let reader = app.supervision_tree_reader();
        let sup = app
            .dynamic_supervisor::<StopOnShutdown<RawDynamicChild>, u8>(
                DynamicSupervisorPolicy::standard().unexpected_exit(UnexpectedExit::KeepEmpty),
            )
            .await
            .expect("dynamic supervisor starts");
        let app = app.ready().await.expect("ready");
        let initial = within(sup.start_ready(
            1,
            StopOnShutdown::new(RawDynamicChild(RawDynamicInit::ReadyThenPanic)),
        ))
        .await
        .expect("initial child starts");
        initial.endpoint.try_send(()).expect("trigger turn panic");
        until_supervising_root(&reader, |root| root.failures == 1).await;
        assert!(
            within(sup.replace_ready(
                1,
                StopOnShutdown::new(RawDynamicChild(RawDynamicInit::PanicOnInit)),
            ))
            .await
            .is_err()
        );
        let _recovered = within(sup.replace_ready(
            1,
            StopOnShutdown::new(RawDynamicChild(RawDynamicInit::ReadyThenNormalStop)),
        ))
        .await
        .expect("healthy replacement recovers crashed predecessor and failed attempt");
        let ended = retired_by_sigterm(&mut turn, app).await;
        assert_eq!(
            ended.report.standing(),
            ShutdownStanding::RecoveredSupervisionFailuresOnly
        );
    }

    // 3. Clean `Ok(Exit::Normal)` exit on one dynamic child + recovered crash on another ->
    //    `RecoveredSupervisionFailuresOnly` (never falsely poisoned by normal exit).
    {
        let mut app = App::begin().open().await.expect("open");
        let raw_sup = app
            .dynamic_supervisor::<StopOnShutdown<RawDynamicChild>, u8>(
                DynamicSupervisorPolicy::standard(),
            )
            .await
            .expect("raw dynamic supervisor starts");
        let actor_sup = app
            .dynamic_supervisor::<FragileMember<0>, u8>(
                DynamicSupervisorPolicy::standard().unexpected_exit(UnexpectedExit::KeepEmpty),
            )
            .await
            .expect("actor dynamic supervisor starts");
        let app = app.ready().await.expect("ready");

        let clean_child = within(raw_sup.start_ready(
            1,
            StopOnShutdown::new(RawDynamicChild(RawDynamicInit::ReadyThenNormalStop)),
        ))
        .await
        .expect("clean child starts");
        clean_child
            .endpoint
            .try_send(())
            .expect("trigger clean normal stop");
        within(async {
            while !matches!(raw_sup.query(1).await, Ok(QueryReply::Unknown { .. })) {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await;

        let doomed = within(actor_sup.start_ready(7, FragileMember::<0> { value: 1 }))
            .await
            .expect("doomed starts");
        assert!(within(doomed.actor.explode()).await.is_err());
        let _replaced = within(actor_sup.replace_ready(7, FragileMember::<0> { value: 2 }))
            .await
            .expect("doomed replaced");

        let ended = retired_by_sigterm(&mut turn, app).await;
        assert_eq!(
            ended.report.standing(),
            ShutdownStanding::RecoveredSupervisionFailuresOnly
        );
    }
}

#[cfg(feature = "axum")]
mod http_boundaries {
    use core::net::Ipv4Addr;
    use core::time::Duration;
    use std::net::SocketAddr;
    use std::path::PathBuf;

    use bombay::http::{
        BoundLocalIpcAddr, LocalIpcEndpoint, LocalIpcServer, LoopbackIpcPolicy, Router,
        UnixSocketEndpoint,
    };
    use bombay::prelude::*;
    use bombay::{ServeError, SignalServeError};

    use super::application_support::within;
    use super::{SIGNAL_TURN, recovered_group_app};

    #[bombay::test(worker_threads = 2)]
    async fn signal_serve_with_report_preserves_report_on_bind_and_ipc_refusals() {
        let _guard = SIGNAL_TURN.lock().await;

        // Hold an ephemeral loopback port via `LocalIpcServer` so `serve_until_shutdown_signal_with_report`
        // hits `ServeError::Bind` deterministically without `TcpListener::bind`.
        let occupied = LocalIpcServer::bind(LocalIpcEndpoint::LoopbackV4Only {
            port: 0,
            policy: LoopbackIpcPolicy::default(),
        })
        .await
        .expect("occupy loopback port");
        let BoundLocalIpcAddr::LoopbackV4(occupied_addr) = occupied.local_addr() else {
            panic!("expected LoopbackV4");
        };

        // 1. `serve_until_shutdown_signal_with_report` on `Bind` failure after recovered panic:
        //    `_with_report` keeps `Ok(report)` with `RecoveredSupervisionFailuresOnly`, whereas
        //    non-report `serve_until_shutdown_signal` judges unprompted bind failure as `Unclean`!
        let app = recovered_group_app().await;
        let bind_with_report =
            within(app.serve_until_shutdown_signal_with_report(occupied_addr, Router::new())).await;
        let Err(SignalServeError::Unprompted(ServeError::Bind {
            shutdown: Ok(report),
            ..
        })) = bind_with_report
        else {
            panic!(
                "expected Unprompted(Bind {{ shutdown: Ok(report) }}), got {bind_with_report:?}"
            );
        };
        assert_eq!(
            report.standing(),
            ShutdownStanding::RecoveredSupervisionFailuresOnly
        );

        let app = recovered_group_app().await;
        let bind_judged =
            within(app.serve_until_shutdown_signal(occupied_addr, Router::new())).await;
        let Err(SignalServeError::Unprompted(ServeError::Bind {
            shutdown: Err(ShutdownError::Unclean { report }),
            ..
        })) = bind_judged
        else {
            panic!(
                "unprompted bind refusal must judge recovered panic via unless_clean, got {bind_judged:?}"
            );
        };
        assert_eq!(
            report.standing(),
            ShutdownStanding::RecoveredSupervisionFailuresOnly
        );

        drop(occupied);

        // 2. `serve_local_ipc_until_shutdown_signal_with_report` on `LocalIpcBind` refusal.
        let bad_uds = LocalIpcEndpoint::UnixDomainSocket(UnixSocketEndpoint::new(
            PathBuf::from("/nonexistent-bombay-1070-dir"),
            "ipc.sock",
        ));
        let app = recovered_group_app().await;
        let ipc_with_report = within(
            app.serve_local_ipc_until_shutdown_signal_with_report(bad_uds.clone(), |_addr| {
                Router::new()
            }),
        )
        .await;
        let Err(SignalServeError::Unprompted(ServeError::LocalIpcBind {
            shutdown: Ok(report),
            ..
        })) = ipc_with_report
        else {
            panic!(
                "expected Unprompted(LocalIpcBind {{ shutdown: Ok(report) }}), got {ipc_with_report:?}"
            );
        };
        assert_eq!(
            report.standing(),
            ShutdownStanding::RecoveredSupervisionFailuresOnly
        );

        let app = recovered_group_app().await;
        let ipc_judged =
            within(app.serve_local_ipc_until_shutdown_signal(bad_uds, |_addr| Router::new())).await;
        let Err(SignalServeError::Unprompted(ServeError::LocalIpcBind {
            shutdown: Err(ShutdownError::Unclean { report }),
            ..
        })) = ipc_judged
        else {
            panic!("expected judged Unclean on unprompted IPC bind refusal, got {ipc_judged:?}");
        };
        assert_eq!(
            report.standing(),
            ShutdownStanding::RecoveredSupervisionFailuresOnly
        );

        // 3. `serve_local_ipc_until_shutdown_signal` + `_with_report` on OS signal after recovered panic.
        let app = recovered_group_app().await;
        let (bound_tx, bound_rx) = tokio::sync::oneshot::channel();
        let serving = app.serve_local_ipc_until_shutdown_signal(
            LocalIpcEndpoint::LoopbackV4Only {
                port: 0,
                policy: LoopbackIpcPolicy::default(),
            },
            move |_bound| {
                let _sent = bound_tx.send(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)));
                Router::new()
            },
        );
        let signaller = async {
            let _ready = bound_rx.await;
            tokio::time::sleep(Duration::from_millis(10)).await;
            super::raise_signal(libc::SIGTERM);
        };
        let (served, ()) = within(async { tokio::join!(serving, signaller) }).await;
        assert_eq!(
            served.expect("recovered group panic succeeds on IPC signal shutdown"),
            bombay::ShutdownTrigger::Signal(bombay::OsSignal::Terminate)
        );
    }
}

#[cfg(all(feature = "axum", feature = "remote"))]
mod remote_http_boundaries {
    use core::net::Ipv4Addr;
    use std::net::SocketAddr;

    use bombay::http::Router;
    use bombay::prelude::*;
    use bombay::remote::{DeploymentId, Network, NetworkLayoutKind, NodeAid};
    use bombay::testing::SimulatedMeshIdentity;
    use bombay::{ServeError, SignalServeError};

    use super::application_support::{answered, within};
    use super::network_support::network::{endpoints, reserve_localhost_addresses};
    use super::{FragileMember, SIGNAL_TURN};

    const LOOPBACK_ZERO: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

    #[derive(Clone)]
    struct ExposedEcho;

    #[bombay::actor(remote)]
    impl ExposedEcho {
        const fn ping(&self, x: u64) -> u64 {
            x + 1
        }
    }

    fn sim_identity(
        aid: &str,
        deployment: &DeploymentId,
        network: Network,
    ) -> SimulatedMeshIdentity {
        let parsed = aid.parse::<NodeAid>().expect("valid AID");
        SimulatedMeshIdentity::new(parsed, deployment.clone(), network, 0x1070)
    }

    #[bombay::test(worker_threads = 2)]
    async fn signal_serve_refusals_across_mesh_and_client_ingress_with_report() {
        let _guard = SIGNAL_TURN.lock().await;
        let [router_ep] = reserve_localhost_addresses::<1>();
        let deployment = DeploymentId::try_from(Box::from("red-team-1070")).expect("deployment");
        let router_aid = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        let peer_aid = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

        let upstream = within(
            App::begin()
                .test_identity(sim_identity(
                    router_aid,
                    &deployment,
                    Network::router(endpoints(vec![router_ep.clone()])),
                ))
                .open(),
        )
        .await
        .expect("router opens")
        .ready()
        .await
        .expect("router ready");

        // 1. `serve_client_ingress_until_shutdown_signal_with_report` without mesh identity -> `RequiresMeshIdentity`.
        let nomesh = super::recovered_group_app().await;
        let res = within(
            nomesh.serve_client_ingress_until_shutdown_signal_with_report(
                LOOPBACK_ZERO,
                Router::new(),
            ),
        )
        .await;
        let Err(SignalServeError::Unprompted(ServeError::RequiresMeshIdentity {
            shutdown: Ok(report),
        })) = res
        else {
            panic!("expected RequiresMeshIdentity with Ok(report), got {res:?}");
        };
        assert_eq!(
            report.standing(),
            ShutdownStanding::RecoveredSupervisionFailuresOnly
        );

        // 2. `serve_until_shutdown_signal_with_report` WITH mesh identity -> `MeshIdentity`.
        let mut meshed = within(
            App::begin()
                .test_identity(sim_identity(
                    peer_aid,
                    &deployment,
                    Network::peer(None, Some(endpoints(vec![router_ep.clone()]))),
                ))
                .open(),
        )
        .await
        .expect("peer opens");
        let fragile = meshed
            .actor(FragileMember::<0> { value: 3 }.supervise())
            .await
            .expect("actor");
        let meshed = within(meshed.ready()).await.expect("peer ready");
        assert!(matches!(
            within(fragile.explode()).await,
            Err(LocalCallError::Unanswered)
        ));
        assert_eq!(answered(|| fragile.value()).await, 3);

        let mesh_refusal =
            within(meshed.serve_until_shutdown_signal_with_report(LOOPBACK_ZERO, Router::new()))
                .await;
        let Err(SignalServeError::Unprompted(ServeError::MeshIdentity {
            shutdown: Ok(report),
        })) = mesh_refusal
        else {
            panic!("expected MeshIdentity with Ok(report), got {mesh_refusal:?}");
        };
        assert_eq!(
            report.standing(),
            ShutdownStanding::RecoveredSupervisionFailuresOnly
        );

        // 3. `serve_client_ingress_until_shutdown_signal_with_report` with `Peer` layout -> `RequiresClientLayout`.
        let peer_app = within(
            App::begin()
                .test_identity(sim_identity(
                    peer_aid,
                    &deployment,
                    Network::peer(None, Some(endpoints(vec![router_ep.clone()]))),
                ))
                .open(),
        )
        .await
        .expect("peer opens")
        .ready()
        .await
        .expect("peer ready");
        let layout_refusal = within(
            peer_app.serve_client_ingress_until_shutdown_signal_with_report(
                LOOPBACK_ZERO,
                Router::new(),
            ),
        )
        .await;
        let Err(SignalServeError::Unprompted(ServeError::RequiresClientLayout {
            observed: NetworkLayoutKind::Peer,
            shutdown: Ok(report),
        })) = layout_refusal
        else {
            panic!("expected RequiresClientLayout, got {layout_refusal:?}");
        };
        assert_eq!(report.standing(), ShutdownStanding::Clean);

        // 4. `serve_client_ingress_until_shutdown_signal_with_report` on `Client` layout that `.expose()`s an actor -> `ExposesActors`.
        let mut client_exposing = within(
            App::begin()
                .test_identity(sim_identity(
                    peer_aid,
                    &deployment,
                    Network::client(endpoints(vec![router_ep.clone()])),
                ))
                .open(),
        )
        .await
        .expect("client opens");
        let _exposed = client_exposing
            .actor(ExposedEcho.expose())
            .await
            .expect("exposed actor starts");
        let client_exposing = within(client_exposing.ready()).await.expect("client ready");
        let expose_refusal = within(
            client_exposing.serve_client_ingress_until_shutdown_signal_with_report(
                LOOPBACK_ZERO,
                Router::new(),
            ),
        )
        .await;
        let Err(SignalServeError::Unprompted(ServeError::ExposesActors {
            shutdown: Ok(report),
        })) = expose_refusal
        else {
            panic!("expected ExposesActors, got {expose_refusal:?}");
        };
        assert_eq!(report.standing(), ShutdownStanding::Clean);

        // 5. `#1070` `CustodianShutdownOnDrop` when nothing outlives the dropped `OpenApp` / `RunningApp`:
        //    exposed routes stop answering within a bounded call timeout.
        let dropped_open = within(
            App::begin()
                .test_identity(sim_identity(
                    peer_aid,
                    &deployment,
                    Network::client(endpoints(vec![router_ep.clone()])),
                ))
                .open(),
        )
        .await
        .expect("meshed OpenApp opens");
        drop(dropped_open);

        within(upstream.shutdown())
            .await
            .expect("upstream shuts down cleanly");
    }

    /// RED WITNESS 5: `CustodianShutdownOnDrop` in `crates/bombay/src/application/mesh_pool.rs`
    /// explicitly documents:
    /// > "Serve tasks and remote references may hold the mesh for longer than the application,
    /// >  so the custodian is asked to withdraw and close it as soon as the lease is dropped."
    /// And `MeshLease::cut` documents:
    /// > "Dropping the lease cuts it as well."
    /// Yet `MeshJob::run` (`mesh_pool.rs:321`) exits on `() = wait_stopped(&mut stopped) => break`
    /// WITHOUT calling `node.withdraw().await`, `node.close().await`, or `node.mesh.cut().await`!
    /// Consequently, if a `MeshControl` (or `TopicPublisher` / `TopicSubscriber`) handle outlives
    /// a meshed `RunningApp` dropped without `.shutdown()`, the underlying Zenoh `Mesh` session
    /// and `DiscoveryPublication::Published` remain LIVE and open!
    #[bombay::test(worker_threads = 2)]
    async fn red_witness_custodian_shutdown_on_drop_must_cut_mesh_when_handle_outlives_app() {
        let _guard = SIGNAL_TURN.lock().await;
        let [router_ep] = reserve_localhost_addresses::<1>();
        let deployment = DeploymentId::try_from(Box::from("red-drop-1070")).expect("deployment");
        let router_aid = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        let peer_aid = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

        let upstream = within(
            App::begin()
                .test_identity(sim_identity(
                    router_aid,
                    &deployment,
                    Network::router(endpoints(vec![router_ep.clone()])),
                ))
                .open(),
        )
        .await
        .expect("router opens")
        .ready()
        .await
        .expect("router ready");

        let responder_aid_str = "EHFresponderAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        let responder_aid: NodeAid = responder_aid_str.parse().expect("valid responder aid");
        let mut responder = within(
            App::begin()
                .test_identity(sim_identity(
                    responder_aid_str,
                    &deployment,
                    Network::peer(None, Some(endpoints(vec![router_ep.clone()]))),
                ))
                .open(),
        )
        .await
        .expect("responder opens");
        let _echo = responder
            .actor(ExposedEcho.expose())
            .await
            .expect("echo exposed");
        let outliving_control = responder.mesh_control();
        let responder = within(responder.ready()).await.expect("responder ready");

        let caller_open = within(
            App::begin()
                .test_identity(sim_identity(
                    peer_aid,
                    &deployment,
                    Network::client(endpoints(vec![router_ep])),
                ))
                .open(),
        )
        .await
        .expect("caller opens");
        let remote_echo = caller_open
            .remote::<ExposedEcho>(responder_aid)
            .with_timeout(core::time::Duration::from_millis(250));
        let caller_app = within(caller_open.ready()).await.expect("caller ready");

        let answered_val = within(async {
            loop {
                if let Ok(v) = remote_echo.ping(41).await {
                    break v;
                }
                tokio::time::sleep(core::time::Duration::from_millis(15)).await;
            }
        })
        .await;
        assert_eq!(answered_val, 42);

        // Drop `responder` WITHOUT `.shutdown()` while `outliving_control` still holds `Arc<Mesh>`!
        drop(responder);
        within(async {
            loop {
                if remote_echo.ping(99).await.is_err() {
                    break;
                }
                tokio::time::sleep(core::time::Duration::from_millis(15)).await;
            }
        })
        .await;

        // Give `CustodianShutdownOnDrop` -> `MeshCustodian` -> `MeshJob` time to finish retiring.
        tokio::time::sleep(core::time::Duration::from_millis(100)).await;
        let republish_after_drop = within(outliving_control.republish_discovery()).await;
        drop(outliving_control);
        within(caller_app.shutdown())
            .await
            .expect("caller shuts down");
        within(upstream.shutdown())
            .await
            .expect("upstream shuts down");

        assert!(
            republish_after_drop.is_err(),
            "RED_WITNESS: `RunningApp` was dropped without `.shutdown()`, yet `MeshJob::run` \
             (`mesh_pool.rs:321`) broke out of `wait_stopped` without withdrawing discovery or \
             cutting `node.mesh`, leaving the Zenoh session & `DiscoveryPublication::Published` \
             LIVE (`republish_discovery()` returned {republish_after_drop:?})!"
        );
    }

    /// LOOP-2 probes of a `MeshControl` that outlives its application.
    #[cfg(feature = "durable")]
    mod outliving_mesh_control {
        use core::error::Error;
        use core::future::{Future, ready};
        use core::time::Duration;

        use bombay::prelude::*;
        use bombay::remote::{
            DeploymentId, InboundJobDelivery, JobDeliveryOutcome, JobResponder, MeshStartupError,
            Network, NodeAid,
        };

        use super::super::SIGNAL_TURN;
        use super::super::application_support::within;
        use super::super::network_support::network::{endpoints, reserve_localhost_addresses};
        use super::{ExposedEcho, sim_identity};

        const WITHDRAWN: &str = "node discovery has already been withdrawn";

        struct CommittingResponder;

        impl JobResponder for CommittingResponder {
            fn deliver(
                &self,
                _delivery: InboundJobDelivery,
            ) -> impl Future<Output = JobDeliveryOutcome> + Send + '_ {
                ready(JobDeliveryOutcome::Committed)
            }
        }

        /// How the application that owned the mesh ended.
        #[derive(Clone, Copy, Debug)]
        enum MeshEnding {
            DroppedWithoutShutdown,
            CleanShutdown,
        }

        fn queue(name: &str) -> JobQueueName {
            JobQueueName::new(name).expect("a valid queue name")
        }

        /// Why the mesh refused, when it refused because its discovery was withdrawn.
        fn withdrawn_refusal(refused: &MeshStartupError) -> Option<String> {
            match refused {
                MeshStartupError::Declaration(_) => refused.source().map(ToString::to_string),
                _ => None,
            }
        }

        /// A `MeshControl` taken before `ready()` outlives its `RunningApp`. Once that
        /// application is dropped without `.shutdown()`, the control must fail closed on BOTH
        /// `republish_discovery()` and `expose_jobs(..)` and stay closed, exactly as it does
        /// after a clean `shutdown()`, which must itself still succeed.
        #[bombay::test(worker_threads = 2)]
        async fn loop2_outliving_mesh_control_fails_closed_on_discovery_and_jobs() {
            let _guard = SIGNAL_TURN.lock().await;
            let [router_ep] = reserve_localhost_addresses::<1>();
            let deployment =
                DeploymentId::try_from(Box::from("red-loop2-1070")).expect("deployment");
            let router_aid = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
            let responder_aid = "EHFresponderAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
            responder_aid
                .parse::<NodeAid>()
                .expect("valid responder aid");

            let upstream = within(
                App::begin()
                    .test_identity(sim_identity(
                        router_aid,
                        &deployment,
                        Network::router(endpoints(vec![router_ep.clone()])),
                    ))
                    .open(),
            )
            .await
            .expect("router opens")
            .ready()
            .await
            .expect("router ready");

            for ending in [
                MeshEnding::DroppedWithoutShutdown,
                MeshEnding::CleanShutdown,
            ] {
                let mut responder = within(
                    App::begin()
                        .test_identity(sim_identity(
                            responder_aid,
                            &deployment,
                            Network::peer(None, Some(endpoints(vec![router_ep.clone()]))),
                        ))
                        .open(),
                )
                .await
                .expect("responder opens");
                let _echo = responder
                    .actor(ExposedEcho.expose())
                    .await
                    .expect("echo exposed");
                let outliving = responder.mesh_control();
                let early = within(outliving.expose_jobs(&queue("early"), CommittingResponder))
                    .await
                    .err();
                assert!(
                    matches!(early, Some(MeshStartupError::NotReady)),
                    "{ending:?}: no job route is declared before the application runs: {early:?}"
                );
                let responder = within(responder.ready()).await.expect("responder ready");

                within(outliving.republish_discovery())
                    .await
                    .expect("a live mesh republishes its discovery");
                let live = within(outliving.expose_jobs(&queue("live"), CommittingResponder))
                    .await
                    .expect("a live mesh exposes a job route");
                within(live.withdraw())
                    .await
                    .expect("a live job route withdraws");

                match ending {
                    MeshEnding::DroppedWithoutShutdown => drop(responder),
                    MeshEnding::CleanShutdown => within(responder.shutdown())
                        .await
                        .expect("a clean shutdown of a meshed application succeeds"),
                }

                within(async {
                    while outliving.republish_discovery().await.is_ok() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await;
                for attempt in 0..3 {
                    let republished = within(outliving.republish_discovery()).await.err();
                    assert_eq!(
                        republished.as_ref().and_then(withdrawn_refusal).as_deref(),
                        Some(WITHDRAWN),
                        "LOOP2_RED_WITNESS ({ending:?}, attempt {attempt}): the outliving \
                         `MeshControl` republished discovery after its application ended: \
                         {republished:?}"
                    );
                    let exposed =
                        within(outliving.expose_jobs(&queue("late"), CommittingResponder))
                            .await
                            .err();
                    assert_eq!(
                        exposed.as_ref().and_then(withdrawn_refusal).as_deref(),
                        Some(WITHDRAWN),
                        "LOOP2_RED_WITNESS ({ending:?}, attempt {attempt}): the outliving \
                         `MeshControl` exposed a job route after its application ended: \
                         {exposed:?}"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }

            within(upstream.shutdown())
                .await
                .expect("upstream shuts down");
        }
    }
}

#[cfg(feature = "durable")]
mod durable_boundaries {
    use core::convert::Infallible;
    use core::num::NonZeroU64;
    use core::pin::pin;
    use core::sync::atomic::{AtomicBool, Ordering};
    use core::time::Duration;
    use std::sync::Arc;

    use bombay::FollowerEndKind;
    use bombay::durable::{
        AuthorityError, Decision, EntityError, HostingEpoch, IssueError, Resolution,
    };
    use bombay::ports::identity::ProtocolName;
    use bombay::prelude::*;
    use bombay::{OsSignal, ShutdownTrigger};
    use bombay_durable_drivers::memory::{InMemoryAllPos, InMemoryStore, InMemoryStoreError};
    use mnesis::{AggregateState, DomainEvent, Events, Handle, Version};
    use mnesis_store::inbox::{
        AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandWrite,
        GuardedCommit, GuardedWrite, InboxError, PolicyChange, PolicyInbox, PolicyRead,
        PolicyRevision, PolicyValue,
    };
    use mnesis_store::projection::Projector;
    use mnesis_store::{AppendError, PendingBatch, RawEventStore, Store, StreamKey};
    use serde::{Deserialize, Serialize};

    use super::application_support::within;
    use super::delegated_backend::OverMemory;
    use super::{SIGNAL_TURN, SignalTurn, raise_signal};

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, DomainEvent)]
    enum CounterEvent {
        Added(u64),
    }

    #[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
    struct CounterState(u64);

    impl AggregateState for CounterState {
        type Event = CounterEvent;

        fn initial() -> Self {
            Self(0)
        }

        fn apply(self, event: &CounterEvent) -> Self {
            match event {
                CounterEvent::Added(n) => Self(self.0 + *n),
            }
        }
    }

    #[mnesis::aggregate(state = CounterState, error = Infallible, id = String)]
    struct DurableCounter;

    struct Add(u64);

    impl Handle<Add, 1> for DurableCounter {
        fn handle(
            _state: &CounterState,
            cmd: Add,
        ) -> Result<Option<Events<CounterEvent, 1>>, Infallible> {
            Ok(Some(Events::new(CounterEvent::Added(cmd.0))))
        }
    }

    /// Wraps `InMemoryStore` via shared `OverMemory` and injects a fatal store fault on demand.
    #[derive(Clone)]
    struct ToggleFaultBackend {
        inner: Arc<InMemoryStore>,
        fault: Arc<AtomicBool>,
    }

    impl OverMemory for ToggleFaultBackend {
        fn memory(&self) -> &InMemoryStore {
            &self.inner
        }
    }

    delegate_durable_backend!(ToggleFaultBackend);

    impl RawEventStore for ToggleFaultBackend {
        type Error = InMemoryStoreError;
        type Stream = <InMemoryStore as RawEventStore>::Stream;
        type AllStream = <InMemoryStore as RawEventStore>::AllStream;
        type AllPosition = InMemoryAllPos;

        async fn append(
            &self,
            id: &StreamKey,
            expected_version: Option<Version>,
            batch: PendingBatch<'_>,
        ) -> Result<InMemoryAllPos, AppendError<InMemoryStoreError>> {
            if self.fault.load(Ordering::Acquire) {
                return Err(AppendError::Store(InMemoryStoreError::GlobalSeqOverflow));
            }
            self.inner.append(id, expected_version, batch).await
        }

        async fn read_stream(
            &self,
            id: &StreamKey,
            from: Version,
        ) -> Result<Self::Stream, InMemoryStoreError> {
            if self.fault.load(Ordering::Acquire) {
                return Err(InMemoryStoreError::GlobalSeqOverflow);
            }
            self.inner.read_stream(id, from).await
        }

        async fn read_all(
            &self,
            from: Option<InMemoryAllPos>,
        ) -> Result<Self::AllStream, InMemoryStoreError> {
            self.inner.read_all(from).await
        }
    }

    impl CommandInbox for ToggleFaultBackend {
        async fn transfer_authority(
            &self,
            stream: &StreamKey,
            expected: Option<NonZeroU64>,
        ) -> Result<AuthorityChange, InboxError<InMemoryStoreError>> {
            self.inner.transfer_authority(stream, expected).await
        }

        async fn lookup_command(
            &self,
            stream: &StreamKey,
            key: CommandKey,
        ) -> Result<CommandLookup<InMemoryAllPos>, InboxError<InMemoryStoreError>> {
            self.inner.lookup_command(stream, key).await
        }

        async fn commit_command(
            &self,
            stream: &StreamKey,
            write: CommandWrite<'_>,
        ) -> Result<CommandCommit<InMemoryAllPos>, AppendError<InMemoryStoreError>> {
            self.inner.commit_command(stream, write).await
        }
    }

    impl PolicyInbox for ToggleFaultBackend {
        async fn read_policy(
            &self,
            stream: &StreamKey,
            key: Option<CommandKey>,
        ) -> Result<PolicyRead<InMemoryAllPos>, InboxError<InMemoryStoreError>> {
            if self.fault.load(Ordering::Acquire) {
                return Err(InboxError::Store(InMemoryStoreError::GlobalSeqOverflow));
            }
            self.inner.read_policy(stream, key).await
        }

        async fn compare_policy(
            &self,
            stream: &StreamKey,
            expected: Option<PolicyRevision>,
            value: PolicyValue,
        ) -> Result<PolicyChange, InboxError<InMemoryStoreError>> {
            self.inner.compare_policy(stream, expected, value).await
        }

        async fn commit_guarded(
            &self,
            stream: &StreamKey,
            expected_policy: Option<PolicyRevision>,
            write: GuardedWrite<'_>,
        ) -> Result<GuardedCommit<InMemoryAllPos>, AppendError<InMemoryStoreError>> {
            if self.fault.load(Ordering::Acquire) {
                return Err(AppendError::Store(InMemoryStoreError::GlobalSeqOverflow));
            }
            self.inner
                .commit_guarded(stream, expected_policy, write)
                .await
        }
    }

    struct PanickingProjector;

    impl Projector for PanickingProjector {
        type Event = CounterEvent;
        type State = u64;
        type Error = Infallible;

        fn initial(&self) -> Self::State {
            0
        }

        fn apply(
            &self,
            _state: Self::State,
            _event: &CounterEvent,
        ) -> Result<Self::State, Infallible> {
            panic!("projector panicked while folding event");
        }
    }

    #[bombay::test(worker_threads = 2)]
    async fn mnesis_claim_epoch_transfer_and_reserved_ids_fail_closed() {
        let _guard = SIGNAL_TURN.lock().await;
        let shared_store = Store::new(InMemoryStore::new());

        // Dedicated store rejects reserved `bombay/durable/*` entity stream IDs (including
        // `bombay/durable/system_table/v1\0...__bombay_shard_leases`), and `mnesis_claim::claim`
        // monotonically transfers writer epochs across competing hosts!
        let mut app1 = App::begin()
            .store(shared_store.clone())
            .open()
            .await
            .expect("open1");
        let counters1 = app1.entity(DurableCounter).await.expect("entity1");
        let app1 = app1.ready().await.expect("ready1");

        let reserved_handle = within(
            counters1
                .get("bombay/durable/system_table/v1\0sneaky")
                .handle(Add(1)),
        )
        .await;
        assert!(
            matches!(
                reserved_handle,
                Err(EntityError::Issue(IssueError::ReservedId))
            ),
            "reserved stream ID handle must fail closed with IssueError::ReservedId, got {reserved_handle:?}"
        );
        let reserved_activate = within(
            counters1
                .get("bombay/durable/system_table/v1\0sneaky")
                .activate(),
        )
        .await;
        assert!(
            matches!(
                reserved_activate.as_ref().map_err(|e| match e {
                    EntityError::Store(res) => res.as_ref(),
                    _ => panic!("expected Store(Authority(ReservedId)), got {e:?}"),
                }),
                Err(Resolution::Authority(AuthorityError::ReservedId))
            ),
            "reserved stream ID activate must fail closed with AuthorityError::ReservedId, got {reserved_activate:?}"
        );

        assert_eq!(
            within(counters1.get("acct-1").handle(Add(10)))
                .await
                .expect("first write"),
            Decision::Changed(CounterState(10))
        );
        let epoch1 = within(counters1.get("acct-1").hosting_epoch())
            .await
            .expect("epoch1");
        assert_eq!(epoch1, Some(HostingEpoch::new(NonZeroU64::MIN)));

        // Start a second host against the same store (Dedicated unsharded streams) to force
        // `mnesis_claim::claim` epoch transfer (`epoch 1 -> epoch 2`), fencing `app1`'s writer!
        let mut app2 = App::begin()
            .store(shared_store)
            .open()
            .await
            .expect("open2");
        let counters2 = app2.entity(DurableCounter).await.expect("entity2");
        let app2 = app2.ready().await.expect("ready2");

        assert_eq!(
            within(counters2.get("acct-1").handle(Add(5)))
                .await
                .expect("second host claims next epoch and writes"),
            Decision::Changed(CounterState(15))
        );
        let epoch2 = within(counters2.get("acct-1").hosting_epoch())
            .await
            .expect("epoch2");
        assert_eq!(
            epoch2,
            Some(HostingEpoch::new(NonZeroU64::new(2).expect("2")))
        );

        // `app1`'s resident writer (epoch 1) was fenced by `app2`'s transfer to `epoch2`:
        // its next turn fails closed with `Resolution::Authority(...)` and drains the stale writer,
        // after which a fresh read observes `CounterState(15)`!
        let fenced_turn = within(counters1.get("acct-1").handle(Add(1))).await;
        assert!(
            matches!(
                fenced_turn.as_ref().map_err(|e| match e {
                    EntityError::Store(res) => res.as_ref(),
                    other => panic!("expected Store(Authority(_)), got {other:?}"),
                }),
                Err(Resolution::Authority(_))
            ),
            "stale epoch-1 writer must fail closed on epoch mismatch, got {fenced_turn:?}"
        );
        let refreshed = within(async {
            loop {
                match counters1.get("acct-1").read().await {
                    Ok(v) => break v,
                    Err(EntityError::Busy | EntityError::Refused(_)) => {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    Err(other) => panic!("unexpected read error after drain: {other:?}"),
                }
            }
        })
        .await;
        assert_eq!(refreshed.state, CounterState(15));

        within(app2.shutdown()).await.expect("app2 shuts down");
        within(app1.shutdown()).await.expect("app1 shuts down");
    }

    #[bombay::test(worker_threads = 2)]
    async fn store_fault_and_follower_panic_fail_closed_even_when_os_signal_wins() {
        // 1. `StoreFaultEscalation::FailClosedShutdown` + OS signal -> `ShutdownStanding::Unclean`!
        let mut turn = SignalTurn::take().await;
        let fault = Arc::new(AtomicBool::new(false));
        let backend = ToggleFaultBackend {
            inner: Arc::new(InMemoryStore::new()),
            fault: Arc::clone(&fault),
        };
        let cfg = StoreConfig::new(Store::new(backend))
            .fault_escalation(StoreFaultEscalation::FailClosedShutdown);
        let mut app = App::begin().store(cfg).open().await.expect("open");
        let counters = app.entity(DurableCounter).await.expect("entity");
        let app = app.ready().await.expect("ready");

        assert_eq!(
            within(counters.get("k1").handle(Add(1))).await.expect("ok"),
            Decision::Changed(CounterState(1))
        );
        fault.store(true, Ordering::Release);
        let fault_res = within(counters.get("k1").handle(Add(2))).await;
        assert!(
            fault_res.is_err(),
            "store fault fails handle: {fault_res:?}"
        );

        // Queue SIGTERM so `ShutdownTrigger::Signal(Terminate)` wins `OsSignalListener::trigger`!
        raise_signal(libc::SIGTERM);
        let outcome = within(app.run_until_signal(&mut turn.listener)).await;
        let Err(ShutdownError::Unclean { report }) = outcome else {
            panic!("store_faulted must fail closed even on SIGTERM, got {outcome:?}");
        };
        assert_eq!(report.standing(), ShutdownStanding::Unclean);

        // 2. Projection follower panic (`FollowerEndKind::Panicked`) + OS signal -> `ShutdownStanding::Unclean`!
        let mut app = App::begin()
            .store(InMemoryStore::new())
            .open()
            .await
            .expect("open");
        let counters = app.entity(DurableCounter).await.expect("entity");
        let proj_name =
            ProtocolName::try_from(Box::from("panicking-proj")).expect("valid protocol name");
        let proj = app
            .projection(ProjectionHosting::new(
                proj_name,
                ProjectionOwner::SingleProcess,
                PanickingProjector,
            ))
            .await
            .expect("projection starts");
        let app = app.ready().await.expect("ready");

        assert_eq!(
            within(counters.get("k1").handle(Add(1)))
                .await
                .expect("write"),
            Decision::Changed(CounterState(1))
        );
        within(async {
            loop {
                if matches!(proj.status(), ProjectionStatus::Failed) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;

        let waiting = pin!(app.run_until_signal_with_report(&mut turn.listener));
        raise_signal(libc::SIGTERM);
        let ended = within(waiting).await.expect("joins");
        assert_eq!(ended.trigger, ShutdownTrigger::Signal(OsSignal::Terminate));
        assert_eq!(ended.report.standing(), ShutdownStanding::Unclean);
        assert_eq!(ended.report.followers().len(), 1);
        assert_eq!(
            ended.report.followers()[0].end(),
            Some(FollowerEndKind::Panicked)
        );
        assert_eq!(
            ended.report.followers()[0].standing(),
            ShutdownStanding::Unclean
        );
    }
}
