use core::time::Duration;
use std::time::Instant;

use behavior_actors::{
    Activate, Exit, Machine, Move, OwnedTimerElapsed, StashRoute, StopOnShutdown, TimerGeneration,
    UnlimitedStash,
};
use bombay::actors::ActorExt;
use bombay::behavior::{
    Actions, ActiveTurn, Become, Behavior, BehaviorActed, BehaviorBase, Never, NoBirths, Protocol,
    Step, Stopped, User,
};
use bombay::timing::{Deadline, OneShot, Periodic, ReceiveTimeout};
use bombay::{App, MailAddr};

mod application_support;

use application_support::{retired_clean, within};

/// The origin every command of this suite is sent from.
const OUTSIDE: MailAddr = MailAddr(u64::MAX);

/// Launch `$root` as the only actor of an application, let `$drive` send to
/// its endpoint, and require it to complete on its own and retire clean.
///
/// A macro because the launch contract is sealed: a generic function cannot
/// name the bound that admits every template stack.
macro_rules! assert_completes_as_a_launched_actor {
    ($root:expr, |$endpoint:ident| $drive:expr) => {{
        let application = within(App::begin().open())
            .await
            .expect("the application starts");
        let mut application = within(application.ready())
            .await
            .expect("the application starts");
        let $endpoint = within(application.launch($root))
            .await
            .expect("the template launches as an ordinary actor");
        $drive;
        within(application.stopped()).await;
        assert_eq!($endpoint.termination().await, Ok(Exit::Normal));
        let report = retired_clean(application).await;
        assert_eq!(report.actors().len(), 1);
        assert_eq!(report.actors()[0].address(), $endpoint.address());
    }};
    ($root:expr) => {
        assert_completes_as_a_launched_actor!($root, |_endpoint| ())
    };
}

struct TimerRoot;

impl Protocol for TimerRoot {
    type Addr = MailAddr;
    type Msg = Never;
}

impl Behavior for TimerRoot {
    type Protocol = Self;
    type Event = User<MailAddr, Never>;
    type Sends = Vec<Never>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    #[allow(
        clippy::unnecessary_wraps,
        reason = "the foundational fold retains its controlled-error boundary"
    )]
    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {}
    }
}

impl BehaviorBase for TimerRoot {
    type Base = Self;

    fn base(&self) -> &Self::Base {
        self
    }
}

#[allow(
    clippy::unnecessary_wraps,
    reason = "the owning OneShot reaction retains the wrapped controlled-error boundary"
)]
fn stop_after_timer(_: &mut TimerRoot) -> Actions<MailAddr, Never, Vec<Never>, NoBirths> {
    Actions::stop()
}

#[allow(
    clippy::unnecessary_wraps,
    reason = "the owning Deadline reaction retains the wrapped controlled-error boundary"
)]
fn stop_at_deadline(_: &mut TimerRoot) -> Become {
    Step::Stop(Stopped)
}

#[tokio::test(flavor = "current_thread")]
async fn one_shot_template_runs_as_an_ordinary_application_root() {
    let root = OneShot::new(TimerRoot, Duration::from_millis(1), stop_after_timer);
    assert_completes_as_a_launched_actor!(root.stop_on_shutdown());
}

#[tokio::test(flavor = "current_thread")]
async fn receive_timeout_template_runs_as_an_ordinary_application_root() {
    let root = ReceiveTimeout::new(TimerRoot, Duration::from_millis(1), stop_after_timer);
    assert_completes_as_a_launched_actor!(root.stop_on_shutdown());
}

#[tokio::test(flavor = "current_thread")]
async fn periodic_template_runs_as_an_ordinary_application_root() {
    let root = Periodic::new(TimerRoot, Duration::from_millis(1), stop_after_timer);
    assert_completes_as_a_launched_actor!(root.stop_on_shutdown());
}

#[tokio::test(flavor = "current_thread")]
async fn deadline_template_runs_as_an_ordinary_application_root() {
    let root = Deadline::new(
        TimerRoot,
        Some(Instant::now() + Duration::from_millis(1)),
        stop_at_deadline,
    );
    assert_completes_as_a_launched_actor!(root.stop_on_shutdown());
}

#[derive(Clone)]
enum MachineCommand {
    DeferredWork,
    Open,
    Stop,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MachinePhase {
    Closed,
    Open,
}

#[derive(Debug)]
struct MachineInvariant;

fn machine_transition(
    phase: MachinePhase,
    completed: &mut usize,
    command: &MachineCommand,
) -> Result<Move<MachinePhase>, MachineInvariant> {
    match (phase, command) {
        (MachinePhase::Closed, MachineCommand::DeferredWork) => Ok(Move::Defer),
        (MachinePhase::Closed, MachineCommand::Open) => Ok(Move::Goto(MachinePhase::Open)),
        (MachinePhase::Open, MachineCommand::DeferredWork) => {
            *completed += 1;
            Ok(Move::Stay)
        }
        (_, MachineCommand::Stop) if *completed == 1 => Ok(Move::Stop),
        (_, MachineCommand::Stop | MachineCommand::Open) => Err(MachineInvariant),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn machine_template_runs_as_an_ordinary_application_root() {
    let root = Machine::<MailAddr, _, _, _, _>::new(0, MachinePhase::Closed, machine_transition);
    assert_completes_as_a_launched_actor!(root.stop_on_shutdown(), |machine| {
        machine
            .send_from(OUTSIDE, MachineCommand::DeferredWork)
            .await
            .unwrap_or_else(|_| panic!("the machine accepts deferred work"));
        machine
            .send_from(OUTSIDE, MachineCommand::Open)
            .await
            .unwrap_or_else(|_| panic!("the machine opens and drains deferred work"));
        machine
            .send_from(OUTSIDE, MachineCommand::Stop)
            .await
            .unwrap_or_else(|_| panic!("the machine accepts stop after draining"));
    });
}

#[allow(
    clippy::trivially_copy_pass_by_ref,
    reason = "the owning Stash route contract borrows every message, including Never"
)]
const fn deliver_never(_: &TimerRoot, message: &Never) -> StashRoute {
    match *message {}
}

#[allow(
    clippy::unnecessary_wraps,
    reason = "the owning timeout reaction retains the wrapped controlled-error boundary"
)]
fn stop_wrapped<B: Behavior>(
    _: &mut B,
) -> Actions<bombay::behavior::BehaviorAddr<B>, Never, B::Sends, B::Birth> {
    Actions::stop()
}

fn same_type<T>(_: &T, _: &T) {}

#[test]
fn every_fluent_method_returns_its_existing_owner_type() {
    let delay = Duration::from_millis(1);

    same_type(
        &TimerRoot.with_one_shot(delay, stop_after_timer),
        &OneShot::new(TimerRoot, delay, stop_after_timer),
    );
    same_type(
        &TimerRoot.with_periodic(delay, stop_after_timer),
        &Periodic::new(TimerRoot, delay, stop_after_timer),
    );
    same_type(
        &TimerRoot.with_deadline(None, stop_at_deadline),
        &Deadline::new(TimerRoot, None, stop_at_deadline),
    );
    same_type(
        &TimerRoot.with_receive_timeout(delay, stop_after_timer),
        &ReceiveTimeout::new(TimerRoot, delay, stop_after_timer),
    );
    same_type(
        &TimerRoot.stop_on_shutdown(),
        &StopOnShutdown::new(TimerRoot),
    );
}

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::manual_assert_eq,
    reason = "Compare complete typed transitions without adding Debug requirements to their owning types."
)]
async fn fluent_template_composition_is_the_exact_existing_wrapper_stack() {
    let delay = Duration::from_millis(1);
    let fluent = UnlimitedStash::new(TimerRoot, deliver_never)
        .with_receive_timeout(delay, stop_wrapped::<UnlimitedStash<TimerRoot>>)
        .stop_on_shutdown();
    let direct = StopOnShutdown::new(ReceiveTimeout::new(
        UnlimitedStash::new(TimerRoot, deliver_never),
        delay,
        stop_wrapped::<UnlimitedStash<TimerRoot>>,
    ));

    same_type(&fluent, &direct);

    let mut fluent = fluent
        .initialize()
        .expect("the fluent stack initializes through the owning wrappers");
    let mut direct = direct
        .initialize()
        .expect("the direct stack initializes through the owning wrappers");
    assert!(fluent.actions == direct.actions);

    let elapsed = OwnedTimerElapsed::new(TimerGeneration(0));
    let fluent_elapsed = fluent
        .behavior
        .on_path(elapsed)
        .expect("the fluent stack accepts its exact timer generation");
    let direct_elapsed = direct
        .behavior
        .on_path(elapsed)
        .expect("the direct stack accepts its exact timer generation");
    assert!(fluent_elapsed == direct_elapsed);

    let runtime = UnlimitedStash::new(TimerRoot, deliver_never)
        .with_receive_timeout(delay, stop_wrapped::<UnlimitedStash<TimerRoot>>)
        .stop_on_shutdown();
    assert_completes_as_a_launched_actor!(runtime);
}
