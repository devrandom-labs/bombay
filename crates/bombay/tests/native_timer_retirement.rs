//! Real elapsed reports reach the parent in both timer/shutdown wrapper orders.

mod application_support;

use application_support::{retired, within};
use behavior_actors::{OneShot, StopOnShutdown};
use bombay::actors::ActorExt;
use bombay::behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, BirthMode, ChildReport,
    CreateChild, CreationSequence, Creations, EventIngress, InitializationTurn,
    InterpreterRequests, MessageProtocol, Never, NoSends, ReportToParent, RetirementBirths, Step,
    User, UserEvent,
};
use bombay::prelude::Exit;
use bombay::{ActorFailureAssessment, App, MailAddr, RetirementAssessment};
use core::time::Duration;
use std::collections::BTreeSet;
use std::time::Instant;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum WrapperOrder {
    TimerOutside,
    ShutdownOutside,
}

struct TimedWorker {
    order: WrapperOrder,
}

#[bombay::actor(message = Never, sends = { elapsed: InterpreterRequests<ReportToParent<WrapperOrder>> })]
impl TimedWorker {}

type TimerOutside = OneShot<StopOnShutdown<TimedWorker>>;
type ShutdownOutside = StopOnShutdown<OneShot<TimedWorker>>;

enum TimedParentEvent {
    Elapsed(ChildReport<WrapperOrder>),
}

impl UserEvent for TimedParentEvent {
    type Addr = MailAddr;
    type Message = Never;

    fn user(_: MailAddr, message: Never) -> Self {
        match message {}
    }

    fn into_user(self) -> Result<User<MailAddr, Never>, Self> {
        Err(self)
    }
}

impl<Source: BirthMode> EventIngress<Source, ChildReport<WrapperOrder>> for TimedParentEvent {
    fn ingress(report: ChildReport<WrapperOrder>) -> Self {
        Self::Elapsed(report)
    }
}

/// A parent that bears one timed child and stops once every awaited wrapper
/// order has reported its elapsed timer.
struct TimedParent<Child> {
    outstanding: BTreeSet<WrapperOrder>,
    unborn: Option<Child>,
}

impl<Child> TimedParent<Child> {
    fn awaiting<const ORDERS: usize>(
        orders: [WrapperOrder; ORDERS],
        unborn: Option<Child>,
    ) -> Self {
        Self {
            outstanding: BTreeSet::from(orders),
            unborn,
        }
    }
}

impl<Child> BehaviorBase for TimedParent<Child> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Child> Behavior for TimedParent<Child> {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = TimedParentEvent;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = RetirementBirths<Child>;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        let children = self.unborn.take().map_or_else(Creations::empty, |child| {
            let child_id = CreationSequence::new()
                .issue()
                .expect("one timed child fits a fresh creation sequence");
            Creations::one(CreateChild::birth(child_id, child))
        });
        Ok(Actions::create(children))
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            TimedParentEvent::Elapsed(report) => {
                let _accepted = self.outstanding.remove(&report.report);
                if self.outstanding.is_empty() {
                    Ok(Actions::stop())
                } else {
                    Ok(Actions::cont())
                }
            }
        }
    }
}

#[test]
fn replayed_elapsed_report_cannot_discharge_the_other_wrapper_order() {
    let mut sequence = CreationSequence::new();
    let timer = sequence.issue().expect("two report sources fit");
    let shutdown = sequence.issue().expect("two report sources fit");
    let mut parent = TimedParent::<TimerOutside>::awaiting(
        [WrapperOrder::TimerOutside, WrapperOrder::ShutdownOutside],
        None,
    );
    let first = bombay::behavior::delegate_transition(
        &mut parent,
        TimedParentEvent::Elapsed(ChildReport::new(
            timer,
            WrapperOrder::TimerOutside,
            Instant::now(),
        )),
    )
    .expect("elapsed is a normal transition");
    assert!(matches!(first.become_, Step::Continue));
    assert_eq!(
        parent.outstanding,
        BTreeSet::from([WrapperOrder::ShutdownOutside])
    );
    let replay = bombay::behavior::delegate_transition(
        &mut parent,
        TimedParentEvent::Elapsed(ChildReport::new(
            timer,
            WrapperOrder::TimerOutside,
            Instant::now(),
        )),
    )
    .expect("duplicate elapsed is a normal transition");
    assert!(matches!(replay.become_, Step::Continue));
    assert_eq!(
        parent.outstanding,
        BTreeSet::from([WrapperOrder::ShutdownOutside])
    );
    let completed = bombay::behavior::delegate_transition(
        &mut parent,
        TimedParentEvent::Elapsed(ChildReport::new(
            shutdown,
            WrapperOrder::ShutdownOutside,
            Instant::now(),
        )),
    )
    .expect("both actual reports complete the reunion");
    assert!(matches!(completed.become_, Step::Stop(_)));
    assert!(parent.outstanding.is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn actual_elapsed_reports_stop_each_parent_in_both_wrapper_orders() {
    let timer: TimerOutside = TimedWorker {
        order: WrapperOrder::TimerOutside,
    }
    .stop_on_shutdown()
    .with_one_shot(Duration::ZERO, |worker| {
        Actions::cont().with_send(ReportToParent::new(worker.base().order))
    });
    let shutdown: ShutdownOutside = TimedWorker {
        order: WrapperOrder::ShutdownOutside,
    }
    .with_one_shot(Duration::ZERO, |worker| {
        Actions::cont().with_send(ReportToParent::new(worker.order))
    })
    .stop_on_shutdown();
    let app = App::begin()
        .open()
        .await
        .expect("an application without registrations starts");
    let mut app = app
        .ready()
        .await
        .expect("an application without registrations starts");
    let timer_parent = app
        .launch(TimedParent::awaiting([WrapperOrder::TimerOutside], Some(timer)).stop_on_shutdown())
        .await
        .expect("the parent of the timer-outside worker starts");
    let shutdown_parent = app
        .launch(
            TimedParent::awaiting([WrapperOrder::ShutdownOutside], Some(shutdown))
                .stop_on_shutdown(),
        )
        .await
        .expect("the parent of the shutdown-outside worker starts");
    // Each parent stops only when its child's actual elapsed report arrives;
    // the timer reaction continued, so the stopping parent cancels its child.
    assert_eq!(within(timer_parent.termination()).await, Ok(Exit::Normal));
    assert_eq!(
        within(shutdown_parent.termination()).await,
        Ok(Exit::Normal)
    );
    let report = retired(app).await;
    let [first, second] = report.actors() else {
        panic!("both launched parents are the application's actors");
    };
    assert_eq!(first.address(), timer_parent.address());
    assert_eq!(second.address(), shutdown_parent.address());
    for parent in [first, second] {
        assert_eq!(
            parent.retirement().retirement(),
            RetirementAssessment::Established
        );
        assert_eq!(
            parent.retirement().failures(),
            ActorFailureAssessment::NoFailuresFound
        );
    }
}
