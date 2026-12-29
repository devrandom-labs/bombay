//! A native timer conversion panic crashes its actor and is reported as a failure.

mod application_support;

use application_support::{retired, within};
use behavior_actors::{ScheduleAfter, ScheduleAt, TimerElapsed, TimerGeneration, TimerId};
use bombay::actors::ActorExt as _;
use bombay::behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, Here, InjectEvent,
    InterpreterRequests, MessageProtocol, Never, NoBirths, User, UserEvent,
};
use bombay::prelude::Crash;
use bombay::{ActorFailureAssessment, App, MailAddr, RetirementAssessment};
use core::time::Duration;
use std::time::Instant;

#[derive(behavior_macros::Sends)]
struct ReminderSends<Absolute, Relative> {
    absolute: Absolute,
    relative: Relative,
}

struct ReminderBatch {
    absolute: Vec<ScheduleAt>,
    relative: Vec<ScheduleAfter>,
}

enum ReminderEvent {
    Command(User<MailAddr, ReminderBatch>),
    Elapsed(TimerElapsed),
}

impl UserEvent for ReminderEvent {
    type Addr = MailAddr;
    type Message = ReminderBatch;

    fn user(from: MailAddr, message: ReminderBatch) -> Self {
        Self::Command(User::new(from, message))
    }

    fn into_user(self) -> Result<User<MailAddr, ReminderBatch>, Self> {
        match self {
            Self::Command(command) => Ok(command),
            elapsed @ Self::Elapsed(_) => Err(elapsed),
        }
    }
}

impl InjectEvent<TimerElapsed, Here> for ReminderEvent {
    fn inject_at(elapsed: TimerElapsed) -> Self {
        assert_ne!(elapsed.id, TimerId(2), "reminder event conversion failed");
        Self::Elapsed(elapsed)
    }
}

struct Reminders {
    notes: Box<[u8]>,
}

impl BehaviorBase for Reminders {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for Reminders {
    type Protocol = MessageProtocol<MailAddr, ReminderBatch>;
    type Event = ReminderEvent;
    type Sends = ReminderSends<InterpreterRequests<ScheduleAt>, InterpreterRequests<ScheduleAfter>>;
    type Birth = NoBirths;
    type Ph = Never;
    type Error = Never;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            ReminderEvent::Command(command) => Ok(Actions {
                sends: ReminderSends {
                    absolute: InterpreterRequests::new(command.message.absolute),
                    relative: InterpreterRequests::new(command.message.relative),
                },
                ..Actions::cont()
            }),
            ReminderEvent::Elapsed(elapsed) => {
                self.notes[0] = u8::try_from(elapsed.id.0).expect("fixture timer IDs fit");
                Ok(Actions::stop())
            }
        }
    }
}

#[derive(Clone, Copy)]
enum ReminderClock {
    Absolute,
    Relative,
}

async fn conversion_panic_crashes_the_actor(clock: ReminderClock) {
    let deadline = Instant::now() + Duration::from_hours(24);
    let independent_absolute = ScheduleAt::new(TimerId(4), TimerGeneration(31), deadline);
    let independent = ScheduleAfter::new(TimerId(4), TimerGeneration(29), Duration::ZERO);
    let request = match clock {
        ReminderClock::Absolute => ReminderBatch {
            absolute: vec![
                ScheduleAt::new(TimerId(1), TimerGeneration(7), deadline),
                ScheduleAt::new(TimerId(2), TimerGeneration(11), deadline),
                ScheduleAt::new(TimerId(3), TimerGeneration(13), deadline),
            ],
            relative: vec![independent],
        },
        ReminderClock::Relative => ReminderBatch {
            absolute: vec![independent_absolute],
            relative: vec![
                ScheduleAfter::new(TimerId(1), TimerGeneration(17), Duration::from_hours(24)),
                ScheduleAfter::new(TimerId(2), TimerGeneration(19), Duration::from_hours(24)),
                ScheduleAfter::new(TimerId(3), TimerGeneration(23), Duration::from_hours(24)),
            ],
        },
    };
    let app = App::begin()
        .open()
        .await
        .expect("an application without registrations starts");
    let mut app = app
        .ready()
        .await
        .expect("an application without registrations starts");
    let root = app
        .launch(
            Reminders {
                notes: Box::from([31, 37]),
            }
            .stop_on_shutdown(),
        )
        .await
        .expect("the reminders actor starts");
    let sender = app
        .external::<MessageProtocol<MailAddr, Never>>()
        .expect("the batch sender exists");
    within(sender.send(&root.established_recipient(), request))
        .await
        .unwrap_or_else(|_| panic!("the exact timer batch is admitted"));
    let termination = within(root.termination()).await;
    assert_eq!(termination, Err(Crash::Panicked));
    let report = retired(app).await;
    let [reminders] = report.actors() else {
        panic!("the launched reminders actor is the application's only actor");
    };
    assert_eq!(reminders.address(), root.address());
    assert_eq!(
        reminders.retirement().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        reminders.retirement().failures(),
        ActorFailureAssessment::FailuresFound
    );
}

#[tokio::test(flavor = "current_thread")]
async fn absolute_timer_conversion_panic_crashes_the_actor_and_reports_its_failure() {
    conversion_panic_crashes_the_actor(ReminderClock::Absolute).await;
}

#[tokio::test(flavor = "current_thread")]
async fn relative_timer_conversion_panic_crashes_the_actor_and_reports_its_failure() {
    conversion_panic_crashes_the_actor(ReminderClock::Relative).await;
}
