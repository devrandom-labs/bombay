mod application_support;

use application_support::{retired_clean, within};
use behavior_actors::{ScheduleAfter, TimerElapsed, TimerGeneration};
use bombay::behavior::{
    Behavior, BehaviorBase, EventLayer, InterpreterRequests, MessageProtocol, Never, NoBirths,
    Protocol, SendLayer, User,
};
use bombay::prelude::*;
use bombay::{
    ActorEndpoint, ActorFailureAssessment, LaunchError, LaunchPhase, RetirementAssessment,
};
use core::time::Duration;

#[derive(Debug, PartialEq, Eq)]
enum SessionNotice {
    Reminder,
    Warning,
    Expired,
}

struct Session {
    recipient: EstablishedRecipient<MessageProtocol<MailAddr, SessionNotice>>,
}

#[bombay::actor(
    sends = pub(crate) {
        notices: Vec<EstablishedDelivery<MessageProtocol<MailAddr, SessionNotice>>>
    },
)]
impl Session {
    #[allow(
        clippy::unused_self,
        reason = "this timer-only actor has no inhabited user-message lane"
    )]
    fn receive(&mut self, message: Never) -> BehaviorActed<Self> {
        match message {}
    }
}

async fn started() -> RunningApp {
    let app = App::begin()
        .open()
        .await
        .expect("an application without registrations starts");
    app.ready()
        .await
        .expect("an application without registrations starts")
}

/// Wait for the timer-driven actor to stop itself, retire the application
/// clean and return every notice the observer received, in order.
async fn notices_through_retirement<P: Protocol<Addr = MailAddr>>(
    app: RunningApp,
    root: &ActorEndpoint<P>,
    mut observer: ExternalActor<MessageProtocol<MailAddr, SessionNotice>>,
) -> Vec<SessionNotice> {
    let termination = within(root.termination()).await;
    assert_eq!(termination, Ok(Exit::Normal));
    let report = retired_clean(app).await;
    let [session] = report.actors() else {
        panic!("the launched session is the application's only actor");
    };
    assert_eq!(session.address(), root.address());
    observer.close_admission();
    let mut notices = Vec::new();
    while let Some(notice) = observer.receive().await {
        assert_eq!(notice.from, root.address());
        notices.push(notice.message);
    }
    notices
}

#[tokio::test(flavor = "current_thread")]
async fn independent_timers_preserve_every_wrapper_notice_and_complete_retirement() {
    let mut app = started().await;
    let observer = app
        .external::<MessageProtocol<MailAddr, SessionNotice>>()
        .expect("the session's actual notice recipient is established before construction");
    let session = Session {
        recipient: observer.recipient(),
    }
    .with_one_shot(Duration::ZERO, |session| {
        Actions::cont().with_send(EstablishedDelivery::new(
            session.recipient.clone(),
            SessionNotice::Reminder,
        ))
    })
    .with_one_shot(Duration::ZERO, |session| {
        Actions::cont().with_send(EstablishedDelivery::new(
            session.base().recipient.clone(),
            SessionNotice::Warning,
        ))
    })
    .with_periodic(Duration::ZERO, |session| {
        Actions::stop().with_send(EstablishedDelivery::new(
            session.base().recipient.clone(),
            SessionNotice::Expired,
        ))
    })
    .stop_on_shutdown();
    let root = app
        .launch(session)
        .await
        .expect("the session starts on the running application");
    let notices = notices_through_retirement(app, &root, observer).await;
    assert_eq!(
        notices,
        [
            SessionNotice::Reminder,
            SessionNotice::Warning,
            SessionNotice::Expired
        ]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn equal_timer_ids_replace_the_inner_schedule_without_fabricating_its_notice() {
    let mut app = started().await;
    let observer = app
        .external::<MessageProtocol<MailAddr, SessionNotice>>()
        .expect("the actual observer preserves every accepted notice");
    let session = NamedSession {
        recipient: observer.recipient(),
    }
    .stop_on_shutdown();
    let root = app
        .launch(session)
        .await
        .expect("the named session starts on the running application");
    let notices = notices_through_retirement(app, &root, observer).await;
    // This is the existing explicit-ID replacement law, and the falsifier of
    // assigning one hidden fixed ID to independently declared timer wrappers.
    assert_eq!(notices, [SessionNotice::Warning, SessionNotice::Expired]);
}

// This advanced control emits explicitly named effects; ordinary decorations
// above never ask callers for a timer name.
struct NamedSession {
    recipient: EstablishedRecipient<MessageProtocol<MailAddr, SessionNotice>>,
}

impl Protocol for NamedSession {
    type Addr = MailAddr;
    type Msg = Never;
}

impl BehaviorBase for NamedSession {
    type Base = Self;
    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for NamedSession {
    type Protocol = Self;
    type Event = EventLayer<TimerElapsed, EventLayer<TimerElapsed, User<MailAddr, Never>>>;
    type Sends = SendLayer<
        InterpreterRequests<ScheduleAfter>,
        SendLayer<InterpreterRequests<ScheduleAfter>, SessionSends>,
    >;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn init(&mut self, _: bombay::behavior::InitializationTurn) -> BehaviorActed<Self> {
        // The inner reminder port schedules first. The outer warning port
        // deliberately replaces that same actor-local name across ingress paths.
        Ok(Actions::new(
            SendLayer::new(
                InterpreterRequests::new(vec![
                    ScheduleAfter::new(TimerId(1), TimerGeneration(1), Duration::ZERO),
                    ScheduleAfter::new(TimerId(3), TimerGeneration(0), Duration::ZERO),
                ]),
                SendLayer::new(
                    InterpreterRequests::one(ScheduleAfter::new(
                        TimerId(1),
                        TimerGeneration(0),
                        Duration::ZERO,
                    )),
                    SessionSends {
                        notices: Vec::new(),
                    },
                ),
            ),
            bombay::behavior::Creations::empty(),
            Step::Continue,
        ))
    }

    fn transition(
        &mut self,
        _: bombay::behavior::ActiveTurn,
        event: Self::Event,
    ) -> BehaviorActed<Self> {
        let (notice, actions) = match event {
            EventLayer::Inner(EventLayer::Owned(TimerElapsed {
                id: TimerId(1),
                generation: TimerGeneration(0),
            })) => (SessionNotice::Reminder, Actions::cont()),
            EventLayer::Owned(TimerElapsed {
                id: TimerId(1),
                generation: TimerGeneration(1),
            }) => (SessionNotice::Warning, Actions::cont()),
            EventLayer::Owned(TimerElapsed {
                id: TimerId(3),
                generation: TimerGeneration(0),
            }) => (SessionNotice::Expired, Actions::stop()),
            EventLayer::Owned(_) | EventLayer::Inner(EventLayer::Owned(_)) => {
                return Ok(Actions::cont());
            }
            EventLayer::Inner(EventLayer::Inner(user)) => match user.message {},
        };
        Ok(actions.with_send(EstablishedDelivery::new(self.recipient.clone(), notice)))
    }
}

struct Appointment {
    recipient: EstablishedRecipient<MessageProtocol<MailAddr, SessionNotice>>,
}

#[bombay::actor(message = Never, sends = pub(crate) {
    notices: Vec<EstablishedDelivery<MessageProtocol<MailAddr, SessionNotice>>>
})]
impl Appointment {
    #[expect(
        clippy::unnecessary_wraps,
        reason = "the actor initializer uses the owning controlled-error Behavior result"
    )]
    fn init(&mut self) -> BehaviorActed<Self> {
        Ok(Actions::cont().with_send(EstablishedDelivery::new(
            self.recipient.clone(),
            SessionNotice::Reminder,
        )))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn rejected_owned_timer_refuses_the_launch_and_keeps_the_accepted_prefix_notice() {
    let mut app = started().await;
    let mut observer = app
        .external::<MessageProtocol<MailAddr, SessionNotice>>()
        .expect("the original notice recipient is established before initialization");
    let appointment = Appointment {
        recipient: observer.recipient(),
    }
    .with_one_shot(Duration::MAX, |appointment| {
        Actions::stop().with_send(EstablishedDelivery::new(
            appointment.recipient.clone(),
            SessionNotice::Expired,
        ))
    })
    .with_one_shot(Duration::ZERO, |appointment| {
        Actions::stop().with_send(EstablishedDelivery::new(
            appointment.base().recipient.clone(),
            SessionNotice::Warning,
        ))
    })
    .stop_on_shutdown();
    let refused = within(app.launch(appointment)).await;
    // A refused initialization cannot grant the application a running actor.
    let Err(LaunchError::Actor { phase, retirement }) = refused else {
        panic!("the overflowing timer deadline refuses the launch");
    };
    // The behavior's own initialization succeeded; its refused timer effect
    // ended the actor before its reference was published.
    assert_eq!(phase, LaunchPhase::Unpublished);
    assert_eq!(retirement.retirement(), RetirementAssessment::Established);
    assert_eq!(retirement.failures(), ActorFailureAssessment::FailuresFound);
    let report = retired_clean(app).await;
    assert_eq!(report.actors().len(), 0);
    observer.close_admission();
    let notice = observer
        .receive()
        .await
        .expect("the accepted prefix notice is independently received");
    assert_eq!(notice.message, SessionNotice::Reminder);
    let remaining = observer.receive().await;
    assert!(remaining.is_none());
}
