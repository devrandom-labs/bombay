//! Public application trace: preload ingress before arming already-due timers.
mod application_support;

use application_support::{retired_clean, within};
use behavior_actors::{Exit, ScheduleAt, TimerElapsed, TimerGeneration, TimerId};
use bombay::actors::ActorExt;
use bombay::behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, Here, InjectEvent,
    InterpreterRequests, MessageProtocol, Never, NoBirths, User, UserEvent,
};
use bombay::{App, MailAddr};
use core::mem;
use std::sync::mpsc;
use std::time::{Duration, Instant};

#[derive(Debug)]
enum FloodInput {
    Arm,
    Message(Box<u64>),
}

enum FloodEvent {
    Input(User<MailAddr, FloodInput>),
    Timer(TimerElapsed),
}

impl UserEvent for FloodEvent {
    type Addr = MailAddr;
    type Message = FloodInput;
    fn user(from: MailAddr, message: FloodInput) -> Self {
        Self::Input(User::new(from, message))
    }
    fn into_user(self) -> Result<User<MailAddr, FloodInput>, Self> {
        match self {
            Self::Input(input) => Ok(input),
            event @ Self::Timer(_) => Err(event),
        }
    }
}

impl InjectEvent<TimerElapsed, Here> for FloodEvent {
    fn inject_at(event: TimerElapsed) -> Self {
        Self::Timer(event)
    }
}

#[derive(Clone, Copy, Debug)]
enum Service {
    Mailbox,
    Timer,
}

/// Everything the actor served, handed to the test with its final turn.
#[derive(Default)]
struct Served {
    trace: Vec<Service>,
    #[expect(
        clippy::vec_box,
        reason = "retain independently allocated original messages as custody evidence"
    )]
    messages: Vec<Box<u64>>,
    timers: Vec<TimerElapsed>,
}

struct Flood {
    deadline: Instant,
    counts: [u64; 2],
    served: Served,
    completed: mpsc::SyncSender<Served>,
}

impl BehaviorBase for Flood {
    type Base = Self;
    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for Flood {
    type Protocol = MessageProtocol<MailAddr, FloodInput>;
    type Event = FloodEvent;
    type Sends = InterpreterRequests<ScheduleAt>;
    type Ph = Never;
    type Birth = NoBirths;
    type Error = Never;

    fn transition(&mut self, _: ActiveTurn, event: FloodEvent) -> BehaviorActed<Self> {
        match event {
            FloodEvent::Input(User {
                message: FloodInput::Arm,
                ..
            }) => {
                let mut actions = Actions::cont();
                for sequence in 0..self.counts[1] {
                    actions = actions.with_send(ScheduleAt::new(
                        TimerId(sequence),
                        TimerGeneration(1),
                        self.deadline,
                    ));
                }
                return Ok(actions);
            }
            FloodEvent::Input(User {
                message: FloodInput::Message(message),
                ..
            }) => {
                self.served.trace.push(Service::Mailbox);
                self.served.messages.push(message);
            }
            FloodEvent::Timer(event) => {
                self.served.trace.push(Service::Timer);
                self.served.timers.push(event);
            }
        }
        Ok(
            if self.served.trace.len() as u64 == self.counts.iter().sum::<u64>() {
                self.completed
                    .try_send(mem::take(&mut self.served))
                    .expect("the test awaits the complete served trace");
                Actions::stop()
            } else {
                Actions::cont()
            },
        )
    }
}

#[tokio::test(flavor = "current_thread")]
async fn actual_actor_bounds_both_sources_and_returns_every_original_payload() {
    for counts in [[256, 256], [512, 1], [1, 512]] {
        let messages = (0..counts[0]).map(Box::new).collect::<Vec<_>>();
        let allocations = messages
            .iter()
            .map(|message| (&raw const **message) as usize)
            .collect::<Vec<_>>();
        let (completed, served) = mpsc::sync_channel(1);
        let flood = Flood {
            deadline: Instant::now().checked_sub(Duration::from_secs(1)).unwrap(),
            counts,
            served: Served::default(),
            completed,
        };
        let app = App::begin().open().await.expect("the application starts");
        let mut app = app.ready().await.expect("the application starts");
        let root = app
            .launch(flood.stop_on_shutdown())
            .await
            .expect("the flooded actor launches");
        let sender = app
            .external::<MessageProtocol<MailAddr, Never>>()
            .expect("the actual sender identity");
        let target = root.established_recipient();
        // These synchronous admissions cannot yield to the actor on this
        // current-thread host. Arm is first; the full flood follows it.
        sender.try_send(&target, FloodInput::Arm).unwrap();
        for message in messages {
            sender
                .try_send(&target, FloodInput::Message(message))
                .unwrap();
        }
        let termination = within(root.termination()).await;
        assert_eq!(termination, Ok(Exit::Normal));
        let flood = served
            .try_recv()
            .expect("the stopped actor handed over its complete trace");
        let report = retired_clean(app).await;
        assert_eq!(report.actors().len(), 1);
        assert_eq!(report.actors()[0].address(), root.address());
        assert_eq!(flood.trace.len() as u64, counts.iter().sum::<u64>());
        // Independent oracle: measure distances in the completed actor trace,
        // without reproducing the selector's cursor or rotation order.
        for (source, count) in counts.into_iter().enumerate() {
            let positions = flood
                .trace
                .iter()
                .enumerate()
                .filter_map(|(position, service)| {
                    let observed = match service {
                        Service::Mailbox => 0,
                        Service::Timer => 1,
                    };
                    (observed == source).then_some(position)
                })
                .collect::<Vec<_>>();
            assert_eq!(positions.len() as u64, count);
            assert!(
                positions[0] < 3,
                "ready source {source} missed its first bound"
            );
            assert!(
                positions.windows(2).all(|pair| pair[1] - pair[0] <= 3),
                "ready source {source} exceeded two intervening actor turns"
            );
        }
        assert_eq!(
            flood
                .messages
                .iter()
                .map(|message| **message)
                .collect::<Vec<_>>(),
            (0..counts[0]).collect::<Vec<_>>()
        );
        assert_eq!(
            flood
                .messages
                .iter()
                .map(|message| (&raw const **message) as usize)
                .collect::<Vec<_>>(),
            allocations
        );
        assert_eq!(
            flood.timers,
            (0..counts[1])
                .map(|sequence| TimerElapsed::new(TimerId(sequence), TimerGeneration(1)))
                .collect::<Vec<_>>()
        );
    }
}
