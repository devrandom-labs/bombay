use std::future::{Future, pending};
use std::io;
use std::time::Duration;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EstablishedDelivery,
    EstablishedRecipient, EventLayer, InterpreterRequests, MessageProtocol, Never, NoBirths,
    OwnedItem, SendLayer, User,
};
use communication::TrySendError;
use serde::{Deserialize, Serialize};
use timers::Expired;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;

use crate::actors::external::{AsyncRequest, Outcome};
use crate::ports::identity::CallerSession;
use crate::testing::{CapabilityHost, PendingCapability, capability_host};
use crate::{ApplicationScope, ApplicationSender, ExternalActor, MailAddr, MailboxCapacity};

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub(super) struct AttemptId(pub(super) u8);

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Effect {
    pub(super) attempt: AttemptId,
    pub(super) caller: CallerSession,
    pub(super) sequence: u64,
}

#[derive(Debug)]
enum Command {
    Increment(Effect),
    Read,
    Hold,
    Expire(Expiry),
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum Notice {
    Incremented(Effect),
    Ledger(Vec<Effect>),
    TimerExpired(Expiry),
}

#[derive(Debug)]
pub(super) struct Hold;

impl OwnedItem for Hold {
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
}

pub(super) type Ticket = PendingCapability<Hold, Never>;
pub(super) type Expiry = Expired<Duration, u8, u8>;

type Replies = MessageProtocol<MailAddr, Notice>;
type Commands = MessageProtocol<MailAddr, Command>;
type Event = EventLayer<Outcome<Hold, Never>, User<MailAddr, Command>>;

struct Counter {
    replies: EstablishedRecipient<Replies>,
    expirations: EstablishedRecipient<Replies>,
    ledger: Vec<Effect>,
}

impl BehaviorBase for Counter {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for Counter {
    type Protocol = Commands;
    type Event = Event;
    type Sends = SendLayer<
        InterpreterRequests<AsyncRequest<Hold, Never>>,
        Vec<EstablishedDelivery<Replies>>,
    >;
    type Ph = Never;
    type Birth = NoBirths;
    type Error = Never;

    fn transition(&mut self, _: ActiveTurn, event: Event) -> BehaviorActed<Self> {
        let EventLayer::Inner(User { message, .. }) = event else {
            return Ok(Actions::cont());
        };
        let notice = match message {
            Command::Increment(effect) => {
                self.ledger.push(effect.clone());
                Notice::Incremented(effect)
            }
            Command::Read => Notice::Ledger(self.ledger.clone()),
            Command::Hold => return Ok(Actions::cont().with_send(AsyncRequest::new(Hold))),
            Command::Expire(expiry) => {
                return Ok(Actions::cont().with_send(EstablishedDelivery::new(
                    self.expirations.clone(),
                    Notice::TimerExpired(expiry),
                )));
            }
        };
        Ok(Actions::cont().with_send(EstablishedDelivery::new(self.replies.clone(), notice)))
    }
}

pub(super) struct Native {
    runtime: Runtime,
    _application: JoinHandle<()>,
    sender: ApplicationSender<EstablishedRecipient<Commands>>,
    replies: ExternalActor<Replies>,
    expirations: ExternalActor<Replies>,
    requests: mpsc::Receiver<Ticket>,
    pub(super) root: MailAddr,
}

impl Native {
    pub(super) fn start(ledger: Vec<Effect>) -> Result<Self, io::Error> {
        let runtime = Builder::new_current_thread().enable_time().build()?;
        let mailbox = MailboxCapacity::new(2).expect("two native mailbox slots");
        let scope = ApplicationScope::new().mailbox_capacity(mailbox);
        let replies = scope.external::<Replies>().expect("root reply recipient");
        let expirations = scope.external::<Replies>().expect("timer reply recipient");
        let CapabilityHost {
            sender: capability,
            requests,
        } = capability_host(mailbox);
        let application = scope
            .with_root(Counter {
                replies: replies.recipient(),
                expirations: expirations.recipient(),
                ledger,
            })
            .with_interpreter(move || capability.clone());
        let (ready, opened) = oneshot::channel();
        let application = runtime.spawn(async move {
            let outcome = application
                .run_with(|app| async move {
                    let root = app.root().address();
                    let sender = app.sender().expect("native counter sender");
                    ready
                        .send((root, sender))
                        .unwrap_or_else(|_| panic!("fixture boot receiver alive"));
                    pending::<()>().await;
                })
                .await;
            drop(outcome);
        });
        let (root, sender) = wait(&runtime, opened).expect("native application started");
        Ok(Self {
            runtime,
            _application: application,
            sender,
            replies,
            expirations,
            requests,
            root,
        })
    }

    pub(super) fn admit(&self, command: Effect) -> Result<(), TrySendError<Effect>> {
        let result = self.sender.try_send(Command::Increment(command));
        match result {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(Command::Increment(effect))) => Err(TrySendError::Full(effect)),
            Err(TrySendError::Closed(Command::Increment(effect))) => {
                Err(TrySendError::Closed(effect))
            }
            Err(other) => panic!("native mailbox returned a different command: {other:?}"),
        }
    }

    pub(super) fn observe(&mut self) -> User<MailAddr, Notice> {
        wait(&self.runtime, self.replies.receive()).expect("counter reply")
    }

    pub(super) fn read(&mut self) -> User<MailAddr, Notice> {
        self.sender
            .try_send(Command::Read)
            .expect("read fits the selected mailbox");
        self.observe()
    }

    pub(super) fn hold(&mut self) -> Ticket {
        self.sender
            .try_send(Command::Hold)
            .expect("hold fits the selected mailbox");
        wait(&self.runtime, self.requests.recv()).expect("actor requested the held capability")
    }

    pub(super) fn expire(&mut self, expiry: Expiry) -> User<MailAddr, Expiry> {
        // Native work accepted before this tick keeps its FIFO order.
        let notice = wait(&self.runtime, async {
            self.sender
                .send(Command::Expire(expiry))
                .await
                .expect("native timer input");
            self.expirations
                .receive()
                .await
                .expect("actor observed the expiry")
        });
        let User {
            from,
            message: Notice::TimerExpired(expiry),
        } = notice
        else {
            panic!("only timer receipts use the expiry reply recipient");
        };
        User::new(from, expiry)
    }
}

fn wait<Value>(runtime: &Runtime, future: impl Future<Output = Value>) -> Value {
    runtime.block_on(async {
        timeout(Duration::from_secs(10), future)
            .await
            .expect("test watchdog: native turn did not settle")
    })
}
