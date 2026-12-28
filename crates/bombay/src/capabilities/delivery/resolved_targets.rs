use core::convert::Infallible;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::sync::Arc;
use std::thread;

use behavior::{
    ActiveTurn, Behavior, BehaviorActed, Delivery, Here, InterpretItem, ItemSettlement,
    LogicalDeliveryReason, MessageProtocol, Never, NoBirths, Offer, OfferOutcome, OfferRejection,
    Offers, Recipient, ReplyRoute, User,
};
use bombay_address::Lease;
use communication::{Config, Consumer, ControlSender, Mailbox, Received, mailbox_channel};
use tokio::runtime;
use tokio::sync::oneshot;
use tokio::time;

use crate::MailboxCapacity;
use crate::address::{ApplicationAddresses, MailAddr};
use crate::capabilities::children::{ChildBindings, ChildBindingsIn};
use crate::capabilities::{ApplicationCapabilities, ApplicationCapabilityInputs, NoParent};
use crate::local::endpoint::ActorRef;
use crate::local::ingress::{Admission, AdmissionClosure};
use crate::local::observation::TerminationObservations;
use crate::local::reports::LocalTerminalReports;
use crate::local::timers::LocalTimers;
use crate::observe::{self, Publisher};
use crate::termination::Termination;
use crate::topology::AppSpaces;

type Note = MessageProtocol<MailAddr, u64>;

struct Notifier;

impl Behavior for Notifier {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = User<MailAddr, Never>;
    type Sends = Vec<Delivery<Note>>;
    type Ph = Never;
    type Error = Infallible;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {}
    }
}

type NotifierCapabilities =
    ApplicationCapabilities<Notifier, AppSpaces, NoParent, ChildBindings<Notifier>>;

fn notifier(spaces: &Arc<AppSpaces>) -> NotifierCapabilities {
    let Mailbox { control, .. } =
        mailbox_channel::<User<MailAddr, Never>, User<MailAddr, Never>>(Config::new(1));
    let (terminal, _terminal_reports) = oneshot::channel();
    NotifierCapabilities::new_with_bindings(
        ApplicationCapabilityInputs {
            address: MailAddr(1),
            actor_spaces: Arc::clone(spaces),
            allocations: ApplicationAddresses::new(),
            mailbox_capacity: MailboxCapacity::default(),
            control,
            timers: LocalTimers::new(),
            observations: TerminationObservations::new(),
            terminal_reports: LocalTerminalReports::new(terminal),
        },
        ChildBindingsIn::<Notifier, AppSpaces>::new_in(spaces.as_ref()),
    )
}

/// The smallest ring Communication allocates.
const LISTENER_SLOTS: usize = 2;

/// A registered recipient and everything that keeps it reachable.
struct Listener {
    endpoint: ActorRef<Note>,
    received: Consumer<Never, User<MailAddr, u64>>,
    admission: Arc<Admission<User<MailAddr, u64>>>,
    _registration: Lease<MailAddr, ActorRef<Note>>,
    _control: ControlSender<Never>,
    _termination: Publisher<Termination<MailAddr>>,
}

impl Listener {
    fn register(spaces: &AppSpaces, address: MailAddr) -> Self {
        let Mailbox {
            control,
            owner,
            actor_ref,
            consumer,
        } = mailbox_channel::<Never, User<MailAddr, u64>>(Config::new(LISTENER_SLOTS));
        let admission = Arc::new(Admission::new(owner));
        let (termination, observation) = observe::pair();
        let endpoint =
            ActorRef::external(address, actor_ref, Arc::downgrade(&admission), observation);
        let registration = spaces
            .of::<Note>()
            .try_claim(address, endpoint.clone())
            .expect("the address is vacant");
        Self {
            endpoint,
            received: consumer,
            admission,
            _registration: registration,
            _control: control,
            _termination: termination,
        }
    }

    async fn next_message(&mut self) -> u64 {
        match self.received.recv().await {
            Some(Received::User { item, .. }) => item.message,
            Some(Received::Control(never)) => match never {},
            Some(Received::UserLaneClosed) | None => panic!("the listener's mailbox is open"),
        }
    }
}

async fn deliver(
    notifier: &mut NotifierCapabilities,
    to: MailAddr,
    message: u64,
) -> ItemSettlement<Delivery<Note>, (), LogicalDeliveryReason, Never> {
    let mut input = Some(Delivery::new(Recipient::global(to), message));
    let mut settlement = None;
    InterpretItem::<Delivery<Note>, User<MailAddr, Never>, Here>::interpret_item(
        notifier,
        &mut input,
        &mut settlement,
    )
    .await;
    settlement.expect("a delivery settles")
}

#[tokio::test]
async fn send_path_takes_no_registry_lock() {
    let spaces = Arc::new(AppSpaces::default());
    let mut listener = Listener::register(&spaces, MailAddr(2));
    let mut notifier = notifier(&spaces);
    let (finished, sends) = oneshot::channel();
    let locked = spaces.write_lock_for_test();

    // A send that took the registry lock would wait for the guard above, so the
    // sends run on their own thread and the test bounds how long it waits.
    let sender = thread::spawn(move || {
        runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime without drivers builds")
            .block_on(async {
                for message in 0..10_000 {
                    let settlement = deliver(&mut notifier, MailAddr(2), message).await;
                    assert!(matches!(settlement, ItemSettlement::Accepted(())));
                    assert_eq!(listener.next_message().await, message);
                }
            });
        // A failed send drops the channel, so the wait below ends either way.
        let _abandoned: Result<(), ()> = finished.send(());
    });
    let outcome = time::timeout(Duration::from_secs(30), sends).await;
    drop(locked);

    sender.join().expect("every send reached the listener");
    assert_eq!(outcome, Ok(Ok(())));
}

#[tokio::test]
async fn a_constructed_actor_reaches_a_recipient_registered_later() {
    let spaces = Arc::new(AppSpaces::default());
    let mut notifier = notifier(&spaces);
    let absent = deliver(&mut notifier, MailAddr(2), 1).await;
    let mut listener = Listener::register(&spaces, MailAddr(2));
    let present = deliver(&mut notifier, MailAddr(2), 2).await;

    assert!(matches!(
        absent,
        ItemSettlement::Rejected {
            item: Delivery { message: 1, .. },
            reason: LogicalDeliveryReason::UnknownAddress,
        }
    ));
    assert!(matches!(present, ItemSettlement::Accepted(())));
    assert_eq!(listener.next_message().await, 2);
}

#[tokio::test]
async fn offers_make_one_attempt_each_and_report_every_outcome_in_order() {
    const TAG: NonZeroUsize = NonZeroUsize::MIN;
    let spaces = Arc::new(AppSpaces::default());
    let mut open = Listener::register(&spaces, MailAddr(2));
    let closed = Listener::register(&spaces, MailAddr(3));
    let closure = closed.admission.close();
    assert!(matches!(closure, AdmissionClosure::Closed));
    let mut notifier = notifier(&spaces);
    let logical = |address, message| Offer {
        to: ReplyRoute::Logical(Recipient::global(MailAddr(address))),
        message,
    };
    let mut input = Some(Offers {
        tag: TAG,
        offers: vec![
            logical(4, 10),
            logical(2, 11),
            Offer {
                to: ReplyRoute::Established(open.endpoint.established_recipient()),
                message: 12,
            },
            logical(2, 13),
            logical(3, 14),
        ],
    });
    let mut settlement = None;

    InterpretItem::<Offers<Note, NonZeroUsize>, User<MailAddr, Never>, Here>::interpret_item(
        &mut notifier,
        &mut input,
        &mut settlement,
    )
    .await;

    let Some(ItemSettlement::Accepted(settled)) = settlement else {
        panic!("offers always settle as accepted");
    };
    assert_eq!(settled.tag, TAG);
    let outcomes = settled
        .outcomes
        .iter()
        .map(|OfferOutcome { to, result }| (*to, *result))
        .collect::<Vec<_>>();
    assert_eq!(
        outcomes,
        [
            (MailAddr(4), Err(OfferRejection::UnknownAddress)),
            (MailAddr(2), Ok(())),
            (MailAddr(2), Ok(())),
            (MailAddr(2), Err(OfferRejection::RecipientFull)),
            (MailAddr(3), Err(OfferRejection::ClosedRecipient)),
        ]
    );
    assert_eq!(open.next_message().await, 11);
    assert_eq!(open.next_message().await, 12);
}
