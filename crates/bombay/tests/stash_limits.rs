mod application_support;

use application_support::{retired, within};
use bombay::actors::ActorExt as _;
use bombay::behavior::{
    Actions, BehaviorActed, EstablishedDelivery, EstablishedRecipient, MessageProtocol, Never, User,
};
use bombay::composition::{MessageAdapter, StashRoute, UnlimitedStash};
use bombay::prelude::Crash;
use bombay::{ActorFailureAssessment, App, MailAddr, MailboxCapacity, RetirementAssessment};

struct Invoice {
    number: u64,
    dollars: u64,
    receipt: Box<[u8; 2]>,
}

struct Payment {
    number: u64,
    cents: u64,
    receipt: Box<[u8; 2]>,
}

fn payment(invoice: Invoice) -> Payment {
    Payment {
        number: invoice.number,
        cents: invoice.dollars * 100,
        receipt: invoice.receipt,
    }
}

#[derive(Clone, Copy)]
enum Customer {
    Waiting,
    Closed,
}

#[test]
fn finite_stashes_preserve_static_capabilities() {
    let cases = trybuild::TestCases::new();
    cases.pass("tests/compile/pass/stash.rs");
    cases.compile_fail("tests/compile/fail/stash/message.rs");
    cases.compile_fail("tests/compile/fail/stash/address.rs");
    cases.compile_fail("tests/compile/fail/stash_requires_infallible_error.rs");
    cases.compile_fail("tests/compile/fail/stash_requires_closed_phase.rs");
}

#[tokio::test(flavor = "current_thread")]
async fn a_customer_receives_every_refused_invoice_with_its_original_sender() {
    invoices(Customer::Waiting).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_closed_customer_leaves_refused_invoices_as_retirement_failures() {
    invoices(Customer::Closed).await;
}

#[expect(
    clippy::too_many_lines,
    reason = "One joined journey accounts for every original input through refusal and retirement."
)]
#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn invoices(mode: Customer) {
    let capacity = MailboxCapacity::new(2).expect("two effective invoice slots");
    assert_eq!(capacity.get(), 2);
    let app = App::begin()
        .mailbox_capacity(capacity)
        .open()
        .await
        .expect("an application without registrations starts");
    let mut app = app
        .ready()
        .await
        .expect("an application without registrations starts");
    let mut refused = app
        .external::<MessageProtocol<MailAddr, User<MailAddr, Invoice>>>()
        .expect("the refused-invoice recipient is established");
    if let Customer::Closed = mode {
        refused.close_admission();
    }
    let mut payments = app
        .external::<MessageProtocol<MailAddr, Payment>>()
        .expect("the payment recipient is independently established");
    let first = Box::new([31, 37]);
    let second = Box::new([41, 43]);
    let third = Box::new([59, 61]);
    let fourth = Box::new([67, 71]);
    let expected = [
        (23, 29, [41, 43], second.as_ptr()),
        (47, 53, [59, 61], third.as_ptr()),
        (73, 79, [67, 71], fourth.as_ptr()),
    ];
    let root = app
        .launch(
            MessageAdapter::new(payments.recipient(), payment)
                .with_stash(1, refused.recipient(), |_, _| StashRoute::Stash)
                .stop_on_shutdown(),
        )
        .await
        .expect("the finite stash starts");
    let target = root.established_recipient();
    let first_sender = app
        .external::<MessageProtocol<MailAddr, Never>>()
        .expect("the first customer exists");
    let second_sender = app
        .external::<MessageProtocol<MailAddr, Never>>()
        .expect("the second customer exists");
    let origins = [first_sender.address(), second_sender.address()];
    assert_ne!(origins[0], origins[1]);
    // Four admissions into a verified two-slot mailbox force at least two
    // acquisitions: one held invoice and one refused invoice.
    for (sender, number, dollars, receipt) in [
        (&first_sender, 7, 19, first),
        (&second_sender, 23, 29, second),
        (&first_sender, 47, 53, third),
        (&second_sender, 73, 79, fourth),
    ] {
        within(sender.send(
            &target,
            Invoice {
                number,
                dollars,
                receipt,
            },
        ))
        .await
        .expect("the live stash admits each invoice");
    }
    let mut received = Vec::new();
    if let Customer::Waiting = mode {
        for _ in 0..3 {
            let delivery = within(refused.receive())
                .await
                .expect("the actual refusal arrives");
            received.push(delivery);
        }
    }
    let report = retired(app).await;
    let [stash] = report.actors() else {
        panic!("the launched stash is the application's only actor");
    };
    assert_eq!(stash.address(), root.address());
    assert_eq!(
        stash.retirement().retirement(),
        RetirementAssessment::Established
    );
    match mode {
        Customer::Closed => {
            assert!(received.is_empty());
            assert_eq!(
                stash.retirement().failures(),
                ActorFailureAssessment::FailuresFound
            );
        }
        Customer::Waiting => {
            assert_eq!(
                stash.retirement().failures(),
                ActorFailureAssessment::NoFailuresFound
            );
            assert_eq!(received.len(), expected.len());
            for ((delivery, (number, dollars, bytes, allocation)), original) in received
                .into_iter()
                .zip(expected)
                .zip([origins[1], origins[0], origins[1]])
            {
                assert_eq!(delivery.from, root.address());
                let input = delivery.message;
                assert_eq!(input.from, original);
                assert_eq!(input.message.number, number);
                assert_eq!(input.message.dollars, dollars);
                assert_eq!(*input.message.receipt, bytes);
                assert_eq!(input.message.receipt.as_ptr(), allocation);
            }
        }
    }
    refused.close_admission();
    let unexpected = refused.receive().await;
    assert!(unexpected.is_none());
    payments.close_admission();
    if let Some(delivery) = payments.receive().await {
        let Payment {
            number,
            cents,
            receipt,
        } = delivery.message;
        panic!("paused invoice {number} unexpectedly paid {cents} cents with {receipt:?}");
    }
}

#[derive(Debug, PartialEq, Eq)]
enum LedgerState {
    Closed,
    Open,
}

struct Ledger {
    state: LedgerState,
    booked: EstablishedRecipient<MessageProtocol<MailAddr, u64>>,
}

enum LedgerCommand {
    Invoice(u64),
    Open,
}

#[bombay::actor(sends = pub(crate) {
    bookings: Vec<EstablishedDelivery<MessageProtocol<MailAddr, u64>>>
})]
#[allow(
    clippy::unnecessary_wraps,
    reason = "The actor contract returns Actions through its typed success carrier."
)]
impl Ledger {
    fn receive(&mut self, command: LedgerCommand) -> BehaviorActed<Self> {
        match command {
            LedgerCommand::Open => {
                self.state = LedgerState::Open;
                Ok(Actions::cont())
            }
            LedgerCommand::Invoice(number) => Ok(
                Actions::cont().with_send(EstablishedDelivery::new(self.booked.clone(), number))
            ),
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_replay_selector_panic_crashes_before_booking_any_held_invoice() {
    let app = App::begin()
        .open()
        .await
        .expect("an application without registrations starts");
    let mut app = app
        .ready()
        .await
        .expect("an application without registrations starts");
    let mut bookings = app
        .external::<MessageProtocol<MailAddr, u64>>()
        .expect("the booking recipient exists");
    let ledger = Ledger {
        state: LedgerState::Closed,
        booked: bookings.recipient(),
    };
    let root = app
        .launch(
            UnlimitedStash::new(ledger, |ledger, command| match command {
                LedgerCommand::Open => StashRoute::Release,
                LedgerCommand::Invoice(_) => match ledger.state {
                    LedgerState::Closed => StashRoute::Stash,
                    LedgerState::Open => {
                        panic!("the replay selector failed while only borrowing an invoice")
                    }
                },
            })
            .stop_on_shutdown(),
        )
        .await
        .expect("the ledger starts");
    let target = root.established_recipient();
    let first_sender = app
        .external::<MessageProtocol<MailAddr, Never>>()
        .expect("the first customer exists");
    let second_sender = app
        .external::<MessageProtocol<MailAddr, Never>>()
        .expect("the second customer exists");
    assert_ne!(first_sender.address(), second_sender.address());
    // All three inputs share one user mailbox. Open cannot execute until the
    // two preceding invoices have reached the stash.
    for (sender, command) in [
        (&first_sender, LedgerCommand::Invoice(7)),
        (&second_sender, LedgerCommand::Invoice(23)),
        (&first_sender, LedgerCommand::Open),
    ] {
        within(sender.send(&target, command))
            .await
            .expect("the live ledger admits each command");
    }
    let termination = within(root.termination()).await;
    assert_eq!(termination, Err(Crash::Panicked));
    let report = retired(app).await;
    let [ledger] = report.actors() else {
        panic!("the launched ledger is the application's only actor");
    };
    assert_eq!(ledger.address(), root.address());
    assert_eq!(
        ledger.retirement().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        ledger.retirement().failures(),
        ActorFailureAssessment::FailuresFound
    );
    bookings.close_admission();
    let booked = bookings.receive().await;
    assert!(booked.is_none());
}
