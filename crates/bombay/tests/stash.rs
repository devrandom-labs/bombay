mod application_support;

use application_support::{retired, within};
use bombay::actors::ActorExt as _;
use bombay::behavior::{MessageProtocol, Never};
use bombay::composition::{MessageAdapter, StashRoute, UnlimitedStash};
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

#[tokio::test(flavor = "current_thread")]
async fn stashed_invoices_are_never_paid_through_shutdown() {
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
    let mut customer = app
        .external::<MessageProtocol<MailAddr, Payment>>()
        .expect("the payment recipient exists");
    // Payments are paused when shutdown arrives. Their original invoices
    // belong to the retired stash or the unread mailbox, never to a payment.
    let root = app
        .launch(
            UnlimitedStash::new(
                MessageAdapter::new(customer.recipient(), payment),
                |_, _| StashRoute::Stash,
            )
            .stop_on_shutdown(),
        )
        .await
        .expect("the paused payment actor starts");
    let invoices = root.established_recipient();
    let first_sender = app
        .external::<MessageProtocol<MailAddr, Never>>()
        .expect("the first customer exists");
    let second_sender = app
        .external::<MessageProtocol<MailAddr, Never>>()
        .expect("the second customer exists");
    assert_ne!(first_sender.address(), second_sender.address());
    // Three admitted inputs exceed the verified two-slot mailbox, requiring
    // execution to acquire at least the first invoice.
    for (sender, number, dollars, receipt) in [
        (&first_sender, 7, 19, [31, 37]),
        (&second_sender, 23, 29, [41, 43]),
        (&first_sender, 47, 53, [59, 61]),
    ] {
        within(sender.send(
            &invoices,
            Invoice {
                number,
                dollars,
                receipt: Box::new(receipt),
            },
        ))
        .await
        .expect("the live stash admits each invoice");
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
    assert_eq!(
        stash.retirement().failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    customer.close_admission();
    if let Some(reply) = customer.receive().await {
        let Payment {
            number,
            cents,
            receipt,
        } = reply.message;
        panic!("paused invoice {number} unexpectedly paid {cents} cents with {receipt:?}");
    }
}
