mod application_support;

use application_support::{retired, retired_clean, within};
use bombay::actors::ActorExt as _;
use bombay::behavior::{MessageProtocol, Never};
use bombay::composition::MessageAdapter;
use bombay::{ActorFailureAssessment, App, MailAddr, MailboxCapacity, RetirementAssessment};

#[derive(Debug)]
struct Invoice {
    number: u64,
    dollars: u32,
    receipt: Box<[u8]>,
}

#[derive(Debug)]
struct Payment {
    invoice: u64,
    cents: u64,
    receipt: Box<[u8]>,
}

fn payment(invoice: Invoice) -> Payment {
    Payment {
        invoice: invoice.number,
        cents: u64::from(invoice.dollars) * 100,
        receipt: invoice.receipt,
    }
}

#[tokio::test(flavor = "current_thread")]
async fn one_adapter_name_maps_an_invoice_to_its_established_recipient() {
    let app = App::begin()
        .open()
        .await
        .expect("an application without registrations starts");
    let mut app = app
        .ready()
        .await
        .expect("an application without registrations starts");
    let mut customer = app
        .external::<MessageProtocol<MailAddr, Payment>>()
        .expect("the payment recipient is established before actor construction");
    let receipt: Box<[u8]> = Box::from([11, 13, 17]);
    let allocation = receipt.as_ptr();
    let root = app
        .launch(MessageAdapter::new(customer.recipient(), payment).stop_on_shutdown())
        .await
        .expect("the payment adapter starts");
    let sender = app
        .external::<MessageProtocol<MailAddr, Never>>()
        .expect("the invoice sender exists");
    within(sender.send(
        &root.established_recipient(),
        Invoice {
            number: 7,
            dollars: 19,
            receipt,
        },
    ))
    .await
    .expect("the live adapter admits the invoice");
    let received = within(customer.receive())
        .await
        .expect("one actual mapped payment arrives");
    assert_eq!(received.from, root.address());
    assert_eq!(received.message.invoice, 7);
    assert_eq!(received.message.cents, 1900);
    assert_eq!(received.message.receipt.as_ptr(), allocation);
    assert_eq!(received.message.receipt.as_ref(), [11, 13, 17]);
    let report = retired_clean(app).await;
    let [adapter] = report.actors() else {
        panic!("the launched adapter is the application's only actor");
    };
    assert_eq!(adapter.address(), root.address());
    customer.close_admission();
    let extra = customer.receive().await;
    assert!(extra.is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn closed_payment_recipient_never_receives_a_mapped_payment() {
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
        .expect("the exact payment recipient exists");
    customer.close_admission();
    let root = app
        .launch(MessageAdapter::new(customer.recipient(), payment).stop_on_shutdown())
        .await
        .expect("the payment adapter starts");
    let invoices = root.established_recipient();
    let sender = app
        .external::<MessageProtocol<MailAddr, Never>>()
        .expect("the invoice sender exists");
    // Three actual business inputs exceed the verified two-slot capacity,
    // proving the first was acquired before shutdown.
    for (number, dollars, receipt) in [(7, 19, [31, 37]), (23, 29, [41, 43]), (47, 53, [59, 61])] {
        within(sender.send(
            &invoices,
            Invoice {
                number,
                dollars,
                receipt: Box::from(receipt),
            },
        ))
        .await
        .expect("the live adapter admits each invoice");
    }
    let report = retired(app).await;
    let [adapter] = report.actors() else {
        panic!("the launched adapter is the application's only actor");
    };
    assert_eq!(adapter.address(), root.address());
    assert_eq!(
        adapter.retirement().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        adapter.retirement().failures(),
        ActorFailureAssessment::FailuresFound
    );
    let unexpected = customer.receive().await;
    assert!(unexpected.is_none());
}
