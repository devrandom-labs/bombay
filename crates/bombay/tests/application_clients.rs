//! Application-owned communication preserves affine receiving and truthful sender identity.

use bombay::actors::ActorExt;
use bombay::prelude::{Actions, App, Exit, MailAddr, StopOnShutdown};
use bombay::{MailboxCapacity, ShutdownReport};
use communication::TrySendError;
use core::future::Future;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;

mod application_support;
#[path = "../../../examples/remote-counter/src/counter.rs"]
mod counter;
#[path = "application_clients/ledger.rs"]
mod ledger;

use application_support::{retired_clean, within};
use counter::{Counter, CounterMessage, CounterValue};
use ledger::{LedgerCommand, MailLedger, Receipts};

/// Require that exactly the launched root retired at `root` and published both notifications.
fn assert_root_retired(report: &ShutdownReport, root: MailAddr) {
    let [actor] = report.actors() else {
        panic!("exactly the launched root retires with the application");
    };
    assert_eq!(actor.address(), root);
    let notifications = actor.notifications();
    assert!(notifications.termination.is_ok());
    assert!(notifications.retirement.is_ok());
}

#[tokio::test(flavor = "current_thread")]
async fn explicit_targets_and_one_shared_caller_preserve_protocols_origins_and_rejections() {
    let original = Box::<[u8]>::from([59, 61]);
    let original_allocation = original.as_ptr();
    let mut app = within(App::new().start())
        .await
        .expect("the application starts");
    let root = app
        .launch(Counter::new().stop_on_shutdown())
        .await
        .expect("the actual counter starts");
    let counter = root.established_recipient();
    let mut peer = app
        .external::<MailLedger>()
        .expect("a real external ledger command endpoint");
    let ledger = peer.recipient();
    let mut client = app
        .external::<Receipts>()
        .expect("the selected ledger customer is allocated");
    let sender = app
        .external::<Receipts>()
        .expect("the selected ledger sender is allocated");
    assert_ne!(peer.address(), client.address());
    assert_ne!(sender.address(), client.address());
    let mut values = app.external::<CounterValue>().expect("counter customer");
    peer.send(&counter, CounterMessage::Increment)
        .await
        .expect("the same external actor can address another concrete protocol");
    values
        .send(&counter, CounterMessage::Read(values.recipient()))
        .await
        .expect("the actual counter admits the read");
    let root_reply = values.receive().await.expect("actual counter reply");
    assert_eq!(root_reply.message, 1);
    assert_eq!(root_reply.from, root.address());

    client
        .send(&ledger, LedgerCommand::Read(client.recipient()))
        .await
        .expect("the selected ledger endpoint admits its own protocol");
    let request = peer.receive().await.expect("original customer command");
    assert_eq!(request.from, client.address());
    let LedgerCommand::Read(reply_to) = request.message else {
        panic!("the complete original read capability is received");
    };
    peer.send(&reply_to, vec![request.from])
        .await
        .expect("the same external actor replies to a different target protocol");
    let reply = client.receive().await.expect("the selected target's reply");
    assert_eq!(reply.from, peer.address());
    assert_eq!(reply.message, [client.address()]);

    sender
        .send(&ledger, LedgerCommand::Append(original))
        .await
        .expect("one-way admission retains the original allocation");
    let accepted = peer.receive().await.expect("exact accepted command");
    assert_eq!(accepted.from, sender.address());
    let LedgerCommand::Append(original) = accepted.message else {
        panic!("the complete accepted append survives");
    };
    peer.close_admission();
    for rejected_by in [&client, &sender] {
        let payload = Box::<[u8]>::from([67, 71]);
        let allocation = payload.as_ptr();
        let rejected = rejected_by
            .send(&ledger, LedgerCommand::Append(payload))
            .await
            .expect_err("closed exact target returns its original command");
        let LedgerCommand::Append(payload) = rejected.into_message() else {
            panic!("rejection retains the entire original append");
        };
        assert_eq!(payload.as_ptr(), allocation);
        assert_eq!(&*payload, &[67, 71]);
    }
    assert_eq!(original.as_ptr(), original_allocation);
    assert_eq!(&*original, &[59, 61]);
    let report = retired_clean(app).await;
    assert_root_retired(&report, root.address());
    assert_eq!(root.termination().await, Ok(Exit::Normal));
}

#[tokio::test(flavor = "current_thread")]
async fn registered_root_reference_reads_counter_without_an_interface_product() {
    let app = within(App::new().actor(Counter::new().stop_on_shutdown()).start())
        .await
        .expect("the application starts its registered counter");
    let counter = app.actor::<StopOnShutdown<Counter>, _>();
    counter
        .send(CounterMessage::Increment)
        .await
        .expect("increment admitted");
    let value = counter
        .call(CounterMessage::ReadLocal)
        .await
        .expect("the exact business reply");
    assert_eq!(value, 1);
    let recipient = counter
        .recipient()
        .expect("a single registered actor exposes its exact recipient");
    let mut values = app.external::<CounterValue>().expect("counter customer");
    values
        .send(&recipient, CounterMessage::Read(values.recipient()))
        .await
        .expect("read admitted");
    let reply = values.receive().await.expect("the exact business reply");
    assert_eq!(reply.message, 1);
    let report = retired_clean(app).await;
    assert_root_retired(&report, reply.from);
}

#[tokio::test(flavor = "current_thread")]
async fn sender_and_client_keep_distinct_origins_and_exact_closed_root_rejections() {
    let first = Box::<[u8]>::from([13, 17]);
    let second = Box::<[u8]>::from([19, 23]);
    let mut app = within(App::new().start())
        .await
        .expect("the application starts");
    let root = app
        .launch(
            MailLedger {
                entries: Vec::new(),
            }
            .stop_on_shutdown(),
        )
        .await
        .expect("the actual ledger starts");
    let ledger = root.established_recipient();
    let sender = app
        .external::<Receipts>()
        .expect("the real one-way sender is allocated");
    let mut client = app
        .external::<Receipts>()
        .expect("the real reply mailbox is allocated");
    let origins = (sender.address(), client.address());
    assert_ne!(origins.0, origins.1);
    assert_ne!(origins.0, root.address());
    assert_ne!(origins.1, root.address());
    sender
        .send(&ledger, LedgerCommand::Append(first))
        .await
        .expect("one-way command admitted");
    client
        .send(&ledger, LedgerCommand::Append(second))
        .await
        .expect("client command admitted");
    client
        .send(&ledger, LedgerCommand::Read(client.recipient()))
        .await
        .expect("read admitted");
    let receipt = client
        .receive()
        .await
        .expect("the real reply preserves both origins");
    assert_eq!(receipt.from, root.address());
    assert_eq!(receipt.message, [origins.0, origins.1]);
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    for (rejected_by, bytes) in [(&client, [29, 31]), (&sender, [37, 41])] {
        let late = Box::<[u8]>::from(bytes);
        let original = late.as_ptr();
        let rejection = rejected_by
            .send(&ledger, LedgerCommand::Append(late))
            .await
            .expect_err("the old exact root is closed");
        let LedgerCommand::Append(returned) = rejection.into_message() else {
            panic!("the entire original rejected command returns");
        };
        assert_eq!(returned.as_ptr(), original);
        assert_eq!(&*returned, &bytes);
    }
    let report = retired_clean(app).await;
    assert_root_retired(&report, root.address());
}

#[tokio::test(flavor = "current_thread")]
async fn root_protocol_survives_a_timer_beneath_its_shutdown_lane() {
    let mut app = within(
        App::new()
            .mailbox_capacity(MailboxCapacity::new(2).expect("two bounded mailbox slots"))
            .start(),
    )
    .await
    .expect("the application starts");
    let root = app
        .launch(
            Counter::new()
                .with_one_shot(Duration::from_secs(3600), |_| Actions::stop())
                .stop_on_shutdown(),
        )
        .await
        .expect("the timed counter starts");
    assert_eq!(read_after_increment(&app, &root).await, 1);
    let report = retired_clean(app).await;
    assert_root_retired(&report, root.address());
    assert_eq!(root.termination().await, Ok(Exit::Normal));
}

async fn read_after_increment(
    app: &bombay::RunningApp,
    root: &bombay::ActorEndpoint<Counter>,
) -> u64 {
    let counter = root.established_recipient();
    let mut client = app.external::<CounterValue>().expect("real reply endpoint");
    client
        .send(&counter, CounterMessage::Increment)
        .await
        .expect("increment admitted");
    client
        .send(&counter, CounterMessage::Read(client.recipient()))
        .await
        .expect("read admitted");
    let reply = client.receive().await.expect("the exact counter reply");
    assert_eq!(reply.from, root.address());
    reply.message
}

#[test]
#[cfg_attr(
    feature = "durable",
    ignore = "these snapshots are recorded for the workspace features; durable adds crates that change the paths and impl lists rustc prints (#779)"
)]
fn root_clients_preserve_authority_and_protocol_denials() {
    let cases = trybuild::TestCases::new();
    cases.compile_fail("tests/compile/fail/application_client_receiver_is_affine.rs");
    cases.compile_fail("tests/compile/fail/application_sender_has_no_receive.rs");
    cases.compile_fail("tests/compile/fail/application_client_has_no_lifecycle.rs");
    cases.compile_fail("tests/compile/fail/application_client_wrong_root_message.rs");
    cases.compile_fail("tests/compile/fail/application_client_forged_root.rs");
    cases.compile_fail("tests/compile/fail/application_sender_requires_target_capability.rs");
    cases.compile_fail("tests/compile/fail/application_sender_cannot_try_entity.rs");
    cases.compile_fail("tests/compile/fail/application_client_wrong_selected_message.rs");
}

#[test]
#[cfg_attr(
    feature = "durable",
    ignore = "these snapshots are recorded for the workspace features; durable adds crates that change the paths and impl lists rustc prints (#779)"
)]
fn application_shutdown_requires_its_original_event_capability() {
    let cases = trybuild::TestCases::new();
    cases.compile_fail("tests/compile/fail/application_shutdown_has_no_lane.rs");
}

#[tokio::test(flavor = "current_thread")]
async fn closing_client_preserves_accepted_reply_and_then_exhausts() {
    let mut app = within(App::new().start())
        .await
        .expect("the application starts");
    let root = app
        .launch(
            MailLedger {
                entries: Vec::new(),
            }
            .stop_on_shutdown(),
        )
        .await
        .expect("the actual ledger starts");
    let ledger = root.established_recipient();
    let mut client = app.external::<Receipts>().expect("real reply mailbox");
    let identity = client.address();
    client
        .send(&ledger, LedgerCommand::Append(Box::from([47, 53])))
        .await
        .expect("append admitted");
    client
        .send(&ledger, LedgerCommand::Read(client.recipient()))
        .await
        .expect("read admitted");
    assert_eq!(within(root.termination()).await, Ok(Exit::Normal));
    client.close_admission();
    let reply = client
        .receive()
        .await
        .expect("closing retains the accepted reply prefix");
    assert_eq!(reply.from, root.address());
    assert_eq!(reply.message, [identity]);
    {
        let mut exhausted = pin!(client.receive());
        let mut context = Context::from_waker(Waker::noop());
        let received = exhausted.as_mut().poll(&mut context);
        assert_eq!(received, Poll::Ready(None));
    }
    let report = retired_clean(app).await;
    assert_root_retired(&report, root.address());
}

#[cfg(feature = "remote")]
#[path = "application_clients/protected_requests.rs"]
mod protected_requests;

#[tokio::test(flavor = "current_thread")]
async fn sender_preserves_nonwaiting_full_retry_prefix_and_closed_commands() {
    let first = Box::<[u8]>::from([73, 79]);
    let second = Box::<[u8]>::from([83, 89]);
    let third = Box::<[u8]>::from([97, 101]);
    let pointers = [first.as_ptr(), second.as_ptr(), third.as_ptr()];
    let closed = Box::<[u8]>::from([103, 107]);
    let closed_pointer = closed.as_ptr();
    let mut app = within(
        App::new()
            .mailbox_capacity(
                MailboxCapacity::new(2).expect("the actual two-slot external mailbox"),
            )
            .start(),
    )
    .await
    .expect("the application starts");
    let root = app
        .launch(Counter::new().stop_on_shutdown())
        .await
        .expect("the actual counter starts");
    let mut peer = app
        .external::<MailLedger>()
        .expect("the actual ledger endpoint");
    let ledger = peer.recipient();
    let sender = app
        .external::<Receipts>()
        .expect("the actual exact-target sender");
    sender
        .try_send(&ledger, LedgerCommand::Append(first))
        .unwrap_or_else(|_| panic!("first original command admitted"));
    sender
        .try_send(&ledger, LedgerCommand::Append(second))
        .unwrap_or_else(|_| panic!("second original command admitted"));
    let Err(TrySendError::Full(LedgerCommand::Append(third))) =
        sender.try_send(&ledger, LedgerCommand::Append(third))
    else {
        panic!("Full returns the complete original third command");
    };
    assert_eq!(third.as_ptr(), pointers[2]);
    let first = peer
        .receive()
        .await
        .expect("the first accepted original command");
    assert_eq!(first.from, sender.address());
    let LedgerCommand::Append(first) = first.message else {
        panic!("the original append");
    };
    assert_eq!(first.as_ptr(), pointers[0]);
    assert_eq!(&*first, &[73, 79]);
    sender
        .try_send(&ledger, LedgerCommand::Append(third))
        .unwrap_or_else(|_| panic!("the same rejected command retries after one dequeue"));
    peer.close_admission();
    let Err(TrySendError::Closed(LedgerCommand::Append(closed))) =
        sender.try_send(&ledger, LedgerCommand::Append(closed))
    else {
        panic!("Closed returns the complete original command");
    };
    assert_eq!(closed.as_ptr(), closed_pointer);
    assert_eq!(&*closed, &[103, 107]);
    let mut accepted = vec![first];
    for (pointer, bytes) in [(pointers[1], [83, 89]), (pointers[2], [97, 101])] {
        let received = peer.receive().await.expect("the accepted ordered prefix");
        assert_eq!(received.from, sender.address());
        let LedgerCommand::Append(original) = received.message else {
            panic!("the original append");
        };
        assert_eq!(original.as_ptr(), pointer);
        assert_eq!(&*original, &bytes);
        accepted.push(original);
    }
    let drained = peer.receive().await;
    assert!(drained.is_none());
    assert_eq!(
        accepted
            .iter()
            .map(|message| message.as_ptr())
            .collect::<Vec<_>>(),
        pointers
    );
    let report = retired_clean(app).await;
    assert_root_retired(&report, root.address());
    assert_eq!(root.termination().await, Ok(Exit::Normal));
}

#[cfg(feature = "remote")]
#[path = "application_clients/network_replay.rs"]
mod network_replay;

#[cfg(feature = "remote")]
#[path = "application_clients/node_exports.rs"]
mod node_exports;

#[cfg(feature = "remote")]
#[path = "application_clients/outbound.rs"]
mod outbound;
