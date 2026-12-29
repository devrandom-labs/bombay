//! One client is shared by reference across producing threads, and
//! independent external senders keep their own origins.

mod application_support;
#[path = "counter/raw.rs"]
mod raw;

use application_support::{retired_clean, within};
use bombay::behavior::MessageProtocol;
use bombay::prelude::*;
use communication::TrySendError;
use futures_util::FutureExt;
use raw::{Counter, CounterMessage, CounterValue};
use std::thread;

type Documents = MessageProtocol<MailAddr, Box<[u8]>>;

async fn running() -> RunningApp {
    let app = within(App::begin().open())
        .await
        .expect("the application starts");
    within(app.ready()).await.expect("the application starts")
}

#[tokio::test(flavor = "current_thread")]
async fn two_threads_borrow_one_client_and_the_actor_processes_both_commands() {
    let mut application = within(App::begin().open())
        .await
        .expect("the application starts");
    let counter = within(application.actor(Counter::new().stop_on_shutdown()))
        .await
        .expect("the application starts");
    let application = within(application.ready())
        .await
        .expect("the application starts");
    // Neither thread enters the runtime: each admission completes on its
    // first poll because the mailbox has capacity.
    let (first, second) = thread::scope(|scope| {
        let client = &counter;
        let first = scope.spawn(move || client.send(CounterMessage::Increment).now_or_never());
        let second = scope.spawn(move || client.send(CounterMessage::Increment).now_or_never());
        (
            first.join().expect("first producing thread joins"),
            second.join().expect("second producing thread joins"),
        )
    });
    assert!(matches!(first, Some(Ok(()))), "first command admitted");
    assert!(matches!(second, Some(Ok(()))), "second command admitted");
    let target = counter
        .recipient()
        .expect("a single actor has an exact recipient");
    drop(counter);
    let mut reader = application
        .external::<CounterValue>()
        .expect("sole counter reply receiver");
    reader
        .send(&target, CounterMessage::Read(reader.recipient()))
        .await
        .unwrap_or_else(|_| panic!("the counter still admits after the client is dropped"));
    let reply = within(reader.receive())
        .await
        .expect("actual counter reply");
    assert_eq!(reply.message, 2);

    let report = retired_clean(application).await;
    assert_eq!(report.actors().len(), 1);
    assert_eq!(report.actors()[0].address(), reply.from);
}

#[tokio::test(flavor = "current_thread")]
async fn independent_senders_keep_their_origins_and_complete_delivery() {
    let first = Box::<[u8]>::from([107, 109]);
    let second = Box::<[u8]>::from([113, 127]);
    let closed = Box::<[u8]>::from([131, 137]);
    let pointers = [first.as_ptr(), second.as_ptr(), closed.as_ptr()];
    let application = running().await;
    let mut peer = application
        .external::<Documents>()
        .expect("document endpoint");
    let target = peer.recipient();
    let selected_sender = application
        .external::<Documents>()
        .expect("first document sender identity");
    let exported_sender = application
        .external::<Documents>()
        .expect("second document sender identity");
    assert_ne!(selected_sender.address(), peer.address());
    assert_ne!(exported_sender.address(), peer.address());
    assert_ne!(selected_sender.address(), exported_sender.address());
    exported_sender
        .try_send(&target, second)
        .expect("second document admitted");
    let exported_address = exported_sender.address();
    drop(exported_sender);
    selected_sender
        .send(&target, first)
        .await
        .expect("the target still admits after another sender is dropped");
    let second = within(peer.receive())
        .await
        .expect("the dropped sender's document is received first");
    let first = within(peer.receive())
        .await
        .expect("the live sender's document is received next");
    assert_eq!(second.from, exported_address);
    assert_eq!(first.from, selected_sender.address());
    peer.close_admission();
    let Err(TrySendError::Closed(closed)) = selected_sender.try_send(&target, closed) else {
        panic!("closed admission returns the original document");
    };
    let exhausted = peer.receive().await;
    assert!(exhausted.is_none());
    let documents = [first.message, second.message, closed];
    for (document, original) in documents.iter().zip(pointers) {
        assert_eq!(document.as_ptr(), original);
    }
    assert_eq!(&*documents[0], &[107, 109]);
    assert_eq!(&*documents[1], &[113, 127]);
    assert_eq!(&*documents[2], &[131, 137]);

    let report = retired_clean(application).await;
    assert_eq!(report.actors().len(), 0);
}
