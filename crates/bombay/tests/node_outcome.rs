#![allow(
    clippy::unwrap_used,
    reason = "test fixtures assert successful setup and acquired results"
)]
#![cfg(feature = "remote")]

#[path = "../../../examples/remote-counter/src/counter.rs"]
#[expect(dead_code, reason = "the Node work exercises increment and read")]
mod counter;
mod network_support;

use bombay::actors::ActorExt;
use bombay::behavior::User;
use bombay::prelude::*;
use bombay::remote::{
    NetworkLayout, Node, NodeCloseError, NodeExecutionRefusal, NodeRun, NodeWork,
};
use bombay::{ActorFailureAssessment, RetirementAssessment};
use counter::{Counter, CounterMessage, CounterValue};
use futures_util::FutureExt;
use network_support::certificates::Holder;
use network_support::network::listening;
use std::cell::Cell;
use std::fs::File;
use std::future::Future;
use std::io::Read;
use std::pin::pin;
use std::ptr;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::sync::oneshot;
use tokio::time::timeout;

async fn counter_node() -> Node<(), (), (), Never, (StopOnShutdown<Counter>, ())> {
    App::new()
        .actor(Counter::new().stop_on_shutdown())
        .open_node(listening(&Holder::Recipient))
        .await
        .unwrap_or_else(|_| panic!("the actual native node opens"))
}

/// Read the registered Counter through its exported read command.
async fn read<Actors, Families, Index>(
    application: &RunningApp<Actors, Families>,
) -> User<MailAddr, u64>
where
    Actors: HasActor<StopOnShutdown<Counter>, Index>,
    Families: FamilyDeclarations,
{
    let counter = application.actor::<StopOnShutdown<Counter>, _>();
    let target = counter
        .recipient()
        .expect("a single Counter has its exact recipient");
    let mut caller = application
        .external::<CounterValue>()
        .expect("the actual counter caller");
    caller
        .send(&target, CounterMessage::Read(caller.recipient()))
        .await
        .unwrap_or_else(|_| panic!("the read is admitted"));
    caller.receive().await.expect("the actual typed reply")
}

/// The address of the joined Counter of one Node execution: established,
/// without failures, with both notification receipts.
fn retired_counter<Work, Output>(run: NodeRun<Work, Output>) -> (Output, MailAddr) {
    let NodeRun {
        work: NodeWork::Completed(output),
        shutdown,
    } = run
    else {
        panic!("the original work completes");
    };
    let report = shutdown.expect("the Node joins its application shutdown");
    let [root] = report.actors() else {
        panic!("the Counter is the application's only actor");
    };
    let retirement = root.retirement();
    assert_eq!(retirement.retirement(), RetirementAssessment::Established);
    assert_eq!(
        retirement.failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    assert!(root.notifications().termination.is_ok());
    assert!(root.notifications().retirement.is_ok());
    (output, root.address())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn into_closed_releases_the_listener() {
    let node = counter_node().await;
    let addresses = node.listen_addresses().await;
    assert_ne!(addresses, [] as [String; 0]);

    node.into_closed()
        .await
        .expect("the native close completes");

    let mut network = listening(&Holder::Recipient);
    let NetworkLayout::Peer {
        listen: Some(listener),
        ..
    } = &mut network.layout
    else {
        panic!("the fixture has a peer listener");
    };
    listener.addresses = addresses;
    let replacement = App::new()
        .actor(Counter::new().stop_on_shutdown())
        .open_node(network)
        .await
        .unwrap_or_else(|_| panic!("another Node can listen on the released addresses"));
    replacement.into_closed().await.expect("replacement closes");
}

#[test]
fn into_closed_returns_the_same_poll_panic_as_close() {
    let host = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("the native SDK host");
    let (mut borrowed, consumed) =
        host.block_on(async { (counter_node().await, counter_node().await) });

    // Native close polls a Tokio timer. Outside the entered host it unwinds.
    let borrowed_error = borrowed.close().now_or_never();
    let consumed_error = consumed.into_closed().now_or_never();
    host.block_on(borrowed.close())
        .expect("the borrowed Node can still close in its host");

    let (
        Some(Err(NodeCloseError::PollPanic { original: borrowed })),
        Some(Err(NodeCloseError::PollPanic { original: consumed })),
    ) = (borrowed_error, consumed_error)
    else {
        panic!("both close methods return the actual native polling unwind");
    };
    let borrowed = borrowed.downcast::<String>().expect("Tokio panic text");
    let consumed = consumed.downcast::<String>().expect("Tokio panic text");
    assert_eq!(borrowed, consumed);
}

#[test]
fn node_work_uses_only_actor_capabilities_and_returns_original_work_for_retry() {
    let host = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("the native SDK host");
    let mut node = host.block_on(counter_node());
    let original = vec![41, 43].into_boxed_slice();
    let allocation = original.as_ptr();
    let original_file = File::open(concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml"))
        .expect("real non-Clone work custody");
    let calls = Arc::new(AtomicUsize::new(0));
    let observed_calls = Arc::clone(&calls);
    let work = {
        let operation = node.run_with(async move |application: &RunningApp<_, _>| {
            observed_calls.fetch_add(1, Ordering::SeqCst);
            application
                .actor::<StopOnShutdown<Counter>, _>()
                .send(CounterMessage::Increment)
                .await
                .unwrap_or_else(|_| panic!("the increment is admitted"));
            (original, original_file, read(application).await)
        });
        let mut operation = pin!(operation);
        let mut context = Context::from_waker(Waker::noop());
        let refused = operation.as_mut().poll(&mut context);
        let Poll::Ready(Err(NodeExecutionRefusal::Host { work, cause })) = refused else {
            panic!("an absent host returns the exact original callable");
        };
        assert!(cause.is_missing_context());
        work
    };
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    host.block_on(async {
        let completed = timeout(Duration::from_secs(10), async {
            let run = node
                .run_with(work)
                .await
                .unwrap_or_else(|_| panic!("the restored declaration retries its original work"));
            let ((original, mut original_file, reply), root) = retired_counter(run);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert!(ptr::eq(original.as_ptr(), allocation));
            assert_eq!(&*original, &[41, 43]);
            let mut contents = String::new();
            original_file
                .read_to_string(&mut contents)
                .expect("the original non-Clone file remains usable after retry and retirement");
            assert_eq!(contents, include_str!("../Cargo.toml"));
            assert_eq!((reply.from, reply.message), (root, 1));
            let closed = node.close().await;
            assert!(closed.is_ok());
        })
        .await;
        completed.expect("actor work and joined retirement finish within the watchdog");
    });
}

#[test]
fn native_join_resumes_after_a_borrowed_wait_and_retains_caller_local_work() {
    let host = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("the native SDK host");
    let calls = &Cell::new(0);
    let original = Rc::new(vec![47, 53]);
    let allocation = Rc::as_ptr(&original);
    host.block_on(async {
        let mut node = counter_node().await;
        let (entered, entry) = oneshot::channel();
        let (release, permission) = oneshot::channel();
        let (observed, run) = {
            let operation = node.run_with(async move |application: &RunningApp<_, _>| {
                calls.set(calls.get() + 1);
                let published = entered.send(read(application).await.from);
                let permitted = permission.await;
                let current = read(application).await;
                (original, published, permitted, current)
            });
            let mut operation = pin!(operation);
            let observed = {
                let borrowing = operation.as_mut();
                let mut borrowing = pin!(borrowing);
                tokio::select! {
                    observed = entry => observed.expect("work entered its real awaited gate"),
                    _ = borrowing.as_mut() => panic!("work cannot finish before permission"),
                }
            };
            let pending = operation
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()));
            assert!(pending.is_pending());
            let released = release.send(());
            assert!(released.is_ok());
            (
                observed,
                operation
                    .await
                    .unwrap_or_else(|_| panic!("same owned join resumes")),
            )
        };
        let ((original, published, permitted, current), root) = retired_counter(run);
        assert_eq!(calls.get(), 1);
        assert!(ptr::eq(Rc::as_ptr(&original), allocation));
        assert_eq!(&**original, &[47, 53]);
        assert_eq!(published, Ok(()));
        assert_eq!(permitted, Ok(()));
        assert_eq!((current.from, current.message), (observed, 0));
        assert_eq!(root, observed);
        let closed = node.close().await;
        assert!(closed.is_ok());
    });
}

#[test]
fn native_join_returns_original_work_for_closed_and_already_issued_nodes() {
    let host = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("the native SDK host");
    host.block_on(async {
        let mut closed_node = counter_node().await;
        let closed = closed_node.close().await;
        assert!(closed.is_ok());
        let original = vec![59, 61].into_boxed_slice();
        let allocation = original.as_ptr();
        let calls = &Cell::new(0);
        let Err(NodeExecutionRefusal::SessionClosed { work }) = closed_node
            .run_with(async move |application: &RunningApp<_, _>| {
                calls.set(calls.get() + 1);
                (original, read(application).await.message)
            })
            .await
        else {
            panic!("closed Session returns the original callable");
        };
        assert_eq!(calls.get(), 0);
        let mut node = counter_node().await;
        let run = node
            .run_with(work)
            .await
            .unwrap_or_else(|_| panic!("the uncalled work issues on a live node"));
        let ((original, value), _root) = retired_counter(run);
        assert!(ptr::eq(original.as_ptr(), allocation));
        assert_eq!(&*original, &[59, 61]);
        assert_eq!(calls.get(), 1);
        assert_eq!(value, 0);
        let closed = node.close().await;
        assert!(closed.is_ok());

        let original = vec![67, 71].into_boxed_slice();
        let allocation = original.as_ptr();
        let calls = &Cell::new(0);
        let Err(NodeExecutionRefusal::ExecutionIssued { work }) = node
            .run_with(async move |application: &RunningApp<_, _>| {
                calls.set(calls.get() + 1);
                (original, read(application).await.message)
            })
            .await
        else {
            panic!("issued declaration takes precedence over closed Session");
        };
        assert_eq!(calls.get(), 0);
        let mut replacement = counter_node().await;
        let run = replacement
            .run_with(work)
            .await
            .unwrap_or_else(|_| panic!("the refused work issues on another declaration"));
        let ((original, value), _root) = retired_counter(run);
        assert!(ptr::eq(original.as_ptr(), allocation));
        assert_eq!(&*original, &[67, 71]);
        assert_eq!(calls.get(), 1);
        assert_eq!(value, 0);
        let closed = replacement.close().await;
        assert!(closed.is_ok());
    });
}
