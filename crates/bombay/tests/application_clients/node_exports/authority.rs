//! Certified local clients of an exported root keep the application's allocator and capacity.
#![allow(
    clippy::unwrap_used,
    reason = "test fixtures assert successful setup and acquired results"
)]

use super::super::super::counter::{Counter, CounterMessage, CounterProcessed, CounterValue};
use super::super::super::ledger::{LedgerCommand, MailLedger};
use super::{protocol, same_counter, wire};
use bombay::actors::ActorExt;
use bombay::prelude::{App, Exit, MailAddr, StopOnShutdown};
use bombay::remote::{
    CallbackExportInputs, Export, ExportLimits, NodeHandle, NodeOpenError, NodeParts, NodeRun,
    NodeWork, RefusalRetention, reply,
};
use bombay::{
    ActorFailureAssessment, MailboxCapacity, RetirementAssessment, RunningApp, TrySendError,
};
use protocol::{EndpointRole, ProtectedMessage, assert_retired, configuration, limits, recorded};
use std::cell::RefCell;
use std::convert::Infallible;
use std::num::NonZeroUsize;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};
use wire::CounterInput;

type Root = StopOnShutdown<Counter>;

/// Run `check` on the handle of one exported Counter root, then join a clean Node.
async fn exported_root<Check, Output>(application: App, check: Check) -> Output
where
    Check: AsyncFnOnce(NodeHandle<Root>) -> Output,
{
    let records = RefCell::new(Vec::new());
    let maximum = NonZeroUsize::new(2).unwrap();
    let verify = async |bytes: &[u8], proof: &[u8]| {
        let request = ProtectedMessage {
            protected: bytes.into(),
            proof: proof.into(),
        };
        let verification =
            recorded::verify::<CounterInput>(&request, &records.borrow(), wire::binding("counter"));
        verification.await
    };
    let protect = async |bytes: &[u8], receipt: &recorded::Receipt<CounterInput>| {
        wire::protect(bytes, recorded::projection(receipt), &records, maximum)
    };
    let node = application
        .actor(Counter::new().stop_on_shutdown())
        .open_node(configuration("tls/localhost:0", &EndpointRole::Receiver))
        .await
        .unwrap_or_else(|NodeOpenError { cause, .. }| {
            panic!("the actual Counter Node opens: {cause}")
        });
    let caller = node.runtime_id();
    let deadline = Instant::now() + Duration::from_secs(30);
    let current = |receipt: &recorded::Receipt<CounterInput>, runtime: &str, target: MailAddr| {
        wire::current(
            recorded::projection(receipt),
            runtime,
            target,
            wire::binding("counter"),
            &caller,
            deadline,
        )
    };
    let export = Export::new(
        CallbackExportInputs {
            key: "bombay/target/authority".to_owned(),
            limits: ExportLimits {
                refusals: RefusalRetention::Retain,
                queued_queries: maximum,
                retained_queries: maximum,
                retained_requests: maximum,
                diagnostics: maximum,
            },
            json_limits: limits(),
            decode: wire::decode_counter,
            verify: &verify,
            protect: &protect,
            same_request: same_counter,
            current_request: &current,
            current_reply: &current,
        },
        reply(wire::counter_read, wire::value),
    );
    let root = RefCell::new(None);
    let mut node = node.exports::<Root, _, _, _, _>(export, async |application| {
        *root.borrow_mut() = Some(application.clone());
        Ok::<_, Infallible>(application.root().established_recipient())
    });
    let run = node
        .run_with(async |_: &RunningApp<_, _>| {
            let application = root
                .borrow_mut()
                .take()
                .expect("the actual binding retains the root handle before Work");
            check(application).await
        })
        .await
        .unwrap_or_else(|_| panic!("the actual Counter enters its host"));
    let NodeParts {
        exports: _,
        binding: bound,
        close: closed,
        execution_poll_panic: polling,
        execution_disposal_panics: disposals,
        withdrawal_poll_panic: withdrawal_polling,
        withdrawal_disposal_panic: withdrawal_disposal,
    } = node
        .into_parts()
        .unwrap_or_else(|_| panic!("joined Node finalization remains acquired"));
    let NodeRun { work, shutdown } = run;
    let NodeWork::Completed(output) = work else {
        panic!("the certified client check completes");
    };
    let report = shutdown.expect("the application cleanup joins");
    assert_retired(&report);
    assert!(matches!(bound, Some(Ok(_))) && closed.is_ok());
    assert!(polling.is_none() && disposals.is_empty());
    assert!(withdrawal_polling.is_none() && withdrawal_disposal.is_none());
    output
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exported_targets_use_the_same_client_and_sender_authority() {
    let check = exported_root(App::new(), async |application| {
        let interface = application.interface(application.root().established_recipient());
        let sender = interface
            .sender_to(interface.api().clone())
            .unwrap_or_else(|_| panic!("the exported counter sender is allocated"));
        let mut client = interface
            .client_to(interface.api().clone())
            .unwrap_or_else(|_| panic!("the exported counter customer is allocated"));
        let root_sender = application.sender().expect("same application allocator");
        let origins = [sender.address(), client.address(), root_sender.address()];
        let sent = sender.send(CounterMessage::Increment).await;
        let read = client.send(CounterMessage::Read(client.recipient())).await;
        let reply = client.receive().await;
        let shutdown = application.shutdown();
        (
            origins,
            sent,
            read,
            reply,
            application.root().address(),
            shutdown,
        )
    });
    let (origins, sent, read, reply, root, shutdown) =
        tokio::time::timeout(Duration::from_secs(10), check)
            .await
            .expect("the finite exported-target check and its cleanup complete");
    let [sender, client, root_sender] = origins;
    assert_ne!(sender, client);
    assert_ne!(sender, root_sender);
    assert_ne!(client, root_sender);
    assert!(
        sent.is_ok(),
        "the explicitly exported counter admits the command"
    );
    assert!(
        read.is_ok(),
        "the selected exported counter admits its exact reply capability"
    );
    let reply = reply.expect("the exported counter replies");
    assert_eq!((reply.from, reply.message), (root, 1));
    assert_eq!(shutdown, Ok(()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn certified_reply_client_uses_the_application_capacity() {
    let first = Box::<[u8]>::from([109, 113]);
    let second = Box::<[u8]>::from([127, 131]);
    let third = Box::<[u8]>::from([137, 139]);
    let pointers = [first.as_ptr(), second.as_ptr(), third.as_ptr()];
    let application =
        App::new().mailbox_capacity(MailboxCapacity::new(2).expect("two reply slots"));
    let check = exported_root(application, async move |application| {
        let mut client = application
            .export_client::<_, MailLedger>(application.root().established_recipient())
            .unwrap_or_else(|_| panic!("the real root is owned by this Application"));
        let sender = application
            .sender_to(client.recipient())
            .unwrap_or_else(|_| panic!("the actual reply capability is retained"));
        let first_admission = sender.try_send(LedgerCommand::Append(first));
        let second_admission = sender.try_send(LedgerCommand::Append(second));
        let refused = sender.try_send(LedgerCommand::Append(third));
        let first = client.receive().await;
        let second = client.receive().await;
        let shutdown = application.shutdown();
        (
            first_admission,
            second_admission,
            refused,
            first,
            second,
            sender.address(),
            shutdown,
        )
    });
    let (first_admission, second_admission, refused, first, second, sender, shutdown) =
        tokio::time::timeout(Duration::from_secs(10), check)
            .await
            .expect("the finite reply-capacity check and its cleanup complete");
    assert!(first_admission.is_ok() && second_admission.is_ok());
    let Err(TrySendError::Full(LedgerCommand::Append(third))) = refused else {
        panic!("the configured two-slot client returns the exact third command");
    };
    let first = first.expect("the first accepted reply");
    let second = second.expect("the second accepted reply");
    assert_eq!((first.from, second.from), (sender, sender));
    let (LedgerCommand::Append(first), LedgerCommand::Append(second)) =
        (first.message, second.message)
    else {
        panic!("both original replies retain their commands");
    };
    assert_eq!([first.as_ptr(), second.as_ptr(), third.as_ptr()], pointers);
    assert_eq!(
        (&*first, &*second, &*third),
        (&[109, 113][..], &[127, 131][..], &[137, 139][..])
    );
    assert_eq!(shutdown, Ok(()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
#[expect(
    clippy::too_many_lines,
    reason = "retain actual pressure, the independent processing fence and native custody together"
)]
async fn certified_client_try_send_preserves_full_retry_and_exact_root_closure() {
    let check = exported_root(App::new(), async |application| {
        let root = application.root().established_recipient();
        let address = application.root().address();
        let mut client = application
            .export_client::<_, CounterValue>(root)
            .unwrap_or_else(|_| panic!("the real root is associated with this Application"));
        let mut processing = application
            .external::<CounterProcessed>()
            .expect("the existing processing receipt owns independent receiving");
        let reply_to = client.recipient();
        let expected_reply = reply_to.clone();
        // A Node needs a multi-thread host, so one task occupies its only worker
        // between both rendezvous: the root cannot drain while this Work fills the
        // owning Application mailbox's existing 1024 slots.
        let entered = Arc::new(Barrier::new(2));
        let released = Arc::new(Barrier::new(2));
        let occupied = tokio::spawn({
            let (entered, released) = (Arc::clone(&entered), Arc::clone(&released));
            async move {
                entered.wait();
                released.wait();
            }
        });
        entered.wait();
        let mut prefix = Vec::new();
        for _ in 0..1_024 {
            let admitted = client.try_send(CounterMessage::Increment);
            prefix.push(admitted);
        }
        let mut full = Some(client.try_send(CounterMessage::Read(reply_to)));
        released.wait();
        let occupied = occupied.await;
        // An actual FIFO Read reply establishes that the accepted prefix
        // was interpreted before the single retry; no scheduler delay is guessed.
        let drained = client.send(CounterMessage::Read(client.recipient())).await;
        let before = if drained.is_ok() {
            client.receive().await
        } else {
            None
        };
        let (full_reply, retried) = match full.take() {
            Some(Err(TrySendError::Full(original))) => {
                let actual_reply = match &original {
                    CounterMessage::Read(reply_to) => Some(reply_to.clone()),
                    CounterMessage::Increment
                    | CounterMessage::IncrementAndReply { .. }
                    | CounterMessage::ReadLocal(_) => None,
                };
                let retried = client.try_send(original);
                (actual_reply, Some(retried))
            }
            other => {
                full = other;
                (None, None)
            }
        };
        let fenced = client
            .send(CounterMessage::IncrementAndReply {
                request_sequence: 37,
                reply_to: processing.recipient(),
            })
            .await;
        let checkpoint = if fenced.is_ok() {
            processing.receive().await
        } else {
            None
        };
        client.close_admission();
        let mut after = Vec::new();
        while let Some(reply) = client.receive().await {
            after.push(reply);
        }
        let stopped = application.shutdown();
        let termination = application.termination().await;
        let report = application.lifecycle().retirement().await;
        let closed = client.try_send(CounterMessage::Read(expected_reply.clone()));
        (
            client,
            address,
            expected_reply,
            prefix,
            full,
            full_reply,
            drained,
            before,
            retried,
            after,
            fenced,
            checkpoint,
            processing,
            stopped,
            termination,
            report,
            closed,
            occupied,
        )
    });
    let (
        client,
        address,
        expected_reply,
        prefix,
        full,
        full_reply,
        drained,
        before,
        retried,
        after,
        fenced,
        checkpoint,
        processing,
        stopped,
        termination,
        report,
        closed,
        occupied,
    ) = tokio::time::timeout(Duration::from_secs(30), check)
        .await
        .expect("the finite pressure check and its cleanup complete");
    assert!(occupied.is_ok());
    assert_eq!(prefix.len(), 1_024);
    for admission in &prefix {
        assert!(admission.is_ok());
    }
    assert!(full.is_none());
    assert_eq!(full_reply.as_ref(), Some(&expected_reply));
    assert!(drained.is_ok() && matches!(&retried, Some(Ok(()))));
    assert_eq!(
        before.as_ref().map(|reply| (reply.from, reply.message)),
        Some((address, 1_024))
    );
    let retry_observations = after
        .iter()
        .map(|reply| (reply.from, reply.message))
        .collect::<Vec<_>>();
    assert_eq!(retry_observations, [(address, 1_024)]);
    assert!(fenced.is_ok());
    assert_eq!(
        checkpoint
            .as_ref()
            .map(|reply| (reply.from, reply.message.request_sequence)),
        Some((address, 37))
    );
    assert_eq!(stopped, Ok(()));
    assert!(matches!(&termination, Ok(Exit::Normal)));
    assert_eq!(report.retirement(), RetirementAssessment::Established);
    assert_eq!(report.failures(), ActorFailureAssessment::NoFailuresFound);
    assert!(matches!(&closed,
        Err(TrySendError::Closed(CounterMessage::Read(reply_to))) if reply_to == &expected_reply));
    drop((
        client, prefix, full, retried, after, checkpoint, processing, closed,
    ));
}
