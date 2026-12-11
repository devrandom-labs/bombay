//! Common target certification precedes every declaration and Work invocation.
#![allow(
    clippy::unwrap_used,
    reason = "test fixtures assert successful setup and acquired results"
)]

use super::super::super::application_support::{retired_clean, within};
use super::super::super::counter::{Counter, CounterMessage, CounterValue};
use super::super::super::ledger::{LedgerCommand, Receipts};
use super::super::actors::{Creator, Exports};
use super::super::counter_recipient;
use super::{protocol, same_counter, wire};
use bombay::RunningApp;
use bombay::actors::ActorExt;
use bombay::prelude::{App, MailAddr, StopOnShutdown};
use bombay::remote::{
    CallbackExportInputs, Export, ExportClientError, ExportError, ExportLimits, NodeOpenError,
    NodeParts, NodeRun, NodeWork, RefusalRetention, reply,
};
use protocol::{
    EndpointRole, ProtectedMessage, assert_report, assert_retired, configuration, limits, recorded,
};
use std::cell::{Cell, RefCell};
use std::convert::Infallible;
use std::error::Error;
use std::num::NonZeroUsize;
use std::panic::resume_unwind;
use std::time::{Duration, Instant};
use wire::CounterInput;

#[derive(Clone, Copy)]
enum Selection {
    Duplicate,
    Foreign,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn duplicate_actor_targets_refuse_before_any_declaration_or_work() {
    tokio::time::timeout(Duration::from_secs(10), refused(Selection::Duplicate))
        .await
        .expect("finite duplicate-target startup and both cleanups complete");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreign_actor_target_refuses_before_numeric_duplicate_comparison() {
    tokio::time::timeout(Duration::from_secs(10), refused(Selection::Foreign))
        .await
        .expect("finite foreign-target startup and both cleanups complete");
}

#[expect(
    clippy::too_many_lines,
    reason = "both actual Applications join before checking target refusal and original Work custody"
)]
#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn refused(selection: Selection) {
    let address = "tls/localhost:0";
    let configuration_scope = String::from("borrowed target refusal scope");
    let payload: Box<[u8]> = [107, 109].into();
    let allocation = payload.as_ptr();
    let invoked = &Cell::new(0);
    let verification_calls = Cell::new(0);
    let protection_calls = Cell::new(0);
    let records = RefCell::new(Vec::new());
    let verify = async |bytes: &[u8], proof: &[u8]| {
        verification_calls.set(verification_calls.get() + 1);
        let request = ProtectedMessage {
            protected: bytes.into(),
            proof: proof.into(),
        };
        let verification =
            recorded::verify::<CounterInput>(&request, &records.borrow(), wire::binding("counter"));
        verification.await
    };
    let maximum = NonZeroUsize::new(2).unwrap();
    let protect = async |bytes: &[u8], receipt: &recorded::Receipt<CounterInput>| {
        protection_calls.set(protection_calls.get() + 1);
        wire::protect(bytes, recorded::projection(receipt), &records, maximum)
    };
    let node = App::new()
        .actor(Counter::new().stop_on_shutdown())
        .open_node(configuration(address, &EndpointRole::Receiver))
        .await
        .unwrap_or_else(|NodeOpenError { cause, .. }| {
            panic!(
                "actual owned Node opens at {address}: {cause}; source: {:?}",
                cause.source()
            )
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
    let make_export = |key: &str| {
        Export::new(
            CallbackExportInputs {
                key: key.to_owned(),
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
        )
    };
    let other = within(App::new().actor(Counter::new().stop_on_shutdown()).start())
        .await
        .expect("the other real Application starts");
    let foreign = counter_recipient(&other);
    let scope = configuration_scope.as_str();
    let mut node = node.exports::<StopOnShutdown<Counter>, _, _, _, _>(
        (
            make_export("bombay/target/first"),
            make_export("bombay/target/second"),
        ),
        async |application| {
            let own = application.root().established_recipient();
            let second = match selection {
                Selection::Duplicate => own.clone(),
                Selection::Foreign => foreign.clone(),
            };
            Ok::<_, Infallible>((own, second))
        },
    );
    let run = node
        .run_with(async move |application: &RunningApp<_, _>| {
            invoked.set(invoked.get() + 1);
            let target = counter_recipient(application);
            let mut client = application.external::<CounterValue>().unwrap();
            let admitted = client
                .send(&target, CounterMessage::Read(client.recipient()))
                .await;
            let original = client.receive().await;
            (scope, payload, admitted, original)
        })
        .await
        .unwrap_or_else(|_| panic!("actual host accepts the cold Node operation"));
    let NodeParts {
        exports: (first, second),
        binding: bound,
        close: closed,
        execution_poll_panic: polling,
        execution_disposal_panics: disposals,
        withdrawal_poll_panic: withdrawal_polling,
        withdrawal_disposal_panic: withdrawal_disposal,
    } = node
        .into_parts()
        .unwrap_or_else(|_| panic!("actual startup refusal cleanup and native close are acquired"));
    let NodeRun { work, shutdown } = run;
    let NodeWork::NotInvoked(work) = work else {
        panic!("common certification refusal must preserve the unused callable");
    };
    let report = shutdown.expect("the refused Node application joins its shutdown");
    let at_refusal = invoked.get();
    let (scope, payload, admission, received) = work(&other).await;
    let other_report = retired_clean(other).await;
    let (
        _first_inputs,
        _first_declaration,
        first_startup,
        first_withdrawal,
        first_ingress,
        first_requests,
    ) = first.into_parts();
    let (
        _second_inputs,
        _second_declaration,
        second_startup,
        second_withdrawal,
        second_ingress,
        second_requests,
    ) = second.into_parts();
    let (own_target, second_target) = bound
        .expect("actual binding result is retained")
        .expect("binding itself succeeds");
    closed.expect("actual Node network close result");
    assert_retired(&report);
    assert_retired(&other_report);
    let [root] = report.actors() else {
        panic!("the refused Node application retires exactly its Counter");
    };
    assert_report(root.retirement());
    let [other_root] = other_report.actors() else {
        panic!("the other Application retires exactly its Counter");
    };
    assert!(polling.is_none() && disposals.is_empty());
    assert!(withdrawal_polling.is_none() && withdrawal_disposal.is_none());
    assert_eq!(at_refusal, 0);
    assert_eq!(invoked.get(), 1);
    assert_eq!(scope, configuration_scope);
    assert_eq!(payload.as_ptr(), allocation);
    assert_eq!(payload.as_ref(), [107, 109]);
    assert!(admission.is_ok());
    let original = received.expect("the recovered callable reads the other actual Counter");
    let foreign_address: MailAddr = other_root.address();
    assert_eq!(original.from, foreign_address);
    assert_eq!(original.message, 0);
    assert_eq!(verification_calls.get(), 0);
    assert_eq!(protection_calls.get(), 0);
    assert!(first_startup.is_none() && first_withdrawal.is_none() && second_withdrawal.is_none());
    assert!(first_ingress.is_empty() && second_ingress.is_empty());
    assert!(first_requests.is_empty() && second_requests.is_empty());
    assert_eq!(
        root.address(),
        foreign_address,
        "actual distinct namespaces have colliding local addresses"
    );
    assert_ne!(own_target, foreign);
    match selection {
        Selection::Duplicate => {
            assert_eq!(second_target, own_target);
            assert!(matches!(
                second_startup,
                Some(Err(ExportError::DuplicateTarget))
            ));
        }
        Selection::Foreign => {
            assert_eq!(second_target, foreign);
            assert!(matches!(
                second_startup,
                Some(Err(ExportError::UnownedTarget))
            ));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn export_clients_preserve_root_child_external_and_closed_actor_ownership() {
    tokio::time::timeout(Duration::from_secs(10), export_client_ownership())
        .await
        .expect("finite export-client ownership checks and cleanup complete");
}

#[expect(
    clippy::too_many_lines,
    reason = "retain the actual root, child, external and closed-recipient clients until joined cleanup"
)]
#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn export_client_ownership() {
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
    let node = App::new()
        .actor(Creator::default().stop_on_shutdown())
        .open_node(configuration("tls/localhost:0", &EndpointRole::Receiver))
        .await
        .unwrap_or_else(|NodeOpenError { cause, .. }| {
            panic!("the actual Creator Node opens: {cause}")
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
            key: "bombay/target/ownership".to_owned(),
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
    let published = RefCell::new(None);
    let mut node =
        node.exports::<StopOnShutdown<Creator>, _, _, _, _>(export, async |application| {
            let mut exports = application.external::<Exports>().unwrap();
            let admission = exports
                .send(
                    &application.root().established_recipient(),
                    exports.recipient(),
                )
                .await;
            let original = exports
                .receive()
                .await
                .expect("the actual Creator publishes its children");
            let target = original.message.counter.clone();
            *root.borrow_mut() = Some(application.clone());
            *published.borrow_mut() = Some((admission, original));
            Ok::<_, Infallible>(target)
        });
    let run = node
        .run_with(async |_: &RunningApp<_, _>| {
            let application = root
                .borrow_mut()
                .take()
                .expect("the actual binding retains the root handle before Work");
            let (admission, exported) = published
                .borrow_mut()
                .take()
                .expect("the actual binding publishes the Creator's children");
            let parent = application.root().established_recipient();
            let mut root_client = application
                .export_client::<_, Exports>(parent)
                .unwrap_or_else(|_| panic!("the exact root is owned by its Application"));
            let root_admission = root_client.send(root_client.recipient()).await;
            let republished = root_client.receive().await;
            let counter = exported.message.counter.recipient();
            let mut child_client = application
                .export_client::<_, CounterValue>(counter)
                .unwrap_or_else(|_| panic!("an owned child is associated with its Application"));
            let child_admission = child_client
                .send(CounterMessage::Read(child_client.recipient()))
                .await;
            let child_value = child_client.receive().await;
            let external = application.external::<CounterValue>().unwrap();
            let external_recipient = external.recipient();
            let before = application.external::<CounterValue>().unwrap();
            let unowned = application.export_client::<_, CounterValue>(external_recipient.clone());
            let after = application.external::<CounterValue>().unwrap();
            let ledger = exported.message.ledger.recipient();
            let mut receipts = application.external::<Receipts>().unwrap();
            let terminal_admission = receipts
                .send(&ledger, LedgerCommand::Read(receipts.recipient()))
                .await;
            let terminal = receipts.receive().await;
            // The Ledger stops after its Read. Its closed mailbox returns the next command.
            let closure = loop {
                match receipts
                    .send(&ledger, LedgerCommand::Append(Box::from([139_u8])))
                    .await
                {
                    Ok(()) => tokio::task::yield_now().await,
                    Err(closed) => break closed.into_message(),
                }
            };
            let closed_client = application.export_client::<_, Receipts>(ledger);
            let payload: Box<[u8]> = Box::from([149, 151]);
            let allocation = payload.as_ptr();
            let closed_attempt = match &closed_client {
                Ok(client) => Some(client.send(LedgerCommand::Append(payload)).await),
                Err(_) => None,
            };
            let shutdown = application.shutdown();
            (
                (admission, exported.from, root_admission, republished),
                (child_admission, child_value),
                (
                    external_recipient,
                    unowned,
                    before.address(),
                    after.address(),
                ),
                (
                    terminal_admission,
                    terminal,
                    closure,
                    closed_client,
                    closed_attempt,
                    allocation,
                ),
                shutdown,
            )
        })
        .await
        .unwrap_or_else(|_| panic!("the actual Creator enters its host"));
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
    let report = shutdown.expect("the application cleanup joins");
    if let Some(payload) = polling {
        resume_unwind(payload);
    }
    let NodeWork::Completed((root_owned, child_owned, external_refused, closed_owned, stopped)) =
        work
    else {
        panic!("the export-client ownership checks complete");
    };
    assert_retired(&report);
    assert!(matches!(bound, Some(Ok(_))) && closed.is_ok() && disposals.is_empty());
    assert!(withdrawal_polling.is_none() && withdrawal_disposal.is_none());
    assert_eq!(stopped, Ok(()));

    let (admission, parent, root_admission, republished) = root_owned;
    assert!(admission.is_ok() && root_admission.is_ok());
    let republished = republished.expect("the owned root replies to its export client");
    assert_eq!(republished.from, parent);

    let (child_admission, child_value) = child_owned;
    assert!(child_admission.is_ok());
    let child_value = child_value.expect("the owned child replies to its export client");
    assert_ne!(child_value.from, parent);
    assert_eq!(child_value.message, 0);

    let (external_recipient, unowned, before, after) = external_refused;
    assert!(
        matches!(&unowned, Err(ExportClientError { target, cause: ExportError::UnownedTarget }) if target == &external_recipient),
        "an external reply endpoint is not an actor owned by this Application"
    );
    // This observes the existing documented allocation sequence, not provenance.
    assert_eq!(after.0, before.0 + 1);

    let (terminal_admission, terminal, closure, closed_client, closed_attempt, allocation) =
        closed_owned;
    assert!(terminal_admission.is_ok());
    let terminal = terminal.expect("the actual Ledger answers its terminal Read");
    assert_eq!(terminal.message, []);
    assert!(matches!(closure, LedgerCommand::Append(original) if original.as_ref() == [139]));
    assert!(
        closed_client.is_ok(),
        "known child ownership survives its actual closure"
    );
    let closed_original = closed_attempt
        .expect("the closed owned child still has its export client")
        .expect_err("the closed child returns the command")
        .into_message();
    let LedgerCommand::Append(original) = closed_original else {
        panic!("the closed child returns its original Append");
    };
    assert_eq!(original.as_ptr(), allocation);
    assert_eq!(original.as_ref(), [149, 151]);
}
