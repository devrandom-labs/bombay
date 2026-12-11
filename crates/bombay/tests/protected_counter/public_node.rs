//! Public Node composition; listening on TLS is not a handshake witness.
use super::network_support::certificates::{Holder, directory};
use super::network_support::network::listening;
use super::stop_admission::{CounterChildren, CounterExports, CounterParent, CounterStopExport};
use super::{Counter, CounterMessage, CounterValue, completed_actor};
use bombay::actors::ActorExt;
use bombay::behavior::{Here, Ingress};
use bombay::prelude::{
    App, EstablishedRecipient, MailAddr, RunningApp, ShutdownError, ShutdownReport, StopOnShutdown,
};
use bombay::remote::{
    CredentialSource, Network, NetworkLayout, NodeExecutionRefusal, NodeOpenError, NodeRun,
    NodeStartupRefusal, NodeWork,
};
use bombay::{ActorFailureAssessment, RetirementAssessment};
use core::future::Future;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::cell::Cell;
use std::error::Error;
use std::fs;
use std::io::ErrorKind;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::runtime::{Builder, Handle, TryCurrentError};
use tokio::sync::oneshot;

#[derive(Debug, Eq, PartialEq)]
struct NetworkOriginals {
    addresses: *const String,
    endpoints: Vec<(*const u8, String)>,
    deployment_roots: (*const u8, PathBuf),
    certificate: (*const u8, PathBuf),
    private_key: (*const u8, PathBuf),
    max_retained_queries: NonZeroUsize,
}

fn network_originals(network: &Network) -> NetworkOriginals {
    let NetworkLayout::Peer {
        connect: None,
        listen: Some(listener),
    } = &network.layout
    else {
        panic!("the original listener-only layout must survive refusal");
    };
    let (
        CredentialSource::File(deployment_roots),
        CredentialSource::File(certificate),
        CredentialSource::File(private_key),
    ) = (
        &network.deployment_roots,
        &listener.certificate,
        &listener.private_key,
    )
    else {
        panic!("all three original File source choices must survive refusal");
    };
    NetworkOriginals {
        addresses: listener.addresses.as_ptr(),
        endpoints: listener
            .addresses
            .iter()
            .map(|address| (address.as_ptr(), address.clone()))
            .collect(),
        deployment_roots: (
            deployment_roots.as_os_str().as_encoded_bytes().as_ptr(),
            deployment_roots.clone(),
        ),
        certificate: (
            certificate.as_os_str().as_encoded_bytes().as_ptr(),
            certificate.clone(),
        ),
        private_key: (
            private_key.as_os_str().as_encoded_bytes().as_ptr(),
            private_key.clone(),
        ),
        max_retained_queries: network.max_retained_queries,
    }
}

/// The exact recipient of the Counter this application registered.
fn counter_recipient<Actors, Index>(
    application: &RunningApp<Actors>,
) -> EstablishedRecipient<Counter>
where
    Actors: bombay::HasActor<StopOnShutdown<Counter>, Index>,
{
    application
        .actor::<StopOnShutdown<Counter>, _>()
        .recipient()
        .expect("a single registered actor exposes its exact recipient")
}

/// The joined application's single row: established retirement, no failures
/// and both notifications at the address the root replied from.
fn retired_root(shutdown: Result<ShutdownReport, ShutdownError>) -> MailAddr {
    let report = shutdown.expect("the application joins its root");
    let [root] = report.actors() else {
        panic!("the application retires exactly its registered root");
    };
    completed_actor(&report, root.address());
    root.address()
}

/// Dispose of the returned original work and keep the refusal's classification.
fn classification<Work>(refusal: NodeExecutionRefusal<Work>) -> NodeExecutionRefusal<()> {
    match refusal {
        NodeExecutionRefusal::ExecutionIssued { work } => {
            drop(work);
            NodeExecutionRefusal::ExecutionIssued { work: () }
        }
        NodeExecutionRefusal::SessionClosed { work } => {
            drop(work);
            NodeExecutionRefusal::SessionClosed { work: () }
        }
        NodeExecutionRefusal::Host { work, cause } => {
            drop(work);
            NodeExecutionRefusal::Host { work: (), cause }
        }
        NodeExecutionRefusal::Startup { work, cause } => {
            drop(work);
            NodeExecutionRefusal::Startup { work: (), cause }
        }
        NodeExecutionRefusal::Unregistered {
            work,
            actor,
            shutdown,
        } => {
            drop(work);
            NodeExecutionRefusal::Unregistered {
                work: (),
                actor,
                shutdown,
            }
        }
    }
}

#[test]
fn public_node_root_preserves_borrowed_execution_and_original_second_work() {
    let host = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    host.block_on(async {
        let mut node = App::new()
            .actor(Counter::new().stop_on_shutdown())
            .open_node(listening(&Holder::Recipient))
            .await
            .unwrap_or_else(|_| panic!("actual Node opens"));
        let visits = Cell::new(0_u8);
        let (pending, observed_entry, released, outcome) = {
            let (release, permission) = oneshot::channel();
            let (entered, entry) = oneshot::channel();
            let visits = &visits;
            let execution = node.run_with(async |application: &RunningApp<_, _>| {
                let published = entered.send(visits.get());
                let permitted = permission.await;
                visits.set(visits.get() + 1);
                let observed_visits = visits.get();
                let target = counter_recipient(application);
                let mut client = application.external::<CounterValue>().unwrap();
                let admitted = client
                    .send(&target, CounterMessage::Read(client.recipient()))
                    .await;
                let reply = if admitted.is_ok() {
                    client.receive().await
                } else {
                    None
                };
                (
                    published,
                    observed_visits,
                    permitted,
                    admitted,
                    reply,
                    client,
                )
            });
            let mut execution = pin!(execution);
            let (pending, observed_entry) = {
                let mut borrowing = pin!(async { drop(execution.as_mut().await) });
                let observed_entry = tokio::select! {
                    entered = entry => Some(entered),
                    () = borrowing.as_mut() => None,
                };
                let pending = match observed_entry {
                    Some(_) => borrowing
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop())),
                    None => Poll::Ready(()),
                };
                (pending, observed_entry)
            };
            let released = release.send(());
            let outcome = match pending {
                Poll::Ready(()) => None,
                Poll::Pending => Some(execution.await),
            };
            (pending, observed_entry, released, outcome)
        };
        let original: Arc<[u8]> = Arc::from([13_u8, 17]);
        let original_allocation = Arc::as_ptr(&original);
        let weak = Arc::downgrade(&original);
        let calls = Arc::new(AtomicUsize::new(0));
        let work_calls = Arc::clone(&calls);
        let (release, permission) = oneshot::channel::<()>();
        let (refused, retained, permission_before_disposal) = {
            let attempted = node
                .run_with(async move |_: &RunningApp<_, _>| {
                    work_calls.fetch_add(1, Ordering::SeqCst);
                    (original, permission)
                })
                .await;
            let retained = weak.upgrade();
            let permission_before_disposal = release.is_closed();
            let refused = match attempted {
                Err(refusal) => Some(classification(refusal)),
                Ok(run) => {
                    drop(run);
                    None
                }
            };
            (refused, retained, permission_before_disposal)
        };
        let calls_after_refusal = calls.load(Ordering::SeqCst);
        let retained_allocation = retained.as_ref().map(Arc::as_ptr);
        let retained_bytes = retained.as_deref().map(<[u8]>::to_vec);
        drop(retained);
        let after_disposal = weak.upgrade();
        let permission_after_disposal = release.is_closed();
        let closed = node.close().await;
        assert!(closed.is_ok());
        let Some(Ok(NodeRun {
            work: NodeWork::Completed(output),
            shutdown,
        })) = outcome
        else {
            panic!("actual Work output");
        };
        let (published, observed_visits, permitted, admitted, reply, client) = output;
        drop(client);
        assert_eq!(
            observed_entry
                .as_ref()
                .and_then(|entry| entry.as_ref().ok())
                .copied(),
            Some(0)
        );
        assert_eq!(observed_visits, 1);
        assert_eq!(visits.get(), 1);
        assert!(matches!(pending, Poll::Pending));
        assert!(released.is_ok() && published.is_ok() && permitted.is_ok());
        assert!(admitted.is_ok());
        let address = retired_root(shutdown);
        assert_eq!(
            reply.as_ref().map(|reply| (reply.from, reply.message)),
            Some((address, 0))
        );
        assert!(matches!(
            refused,
            Some(NodeExecutionRefusal::ExecutionIssued { .. })
        ));
        assert_eq!(calls_after_refusal, 0);
        assert_eq!(retained_allocation, Some(original_allocation));
        assert_eq!(retained_bytes.as_deref(), Some([13_u8, 17].as_slice()));
        assert!(!permission_before_disposal && permission_after_disposal);
        assert!(after_disposal.is_none());
    });
}

#[test]
fn public_node_child_keeps_installed_target_and_complete_descendant_receipts() {
    let host = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    host.block_on(async {
        let mut node = App::new()
            .actor(CounterParent::default().stop_on_shutdown())
            .open_node(listening(&Holder::Recipient))
            .await
            .unwrap_or_else(|_| panic!("child Node opens"));
        let outcome = node
            .run_with(async |application: &RunningApp<_, _>| {
                let parent = application
                    .actor::<StopOnShutdown<CounterParent>, _>()
                    .recipient()
                    .expect("a single registered actor exposes its exact recipient");
                let mut exports = application.external::<CounterExports>().unwrap();
                let exported = exports.send(&parent, exports.recipient()).await;
                let received = exports
                    .receive()
                    .await
                    .expect("actual Counter creator export");
                let CounterChildren { target, sibling } = received.message;
                let target_recipient = target.recipient();
                let mut service = CounterStopExport::default();
                let target_address = target_recipient.clone().interpret(&mut service);
                target.interpret_actor(&mut service);
                let installed = service.installed.take().expect("actual installed target");
                let mut values = application.external::<CounterValue>().unwrap();
                let incremented = values
                    .send(&target_recipient, CounterMessage::Increment)
                    .await;
                let admitted = values
                    .send(&target_recipient, CounterMessage::Read(values.recipient()))
                    .await;
                let reply = if admitted.is_ok() {
                    values.receive().await
                } else {
                    None
                };
                let target_stopped = installed.request_shutdown(Ingress::<_, Here>::new());
                let target_report = installed.retirement().await;
                let sibling_recipient = sibling.recipient();
                let mut sibling_service = CounterStopExport::default();
                let sibling_address = sibling_recipient.clone().interpret(&mut sibling_service);
                sibling.interpret_actor(&mut sibling_service);
                let sibling_installed = sibling_service.installed.take().expect("actual sibling");
                let sibling_incremented = values
                    .send(&sibling_recipient, CounterMessage::Increment)
                    .await;
                let sibling_admitted = values
                    .send(&sibling_recipient, CounterMessage::Read(values.recipient()))
                    .await;
                let sibling_reply = if sibling_admitted.is_ok() {
                    values.receive().await
                } else {
                    None
                };
                let sibling_stopped = sibling_installed.request_shutdown(Ingress::<_, Here>::new());
                let sibling_report = sibling_installed.retirement().await;
                (
                    exported,
                    received.from,
                    incremented,
                    admitted,
                    reply,
                    target_address,
                    target_recipient,
                    target_stopped,
                    target_report,
                    sibling_address,
                    sibling_incremented,
                    sibling_admitted,
                    sibling_reply,
                    sibling_stopped,
                    sibling_report,
                    exports,
                    values,
                    installed,
                    sibling_installed,
                )
            })
            .await
            .unwrap_or_else(|_| panic!("existing child application is issued"));
        let NodeRun {
            work: NodeWork::Completed(output),
            shutdown,
        } = outcome
        else {
            panic!("child Work retained");
        };
        let (
            exported,
            parent_address,
            incremented,
            admitted,
            reply,
            target_address,
            target_recipient,
            target_stopped,
            target_report,
            sibling_address,
            sibling_incremented,
            sibling_admitted,
            sibling_reply,
            sibling_stopped,
            sibling_report,
            exports,
            values,
            installed,
            sibling_installed,
        ) = output;
        drop((
            target_recipient,
            exports,
            values,
            installed,
            sibling_installed,
        ));
        let closed = node.close().await;
        assert!(closed.is_ok());
        assert!(sibling_incremented.is_ok() && sibling_admitted.is_ok());
        assert_eq!(
            sibling_reply
                .as_ref()
                .map(|reply| (reply.from, reply.message)),
            Some((sibling_address, 1))
        );
        assert_ne!(target_address, sibling_address);
        assert!(exported.is_ok() && incremented.is_ok() && admitted.is_ok());
        // The parent's own joined row; both children retired beneath it and
        // their receipts are the installed targets' own reports.
        assert_eq!(retired_root(shutdown), parent_address);
        assert_eq!(
            reply.as_ref().map(|reply| (reply.from, reply.message)),
            Some((target_address, 1))
        );
        assert_eq!(target_stopped, Ok(()));
        assert_eq!(sibling_stopped, Ok(()));
        assert_eq!(
            target_report.retirement(),
            RetirementAssessment::Established
        );
        assert_eq!(
            target_report.failures(),
            ActorFailureAssessment::NoFailuresFound
        );
        assert_eq!(
            sibling_report.retirement(),
            RetirementAssessment::Established
        );
        assert_eq!(
            sibling_report.failures(),
            ActorFailureAssessment::NoFailuresFound
        );
    });
}

#[test]
fn public_node_native_open_refusal_preserves_usable_application_and_original_configuration() {
    let host = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    host.block_on(async {
        let mut network = listening(&Holder::Recipient);
        let missing = directory().join("absent-node-certificate.pem");
        let absent =
            fs::metadata(&missing).expect_err("isolated missing PEM fixture remains absent");
        let NetworkLayout::Peer {
            connect: None,
            listen: Some(listener),
        } = &mut network.layout
        else {
            panic!("the actual fixture supplies a listener only");
        };
        listener.certificate = CredentialSource::File(missing);
        let original = network_originals(&network);
        let refused = App::new()
            .actor(Counter::new().stop_on_shutdown())
            .open_node(network)
            .await;
        let Err(NodeOpenError {
            application,
            network,
            cause: refusal,
        }) = refused
        else {
            panic!("actual native PEM opening must fail");
        };
        let retained = network_originals(&network);
        let source = refusal
            .source()
            .expect("actual SDK cause remains inspectable");
        let NodeStartupRefusal::Open { cause } = &refusal else {
            panic!("actual SDK open failed after profile and host checks");
        };
        let native_source: &(dyn Error + 'static) = cause.as_ref();
        let exact_source = ptr::addr_eq(source, native_source);
        let running = application
            .start()
            .await
            .unwrap_or_else(|_| panic!("original local declaration remains usable"));
        let target = counter_recipient(&running);
        let mut client = running.external::<CounterValue>().unwrap();
        let admitted = client
            .send(&target, CounterMessage::Read(client.recipient()))
            .await;
        let reply = if admitted.is_ok() {
            client.receive().await
        } else {
            None
        };
        let address = retired_root(running.shutdown_with_report().await);
        assert_eq!(absent.kind(), ErrorKind::NotFound);
        assert_eq!(retained, original);
        assert!(exact_source && admitted.is_ok());
        assert_eq!(
            reply.as_ref().map(|reply| (reply.from, reply.message)),
            Some((address, 0))
        );
        drop((client, network, refusal));
    });
}
#[test]
fn public_node_closed_session_preserves_original_move_only_work() {
    let host = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    host.block_on(async {
        let mut node = App::new()
            .actor(Counter::new().stop_on_shutdown())
            .open_node(listening(&Holder::Recipient))
            .await
            .unwrap_or_else(|_| panic!("actual Node opens"));
        let closed = node.close().await;
        let original: Arc<[u8]> = Arc::from([31_u8, 37]);
        let allocation = Arc::as_ptr(&original);
        let weak = Arc::downgrade(&original);
        let calls = Arc::new(AtomicUsize::new(0));
        let work_calls = Arc::clone(&calls);
        let (release, permission) = oneshot::channel::<()>();
        let (refused, retained, permission_before_disposal) = {
            let attempted = node
                .run_with(async move |_: &RunningApp<_, _>| {
                    work_calls.fetch_add(1, Ordering::SeqCst);
                    let permitted = permission.await;
                    (permitted, original)
                })
                .await;
            let retained = weak.upgrade();
            let permission_before_disposal = release.is_closed();
            let refused = match attempted {
                Err(refusal) => Some(classification(refusal)),
                Ok(run) => {
                    drop(run);
                    None
                }
            };
            (refused, retained, permission_before_disposal)
        };
        let entries = calls.load(Ordering::SeqCst);
        let retained_allocation = retained.as_ref().map(Arc::as_ptr);
        let retained_bytes = retained.as_deref().map(<[u8]>::to_vec);
        drop(retained);
        let after_disposal = weak.upgrade();
        let permission_after_disposal = release.is_closed();
        assert!(closed.is_ok());
        assert!(matches!(
            &refused,
            Some(NodeExecutionRefusal::SessionClosed { .. })
        ));
        assert_eq!(entries, 0);
        assert_eq!(retained_allocation, Some(allocation));
        assert_eq!(retained_bytes.as_deref(), Some([31_u8, 37].as_slice()));
        assert!(!permission_before_disposal && permission_after_disposal);
        assert!(after_disposal.is_none());
    });
}
#[test]
fn public_node_missing_host_restores_the_declaration_for_original_work_retry() {
    let host = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let mut node = host
        .block_on(
            App::new()
                .actor(Counter::new().stop_on_shutdown())
                .open_node(listening(&Holder::Recipient)),
        )
        .unwrap_or_else(|_| panic!("actual Node opens"));
    let original: Arc<[u8]> = Arc::from([41_u8, 43]);
    let allocation = Arc::as_ptr(&original);
    let weak = Arc::downgrade(&original);
    let calls = Arc::new(AtomicUsize::new(0));
    let work_calls = Arc::clone(&calls);
    let (release, permission) = oneshot::channel::<()>();
    let work = async move |_: &RunningApp<_, _>| {
        work_calls.fetch_add(1, Ordering::SeqCst);
        let permitted = permission.await;
        (permitted, original)
    };
    let (work, host_cause) = {
        let mut refused = pin!(node.run_with(work));
        match refused
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(Err(NodeExecutionRefusal::Host { work, cause })) => (work, cause),
            Poll::Ready(Err(other)) => {
                drop(other);
                panic!("actual absent-host classification");
            }
            Poll::Ready(Ok(run)) => {
                drop(run);
                panic!("no entered host may issue execution");
            }
            Poll::Pending => panic!("an absent host is refused before any wait"),
        }
    };
    let entries_after_refusal = calls.load(Ordering::SeqCst);
    let retained = weak.upgrade().expect("host refusal retains original Work");
    let retained_allocation = Arc::as_ptr(&retained);
    drop(retained);
    host.block_on(async {
        let released = release.send(());
        let NodeRun {
            work: NodeWork::Completed((permitted, original)),
            shutdown,
        } = node
            .run_with(work)
            .await
            .unwrap_or_else(|_| panic!("actual restored declaration retries once"))
        else {
            panic!("same original Work executes after retry");
        };
        let closed = node.close().await;
        let entries_after_retry = calls.load(Ordering::SeqCst);
        let output_allocation = Arc::as_ptr(&original);
        assert!(
            host_cause.is_missing_context()
                && released.is_ok()
                && permitted.is_ok()
                && closed.is_ok()
        );
        assert_eq!(entries_after_refusal, 0);
        assert_eq!(entries_after_retry, 1);
        assert_eq!(retained_allocation, allocation);
        assert_eq!(output_allocation, allocation);
        assert_eq!(original.as_ref(), [41_u8, 43]);
        let _address = retired_root(shutdown);
        drop((original, host_cause));
    });
}

#[test]
fn public_node_absent_startup_host_preserves_original_inputs_and_usable_application() {
    let application = App::new().actor(Counter::new().stop_on_shutdown());
    let network = listening(&Holder::Recipient);
    let original_configuration = network_originals(&network);
    let absent_host = Handle::try_current().expect_err("this ordinary test has no entered host");
    let host = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (first_poll, opened) = {
        let mut opening = pin!(application.open_node(network));
        let first = opening
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
        match first {
            Poll::Ready(opened) => (Poll::Ready(()), opened),
            Poll::Pending => {
                let opened = host.block_on(opening.as_mut());
                (Poll::Pending, opened)
            }
        }
    };
    let NodeOpenError {
        application,
        network,
        cause: refusal,
    } = match opened {
        Err(inputs) => inputs,
        Ok(mut node) => {
            let _closed = host.block_on(node.close());
            drop(node);
            panic!("unexpected native Session acquisition after acquiring close result");
        }
    };
    let retained_configuration = network_originals(&network);
    let actual_source = refusal
        .source()
        .and_then(|source| source.downcast_ref::<TryCurrentError>());
    let expected_source = match &refusal {
        NodeStartupRefusal::Host { cause } => Some(cause),
        _ => None,
    };
    let exact_source = match (actual_source, expected_source) {
        (Some(actual), Some(expected)) => ptr::eq(actual, expected),
        _ => false,
    };
    let (admitted, reply, client, shutdown) = host.block_on(async {
        let running = application
            .start()
            .await
            .unwrap_or_else(|_| panic!("returned original local Application is usable"));
        let target = counter_recipient(&running);
        let mut client = running.external::<CounterValue>().unwrap();
        let admitted = client
            .send(&target, CounterMessage::Read(client.recipient()))
            .await;
        let reply = if admitted.is_ok() {
            client.receive().await
        } else {
            None
        };
        (
            admitted,
            reply,
            client,
            running.shutdown_with_report().await,
        )
    });
    assert!(admitted.is_ok());
    let address = retired_root(shutdown);
    assert_eq!(
        reply.as_ref().map(|reply| (reply.from, reply.message)),
        Some((address, 0))
    );
    assert!(matches!(first_poll, Poll::Ready(())));
    assert!(absent_host.is_missing_context());
    assert!(matches!(&refusal, NodeStartupRefusal::Host { cause } if cause.is_missing_context()));
    assert!(exact_source);
    assert_eq!(retained_configuration, original_configuration);
    drop((client, network, refusal, absent_host));
}

#[path = "hosting.rs"]
mod hosting;
