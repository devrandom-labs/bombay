//! Exact child capability isolation across two actual Applications.
//! Only a Node binding holds the application handle that decides association, so
//! Node A exports its target child; nothing queries that export and no caller is
//! authenticated here.
use super::super::providers::{
    CounterOperation as ReadOperation, ProtectedMessage, Purpose, ReadReplyRef, ReadRequest,
    VerificationError, limits, recorded,
};
use super::{
    Counter, CounterChildren, CounterExports, CounterMessage, CounterParent, CounterStopExport,
    CounterValue, Holder, listening, retired_root,
};
use bombay::actors::ActorExt;
use bombay::behavior::{EstablishedActor, EstablishedRecipient, User};
use bombay::prelude::{App, ExternalActor, MailAddr, RunningApp, StopOnShutdown};
use bombay::remote::{
    CallbackExportInputs, Export, ExportClientError, ExportError, ExportLimits, NodeHandle,
    NodeParts, NodeRun, NodeWork, RefusalRetention, reply,
};
use bombay::{ActorFailureAssessment, InstalledActor, RetirementAssessment};
use futures_util::FutureExt;
use std::cell::RefCell;
use std::num::NonZeroUsize;
use tokio::runtime::Builder;
use tokio::sync::oneshot;

type Parent = StopOnShutdown<CounterParent>;
type Child = StopOnShutdown<Counter>;

/// The parent did not publish its children to the Node binding.
struct ChildrenUnavailable;

/// One child's address beside its installed retirement observation.
fn installed(child: &EstablishedActor<Child>) -> (MailAddr, InstalledActor<Child>) {
    let mut export = CounterStopExport::default();
    let address = child.recipient().interpret(&mut export);
    child.clone().interpret_actor(&mut export);
    let installed = export
        .installed
        .expect("an established child keeps its installed authority");
    (address, installed)
}

/// A child joined beneath its stopped parent reports its own established retirement.
fn assert_child_retired(child: &InstalledActor<Child>) {
    let report = child
        .retirement()
        .now_or_never()
        .expect("the joined application retired its child");
    assert_eq!(report.retirement(), RetirementAssessment::Established);
    assert_eq!(report.failures(), ActorFailureAssessment::NoFailuresFound);
}

/// What ordinary application B keeps of its prepared child after A's challenge.
struct ForeignChild {
    address: MailAddr,
    audited: Option<(MailAddr, u64)>,
}

/// Run ordinary application B: prepare its target child at two, offer that exact
/// capability to A, audit the child once A has finished, then join B.
async fn foreign_child(
    application: App<(Parent, ())>,
    mut exports: ExternalActor<CounterExports>,
    mut values: ExternalActor<CounterValue>,
    offered: oneshot::Sender<(EstablishedRecipient<Counter>, MailAddr)>,
    permission: oneshot::Receiver<()>,
) -> ForeignChild {
    let running = application
        .start()
        .await
        .unwrap_or_else(|_| panic!("actual ordinary B execution"));
    let parent = running
        .actor::<Parent, _>()
        .recipient()
        .expect("a single registered actor exposes its exact recipient");
    let export = exports.send(&parent, exports.recipient()).await;
    let published = exports.receive().await.expect("actual B export");
    let CounterChildren { target, sibling } = &published.message;
    let (sibling_address, sibling_installed) = installed(sibling);
    let (address, target_installed) = installed(target);
    let recipient = target.recipient();
    let first = values.send(&recipient, CounterMessage::Increment).await;
    let second = values.send(&recipient, CounterMessage::Increment).await;
    let fence = values
        .send(&recipient, CounterMessage::Read(values.recipient()))
        .await;
    let prepared = if fence.is_ok() {
        values.receive().await
    } else {
        None
    };
    let offer = offered.send((recipient.clone(), address));
    let permitted = permission.await;
    let read = values
        .send(&recipient, CounterMessage::Read(values.recipient()))
        .await;
    let audited = if read.is_ok() {
        values.receive().await
    } else {
        None
    };
    let root_address = retired_root(running.shutdown_with_report().await);
    assert!(export.is_ok() && first.is_ok() && second.is_ok() && fence.is_ok());
    assert_eq!(
        prepared.as_ref().map(|reply| (reply.from, reply.message)),
        Some((address, 2))
    );
    assert!(offer.is_ok() && permitted.is_ok() && read.is_ok());
    assert_eq!(published.from, root_address);
    assert_ne!(address, sibling_address);
    assert_child_retired(&target_installed);
    assert_child_retired(&sibling_installed);
    drop((published, exports));
    ForeignChild {
        address,
        audited: audited.map(|reply| (reply.from, reply.message)),
    }
}

/// Run `check` on the handle of Node A's Counter parent, whose target child the Node
/// exports, then join a clean Node and return the parent's joined root address.
async fn exported_parent<Check, Output>(
    application: App<(Parent, ())>,
    exports: ExternalActor<CounterExports>,
    check: Check,
) -> (Output, MailAddr)
where
    Check: AsyncFnOnce(NodeHandle<Parent>, ExternalActor<CounterExports>) -> Output,
{
    let records = RefCell::new(Vec::new());
    let verify = async |bytes: &[u8], proof: &[u8]| {
        let original = ProtectedMessage {
            protected: bytes.into(),
            proof: proof.into(),
        };
        recorded::verify(&original, &records).await
    };
    let protect = async |bytes: &[u8], receipt: &recorded::Receipt| {
        recorded::protect(bytes, receipt, &records).await
    };
    let current = |receipt: &recorded::Receipt, runtime: &str, target: MailAddr| {
        let (claims, _) = recorded::projection(receipt);
        if claims.bombay.runtime_generation.as_ref() == runtime
            && claims.bombay.actor_generation == target.0
        {
            Ok(())
        } else {
            Err(VerificationError::Invalid)
        }
    };
    let maximum = NonZeroUsize::new(2).unwrap();
    let export = Export::new(
        CallbackExportInputs {
            key: "bombay/hosting/target".to_owned(),
            limits: ExportLimits {
                refusals: RefusalRetention::Retain,
                queued_queries: maximum,
                retained_queries: maximum,
                retained_requests: maximum,
                diagnostics: maximum,
            },
            json_limits: limits(),
            decode: |bytes: &[u8]| {
                serde_json::from_slice::<ReadRequest>(bytes).map(|request| request.operation)
            },
            verify: &verify,
            protect: &protect,
            same_request: |left: &recorded::Receipt, right: &recorded::Receipt| {
                recorded::projection(left).1 == recorded::projection(right).1
            },
            current_request: &current,
            current_reply: &current,
        },
        reply(
            |operation: ReadOperation| match operation {
                ReadOperation::Read => Ok::<_, ReadOperation>(CounterMessage::Read),
            },
            |receipt: &recorded::Receipt, original: &User<MailAddr, u64>| {
                serde_json::to_vec(&ReadReplyRef {
                    bombay: &recorded::projection(receipt).0.bombay,
                    kind: Purpose::ReadReply,
                    operation: ReadOperation::Read,
                    value: &original.message,
                })
                .map(Vec::into_boxed_slice)
            },
        ),
    );
    let node = application
        .open_node(listening(&Holder::Recipient))
        .await
        .unwrap_or_else(|_| panic!("actual single Node opens"));
    let held = RefCell::new(Some(exports));
    let bound = RefCell::new(None);
    let mut node = node.exports::<Parent, _, _, _, _>(export, async |application| {
        let mut exports = held.borrow_mut().take().ok_or(ChildrenUnavailable)?;
        let requested = exports
            .send(
                &application.root().established_recipient(),
                exports.recipient(),
            )
            .await;
        let target = exports
            .receive()
            .await
            .map(|children| children.message.target);
        *bound.borrow_mut() = Some((application.clone(), exports));
        match (requested, target) {
            (Ok(()), Some(target)) => Ok(target),
            _ => Err(ChildrenUnavailable),
        }
    });
    let run = node
        .run_with(async |_: &RunningApp<_, _>| {
            let (application, exports) = bound
                .borrow_mut()
                .take()
                .expect("the binding keeps the application handle for its Work");
            check(application, exports).await
        })
        .await
        .unwrap_or_else(|_| panic!("actual Node A execution"));
    let NodeParts {
        exports: _,
        binding: target,
        close: closed,
        execution_poll_panic: polling,
        execution_disposal_panics: disposals,
        withdrawal_poll_panic: withdrawal_polling,
        withdrawal_disposal_panic: withdrawal_disposal,
    } = node
        .into_parts()
        .unwrap_or_else(|_| panic!("joined Node finalization remains acquired"));
    let NodeRun {
        work: NodeWork::Completed(output),
        shutdown,
    } = run
    else {
        panic!("actual A Work output");
    };
    assert!(matches!(target, Some(Ok(_))) && closed.is_ok());
    assert!(polling.is_none() && disposals.is_empty());
    assert!(withdrawal_polling.is_none() && withdrawal_disposal.is_none());
    (output, retired_root(shutdown))
}

#[test]
fn same_address_foreign_child_keeps_its_owning_application() {
    let host = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    host.block_on(async {
        // Pre-establish equal real reply owners; no Work allocates another port.
        let application_a = App::new().actor(CounterParent::default().stop_on_shutdown());
        let exports_a = application_a.external::<CounterExports>().unwrap();
        let mut values_a = application_a.external::<CounterValue>().unwrap();
        let application_b = App::new().actor(CounterParent::default().stop_on_shutdown());
        let exports_b = application_b.external::<CounterExports>().unwrap();
        let values_b = application_b.external::<CounterValue>().unwrap();
        let (offered, foreign) = oneshot::channel();
        let (advance, permission) = oneshot::channel::<()>();
        let execution_b = foreign_child(application_b, exports_b, values_b, offered, permission);
        let execution_a = exported_parent(
            application_a,
            exports_a,
            async move |application, mut exports_a| {
                let export = exports_a
                    .send(
                        &application.root().established_recipient(),
                        exports_a.recipient(),
                    )
                    .await;
                let published = exports_a.receive().await;
                let CounterChildren { target, sibling } =
                    &published.as_ref().expect("actual A export").message;
                let root_address = application.root().address();
                let (sibling_address, sibling_installed) = installed(sibling);
                let (address, target_installed) = installed(target);
                let recipient = target.recipient();
                let offered = foreign.await;
                let (foreign_recipient, foreign_address) =
                    offered.as_ref().expect("actual B capability");
                // A's own application decides association when it is formed, not
                // after retirement: an equal address does not make B's child its actor.
                let challenged = application.actor_address(foreign_recipient);
                let attempted = match &challenged {
                    Ok(_) => Some(values_a.try_send(foreign_recipient, CounterMessage::Increment)),
                    Err(_) => None,
                };
                let associated = application.actor_address(&recipient);
                let control = match &associated {
                    Ok(_) => Some(values_a.try_send(&recipient, CounterMessage::Increment)),
                    Err(_) => None,
                };
                let read = values_a
                    .send(&recipient, CounterMessage::Read(values_a.recipient()))
                    .await;
                let audited = if read.is_ok() {
                    values_a.receive().await
                } else {
                    None
                };
                let foreign_address = *foreign_address;
                let advanced = advance.send(());
                let stopped = application.shutdown();
                (
                    export,
                    published,
                    root_address,
                    address,
                    sibling_address,
                    recipient,
                    offered,
                    foreign_address,
                    challenged,
                    attempted,
                    associated,
                    control,
                    read,
                    audited,
                    advanced,
                    stopped,
                    target_installed,
                    sibling_installed,
                    exports_a,
                    values_a,
                )
            },
        );
        let ((output_a, joined_root_a), foreign_child) = tokio::join!(execution_a, execution_b);
        let (
            export_a,
            published_a,
            root_address_a,
            address_a,
            sibling_address_a,
            recipient_a,
            offered_b,
            foreign_address,
            challenged,
            attempted,
            associated,
            control,
            read_a,
            audited_a,
            advanced,
            stopped_a,
            target_installed,
            sibling_installed,
            exports_a,
            values_a,
        ) = output_a;
        let ForeignChild {
            address: address_b,
            audited: audited_b,
        } = foreign_child;
        assert!(export_a.is_ok() && offered_b.is_ok() && advanced.is_ok() && read_a.is_ok());
        assert_eq!(stopped_a, Ok(()));
        assert_eq!(address_a, address_b);
        assert_eq!(foreign_address, address_b);
        assert_eq!(joined_root_a, root_address_a);
        assert_eq!(
            published_a.as_ref().map(|reply| reply.from),
            Some(root_address_a)
        );
        // Independent native effects FIRST: the omission cut must expose B=3.
        assert_eq!(
            audited_a.as_ref().map(|reply| (reply.from, reply.message)),
            Some((address_a, 1))
        );
        assert_eq!(audited_b, Some((address_b, 2)));
        let offered_recipient = offered_b.as_ref().ok().map(|(recipient, _)| recipient);
        assert!(matches!(&challenged, Err(ExportError::UnownedTarget)) && attempted.is_none());
        assert_eq!(associated.as_ref().ok(), Some(&address_a));
        assert!(matches!(&control, Some(Ok(()))));
        assert_ne!(offered_recipient, Some(&recipient_a));
        assert_ne!(address_a, sibling_address_a);
        assert_child_retired(&target_installed);
        assert_child_retired(&sibling_installed);
        drop((
            published_a,
            offered_b,
            challenged,
            attempted,
            associated,
            control,
            exports_a,
            values_a,
        ));
    });
}

#[test]
fn unhosted_export_clients_preserve_exact_application_ownership() {
    let host = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    host.block_on(async {
        // Establish matching reply owners before either Application starts.
        let application_a = App::new().actor(CounterParent::default().stop_on_shutdown());
        let exports_a = application_a.external::<CounterExports>().unwrap();
        let mut values_a = application_a.external::<CounterValue>().unwrap();
        let application_b = App::new().actor(CounterParent::default().stop_on_shutdown());
        let exports_b = application_b.external::<CounterExports>().unwrap();
        let values_b = application_b.external::<CounterValue>().unwrap();
        let (offered, foreign) = oneshot::channel();
        let (advance, permission) = oneshot::channel::<()>();
        let execution_b = foreign_child(application_b, exports_b, values_b, offered, permission);
        let execution_a = exported_parent(
            application_a,
            exports_a,
            async move |application, mut exports_a| {
                let export = exports_a
                    .send(
                        &application.root().established_recipient(),
                        exports_a.recipient(),
                    )
                    .await;
                let published = exports_a.receive().await;
                let CounterChildren { target, sibling } =
                    &published.as_ref().expect("actual A export").message;
                let root_address = application.root().address();
                let (sibling_address, sibling_installed) = installed(sibling);
                let (address, target_installed) = installed(target);
                let recipient = target.recipient();
                let offered = foreign.await;
                let (foreign_recipient, foreign_address) =
                    offered.as_ref().expect("actual B capability");
                let before_refusals = application.external::<CounterValue>().unwrap();
                let challenged =
                    application.export_client::<_, CounterValue>(foreign_recipient.clone());
                let after_foreign = application.external::<CounterValue>().unwrap();
                let external = application.external::<Counter>().unwrap();
                let external_recipient = external.recipient();
                let challenged_external =
                    application.export_client::<_, CounterValue>(external_recipient.clone());
                let after_external = application.external::<CounterValue>().unwrap();
                let allocation_observation = [
                    before_refusals.address(),
                    after_foreign.address(),
                    external.address(),
                    after_external.address(),
                ];
                let attempted = match &challenged {
                    Ok(client) => Some(client.send(CounterMessage::Increment).await),
                    Err(_) => None,
                };
                let associated = application.export_client::<_, CounterValue>(recipient.clone());
                let control = match &associated {
                    Ok(client) => Some(client.send(CounterMessage::Increment).await),
                    Err(_) => None,
                };
                let read = values_a
                    .send(&recipient, CounterMessage::Read(values_a.recipient()))
                    .await;
                let audited = if read.is_ok() {
                    values_a.receive().await
                } else {
                    None
                };
                let foreign_address = *foreign_address;
                let advanced = advance.send(());
                let stopped = application.shutdown();
                (
                    export,
                    published,
                    root_address,
                    address,
                    sibling_address,
                    offered,
                    foreign_address,
                    challenged,
                    attempted,
                    associated,
                    control,
                    read,
                    audited,
                    (
                        challenged_external,
                        external_recipient,
                        allocation_observation,
                        external,
                        before_refusals,
                        after_foreign,
                        after_external,
                    ),
                    advanced,
                    stopped,
                    target_installed,
                    sibling_installed,
                    exports_a,
                    values_a,
                )
            },
        );
        let ((output_a, joined_root_a), foreign_child) = tokio::join!(execution_a, execution_b);
        let (
            export_a,
            published_a,
            root_address_a,
            address_a,
            sibling_address_a,
            offered_b,
            foreign_address,
            challenged,
            attempted,
            associated,
            control,
            read_a,
            audited_a,
            (
                challenged_external,
                external_recipient,
                allocation_observation,
                external,
                before_refusals,
                after_foreign,
                after_external,
            ),
            advanced,
            stopped_a,
            target_installed,
            sibling_installed,
            exports_a,
            values_a,
        ) = output_a;
        let ForeignChild {
            address: address_b,
            audited: audited_b,
        } = foreign_child;
        assert!(export_a.is_ok() && offered_b.is_ok() && advanced.is_ok() && read_a.is_ok());
        assert_eq!(stopped_a, Ok(()));
        assert_eq!(address_a, address_b);
        assert_eq!(foreign_address, address_b);
        assert_eq!(joined_root_a, root_address_a);
        assert_eq!(
            published_a.as_ref().map(|reply| reply.from),
            Some(root_address_a)
        );
        assert_ne!(address_a, sibling_address_a);
        assert_child_retired(&target_installed);
        assert_child_retired(&sibling_installed);
        // Independent native effects FIRST: the omission cut must expose B=3.
        assert_eq!(
            audited_a.as_ref().map(|reply| (reply.from, reply.message)),
            Some((address_a, 1))
        );
        assert_eq!(audited_b, Some((address_b, 2)));
        let offered_recipient = offered_b.as_ref().ok().map(|(recipient, _)| recipient);
        let refused_recipient = challenged.as_ref().err().map(|error| &error.target);
        let associated_recipient = published_a
            .as_ref()
            .map(|reply| reply.message.target.recipient());
        assert_eq!(refused_recipient, offered_recipient);
        assert!(matches!(
            &challenged,
            Err(ExportClientError {
                target: _,
                cause: ExportError::UnownedTarget
            })
        ));
        assert!(matches!(
            &challenged_external,
            Err(ExportClientError { target, cause: ExportError::UnownedTarget })
                if target == &external_recipient
        ));
        let [
            before_refusals_address,
            after_foreign_address,
            external_address,
            after_external_address,
        ] = allocation_observation;
        assert_eq!(after_foreign_address.0, before_refusals_address.0 + 1);
        assert_eq!(after_external_address.0, external_address.0 + 1);
        assert!(challenged.is_err() && attempted.is_none());
        assert!(associated.is_ok() && matches!(&control, Some(Ok(()))));
        assert_ne!(refused_recipient, associated_recipient.as_ref());
        drop((
            published_a,
            offered_b,
            challenged,
            attempted,
            associated,
            control,
            exports_a,
            values_a,
            challenged_external,
            external_recipient,
            external,
            before_refusals,
            after_foreign,
            after_external,
        ));
    });
}
