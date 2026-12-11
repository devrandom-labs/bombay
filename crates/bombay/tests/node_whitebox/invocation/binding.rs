//! Public Node binding: retained waits and explicit whole-operation surrender.
use super::super::counter::{CounterIncremented, CounterProcessed, CounterValue};
use super::super::protocol::{
    self, CounterOperation, EndpointRole, ProtectedMessage, Purpose, ReadReplyRef, ReadRequest,
    configuration, limits, recorded,
};
use super::super::{Counter, CounterMessage};
use crate::App;
use crate::RunningApp;
use crate::actors::ActorExt;
use crate::application::node::NodeHandle;
use crate::application::node::whitebox;
use crate::application::node::{Binding, Node};
use crate::behavior::{EstablishedRecipient, Never, User};
use crate::local::endpoint::ExtractLocalEndpoint;
use crate::remote::{
    CallbackExportInputs, Export, ExportLimits, NodeParts, RefusalRetention, reply,
};
use crate::remote::{NodeRun, NodeWork};
use crate::{ActorFailureAssessment, MailAddr, RetirementAssessment};
use behavior_actors::{Crash, StopOnShutdown};
use core::future::{Future, poll_fn};
use core::pin::pin;
use core::task::Poll;
use futures_util::FutureExt;
use futures_util::future::Either;
use std::cell::{Cell, RefCell};
use std::io::ErrorKind;
use std::net::TcpListener;
use std::num::NonZeroUsize;
use std::ptr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::lookup_host;
use tokio::sync::oneshot;
use tokio::sync::oneshot::error::{RecvError, TryRecvError};
use tokio::time::timeout;
use zenoh::session::SessionClosedError;

type CounterHandle = NodeHandle<StopOnShutdown<Counter>>;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::too_many_lines,
    reason = "one public pending binding retains its original operation, independent progress and every joined result"
)]
async fn borrowed_binding_wait_keeps_the_original_node_operation() {
    Box::pin(timeout(Duration::from_secs(30), async {
        let registered: [ProtectedMessage; 0] = [];
        let binding = protocol::Binding {
            deployment: "pending-binding", caller: "caller", controller: "owner",
            actor: "counter", host: "receiver", protocol: "counter",
            target_assignment: "root", logical_session: 443,
        };
        let verify = async |bytes: &[u8], proof: &[u8]| {
            recorded::verify::<CounterOperation>(
                &ProtectedMessage { protected: bytes.into(), proof: proof.into() },
                &registered, binding,
            ).await
        };
        let protect = async |_: &[u8], _: &recorded::Receipt<CounterOperation>| {
            Err::<Box<[u8]>, _>(protocol::VerificationError::Invalid)
        };
        let current = |receipt: &recorded::Receipt<CounterOperation>, runtime: &str, target: MailAddr| {
            let scope = recorded::projection(receipt);
            if scope.kind == Purpose::Request
                && scope.bombay.runtime_generation.as_ref() == runtime
                && scope.bombay.actor_generation == target.0
                && recorded::identity(receipt).0 == &binding {
                Ok(())
            } else { Err(protocol::VerificationError::Invalid) }
        };
        let maximum = NonZeroUsize::new(2).unwrap();
        let export = Export::new(
            CallbackExportInputs {
                key: "bombay/binding/retained".to_owned(),
                limits: ExportLimits { refusals: RefusalRetention::Retain, queued_queries: maximum,
                    retained_queries: maximum, retained_requests: maximum, diagnostics: maximum },
                json_limits: limits(),
                decode: |bytes: &[u8]| serde_json::from_slice::<ReadRequest<CounterOperation>>(bytes)
                    .map(|request| request.operation),
                verify: &verify,
                protect: &protect,
                same_request: |left, right| recorded::identity(left) == recorded::identity(right),
                current_request: &current,
                current_reply: &current,
            },
            reply(
                |CounterOperation::Read| Ok::<_, CounterOperation>(|reply_to: EstablishedRecipient<CounterValue>| CounterMessage::Read(reply_to)),
                |receipt: &recorded::Receipt<CounterOperation>, original: &User<MailAddr, u64>| {
                    let scope = recorded::projection(receipt);
                    serde_json::to_vec(&ReadReplyRef { bombay: &scope.bombay, kind: Purpose::ReadReply,
                        operation: &scope.operation, value: &original.message }).map(Vec::into_boxed_slice)
                },
            ),
        );
        let node = App::new().actor(Counter::new().stop_on_shutdown())
            .open_node(configuration("tls/localhost:0", &EndpointRole::Receiver)).await
            .unwrap_or_else(|_| panic!("the actual public Node opens before binding"));
        let connection = node.session.raw_session().clone();
        let initially_closed = connection.is_closed();
        let (entered, binding_pending) = oneshot::channel();
        let (release, permitted) = oneshot::channel::<()>();
        let mut node = node.exports::<StopOnShutdown<Counter>, _, _, _, _>(export, async move |application: &CounterHandle| {
            let target = application.root().established_recipient();
            let origin = application.actor_address(&target).unwrap();
            let mut replies = application.client::<CounterProcessed>().unwrap();
            let admitted = replies.send(CounterMessage::IncrementAndReply {
                request_sequence: 449, reply_to: replies.recipient(),
            }).await;
            let original = replies.receive().await;
            let mut entered = Some((entered, (application.clone(), origin, admitted, original)));
            let mut permitted = pin!(permitted);
            poll_fn(|context| {
                let observed = permitted.as_mut().poll(context);
                if observed.is_pending()
                    && let Some((publication, original)) = entered.take()
                {
                    let published = publication.send(original);
                    published.unwrap_or_else(|_| panic!("the actual Pending binder has an independent observer"));
                }
                observed
            }).await.expect("the retained original permission releases binding");
            Ok::<_, Never>(target)
        });
        let calls = Cell::new(0);
        let output = Box::new(457_u64);
        let output_allocation = ptr::from_ref(output.as_ref());
        let invoked = &calls;
        let work = Box::new(move |running: &RunningApp<_, _>| { let application = whitebox::handle::<StopOnShutdown<Counter>, _, _, _>(running);
            invoked.set(invoked.get() + 1);
            async move {
                let shutdown = application.shutdown();
                let retired = application.retirement().await;
                (output, shutdown, retired)
            }
        });
        let (outcome, application, origin, admission, original, cancelled_wait, before, held, sibling, released) = {
            let mut operation = Box::pin(node.run_with(work));
            let (application, origin, admission, original) = tokio::select! {
                biased;
                original = binding_pending => original.expect("the real opened Node reaches pending binding"),
                _ = operation.as_mut() => panic!("the owned operation cannot complete through a held binder"),
            };
            let cancelled_wait = operation.as_mut().now_or_never();
            let before = calls.get();
            let sibling = whitebox::run::<StopOnShutdown<Counter>, _, _, _, _, _>(App::new().actor(Counter::new().stop_on_shutdown()), async |application: NodeHandle<StopOnShutdown<Counter>>| {
                let mut values = application.client::<CounterValue>().unwrap();
                let increment = values.send(CounterMessage::Increment).await;
                let read = values.send(CounterMessage::Read(values.recipient())).await;
                let original = values.receive().await;
                let shutdown = application.shutdown();
                (increment, read, original, shutdown)
            }).await.unwrap_or_else(|_| panic!("the independent Counter Application starts"));
            let held = calls.get();
            let released = release.send(());
            let outcome = operation.await.unwrap_or_else(|_| panic!("the SAME retained Node operation resumes"));
            (outcome, application, origin, admission, original, cancelled_wait, before, held, sibling, released)
        };
        let NodeRun { work, shutdown: shutdown_report } = outcome;
        let shutdown_report =
        shutdown_report.expect("the application joins every registered actor");
        let native = whitebox::root(&shutdown_report);
        let report = native.retirement();
        let notifications = native.notifications();
        let NodeRun { work: sibling_work, shutdown: shutdown_report } = sibling;
        let shutdown_report =
        shutdown_report.expect("the application joins every registered actor");
        let sibling_native = whitebox::root(&shutdown_report);
        let sibling_report = sibling_native.retirement();
        let sibling_notifications = sibling_native.notifications();
        let NodeWork::Completed(sibling_values) = sibling_work else { panic!("independent Work retains its actual completed disposition") };
        let extraction = node.into_parts();
        let (sibling_increment, sibling_read, sibling_value, sibling_shutdown) = sibling_values;
        let sibling_origin = sibling_native;
        let sibling_value = sibling_value.expect("the unrelated Application really progresses while binding is held");
        assert_eq!((sibling_value.from, sibling_value.message), (sibling_origin.address(), 1));
        assert!(sibling_increment.is_ok() && sibling_read.is_ok() && sibling_shutdown.is_ok());
        whitebox::assert_clean(sibling_origin);
        assert_eq!(sibling_report.retirement(), RetirementAssessment::Established);
        assert!(sibling_notifications.termination.is_ok() && sibling_notifications.retirement.is_ok());
        assert!(cancelled_wait.is_none() && released.is_ok());
        let expected = Some(User::new(origin, CounterIncremented { request_sequence: 449 }));
        assert!(admission.is_ok());
        assert_eq!(original, expected);
        let NodeWork::Completed(output) = work else {
            panic!("the retained pending operation must invoke its original Work once after binding");
        };
        assert_eq!((before, held, calls.get()), (0, 0, 1));
        assert!(output.1.is_ok());
        assert_eq!(ptr::from_ref(output.0.as_ref()), output_allocation);
        assert_eq!(*output.0, 457);
        assert_eq!(report, output.2);
        assert_eq!(report.retirement(), RetirementAssessment::Established);
        assert_eq!(report.failures(), ActorFailureAssessment::NoFailuresFound);
        let root_origin = native;
        assert_eq!(root_origin.address(), origin);
        whitebox::assert_clean(root_origin);
        assert!(notifications.termination.is_ok() && notifications.retirement.is_ok());
        let NodeParts {
            exports: export,
            binding: bound,
            close: closed,
            execution_poll_panic: polling,
            execution_disposal_panics: disposal,
            withdrawal_poll_panic: withdrawal_polling,
            withdrawal_disposal_panic: withdrawal_disposal,
        } = extraction
            .unwrap_or_else(|_| panic!("joined Node execution retains its actual binding and close"));
        let (_inputs, _declarations, startup, withdrawal, diagnostics, requests) = export.into_parts();
        let bound = bound.expect("the original binder returned").expect("the original binder succeeded");
        let target = application.actor_address(&bound).expect("the same original bound target remains associated");
        assert_eq!(target, origin);
        assert!(!initially_closed && connection.is_closed() && closed.is_ok());
        assert!(polling.is_none() && disposal.is_empty());
        assert!(withdrawal_polling.is_none() && withdrawal_disposal.is_none());
        assert!(matches!(startup, Some(Ok(()))) && matches!(withdrawal, Some(Ok(()))));
        assert!(diagnostics.is_empty() && requests.is_empty());
    })).await.expect("failure-only watchdog; actual pending, actor and original outcomes prove the law");
}

enum NodeRetention {
    Retained,
    Surrendered,
}

/// What the binding-held cleanup observer received after its `run_with` operation was dropped.
struct SurrenderedCleanup(Result<(), RecvError>);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn surrendered_binding_run_retires_its_actor_without_claiming_joined_node_close() {
    surrender_binding(NodeRetention::Retained).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn surrendered_node_releases_native_admission_and_its_listener() {
    surrender_binding(NodeRetention::Surrendered).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn surrendered_binding_run_publishes_joined_cleanup_to_its_binding() {
    let SurrenderedCleanup(cleanup) = surrender_binding(NodeRetention::Retained).await;
    assert_eq!(cleanup, Ok(()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn surrendered_node_publishes_joined_cleanup_to_its_binding() {
    let SurrenderedCleanup(cleanup) = surrender_binding(NodeRetention::Surrendered).await;
    assert_eq!(cleanup, Ok(()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_pending_run_with_publishes_joined_cleanup_to_its_binding() {
    let SurrenderedCleanup(cleanup) = drop_pending_run_with().await;
    assert_eq!(cleanup, Ok(()));
}

#[expect(
    clippy::too_many_lines,
    reason = "one complete pending-binding trace compares actual retained and surrendered Node ownership through weak native and actor observations"
)]
async fn surrender_binding(retention: NodeRetention) -> SurrenderedCleanup {
    Box::pin(timeout(Duration::from_secs(30), async {
        let registered: [ProtectedMessage; 0] = [];
        let binding = protocol::Binding {
            deployment: "pending-binding", caller: "caller", controller: "owner",
            actor: "counter", host: "receiver", protocol: "counter",
            target_assignment: "root", logical_session: 461,
        };
        let verify = async |bytes: &[u8], proof: &[u8]| {
            recorded::verify::<CounterOperation>(
                &ProtectedMessage { protected: bytes.into(), proof: proof.into() },
                &registered, binding,
            ).await
        };
        let protect = async |_: &[u8], _: &recorded::Receipt<CounterOperation>| {
            Err::<Box<[u8]>, _>(protocol::VerificationError::Invalid)
        };
        let current = |receipt: &recorded::Receipt<CounterOperation>, runtime: &str, target: MailAddr| {
            let scope = recorded::projection(receipt);
            if scope.kind == Purpose::Request
                && scope.bombay.runtime_generation.as_ref() == runtime
                && scope.bombay.actor_generation == target.0
                && recorded::identity(receipt).0 == &binding {
                Ok(())
            } else { Err(protocol::VerificationError::Invalid) }
        };
        let maximum = NonZeroUsize::new(2).unwrap();
        let mut export = Export::new(
            CallbackExportInputs {
                key: "bombay/binding/surrendered".to_owned(),
                limits: ExportLimits { refusals: RefusalRetention::Retain, queued_queries: maximum,
                    retained_queries: maximum, retained_requests: maximum, diagnostics: maximum },
                json_limits: limits(),
                decode: |bytes: &[u8]| serde_json::from_slice::<ReadRequest<CounterOperation>>(bytes)
                    .map(|request| request.operation),
                verify: &verify,
                protect: &protect,
                same_request: |left, right| recorded::identity(left) == recorded::identity(right),
                current_request: &current,
                current_reply: &current,
            },
            reply(
                |CounterOperation::Read| Ok::<_, CounterOperation>(|reply_to: EstablishedRecipient<CounterValue>| CounterMessage::Read(reply_to)),
                |receipt: &recorded::Receipt<CounterOperation>, original: &User<MailAddr, u64>| {
                    let scope = recorded::projection(receipt);
                    serde_json::to_vec(&ReadReplyRef { bombay: &scope.bombay, kind: Purpose::ReadReply,
                        operation: &scope.operation, value: &original.message }).map(Vec::into_boxed_slice)
                },
            ),
        );
        let withdraw = export.take_withdrawal().unwrap();
        let mut withdrawal = Box::pin(withdraw());
        let node = App::new().actor(Counter::new().stop_on_shutdown())
            .open_node(configuration("tls/localhost:0", &EndpointRole::Receiver)).await
            .unwrap_or_else(|_| panic!("the actual public Node opens before pending binding"));
        // Both native owners retain WeakSession; neither prevents last-Session Drop.
        let publisher = node.session.raw_session().declare_publisher("bombay/binding/ownership").await
            .expect("the actual Node Session owns native publication admission");
        let native_before = publisher.put("before-node-drop").await;
        let locators = node.session.raw_session().info().locators().await;
        let locator = locators.iter().find(|locator| locator.protocol().as_str() == "tls")
            .expect("the configured Node has an actual TLS listener");
        let listener = lookup_host(locator.address().as_str()).await
            .expect("the actual native listener address resolves").next()
            .expect("the actual native listener has a socket address");
        let listener_before = TcpListener::bind(listener).map(drop);
        // Constructing this builder does not poll close or retain a counted Session.
        let rescue_close = node.session.raw_session().close();
        let (entered, binding_pending) = oneshot::channel();
        let (permission, permitted) = oneshot::channel::<()>();
        let mut node = Some(node.exports::<StopOnShutdown<Counter>, _, _, _, _>(export, async move |application: &CounterHandle| {
            let target = application.root().established_recipient();
            let origin = application.actor_address(&target).unwrap();
            let mut replies = application.client::<CounterProcessed>().unwrap();
            let admitted = replies.send(CounterMessage::IncrementAndReply {
                request_sequence: 463, reply_to: replies.recipient(),
            }).await;
            let original = replies.receive().await;
            let mut entered = Some((entered, (application.clone(), origin, admitted, original, replies)));
            let mut permitted = pin!(permitted);
            poll_fn(|context| {
                let observed = permitted.as_mut().poll(context);
                if observed.is_pending()
                    && let Some((publication, original)) = entered.take()
                {
                    let handoff = publication.send(original);
                    handoff.unwrap_or_else(|_| panic!("the actual Pending binder has an independent observer"));
                }
                observed
            }).await.expect("this trace never grants binding permission");
            Ok::<_, Never>(target)
        }));
        let calls = Cell::new(0);
        let invoked = &calls;
        let (captured, mut unused_work) = oneshot::channel();
        // The original Box payload is distinct from the retained weak control block.
        let output = Arc::new(Box::new(467_u64));
        let original_output = Arc::downgrade(&output);
        let work = Box::new(move |running: &RunningApp<_, _>| { let application = whitebox::handle::<StopOnShutdown<Counter>, _, _, _>(running);
            invoked.set(invoked.get() + 1);
            async move {
                let transfer = captured.send(output);
                let shutdown = application.shutdown();
                (transfer, shutdown)
            }
        });
        let ((application, origin, admission, original, mut replies), held_output) = {
            let operation = match &retention {
                NodeRetention::Retained => Either::Left(node.as_mut().unwrap().run_with(work)),
                NodeRetention::Surrendered => {
                    let mut owner = node.take().unwrap();
                    Either::Right(async move { owner.run_with(work).await })
                }
            };
            let mut operation = Box::pin(operation);
            let original = tokio::select! {
                biased;
                original = binding_pending => original.expect("the real opened Node reaches pending binding"),
                _ = operation.as_mut() => panic!("the owning run cannot finish through a held binder"),
            };
            let held_output = original_output.strong_count();
            drop(operation);
            (original, held_output)
        };
        // These independent observations precede any manual shutdown or connection close.
        let disposed_work = unused_work.try_recv();
        let disposed_output = original_output.strong_count();
        let disposed_binding = permission.send(());
        let native_after = publisher.put("after-node-drop").await;
        let listener_after = TcpListener::bind(listener).map(drop);
        // Preserve the old retained-Node request. The surrendered row never polls it.
        let requested_withdrawal = match &retention {
            NodeRetention::Retained => Some(withdrawal.as_mut().now_or_never()),
            NodeRetention::Surrendered => None,
        };
        let joining = application.cleanup().expect("the actual Node binder carries real cleanup observation");
        let reply_address = replies.address();
        let mut admissions = Vec::new();
        let mut continued = Vec::new();
        let mut retirement = None;
        let admitted = replies.send(CounterMessage::IncrementAndReply {
            request_sequence: 479, reply_to: replies.recipient(),
        }).await;
        if admitted.is_ok() {
            tokio::select! {
                biased;
                report = application.retirement() => retirement = Some(report),
                original = replies.receive() => continued.push(original),
            }
        }
        admissions.push(admitted);
        // One turn may straddle the cancellation poll. A second causal reply cannot.
        if continued.first().is_some_and(Option::is_some) {
            let admitted = replies.send(CounterMessage::IncrementAndReply {
                request_sequence: 487, reply_to: replies.recipient(),
            }).await;
            if admitted.is_ok() {
                tokio::select! {
                    biased;
                    report = application.retirement() => retirement = Some(report),
                    original = replies.receive() => continued.push(original),
                }
            }
            admissions.push(admitted);
        }
        let before_rescue = continued.iter().flatten()
            .map(|original| (original.from, original.message.request_sequence)).collect::<Vec<_>>();
        let rescue = if before_rescue.len() == 2 { Some(application.shutdown()) } else { None };
        let retired = match retirement {
            Some(original) => original,
            None => application.retirement().await,
        };
        let terminated = application.termination().await;
        let cleanup = joining.await;
        replies.close_admission();
        if continued.iter().all(Option::is_some) {
            while let Some(original) = replies.receive().await {
                continued.push(Some(original));
            }
        }
        let sibling = whitebox::run::<StopOnShutdown<Counter>, _, _, _, _, _>(App::new().actor(Counter::new().stop_on_shutdown()), async |application: NodeHandle<StopOnShutdown<Counter>>| {
            let mut values = application.client::<CounterValue>().unwrap();
            let increment = values.send(CounterMessage::Increment).await;
            let read = values.send(CounterMessage::Read(values.recipient())).await;
            let original = values.receive().await;
            let shutdown = application.shutdown();
            (increment, read, original, shutdown)
        }).await.unwrap_or_else(|_| panic!("the independent Counter Application starts after surrender"));
        let mut extraction = node.take().map(Node::into_parts);
        let incomplete = extraction.as_mut().and_then(|original| original.as_mut().err())
            .map(|original| (original.binding.take(), original.closed.take()));
        // Probe the retained Node's real close before rescue can conceal a defect.
        let explicit_close = match &mut extraction {
            Some(Err(original)) => Some(original.close().await),
            Some(Ok(_)) | None => None,
        };
        let native_closed = publisher.put("before-rescue-close").await;
        // All automatic-drop and explicit-close observations precede this real rescue.
        let rescued = rescue_close.await;
        let publisher_retirement = publisher.undeclare().await;
        let NodeRun { work, shutdown: shutdown_report } = sibling;
        let shutdown_report =
        shutdown_report.expect("the application joins every registered actor");
        let native = whitebox::root(&shutdown_report);
        let report = native.retirement();
        let notifications = native.notifications();
        let NodeWork::Completed((increment, read, value, shutdown)) = work else { panic!("independent Work completes before cleanup") };
        let sibling_origin = native;
        let value = value.expect("the independent Application makes real progress after surrender");
        assert_eq!((value.from, value.message), (sibling_origin.address(), 1));
        assert!(increment.is_ok() && read.is_ok() && shutdown.is_ok());
        whitebox::assert_clean(sibling_origin);
        assert_eq!(report.retirement(), RetirementAssessment::Established);
        assert!(notifications.termination.is_ok() && notifications.retirement.is_ok());
        assert!(rescued.is_ok() && publisher_retirement.is_ok());
        assert!(native_before.is_ok());
        let occupied = listener_before.expect_err("the actual listener excludes competing binds before surrender");
        let occupied = occupied.kind();
        assert_eq!(occupied, ErrorKind::AddrInUse);
        assert_eq!(calls.get(), 0);
        assert_eq!((held_output, disposed_output), (1, 0));
        assert!(matches!(disposed_work, Err(TryRecvError::Closed)));
        assert!(disposed_binding.is_err());
        let observed = continued.iter().flatten()
            .map(|original| (original.from, original.message.request_sequence)).collect::<Vec<_>>();
        let expected = [479, 487].into_iter().take(observed.len()).map(|sequence| (origin, sequence)).collect::<Vec<_>>();
        assert!(continued.iter().all(Option::is_some));
        assert_eq!(observed, expected);
        assert!(observed.len() <= 1, "surrender must prevent a second causally later Counter turn, including accepted replies drained after retirement: {observed:?}");
        if let Some(rescue) = rescue {
            assert!(rescue.is_ok(), "adverse-source cleanup retains its actual shutdown result");
        }
        assert_eq!(terminated, Err(Crash::Cancelled));
        assert_eq!(retired.retirement(), RetirementAssessment::Established);
        assert_eq!(retired.failures(), ActorFailureAssessment::NoFailuresFound);
        let expected = Some(User::new(origin, CounterIncremented { request_sequence: 463 }));
        assert!(admission.is_ok());
        assert_eq!(original, expected);
        for (index, admitted) in admissions.into_iter().enumerate() {
            if let Err(original) = admitted {
                let original = original.into_message();
                let CounterMessage::IncrementAndReply { request_sequence, reply_to } = original else {
                    panic!("refused post-surrender admission retains its exact correlated command");
                };
                let endpoint = reply_to.interpret(&mut ExtractLocalEndpoint);
                assert_eq!(request_sequence, [479, 487][index]);
                assert_eq!(endpoint.address(), reply_address);
            }
        }
        match retention {
            NodeRetention::Retained => {
                assert!(native_after.is_ok());
                let occupied = listener_after.expect_err("the retained Node still owns the actual listener");
                let occupied = occupied.kind();
                assert_eq!(occupied, ErrorKind::AddrInUse);
                assert!(matches!(requested_withdrawal, Some(None)));
                let (binding, closed) = incomplete.expect("the pre-close extraction retained the same incomplete Node");
                assert!(matches!(binding, Some(Binding::Invoked(None))));
                assert!(closed.is_none());
                let explicit_close = explicit_close.expect("the retained Node permits separate explicit native close");
                assert!(explicit_close.is_ok());
                let Some(Err(node)) = extraction else {
                    panic!("whole run surrender cannot manufacture a returned binding and joined native close");
                };
                assert!(node.closed.is_none() && node.unwinds.poll.is_none() && node.unwinds.disposals.is_empty());
                let (_inputs, _declarations, startup, withdrawal, diagnostics, requests) = node.exports.into_parts();
                assert!(startup.is_none() && withdrawal.is_none());
                assert!(diagnostics.is_empty() && requests.is_empty());
            }
            NodeRetention::Surrendered => {
                let cause = native_after.expect_err("whole Node surrender must close native publication admission before rescue");
                let closed = cause.downcast_ref::<SessionClosedError>();
                assert!(closed.is_some(), "native refusal retains the actual SessionClosedError");
                assert!(listener_after.is_ok(), "whole Node surrender must release its actual listener before rescue");
                assert!(requested_withdrawal.is_none(), "the whole-owner row never polls withdrawal");
                assert!(extraction.is_none() && incomplete.is_none() && explicit_close.is_none());
            }
        }
        let cause = native_closed.expect_err("actual native admission is closed after actor cleanup and retained Node close, before weak rescue");
        let closed = cause.downcast_ref::<SessionClosedError>();
        assert!(closed.is_some(), "post-cleanup refusal retains the actual SessionClosedError");
        // Original Work/native terminal products were surrendered, never reconstructed.
        SurrenderedCleanup(cleanup)
    })).await.expect("failure-only watchdog; actual disposal, actor replies and cleanup prove the law")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DropOrderStep {
    Binding,
    Work,
}

struct DropOrderWitness {
    step: DropOrderStep,
    log: Rc<RefCell<Vec<DropOrderStep>>>,
}

impl Drop for DropOrderWitness {
    fn drop(&mut self) {
        self.log.borrow_mut().push(self.step);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_pending_run_with_disposes_binding_before_uninvoked_work() {
    drop_pending_run_with().await;
}

#[expect(
    clippy::too_many_lines,
    reason = "one pending-binding cancellation trace verifies single-poll drop order, actor cancellation and retained Node state"
)]
async fn drop_pending_run_with() -> SurrenderedCleanup {
    Box::pin(timeout(Duration::from_secs(10), async {
        let registered: [ProtectedMessage; 0] = [];
        let binding = protocol::Binding {
            deployment: "pending-binding-drop-order",
            caller: "caller",
            controller: "owner",
            actor: "counter",
            host: "receiver",
            protocol: "counter",
            target_assignment: "root",
            logical_session: 491,
        };
        let verify = async |bytes: &[u8], proof: &[u8]| {
            recorded::verify::<CounterOperation>(
                &ProtectedMessage {
                    protected: bytes.into(),
                    proof: proof.into(),
                },
                &registered,
                binding,
            )
            .await
        };
        let protect = async |_: &[u8], _: &recorded::Receipt<CounterOperation>| {
            Err::<Box<[u8]>, _>(protocol::VerificationError::Invalid)
        };
        let current =
            |receipt: &recorded::Receipt<CounterOperation>, runtime: &str, target: MailAddr| {
                let scope = recorded::projection(receipt);
                if scope.kind == Purpose::Request
                    && scope.bombay.runtime_generation.as_ref() == runtime
                    && scope.bombay.actor_generation == target.0
                    && recorded::identity(receipt).0 == &binding
                {
                    Ok(())
                } else {
                    Err(protocol::VerificationError::Invalid)
                }
            };
        let maximum = NonZeroUsize::new(2).unwrap();
        let export = Export::new(
            CallbackExportInputs {
                key: "bombay/binding/drop-order".to_owned(),
                limits: ExportLimits {
                    refusals: RefusalRetention::Retain,
                    queued_queries: maximum,
                    retained_queries: maximum,
                    retained_requests: maximum,
                    diagnostics: maximum,
                },
                json_limits: limits(),
                decode: |bytes: &[u8]| {
                    serde_json::from_slice::<ReadRequest<CounterOperation>>(bytes)
                        .map(|request| request.operation)
                },
                verify: &verify,
                protect: &protect,
                same_request: |left, right| recorded::identity(left) == recorded::identity(right),
                current_request: &current,
                current_reply: &current,
            },
            reply(
                |CounterOperation::Read| Ok::<_, CounterOperation>(CounterMessage::Read),
                |receipt: &recorded::Receipt<CounterOperation>, original: &User<MailAddr, u64>| {
                    let scope = recorded::projection(receipt);
                    serde_json::to_vec(&ReadReplyRef {
                        bombay: &scope.bombay,
                        kind: Purpose::ReadReply,
                        operation: &scope.operation,
                        value: &original.message,
                    })
                    .map(Vec::into_boxed_slice)
                },
            ),
        );
        let node = App::new().actor(Counter::new().stop_on_shutdown())
            .open_node(configuration("tls/localhost:0", &EndpointRole::Receiver))
            .await
            .unwrap_or_else(|_| panic!("the public Node opens before pending binding"));

        let recorded_drops = Rc::new(RefCell::new(Vec::new()));
        let binding_witness = DropOrderWitness {
            step: DropOrderStep::Binding,
            log: Rc::clone(&recorded_drops),
        };
        let work_witness = DropOrderWitness {
            step: DropOrderStep::Work,
            log: Rc::clone(&recorded_drops),
        };
        let (entered, binding_pending) = oneshot::channel();
        let (_permission, permitted) = oneshot::channel::<()>();
        let mut node = node.exports::<StopOnShutdown<Counter>, _, _, _, _>(export, async move |application: &CounterHandle| {
            let witness = binding_witness;
            let target = application.root().established_recipient();
            let mut entered = Some((entered, application.clone()));
            let mut permitted = pin!(permitted);
            poll_fn(|context| {
                let observed = permitted.as_mut().poll(context);
                if observed.is_pending()
                    && let Some((publication, handle)) = entered.take()
                {
                    let handoff = publication.send(handle);
                    handoff.unwrap_or_else(|_| panic!("pending binder notifies observer once"));
                }
                observed
            })
            .await
            .expect("cancelled mid-flight before binding completes");
            drop(witness);
            Ok::<_, Never>(target)
        });

        let calls = Cell::new(0);
        let invoked = &calls;
        let work = move |running: &RunningApp<_, _>| { let application = whitebox::handle::<StopOnShutdown<Counter>, _, _, _>(running);
            let witness = work_witness;
            invoked.set(invoked.get() + 1);
            async move {
                drop(witness);
                application.shutdown()
            }
        };

        let application = {
            let mut operation = Box::pin(node.run_with(work));
            let handle = tokio::select! {
                biased;
                observed = binding_pending => observed.expect("Node::run_with reaches pending binding"),
                _ = operation.as_mut() => panic!("pending binding cannot complete"),
            };
            let single_poll = poll_fn(|context| Poll::Ready(operation.as_mut().poll(context))).await;
            assert!(single_poll.is_pending());
            assert!(recorded_drops.borrow().is_empty());
            drop(operation);
            handle
        };

        let drop_sequence = recorded_drops.borrow().clone();
        assert_eq!(
            drop_sequence.as_slice(),
            &[DropOrderStep::Binding, DropOrderStep::Work]
        );
        assert_eq!(calls.get(), 0);

        let joining = application
            .cleanup()
            .expect("pending Node binder carries cleanup observation");
        let retired = application.retirement().await;
        let terminated = application.termination().await;
        let cleanup = joining.await;
        assert_eq!(terminated, Err(Crash::Cancelled));
        assert_eq!(retired.retirement(), RetirementAssessment::Established);
        assert_eq!(retired.failures(), ActorFailureAssessment::NoFailuresFound);

        let Err(mut incomplete) = node.into_parts() else {
            panic!("cancelled pending run_with must not report completed binding or close");
        };
        assert!(matches!(incomplete.binding, Some(Binding::Invoked(None))));
        assert!(incomplete.closed.is_none());
        assert!(incomplete.unwinds.poll.is_none());
        assert!(incomplete.unwinds.disposals.is_empty());
        assert!(incomplete.withdrawal_poll_panic.is_none());
        assert!(incomplete.withdrawal_disposal_panic.is_none());
        let explicit_close = incomplete.close().await;
        assert!(explicit_close.is_ok());
        SurrenderedCleanup(cleanup)
    }))
    .await
    .expect("pending-binding cancellation drop-order test finishes within watchdog")
}
