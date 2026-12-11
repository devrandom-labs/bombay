//! Withdrawal authority, original results and actual pending-query retirement.
use super::super::super::RemoteRuntimeId;
use super::super::super::identity::IdentityPreflight;
use super::super::super::{CallbackExportInputs, ExportPanics, ExportRefusals, ProducerPanics};
use super::super::ReplyOriginal;
use super::super::query::Exports;
use super::counter::{Counter, CounterIncremented, CounterMessage, CounterProcessed, CounterValue};
use super::protocol::{
    Binding, EndpointRole, ProtectedMessage, ProviderProfile, Purpose, ReadRequest, ReadRequestRef,
    VerificationError, configuration, current_scope, limits, metadata, recorded,
};
use super::{
    Attempt, Command, Event, Export, ExportError, ExportLimits, RefusalRetention, reply,
    request_originals, submission,
};
use crate::App;
use crate::actors::ActorExt;
use crate::application::node::NodeHandle;
use crate::application::node::whitebox;
use crate::observe;
use crate::remote::{NodeRun, NodeWork};
use crate::{ActorFailureAssessment, MailAddr, RetirementAssessment};
use behavior::{EstablishedRecipient, Never, User};
use behavior_actors::StopOnShutdown;
use core::future::{Future, IntoFuture, poll_fn};
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use futures_util::FutureExt;
use futures_util::future::join;
use std::cell::{Cell, RefCell};
use std::error::Error;
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind, panic_any};
use std::ptr;
use std::slice;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Wake;
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::sync::oneshot;
use zenoh::Wait;
use zenoh::query::ConsolidationMode;
use zenoh::sample::Locality;

// This unbound owner exercises only authority/result operations. The Node
// isolation witness separately exercises the real constructor and interpreter.
fn unbound_export() -> Export<(), (), ()> {
    let (authority, intent) = observe::pair();
    let (publication, withdrawal) = observe::pair();
    Export {
        inputs: (),
        declarations: (),
        startup: None,
        withdrawal,
        withdrawal_publication: Some(publication),
        withdrawal_receipt: Cell::new(None),
        withdrawal_authority: Some(authority),
        withdrawal_intent: intent,
        ingress: Arc::new(Mutex::new(Vec::new())),
        entries: RefCell::new(Vec::new()),
        declaration: Cell::new(None),
        active: None,
    }
}

#[derive(Debug, Error)]
#[error("private native withdrawal detail")]
struct WithdrawalRefusal {
    original: Box<[u8]>,
    disposals: Arc<AtomicUsize>,
}

impl Drop for WithdrawalRefusal {
    fn drop(&mut self) {
        self.disposals.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
fn borrowed_withdrawal_wait_keeps_the_original_refusal() {
    let mut export = unbound_export();
    let intent = export.withdrawal_intent.clone();
    let withdraw = export.take_withdrawal().unwrap();
    let duplicate = export.take_withdrawal();
    let operation = withdraw();
    assert!(duplicate.is_none());
    assert_eq!(intent.try_get(), None);
    let mut operation = pin!(operation);
    let mut context = Context::from_waker(Waker::noop());
    let first = operation.as_mut().poll(&mut context);
    assert!(first.is_pending());
    assert_eq!(intent.try_get(), Some(()));
    let cancelled = operation.as_mut().now_or_never();
    assert!(cancelled.is_none());

    let disposals = Arc::new(AtomicUsize::new(0));
    let original = Box::new(WithdrawalRefusal {
        original: Box::from([137_u8, 139]),
        disposals: Arc::clone(&disposals),
    });
    let error_address = ptr::from_ref(original.as_ref());
    let payload_address = original.original.as_ptr();
    let original: Box<dyn Error + Send + Sync> = original;
    export.retain_withdrawal(Err(original));
    let before_publication = operation.as_mut().poll(&mut context);
    assert!(before_publication.is_pending());
    let recovered = export.undeclare().now_or_never();
    assert_eq!(recovered, Some(()));
    export.complete_withdrawal();
    let observed = operation.as_mut().poll(&mut context);
    let Poll::Ready(Some(Err(observed))) = observed else {
        panic!("the retained operation observes the actual acquired refusal");
    };
    // Repeat finalization cannot replace the acquired Err with settled absence.
    export.complete_withdrawal();
    let final_result = export.into_parts().3.unwrap().unwrap_err();
    assert!(Arc::ptr_eq(&observed, &final_result));
    assert!(matches!(observed.as_ref(), ExportError::Withdrawal { .. }));
    assert_eq!(observed.to_string(), "network withdrawal was refused");
    assert_eq!(
        format!("{observed:?}"),
        "ExportError(network withdrawal was refused)"
    );
    let source = observed
        .source()
        .expect("the root retains its original native cause");
    let source = source.downcast_ref::<WithdrawalRefusal>().unwrap();
    assert!(ptr::eq(source, error_address));
    assert_eq!(source.original.as_ptr(), payload_address);
    assert_eq!(source.original.as_ref(), [137, 139]);
    assert_eq!(source.to_string(), "private native withdrawal detail");
    assert_eq!(disposals.load(Ordering::SeqCst), 0);
    let forward =
        |withdrawal: Result<(), Arc<ExportError>>| -> Result<(), Box<dyn Error + Send + Sync>> {
            withdrawal?;
            Ok(())
        };
    let forwarded = forward(Err(Arc::clone(&observed))).unwrap_err();
    let shared = forwarded.downcast_ref::<Arc<ExportError>>().unwrap();
    assert!(Arc::ptr_eq(shared, &observed));
    let source = forwarded
        .source()
        .unwrap()
        .downcast_ref::<WithdrawalRefusal>()
        .unwrap();
    assert!(ptr::eq(source, error_address));
    drop(forwarded);
    drop(observed);
    assert_eq!(disposals.load(Ordering::SeqCst), 0);
    drop(final_result);
    assert_eq!(disposals.load(Ordering::SeqCst), 1);
}

#[test]
fn unstarted_withdrawal_and_owner_surrender_publish_no_result() {
    let mut export = unbound_export();
    let intent = export.withdrawal_intent.clone();
    let completion = export.withdrawal.clone();
    let withdraw = export.take_withdrawal().unwrap();
    let operation = withdraw();
    drop(operation);
    assert_eq!(intent.try_get(), None);
    drop(export);
    let observed = completion.into_future().now_or_never();
    assert!(observed.is_none());
}

#[test]
fn started_operation_surrender_keeps_the_owner_result() {
    let mut export = unbound_export();
    let intent = export.withdrawal_intent.clone();
    let withdraw = export.take_withdrawal().unwrap();
    let operation = withdraw();
    {
        let mut operation = pin!(operation);
        let mut context = Context::from_waker(Waker::noop());
        let polled = operation.as_mut().poll(&mut context);
        assert!(polled.is_pending());
    }
    assert_eq!(intent.try_get(), Some(()));
    export.retain_withdrawal(Ok(()));
    export.complete_withdrawal();
    let retained = export.into_parts().3;
    assert!(matches!(retained, Some(Ok(()))));
}

#[test]
fn settled_absence_differs_from_pending_withdrawal() {
    let mut export = unbound_export();
    let withdraw = export.take_withdrawal().unwrap();
    let operation = withdraw();
    let mut operation = pin!(operation);
    let mut context = Context::from_waker(Waker::noop());
    let pending = operation.as_mut().poll(&mut context);
    assert!(pending.is_pending());
    let no_declaration = export.undeclare().now_or_never();
    assert_eq!(no_declaration, Some(()));
    export.complete_withdrawal();
    let observed = operation.as_mut().poll(&mut context);
    assert!(matches!(observed, Poll::Ready(None)));
    let retained = export.into_parts().3;
    assert!(retained.is_none());
}

#[test]
fn late_withdrawal_reads_the_completed_native_success() {
    let mut export = unbound_export();
    export.retain_withdrawal(Ok(()));
    export.complete_withdrawal();
    let withdraw = export.take_withdrawal().unwrap();
    let operation = withdraw();
    let observed = operation.now_or_never();
    assert!(matches!(observed, Some(Some(Ok(())))));
    export.complete_withdrawal();
    let retained = export.into_parts().3;
    assert!(matches!(retained, Some(Ok(()))));
}

struct WithdrawalWake;

impl Wake for WithdrawalWake {
    fn wake(self: Arc<Self>) {
        panic!("withdrawal observer notification panicked");
    }
}

#[test]
fn observer_notification_panic_keeps_the_original_native_refusal() {
    let mut export = unbound_export();
    let withdraw = export.take_withdrawal().unwrap();
    let operation = withdraw();
    let mut operation = pin!(operation);
    let waker = Waker::from(Arc::new(WithdrawalWake));
    let mut context = Context::from_waker(&waker);
    let pending = operation.as_mut().poll(&mut context);
    assert!(pending.is_pending());
    let original: Box<dyn Error + Send + Sync> = Box::new(WithdrawalRefusal {
        original: Box::from([149_u8, 151]),
        disposals: Arc::new(AtomicUsize::new(0)),
    });
    let address = ptr::from_ref(original.as_ref());
    export.retain_withdrawal(Err(original));
    let notification = catch_unwind(AssertUnwindSafe(|| {
        export.complete_withdrawal();
    }));
    assert!(notification.is_err());
    let mut context = Context::from_waker(Waker::noop());
    let observed = operation.as_mut().poll(&mut context);
    let Poll::Ready(Some(Err(observed))) = observed else {
        panic!("publication retains the actual refusal before waking the observer");
    };
    export.complete_withdrawal();
    let retained = export.into_parts().3.unwrap().unwrap_err();
    assert!(Arc::ptr_eq(&observed, &retained));
    assert!(matches!(retained.as_ref(), ExportError::Withdrawal { .. }));
    let source = retained
        .source()
        .expect("the acquired native cause survives notification panic");
    assert!(ptr::addr_eq(source, address));
}

#[test]
fn extraction_keeps_a_receipt_when_cleanup_never_publishes() {
    let export = unbound_export();
    let observation = export.withdrawal.clone();
    export.retain_withdrawal(Ok(()));
    let extracted = export.into_parts().3;
    assert!(matches!(extracted, Some(Ok(()))));
    assert!(observation.try_get().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::too_many_lines,
    reason = "one real query schedule proves native withdrawal, the pre-publication unwind, and recovery"
)]
#[allow(
    clippy::disallowed_methods,
    reason = "exercise the native declaration with a directly owned test session"
)]
async fn resumed_withdrawal_keeps_native_success_after_cleanup_panics() {
    const PATH: &str = "bombay/withdrawal/interrupted-cleanup";
    const PANIC: &str = "request policy interrupted export cleanup";
    tokio::time::timeout(Duration::from_secs(30), async {
        let session = zenoh::open(
            configuration("tls/localhost:0", &EndpointRole::Receiver)
                .to_configuration()
                .unwrap(),
        )
        .await
        .unwrap();
        let outcome = whitebox::run::<StopOnShutdown<Counter>, _, _, _, _, _>(
            App::new().actor(Counter::new().stop_on_shutdown()),
            |application: NodeHandle<StopOnShutdown<Counter>>| {
                let session = &session;
                async move {
                    let (entered, verifying) = oneshot::channel();
                    let (release, released) = oneshot::channel();
                    let verification = Cell::new(Some((entered, released)));
                    let querier = session
                        .declare_querier(PATH)
                        .allowed_destination(Locality::SessionLocal)
                        .await
                        .unwrap();
                    let current_request = |(): &(), _: &str, _: MailAddr| -> Result<(), Never> {
                        let matching = querier.matching_status().wait().unwrap().matching();
                        assert!(!matching, "native undeclaration precedes the interruption");
                        panic_any(PANIC);
                    };
                    let maximum = NonZeroUsize::MIN;
                    let mut export =
                            Export::new(
                                CallbackExportInputs {
                                    key: PATH.to_owned(),
                                    limits: ExportLimits {
                                        refusals: RefusalRetention::Retain,
                                        queued_queries: maximum,
                                        retained_queries: maximum,
                                        retained_requests: maximum,
                                        diagnostics: maximum,
                                    },
                                    json_limits: limits(),
                                    decode: |_: &[u8]| Ok::<_, Never>(()),
                                    verify: async |_: &[u8], _: &[u8]| {
                                        let (entered, released) = verification.take().unwrap();
                                        entered.send(()).unwrap();
                                        released.await.unwrap();
                                        Ok::<_, Never>(())
                                    },
                                    protect: async |_: &[u8], (): &()| {
                                        Ok::<Box<[u8]>, Never>(Box::from([]))
                                    },
                                    same_request: |(), ()| true,
                                    current_request,
                                    current_reply: |(): &(), _: &str, _: MailAddr| {
                                        Ok::<_, Never>(())
                                    },
                                },
                                submission(
                                    |()| Ok(|| CounterMessage::Increment),
                                    |(): &(),
                                     _: &Attempt<
                                        Result<(), crate::TrySendError<CounterMessage>>,
                                    >| {
                                        Ok::<Box<[u8]>, Never>(Box::from([]))
                                    },
                                ),
                            );
                    let target = application.root().established_recipient();
                    let controls = export
                        .preflight(
                            &application,
                            &target,
                            &mut Vec::new(),
                            &mut IdentityPreflight::new(None),
                        )
                        .unwrap();
                    <_ as Exports<Counter, Event, (), EstablishedRecipient<Counter>>>::declare(
                        &mut export,
                        session,
                    )
                    .await
                    .unwrap();
                    let matching = querier.matching_status().await.unwrap().matching();
                    assert!(matching);
                    let _replies = querier.get().payload("{}").await.unwrap();
                    let withdraw = export.take_withdrawal().unwrap();
                    {
                        let (stop, joined) = oneshot::channel();
                        let mut serving = pin!(<_ as Exports<
                            Counter,
                            Event,
                            (),
                            EstablishedRecipient<Counter>,
                        >>::serve(
                            &mut export,
                            controls,
                            RemoteRuntimeId::from_zid(session.zid()),
                            joined.shared(),
                        ));
                        tokio::select! {
                            entered = verifying => entered.unwrap(),
                            () = serving.as_mut() => panic!("verification must reach its wait"),
                        }
                        stop.send(()).unwrap();
                        release.send(()).unwrap();
                        let panic = AssertUnwindSafe(serving.as_mut()).catch_unwind().await;
                        let panic = panic.expect_err("cleanup must reach the interrupted policy");
                        assert_eq!(panic.downcast_ref::<&str>(), Some(&PANIC));
                    }
                    let mut observation = pin!(withdraw());
                    let pending = observation.as_mut().now_or_never();
                    assert!(pending.is_none(), "cleanup had yet to publish withdrawal");
                    <_ as Exports<Counter, Event, (), EstablishedRecipient<Counter>>>::withdraw(
                        &mut export,
                    )
                    .await;
                    let observed = observation.await;
                    let extracted = export.into_parts().3;
                    let shutdown = application.shutdown();
                    (observed, extracted, shutdown)
                }
            },
        )
        .await
        .unwrap_or_else(|_| panic!("the real Application starts"));
        let NodeRun {
            work,
            shutdown: shutdown_report,
        } = outcome;
        let shutdown_report =
            shutdown_report.expect("the application joins every registered actor");
        whitebox::assert_clean(whitebox::root(&shutdown_report));
        let NodeWork::Completed((observed, extracted, shutdown)) = work else {
            panic!("the real Application completes its cleanup")
        };
        session.close().await.unwrap();
        assert!(shutdown.is_ok());
        assert!(
            matches!(observed, Some(Ok(()))),
            "observer lost native success: {observed:?}"
        );
        assert!(
            matches!(extracted, Some(Ok(()))),
            "extraction lost native success: {extracted:?}"
        );
    })
    .await
    .expect("watchdog for the forced withdrawal schedule");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::too_many_lines,
    reason = "one native cutoff trace retains pending provider, original request, allocation and actor outcomes through actual cleanup"
)]
#[allow(
    clippy::disallowed_methods,
    reason = "exercise the native transport with a directly owned test session"
)]
async fn requested_withdrawal_releases_the_pending_query_allocation() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let session = zenoh::open(configuration("tls/localhost:0", &EndpointRole::Receiver).to_configuration().unwrap())
            .await.expect("the real native Session opens");
        let outcome = whitebox::run::<StopOnShutdown<Counter>, _, _, _, _, _>(App::new().actor(Counter::new().stop_on_shutdown()), |application: NodeHandle<StopOnShutdown<Counter>>| {
                let session = &session;
                async move {
                    let target = application.root().established_recipient();
                    let origin = application.actor_address(&target).unwrap();
                    let runtime = session.zid().to_string();
                    let mut claims = metadata(ProviderProfile::Recorded, "counter", runtime.clone(), runtime.clone());
                    claims.actor_generation = origin.0;
                    let sequence = claims.request_sequence;
                    let binding = Binding {
                        deployment: "two-node-read-study", caller: "caller", controller: "owner",
                        actor: "counter", host: "receiver", protocol: "counter",
                        target_assignment: "root", logical_session: 431,
                    };
                    let record = ProtectedMessage {
                        protected: serde_json::to_vec(&ReadRequestRef {
                            bombay: &claims, kind: Purpose::Request, operation: Command::Increment,
                        }).unwrap().into_boxed_slice(),
                        proof: Box::from([173_u8, 179]),
                    };
                    let originals = RefCell::new(None);
                    let encoded = Cell::new(None);
                    let (mut release, gate) = oneshot::channel::<()>();
                    let gate = RefCell::new(Some(gate));
                    let (entered, pending_protection) = oneshot::channel();
                    let entered = RefCell::new(Some(entered));
                    let deadline = Instant::now() + Duration::from_secs(25);
                    let current = |receipt: &recorded::Receipt<Command>, runtime: &str, actor: MailAddr| {
                        let scope = recorded::projection(receipt);
                        if scope.bombay.runtime_generation.as_ref() != runtime
                            || scope.bombay.actor_generation != actor.0
                        { return Err(VerificationError::Invalid); }
                        current_scope(scope, &claims, &Command::Increment, Purpose::Request, deadline)
                    };
                    let maximum = NonZeroUsize::new(2).unwrap();
                    let mut export = Export::new(
                        CallbackExportInputs {
                            key: "bombay/withdrawal/allocation".to_owned(),
                            limits: ExportLimits {
                                refusals: RefusalRetention::Retain, queued_queries: maximum,
                                retained_queries: maximum, retained_requests: maximum, diagnostics: maximum,
                            },
                            json_limits: limits(),
                            decode: |bytes: &[u8]| serde_json::from_slice::<ReadRequest<Command>>(bytes)
                                .map(|request| request.operation),
                            verify: async |bytes: &[u8], proof: &[u8]| {
                                let original = ProtectedMessage { protected: bytes.into(), proof: proof.into() };
                                let verified = recorded::verify::<Command>(&original, slice::from_ref(&record), binding).await;
                                if let Ok(receipt) = &verified {
                                    *originals.borrow_mut() = Some(request_originals(bytes, proof, receipt));
                                }
                                verified
                            },
                            protect: async |_: &[u8], _: &recorded::Receipt<Command>| {
                                let original = gate.borrow_mut().take().expect("one actual protection producer");
                                let mut original = pin!(original);
                                poll_fn(|context| {
                                    let observed = original.as_mut().poll(context);
                                    if observed.is_pending()
                                        && let Some(publication) = entered.borrow_mut().take()
                                    {
                                        let published = publication.send(());
                                        published.expect("the real Pending poll has an independent observer");
                                    }
                                    observed
                                }).await.expect("only an explicit release could complete protection");
                                Ok::<_, Never>(Box::<[u8]>::from([181_u8]))
                            },
                            same_request: |left, right| recorded::identity(left) == recorded::identity(right),
                            current_request: &current,
                            current_reply: &current,
                        },
                        reply(
                            |command| match command {
                                Command::Increment => Ok(move |reply_to: EstablishedRecipient<CounterProcessed>| {
                                    CounterMessage::IncrementAndReply { request_sequence: sequence, reply_to }
                                }),
                                command @ Command::Read => Err(command),
                            },
                            |_: &recorded::Receipt<Command>, original: &User<MailAddr, CounterIncremented>| {
                                let encoding = original.message.request_sequence.to_be_bytes().to_vec().into_boxed_slice();
                                encoded.set(Some(encoding.as_ptr()));
                                Ok::<_, Never>(encoding)
                            },
                        ),
                    );
                    let controls = export.preflight(&application, &target, &mut Vec::new(), &mut IdentityPreflight::new(None)).unwrap();
                    <_ as Exports<Counter, Event, (), EstablishedRecipient<Counter>>>::declare(&mut export, session)
                        .await.expect("the production declaration opens");
                    let allocation = export.active.as_ref().unwrap().issuer.clone();
                    let declared_owners = allocation.strong_count();
                    let querier = session.declare_querier("bombay/withdrawal/allocation")
                        .allowed_destination(Locality::SessionLocal).await.unwrap();
                    let matching_before = querier.matching_status().await;
                    let receiving = session.get("bombay/withdrawal/allocation")
                        .allowed_destination(Locality::SessionLocal)
                        .consolidation(ConsolidationMode::None).timeout(Duration::from_secs(5))
                        .payload(record.protected.to_vec()).attachment(record.proof.to_vec())
                        .await.expect("the actual local Query finishes its production callback");
                    let charged = allocation.upgrade().map(|owner| owner.available_permits());
                    let withdraw = export.take_withdrawal().unwrap();
                    // This fixture never publishes or certifies Application cleanup.
                    let (cancellation, uncancelled) = oneshot::channel::<()>();
                    let (observed, ()) = join(
                        async {
                            pending_protection.await.expect("protection actually returned Pending after the native actor reply");
                            let mut operation = pin!(withdraw());
                            let pending = poll_fn(|context| Poll::Ready(operation.as_mut().poll(context))).await;
                            let cancelled_wait = operation.as_mut().now_or_never();
                            let withdrawal = operation.await;
                            (pending, cancelled_wait, withdrawal)
                        },
                        <_ as Exports<Counter, Event, (), EstablishedRecipient<Counter>>>::serve(
                            &mut export, controls, RemoteRuntimeId::for_test(&runtime), uncancelled.shared(),
                        ),
                    ).await;
                    // Capture BEFORE extraction or repeated withdrawal can release a missed Query.
                    let retained_allocation = allocation.upgrade().map(|owner| owner.available_permits());
                    release.closed().await;
                    let surrendered_release = release.send(());
                    let matching_after = querier.matching_status().await;
                    let inspection = querier.undeclare().await;
                    let mut replies = Vec::new();
                    let ending = loop {
                        match receiving.recv_async().await {
                            Ok(original) => replies.push(original),
                            Err(ending) => break ending,
                        }
                    };
                    <_ as Exports<Counter, Event, (), EstablishedRecipient<Counter>>>::withdraw(&mut export).await;
                    drop(cancellation);
                    let (_, _, startup, withdrawal, diagnostics, requests) = export.into_parts();
                    let originals = originals.into_inner().expect("verification acquired exact original buffers");
                    let mut values = application.client::<CounterValue>().unwrap();
                    let first_admission = values.send(CounterMessage::Read(values.recipient())).await;
                    let first_value = values.receive().await;
                    let increment = values.send(CounterMessage::Increment).await;
                    let second_admission = values.send(CounterMessage::Read(values.recipient())).await;
                    let second_value = values.receive().await;
                    let shutdown = application.shutdown();
                    (
                        (startup, withdrawal, diagnostics, requests),
                        (origin, sequence, record, originals, encoded.get()),
                        (declared_owners, maximum, charged, retained_allocation), observed,
                        (matching_before, matching_after, inspection), (replies, ending, surrendered_release),
                        (first_admission, first_value, increment, second_admission, second_value, shutdown),
                    )
                }
            }).await.unwrap_or_else(|_| panic!("the real Counter Application starts"));
        let NodeRun { work, shutdown: shutdown_report } = outcome;
        let shutdown_report =
        shutdown_report.expect("the application joins every registered actor");
        let native = whitebox::root(&shutdown_report);
        let report = native.retirement();
        let notifications = native.notifications();
        let NodeWork::Completed(observations) = work else { panic!("Work and actual Application cleanup complete") };
        let closed = session.close().await;
        let (
            (startup, withdrawal, diagnostics, requests),
            (origin, sequence, record, originals, encoded),
            (declared_owners, maximum, charged, retained_allocation),
            (pending, cancelled_wait, observed),
            (matching_before, matching_after, inspection), (replies, _ending, surrendered_release),
            (first_admission, first_value, increment, second_admission, second_value, shutdown),
        ) = observations;
        let first_value = first_value.expect("the same live Counter answers after withdrawal");
        let second_value = second_value.expect("the same live Counter completes further work");
        assert_eq!((first_value.from, first_value.message), (origin, 1));
        assert_eq!((second_value.from, second_value.message), (origin, 2));
        assert!(first_admission.is_ok() && increment.is_ok() && second_admission.is_ok() && shutdown.is_ok());
        assert!(closed.is_ok());
        assert_eq!(report.retirement(), RetirementAssessment::Established);
        assert_eq!(report.failures(), ActorFailureAssessment::NoFailuresFound);
        let root_origin = native;
        assert_eq!(root_origin.address(), origin);
        whitebox::assert_clean(root_origin);
        assert!(notifications.termination.is_ok() && notifications.retirement.is_ok());
        assert!(pending.is_pending() && cancelled_wait.is_none());
        assert!(matches!(&observed, Some(Ok(()))) && matches!(&withdrawal, Some(Ok(()))));
        assert!(matches!(&startup, Some(Ok(()))) && diagnostics.is_empty());
        let before = matching_before.unwrap().matching();
        let after = matching_after.unwrap().matching();
        assert!(before && !after && inspection.is_ok());
        assert!(replies.is_empty() && surrendered_release.is_err());
        assert_eq!(requests.len(), 1);
        let request = requests.into_iter().next().unwrap().try_into_parts()
            .unwrap_or_else(|_| panic!("surrendered producers release their original Request loan"));
        assert!(request.key.is_some());
        assert_eq!((request.received.protected.as_ref(), request.received.proof.as_ref()), (record.protected.as_ref(), record.proof.as_ref()));
        let receipt = request.verified.as_ref().unwrap().as_ref().unwrap();
        let extracted = request_originals(&request.received.protected, &request.received.proof, receipt);
        assert_eq!(extracted, originals);
        assert!(request.decoded.is_none());
        let ReplyOriginal { construction, client, admission, received: processed, tail } = request.native.unwrap();
        assert!(construction.is_none() && matches!(&client, Attempt::Returned(Ok(_))));
        assert!(matches!(&admission, Attempt::Returned(Ok(()))));
        let expected = Some(Some(User::new(origin, CounterIncremented { request_sequence: sequence })));
        assert_eq!(processed, expected);
        assert_eq!(tail, [None]);
        let encoding = request.encoding.unwrap().unwrap();
        assert_eq!(encoding.as_ref(), sequence.to_be_bytes());
        assert_eq!(Some(encoding.as_ptr()), encoded);
        assert!(request.protection.is_none() && request.publications.is_empty());
        assert!(matches!(&request.refusals, ExportRefusals { request: None, reply: None, export: None }));
        assert!(matches!(
            &request.panics,
            ExportPanics {
                verification: ProducerPanics {
                    factory: None,
                    poll: None,
                    disposal: None,
                },
                protection: ProducerPanics {
                    factory: None,
                    poll: None,
                    disposal: None,
                },
            }
        ));
        assert!(declared_owners > 0);
        assert_eq!(charged, Some(maximum.get() - 1));
        // This measures one original allocation, not all tasks or callback quiescence.
        assert!(retained_allocation.is_none(), "pending withdrawal releases the original query-count allocation before extraction");
    }).await.expect("watchdog only; actual native, actor and cleanup outcomes prove the law");
}
