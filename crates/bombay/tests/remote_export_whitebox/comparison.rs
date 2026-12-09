//! Actual receipt comparisons while the first native submission's protection is pending.
#![allow(
    clippy::unwrap_used,
    reason = "shared test fixtures assert successful setup and acquired results"
)]

use super::super::super::CallbackExportInputs;
use super::super::super::RemoteRuntimeId;
use super::super::super::identity::IdentityPreflight;
use super::super::query::Exports;
use super::super::request::Identity;
use super::super::{Attempt, Export, ExportError, ExportLimits, RefusalRetention, submission};
use super::counter::{Counter, CounterMessage, CounterValue};
use crate::actors::ActorExt;
use crate::{
    ActorFailureAssessment, ApplicationParts, ApplicationScope, CompletedWork, MailAddr,
    RetirementAssessment, TrySendError,
};
use behavior::{EstablishedRecipient, Never};
use bombay::RootRetirement;
use core::future::{Future, poll_fn};
use core::pin::{Pin, pin};
use core::task::{Context, Poll};
use futures_util::FutureExt;
use std::cell::{Cell, RefCell};
use std::num::NonZeroUsize;
use std::panic::resume_unwind;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::task::unconstrained;
use zenoh::query::ConsolidationMode;
use zenoh::sample::Locality;

use super::protocol::{
    Binding, EndpointRole, ProtectedMessage, ProviderProfile, Purpose, ReadRequest, ReadRequestRef,
    configuration, limits, metadata, recorded,
};
use super::{Command, Event};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Protection {
    Unpolled,
    Pending,
    Released,
}

struct Protector<'scope> {
    gate: oneshot::Receiver<()>,
    phase: &'scope Cell<Protection>,
    proof: Option<Box<[u8]>>,
    disposal: Option<Box<[u8; 2]>>,
}

impl Future for Protector<'_> {
    type Output = Result<Box<[u8]>, Never>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let protector = self.get_mut();
        let observed = Pin::new(&mut protector.gate).poll(cx);
        match observed {
            Poll::Pending => {
                protector.phase.set(Protection::Pending);
                Poll::Pending
            }
            Poll::Ready(released) => {
                released.expect("unconditional fixture release");
                protector.phase.set(Protection::Released);
                Poll::Ready(Ok(protector
                    .proof
                    .take()
                    .expect("one original ready proof")))
            }
        }
    }
}

impl Drop for Protector<'_> {
    fn drop(&mut self) {
        if let Some(original) = self.disposal.take() {
            resume_unwind(original);
        }
    }
}

type Comparisons = RefCell<Vec<(u64, u64, Protection)>>;
type Receipt<'a> = (
    recorded::Receipt<Command>,
    &'a Comparisons,
    &'a Cell<Protection>,
);

fn same_request(left: &Receipt<'_>, right: &Receipt<'_>) -> bool {
    let first = recorded::identity(&left.0);
    let second = recorded::identity(&right.0);
    left.1.borrow_mut().push((first.1, second.1, left.2.get()));
    first == second
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_protection_keeps_canonical_receipt_readable() {
    tokio::time::timeout(Duration::from_secs(10), compare(None))
        .await
        .expect("setup and real cleanup finish before native query deadlines");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canonical_protection_disposal_keeps_proof_without_publishing_to_either_query() {
    let disposal = Box::new([59_u8, 61]);
    tokio::time::timeout(Duration::from_secs(10), compare(Some(disposal)))
        .await
        .expect("setup and real cleanup finish before native query deadlines");
}

#[expect(
    clippy::too_many_lines,
    reason = "one finite comparison retains pending protection, complete native custody and cleanup before checking its trace"
)]
#[allow(
    clippy::disallowed_methods,
    reason = "exercise the native transport with a directly owned test session"
)]
#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn compare(disposal: Option<Box<[u8; 2]>>) {
    let address = "tls/localhost:0".to_owned();
    let mut network = configuration(&address, &EndpointRole::Receiver);
    network.max_retained_queries = NonZeroUsize::new(4).unwrap();
    let session = zenoh::open(network.to_configuration().unwrap())
        .await
        .unwrap();
    let runtime = session.zid().to_string();
    let mut claims = metadata(
        ProviderProfile::Recorded,
        "counter",
        runtime.clone(),
        runtime.clone(),
    );
    claims.actor_generation = MailAddr::APPLICATION_ROOT.0;
    let binding = Binding {
        deployment: "two-node-read-study",
        caller: "caller",
        controller: "owner",
        actor: "counter",
        host: "receiver",
        protocol: "counter",
        target_assignment: "root",
        logical_session: 317,
    };
    let records = [Command::Increment, Command::Read].map(|operation| ProtectedMessage {
        protected: serde_json::to_vec(&ReadRequestRef {
            bombay: &claims,
            kind: Purpose::Request,
            operation,
        })
        .unwrap()
        .into_boxed_slice(),
        proof: Box::from([41_u8]),
    });
    let comparisons = RefCell::new(Vec::new());
    let protection = Cell::new(Protection::Unpolled);
    let decoded = Cell::new(0);
    let encoded = Cell::new(0);
    let protected = Cell::new(0);
    let (release, gate) = oneshot::channel();
    let gate = RefCell::new(Some(gate));
    let proof = Box::<[u8]>::from([47_u8]);
    let proof_allocation = proof.as_ptr();
    let disposal_allocation = disposal.as_ref().map(|cause| cause.as_ptr());
    let proof = RefCell::new(Some(proof));
    let disposal = RefCell::new(disposal);
    // This fixture input never publishes cancellation or claims Application completion.
    let (cancellation, uncancelled) = oneshot::channel::<()>();
    let uncancelled = uncancelled.shared();
    let scope = ApplicationScope::new();
    let mut values = scope.external::<CounterValue>().unwrap();
    let application = scope.with_root(Counter::new().stop_on_shutdown());
    let outcome = application
        .run_with(|application| {
            let session = &session;
            let runtime = &runtime;
            let records = &records;
            let comparisons = &comparisons;
            let protection = &protection;
            let decoded = &decoded;
            let encoded = &encoded;
            let protected = &protected;
            let gate = &gate;
            let proof = &proof;
            let disposal = &disposal;
            let values = &mut values;
            async move {
                let maximum = NonZeroUsize::new(4).unwrap();
                let mut export =
                        Export::new(
                            CallbackExportInputs {
                                key: "bombay/pending-comparison".to_owned(),
                                limits: ExportLimits {
                                    refusals: RefusalRetention::Retain,
    queued_queries: maximum,
                                    retained_queries: maximum,
                                    retained_requests: maximum,
                                    diagnostics: maximum,
                                },
                                json_limits: limits(),
                                decode: move |bytes: &[u8]| {
                                    decoded.set(decoded.get() + 1);
                                    serde_json::from_slice::<ReadRequest<Command>>(bytes)
                                        .map(|request| request.operation)
                                },
                                verify: async move |bytes: &[u8], proof: &[u8]| {
                                    let original = ProtectedMessage {
                                        protected: bytes.into(),
                                        proof: proof.into(),
                                    };
                                    recorded::verify::<Command>(&original, records, binding)
                                        .await
                                        .map(|receipt| (receipt, comparisons, protection))
                                },
                                protect: move |_: &[u8], _: &Receipt<'_>| {
                                    protected.set(protected.get() + 1);
                                    Protector {
                                        gate: gate.borrow_mut().take().expect("one original protection producer"),
                                        phase: protection,
                                        proof: proof.borrow_mut().take(),
                                        disposal: disposal.borrow_mut().take(),
                                    }
                                },
                                same_request,
                                current_request: |_: &Receipt<'_>, _: &str, _: MailAddr| Ok::<_, Never>(()),
                                current_reply: |_: &Receipt<'_>, _: &str, _: MailAddr| Ok::<_, Never>(()),
                            },
                            submission(
                                |command| match command {
                                    Command::Increment => Ok(|| CounterMessage::Increment),
                                    command @ Command::Read => Err(command),
                                },
                                move |_: &Receipt<'_>,
                                      admission: &Attempt<
                                    Result<(), TrySendError<CounterMessage>>,
                                >| {
                                    encoded.set(encoded.get() + 1);
                                    match admission {
                                        Attempt::Returned(Ok(())) => {
                                            Ok::<_, ()>(Box::<[u8]>::from([43_u8]))
                                        }
                                        _ => Err(()),
                                    }
                                },
                            ),
                        );
                let target = application.root().established_recipient();
                let controls = export
                    .preflight(&application, &target, &mut Vec::new(), &mut IdentityPreflight::new(None))
                    .unwrap();
                <_ as Exports<Counter, Event, (), EstablishedRecipient<Counter>>>::declare(
                    &mut export,
                    session,
                )
                .await
                .expect("actual native declaration");
                // Observe the original production allocation without retaining a counted owner.
                let allocation = export.active.as_ref().unwrap().issuer.clone();
                let declared_owners = allocation.strong_count();
                let mut replies = Vec::new();
                for (index, original) in [&records[0], &records[0], &records[1]]
                    .into_iter()
                    .enumerate()
                {
                    let receiving = session
                        .get("bombay/pending-comparison")
                        .allowed_destination(Locality::SessionLocal)
                        .payload(original.protected.to_vec())
                        .attachment(original.proof.to_vec())
                        .consolidation(ConsolidationMode::None)
                        .timeout(Duration::from_secs(20))
                        .await
                        .expect("actual native query");
                    replies.push(receiving);
                    // Setup only: leave the exact native Query/permit originals in their queue.
                    while export.active.as_ref().unwrap().incoming.len() != index + 1 {
                        tokio::task::yield_now().await;
                    }
                }
                let (first, snapshot, observed) = {
                    // Select an unconstrained unit host for this finite, prequeued poll.
                    // This comparison does not establish ordinary runtime fairness.
                    let serving =
                        <_ as Exports<Counter, Event, (), EstablishedRecipient<Counter>>>::serve(
                            &mut export,
                            controls,
                            RemoteRuntimeId::for_test(runtime),
                            uncancelled,
                        );
                    let mut serving = pin!(unconstrained(serving));
                    let first = poll_fn(|cx| Poll::Ready(serving.as_mut().poll(cx))).await;
                    let snapshot = (protection.get(), comparisons.borrow().clone());
                    let released = release.send(());
                    let exchange = async {
                        let mut observed = Vec::new();
                        for receiving in &replies {
                            let mut originals = Vec::new();
                            while let Ok(original) = receiving.recv_async().await {
                                originals.push(original);
                            }
                            observed.push(originals);
                        }
                        let admission = values
                            .send(&target, CounterMessage::Read(values.recipient()))
                            .await;
                        let native_value = values.receive().await;
                        let shutdown = application.shutdown();
                        (observed, admission, native_value, shutdown)
                    };
                    let observed = tokio::select! {
                        biased;
                        observed = exchange => observed,
                        () = serving.as_mut() => panic!("serving remains live through the actual exchange"),
                    };
                    (first, snapshot, (released, observed))
                };
                <_ as Exports<Counter, Event, (), EstablishedRecipient<Counter>>>::withdraw(
                    &mut export,
                )
                .await;
                (export, (allocation, declared_owners), first, snapshot, observed)
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the actual Application host is entered"));
    let ApplicationParts {
        disposition: work,
        root_report,
        root: native,
        notifications,
        families: (),
    } = outcome.into_parts();
    let CompletedWork {
        output:
            (
                export,
                (allocation, declared_owners),
                first,
                snapshot,
                (released, (replies, admission, value, shutdown)),
            ),
        cleanup,
    } = work
        .try_into_completed()
        .unwrap_or_else(|_| panic!("actual Work and native cleanup complete"));
    let closed = session.close().await;
    drop(cancellation);
    cleanup.expect("the actual Application cleanup joins");
    closed.expect("the independent native Session closes");
    let retained_allocation = allocation.upgrade().map(|owner| owner.available_permits());
    let RootRetirement {
        origin,
        retirement: root,
    } = native.expect("original native root remains acquired");
    let root_report = root_report.expect("the runtime retains its actual root report");
    assert_eq!(root_report.retirement(), RetirementAssessment::Established);
    assert_eq!(
        root_report.failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    assert_eq!(origin.address(), MailAddr::APPLICATION_ROOT);
    assert!(root.custody().is_some());
    let notifications = notifications.expect("both actual receipts remain acquired");
    assert!(notifications.termination.is_ok() && notifications.retirement.is_ok());
    let (_, _, startup, withdrawal, diagnostics, entries) = export.into_parts();
    assert!(matches!(startup, Some(Ok(()))) && matches!(withdrawal, Some(Ok(()))));
    assert!(diagnostics.is_empty());
    assert_eq!(entries.len(), 3);
    assert_eq!(first, Poll::Pending);
    assert_eq!(snapshot.0, Protection::Pending);
    assert!(released.is_ok() && shutdown.is_ok() && admission.is_ok());
    let value = value.expect("independent actual Counter reply");
    assert_eq!(value.message, 1);
    assert_eq!((decoded.get(), encoded.get(), protected.get()), (1, 1, 1));
    if disposal_allocation.is_none() {
        assert_eq!(replies.iter().map(Vec::len).collect::<Vec<_>>(), [1, 1, 0]);
        for reply in replies.iter().flatten() {
            let received = reply.result();
            let original = received.as_ref().expect("actual successful native reply");
            assert_eq!(original.payload().to_bytes().as_ref(), [43]);
            assert_eq!(original.attachment().unwrap().to_bytes().as_ref(), [47]);
        }
    }
    assert!(matches!(
        *entries[0].custody.identity.borrow(),
        Identity::Canonical(_)
    ));
    assert!(matches!(
        *entries[1].custody.identity.borrow(),
        Identity::Duplicate(_)
    ));
    assert!(matches!(
        *entries[2].custody.refusal.borrow(),
        Some(ExportError::Conflict)
    ));
    assert_eq!(
        snapshot.1,
        [(23, 23, Protection::Pending), (23, 23, Protection::Pending)]
    );
    assert!(declared_owners > 0);
    assert!(
        retained_allocation.is_none(),
        "the original query-count allocation is released"
    );
    if let Some(allocation) = disposal_allocation {
        assert_eq!(
            replies.iter().map(Vec::len).collect::<Vec<_>>(),
            [0, 0, 0],
            "a disposal panic prevents publication to the canonical and duplicate queries"
        );
        let mut entries = entries.into_iter();
        let canonical = entries
            .next()
            .unwrap()
            .try_into_parts()
            .unwrap_or_else(|_| panic!("the canonical query has no surviving producer"));
        let duplicate = entries
            .next()
            .unwrap()
            .try_into_parts()
            .unwrap_or_else(|_| panic!("the duplicate query has no surviving producer"));
        assert!(canonical.publications.is_empty() && duplicate.publications.is_empty());
        assert!(canonical.key.is_some() && canonical.key == duplicate.key);
        assert!(duplicate.native.is_none());
        assert!(duplicate.protection.is_none() && duplicate.panics.protection.disposal.is_none());
        let proof = canonical.protection.unwrap().unwrap();
        assert_eq!(proof.as_ptr(), proof_allocation);
        assert_eq!(proof.as_ref(), [47]);
        let panics = canonical.panics.protection;
        assert!(panics.factory.is_none() && panics.poll.is_none());
        let disposal = panics.disposal.unwrap().downcast::<[u8; 2]>().unwrap();
        assert_eq!(disposal.as_ptr(), allocation);
        assert_eq!(*disposal, [59, 61]);
    }
}
