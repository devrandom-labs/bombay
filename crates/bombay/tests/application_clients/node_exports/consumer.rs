//! Ordinary cold exports retain borrowed Work and independent native outcomes.
#![allow(
    clippy::unwrap_used,
    reason = "test fixtures assert successful setup and acquired results"
)]

use super::super::counter::{CounterMessage, CounterProcessed, CounterValue};
use super::actors::{ActorExports, Counters, CountersRole, Creator, Exports, topology};
use super::{assert_exports, assert_retirement};
use bombay::RetirementOutcome;
use bombay::RootRetirement;
use bombay::actors::ActorExt;
use bombay::behavior::{BehaviorBase, User};
use bombay::entity::{DirectoryConfig, EntityCapacity, EntityId, EntityMetrics, EntityShutdown};
use bombay::prelude::Completion;
use bombay::remote::{
    Attempt, CallbackExportInputs, Export, ExportError, ExportLimits, ExportPanics, ExportRefusals,
    NodeOpenError, NodeParts, ProducerPanics, RefusalRetention, RequestParts, reply, stop,
    submission,
};
use bombay::remote::{ReplyOriginal, StopOriginal, SubmissionOriginal};
use bombay::{
    ActorFailureAssessment, ActorRetirement, ApplicationParts, ApplicationScope, CompletedWork,
    MailAddr, RetirementAssessment, TrySendError,
};
use futures_util::future::Either;
use std::cell::RefCell;
use std::error::Error;
use std::num::NonZeroUsize;
use std::slice;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::runtime::Builder as RuntimeBuilder;
use tokio::sync::oneshot;

#[path = "bytes.rs"]
mod bytes;
#[path = "overlap.rs"]
mod overlap;
#[path = "peer.rs"]
mod peer;
#[path = "../protocol.rs"]
#[expect(
    dead_code,
    reason = "the shared nominal protocol also serves Task, replay and permission owners"
)]
mod protocol;
#[path = "quota.rs"]
mod quota;
#[path = "recovery.rs"]
mod recovery;
#[path = "refusals.rs"]
mod refusals;
#[path = "targets.rs"]
mod targets;
#[path = "wire.rs"]
mod wire;

use protocol::{
    Binding, EndpointRole, ProtectedMessage, ProviderProfile, VerificationError, configuration,
    limits, listener_address, recorded, scheduled,
};
use wire::{CounterInput, LedgerInput, Refusal};

#[derive(Clone, Copy)]
enum Presence {
    Supplied,
    Absent,
}
#[derive(Clone, Copy)]
enum ProviderStage {
    Verification,
    Protection,
}

fn same_counter(
    left: &recorded::Receipt<CounterInput>,
    right: &recorded::Receipt<CounterInput>,
) -> bool {
    recorded::identity(left) == recorded::identity(right)
}
fn same_ledger(
    left: &scheduled::Receipt<LedgerInput>,
    right: &scheduled::Receipt<LedgerInput>,
) -> bool {
    scheduled::identity(left) == scheduled::identity(right)
}

#[test]
fn send_permission_cannot_retire_an_actor() {
    RuntimeBuilder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("the supported native host opens")
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(40), Box::pin(stop_permissions()))
                .await
                .expect("a watchdog supplies no permission or retirement evidence");
        });
}

#[expect(
    clippy::too_many_lines,
    reason = "one finite permission trace retains four authenticated requests, independent actor effects and all joined originals"
)]
#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn stop_permissions() {
    let mut sender = wire::binding("counter");
    sender.caller = "sender";
    let mut owner = wire::binding("counter");
    owner.caller = "owner";
    owner.logical_session = 397;
    let permissions: [(Binding, [CounterInput; 2]); 2] = [
        (sender, [CounterInput::Increment(401), CounterInput::Read]),
        (owner, [CounterInput::Read, CounterInput::Stop]),
    ];
    let scope = ApplicationScope::new();
    let mut exports = scope.external::<Exports>().unwrap();
    let mut values = scope.external::<CounterValue>().unwrap();
    let mut sibling_values = scope.external::<CounterValue>().unwrap();
    let application = scope.with_topology(
        Creator::default().stop_on_shutdown(),
        topology::Topology::new(),
    );
    let maximum = NonZeroUsize::new(4).unwrap();
    let mut network = configuration("tls/localhost:0", &EndpointRole::Receiver);
    network.max_retained_queries = maximum;
    let node =
        application
            .open_node(network)
            .await
            .unwrap_or_else(|NodeOpenError { cause, .. }| {
                panic!("the actual native Node opens: {cause:?}");
            });
    let address = listener_address(node.listen_addresses().await);
    let runtime = node.runtime_id();
    let peer = peer::Peer::open(&address).await;
    let caller = peer.runtime_id();
    let catalog = RefCell::new(Vec::<(Binding, ProtectedMessage)>::new());
    let prepared = RefCell::new(Vec::new());
    let protected_replies = RefCell::new(Vec::new());
    let bound = RefCell::new(None);
    let deadline = Instant::now() + Duration::from_secs(30);
    let current = |receipt: &recorded::Receipt<CounterInput>, runtime: &str, target: MailAddr| {
        let (principal, allowed) = permissions
            .iter()
            .find(|(principal, _)| principal == recorded::identity(receipt).0)
            .ok_or(Refusal::Scope)?;
        let scope = recorded::projection(receipt);
        wire::current(scope, runtime, target, *principal, &caller, deadline)?;
        if !allowed.contains(&scope.operation) {
            return Err(Refusal::Scope);
        }
        Ok::<_, Refusal>(allowed)
    };
    let export = Export::new(
        CallbackExportInputs {
            key: peer::COUNTER.to_owned(),
            limits: ExportLimits {
                refusals: RefusalRetention::Retain,
                queued_queries: maximum,
                retained_queries: maximum,
                retained_requests: maximum,
                diagnostics: maximum,
            },
            json_limits: limits(),
            decode: wire::decode_counter,
            verify: async |bytes: &[u8], proof: &[u8]| {
                let catalog = catalog.borrow();
                let (principal, registered) = catalog
                    .iter()
                    .find(|(_, original)| {
                        original.protected.as_ref() == bytes && original.proof.as_ref() == proof
                    })
                    .ok_or(VerificationError::Invalid)?;
                recorded::verify::<CounterInput>(
                    &ProtectedMessage {
                        protected: bytes.into(),
                        proof: proof.into(),
                    },
                    slice::from_ref(registered),
                    *principal,
                )
                .into_inner()
            },
            protect: async |bytes: &[u8], receipt: &recorded::Receipt<CounterInput>| {
                wire::protect(
                    bytes,
                    recorded::projection(receipt),
                    &protected_replies,
                    maximum,
                )
            },
            same_request: same_counter,
            current_request: &current,
            current_reply: &current,
        },
        (
            reply(wire::increment, wire::processed),
            (
                reply(wire::counter_read, wire::value),
                stop(wire::counter_stop, wire::stopped),
            ),
        ),
    );
    let mut node = node.exports(export, async |application| {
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
        let counter = original.message.counter.recipient();
        let sibling = original.message.sibling.recipient();
        let ledger = original.message.ledger.recipient();
        let addresses = (
            application
                .actor_address(&counter)
                .expect("the actual Counter is certified"),
            application
                .actor_address(&sibling)
                .expect("the actual sibling is certified"),
            application
                .actor_address(&ledger)
                .expect("the actual Ledger is certified"),
        );
        for (principal, sequence, operation) in [
            (sender, 401, CounterInput::Increment(401)),
            (sender, 403, CounterInput::Read),
            (sender, 407, CounterInput::Stop),
            (owner, 409, CounterInput::Stop),
        ] {
            let mut claims = wire::claims(
                ProviderProfile::Recorded,
                "counter",
                &caller,
                &runtime,
                addresses.0,
                sequence,
            );
            claims.caller = principal.caller.into();
            let original = ProtectedMessage {
                protected: serde_json::to_vec(&wire::Request {
                    bombay: claims,
                    kind: protocol::Purpose::Request,
                    operation,
                })
                .unwrap()
                .into_boxed_slice(),
                proof: Box::from([181_u8, 191]),
            };
            catalog.borrow_mut().push((
                principal,
                ProtectedMessage {
                    protected: original.protected.clone(),
                    proof: original.proof.clone(),
                },
            ));
            prepared.borrow_mut().push(original);
        }
        let target = original.message.counter.clone();
        *bound.borrow_mut() = Some((admission, original, addresses));
        Ok::<_, Refusal>(target)
    });
    let outcome = node
        .run_with(|application| {
            let prepared = &prepared;
            let bound = &bound;
            let peer = &peer;
            let values = &mut values;
            let sibling_values = &mut sibling_values;
            async move {
                let [increment, read, denied_stop, owner_stop] =
                    <[_; 4]>::try_from(prepared.borrow_mut().drain(..).collect::<Vec<_>>())
                        .unwrap_or_else(|_| panic!("four actual registered requests precede Work"));
                let (counter, sibling) = {
                    let bound = bound.borrow();
                    let (_, original, _) =
                        bound.as_ref().expect("actual child binding precedes Work");
                    (
                        original.message.counter.recipient(),
                        original.message.sibling.recipient(),
                    )
                };
                peer.wait_for(peer::COUNTER).await;
                let mut observations = Vec::new();
                for request in [&increment, &read, &denied_stop] {
                    let (mut receiving, refused) = peer.query(peer::COUNTER, request).await;
                    let mut replies = Vec::new();
                    while let Some(original) = receiving.recv().await {
                        replies.push(original);
                    }
                    observations.push((replies, refused));
                }
                // Contradictory retirement is retained, never turned into a receive
                // that cannot complete. The same ordinary local sender owns Read.
                let target_read =
                    values.try_send(&counter, CounterMessage::Read(values.recipient()));
                let target_value = match &target_read {
                    Ok(()) => Attempt::Returned(values.receive().await),
                    Err(TrySendError::Full(_) | TrySendError::Closed(_)) => Attempt::Unattempted,
                };
                let first_increment = sibling_values.try_send(&sibling, CounterMessage::Increment);
                let first_read = sibling_values
                    .try_send(&sibling, CounterMessage::Read(sibling_values.recipient()));
                let first_value = match &first_read {
                    Ok(()) => Attempt::Returned(sibling_values.receive().await),
                    Err(TrySendError::Full(_) | TrySendError::Closed(_)) => Attempt::Unattempted,
                };
                let (mut receiving, refused) = peer.query(peer::COUNTER, &owner_stop).await;
                let mut replies = Vec::new();
                while let Some(original) = receiving.recv().await {
                    replies.push(original);
                }
                observations.push((replies, refused));
                let second_increment = sibling_values.try_send(&sibling, CounterMessage::Increment);
                let second_read = sibling_values
                    .try_send(&sibling, CounterMessage::Read(sibling_values.recipient()));
                let second_value = match &second_read {
                    Ok(()) => Attempt::Returned(sibling_values.receive().await),
                    Err(TrySendError::Full(_) | TrySendError::Closed(_)) => Attempt::Unattempted,
                };
                let shutdown = application.shutdown();
                (
                    observations,
                    target_read,
                    target_value,
                    first_increment,
                    first_read,
                    first_value,
                    second_increment,
                    second_read,
                    second_value,
                    shutdown,
                )
            }
        })
        .await
        .unwrap_or_else(|_| panic!("actual Node Work is issued"));
    let NodeParts {
        exports: export,
        binding: binding_result,
        close: closed,
        execution_poll_panic: polling,
        execution_disposal_panic: disposal,
        withdrawal_poll_panic: withdrawal_polling,
        withdrawal_disposal_panic: withdrawal_disposal,
    } = node
        .into_parts()
        .unwrap_or_else(|_| panic!("actual Node binding and cleanup originals return"));
    let ApplicationParts {
        disposition: work,
        root_report: report,
        root: native,
        notifications,
        families: (),
    } = outcome.into_parts();
    let CompletedWork {
        output:
            (
                observations,
                target_read,
                target_value,
                first_increment,
                first_read,
                first_value,
                second_increment,
                second_read,
                second_value,
                shutdown,
            ),
        cleanup,
    } = work
        .try_into_completed()
        .unwrap_or_else(|_| panic!("all four real Queries and conditional probes complete"));
    let peer = peer.close().await;
    let (inputs, declarations, startup, withdrawal, diagnostics, rows) = export.into_parts();
    drop((inputs, declarations));
    let rows = rows
        .into_iter()
        .map(|row| {
            row.try_into_parts()
                .unwrap_or_else(|_| panic!("every producer returns its original row"))
        })
        .collect::<Vec<_>>();
    let bound = bound.borrow();
    let (binding_admission, exported, (counter, sibling, ledger)) =
        bound.as_ref().expect("actual binder originals remain");
    let target_value = match &target_value {
        Attempt::Returned(Some(original)) => Some(original),
        _ => None,
    };
    let first_value = match &first_value {
        Attempt::Returned(Some(original)) => Some(original),
        _ => None,
    };
    let second_value = match &second_value {
        Attempt::Returned(Some(original)) => Some(original),
        _ => None,
    };
    let owner_stop = rows
        .iter()
        .find(|row| {
            row.verified
                .as_ref()
                .and_then(|result| result.as_ref().ok())
                .is_some_and(|receipt| recorded::identity(receipt) == (&owner, 409))
        })
        .and_then(|row| match &row.native {
            Some(Either::Right(Either::Right(original))) => Some(original),
            _ => None,
        });
    let owner_admission = owner_stop.and_then(|StopOriginal { admission, .. }| match admission {
        Attempt::Returned(Ok(original)) => Some(original),
        _ => None,
    });
    let owner_report = owner_stop.and_then(
        |StopOriginal {
             retirement: report, ..
         }| report.as_ref(),
    );
    // No contrary Stop/native failure is unwrapped before this independent
    // complete effect oracle. Both Node and peer cleanup have already returned.
    eprintln!(
        "stop permission cleanup: application={} node={} peer={}",
        cleanup.is_ok(),
        closed.is_ok(),
        peer.closed.is_ok()
    );
    assert_eq!(
        (
            target_value,
            first_value,
            second_value,
            owner_admission,
            owner_report.map(|report| (report.retirement(), report.failures()))
        ),
        (
            Some(&User::new(*counter, 1)),
            Some(&User::new(*sibling, 1)),
            Some(&User::new(*sibling, 2)),
            Some(&()),
            Some((
                RetirementAssessment::Established,
                ActorFailureAssessment::NoFailuresFound
            ))
        )
    );
    let owner_report = owner_report.copied();
    cleanup.expect("actual Application cleanup joins");
    closed.expect("actual Node Session closes");
    peer.closed.expect("actual peer Session closes");
    assert!(shutdown.is_ok() && binding_admission.is_ok());
    assert!(
        target_read.is_ok()
            && first_increment.is_ok()
            && first_read.is_ok()
            && second_increment.is_ok()
            && second_read.is_ok()
    );
    assert!(
        polling.is_none()
            && disposal.is_none()
            && withdrawal_polling.is_none()
            && withdrawal_disposal.is_none()
    );
    assert!(
        matches!(binding_result, Some(Ok(_)))
            && matches!(startup, Some(Ok(())))
            && matches!(withdrawal, Some(Ok(())))
    );
    assert!(diagnostics.is_empty());
    assert_eq!(rows.len(), 4);
    assert_eq!(
        observations
            .iter()
            .map(|(replies, _)| replies.len())
            .collect::<Vec<_>>(),
        [1, 1, 0, 1]
    );
    for (_, refused) in &observations {
        let refused = refused.lock().unwrap();
        assert!(refused.is_none());
    }
    let report = report.expect("the actual root report remains");
    assert_eq!(
        (report.retirement(), report.failures()),
        (
            RetirementAssessment::Established,
            ActorFailureAssessment::NoFailuresFound
        )
    );
    let notifications = notifications.expect("both original notification receipts remain");
    assert!(notifications.termination.is_ok() && notifications.retirement.is_ok());
    let RootRetirement {
        origin,
        retirement: native,
    } = native.expect("the entire original Creator and descendants remain");
    assert_eq!(origin.address(), exported.from);
    assert_retirement(&native);
    let custody = native.custody().expect("complete Creator custody remains");
    assert_exports(custody.behavior.base(), &exported.message);
    assert_eq!(custody.descendants.len(), 3);
    let mut retired = Vec::new();
    for child in &custody.descendants {
        match child {
            topology::RootRetirements::Counter { origin, retirement } => {
                assert_retirement(retirement);
                retired.push(origin.address());
                if origin.address() == *counter {
                    assert_eq!(retirement.completion(), Some(&Completion::Stopped));
                }
            }
            topology::RootRetirements::MailLedger { origin, retirement } => {
                assert_retirement(retirement);
                assert_eq!(origin.address(), *ledger);
                assert_eq!(
                    retirement.custody().unwrap().behavior.base().entries.len(),
                    0
                );
            }
        }
    }
    retired.sort_unstable();
    let mut expected = [*counter, *sibling];
    expected.sort_unstable();
    assert_eq!(retired.as_slice(), expected.as_slice());
    let catalog = catalog.borrow();
    for RequestParts {
        key,
        received: raw,
        verified,
        decoded: input,
        native,
        encoding,
        protection,
        publications,
        refusals,
        panics,
    } in rows
    {
        let receipt = verified
            .expect("each actual provider returns")
            .expect("each exact configured pair authenticates");
        let (principal, sequence) = recorded::identity(&receipt);
        let scope = recorded::projection(&receipt);
        let declared: wire::Request<CounterInput> = serde_json::from_slice(&raw.protected).unwrap();
        assert_eq!(
            (&scope.bombay, scope.kind, &scope.operation),
            (&declared.bombay, declared.kind, &declared.operation)
        );
        let expected_principal = match sequence {
            401 | 403 | 407 => &sender,
            409 => &owner,
            _ => panic!("only four actual authenticated identities are configured"),
        };
        assert_eq!(principal, expected_principal);
        assert!(
            catalog
                .iter()
                .any(|(principal, original)| principal == expected_principal
                    && original.protected == raw.protected
                    && original.proof == raw.proof)
        );
        assert!(
            input.is_none()
                && matches!(
                    panics,
                    ExportPanics {
                        verification: ProducerPanics {
                            factory: None,
                            poll: None,
                            disposal: None
                        },
                        protection: ProducerPanics {
                            factory: None,
                            poll: None,
                            disposal: None
                        }
                    }
                )
        );
        if sequence == 407 {
            assert_eq!(scope.operation, CounterInput::Stop);
            assert!(matches!(
                refusals,
                ExportRefusals {
                    request: Some(Refusal::Scope),
                    reply: None,
                    export: None
                }
            ));
            assert!(
                key.is_none()
                    && native.is_none()
                    && encoding.is_none()
                    && protection.is_none()
                    && publications.is_empty()
            );
            continue;
        }
        assert!(
            key.is_some()
                && matches!(
                    refusals,
                    ExportRefusals {
                        request: None,
                        reply: None,
                        export: None
                    }
                )
        );
        match (
            sequence,
            native.expect("each permitted operation selects its actual native lane"),
        ) {
            (
                401,
                Either::Left(ReplyOriginal {
                    construction: constructor,
                    client,
                    admission,
                    received,
                    tail,
                }),
            ) => {
                assert_eq!(scope.operation, CounterInput::Increment(401));
                assert!(
                    constructor.is_none()
                        && matches!(&client, Attempt::Returned(Ok(_)))
                        && matches!(&admission, Attempt::Returned(Ok(())))
                );
                let original = received
                    .expect("actual correlated receive returns")
                    .expect("actual processed User remains");
                assert_eq!(
                    (original.from, original.message.request_sequence),
                    (*counter, 401)
                );
                assert!(matches!(tail.as_slice(), [None]));
            }
            (
                403,
                Either::Right(Either::Left(ReplyOriginal {
                    construction: constructor,
                    client,
                    admission,
                    received,
                    tail,
                })),
            ) => {
                assert_eq!(scope.operation, CounterInput::Read);
                assert!(
                    constructor.is_none()
                        && matches!(&client, Attempt::Returned(Ok(_)))
                        && matches!(&admission, Attempt::Returned(Ok(())))
                );
                assert_eq!(received, Some(Some(User::new(*counter, 1))));
                assert!(matches!(tail.as_slice(), [None]));
            }
            (
                409,
                Either::Right(Either::Right(StopOriginal {
                    admission,
                    retirement: report,
                })),
            ) => {
                assert_eq!(scope.operation, CounterInput::Stop);
                assert!(matches!(&admission, Attempt::Returned(Ok(()))));
                assert_eq!(report, owner_report);
            }
            _ => panic!("native operation must match its actual authenticated identity"),
        }
        let encoding = encoding
            .expect("actual encoder returns")
            .expect("actual native value encodes");
        let protection = protection
            .expect("actual protector returns")
            .expect("actual pair protects");
        let expected = match sequence {
            401 => (
                "processed",
                serde_json::json!({"increment":401}),
                serde_json::json!(401),
            ),
            403 => (
                "read_reply",
                serde_json::json!("read"),
                serde_json::json!(1),
            ),
            409 => (
                "stopped",
                serde_json::json!("stop"),
                serde_json::json!("retired"),
            ),
            _ => unreachable!("the denied row was retained separately"),
        };
        let actual: serde_json::Value = serde_json::from_slice(&encoding).unwrap();
        let kind = serde_json::json!(expected.0);
        let claims = serde_json::to_value(&scope.bombay).unwrap();
        assert_eq!(
            (&actual["kind"], &actual["operation"], &actual["value"]),
            (&kind, &expected.1, &expected.2)
        );
        assert_eq!(actual["bombay"], claims);
        assert_eq!(actual.as_object().unwrap().len(), 4);
        assert!(matches!(publications.as_slice(), [Ok(())]));
        assert!(
            protected_replies
                .borrow()
                .iter()
                .any(|original| original.protected == encoding && original.proof == protection)
        );
        let received = observations
            .iter()
            .flat_map(|(replies, _)| replies)
            .any(|original| {
                let result = original.result();
                result.as_ref().is_ok_and(|sample| {
                    sample.payload().to_bytes().as_ref() == encoding.as_ref()
                        && sample
                            .attachment()
                            .is_some_and(|proof| proof.to_bytes().as_ref() == protection.as_ref())
                })
            });
        assert!(received);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_exports_retain_borrowed_work_and_all_originals() {
    tokio::time::timeout(
        Duration::from_secs(10),
        complete(Presence::Supplied, ProviderStage::Protection),
    )
    .await
    .expect("finite consumer trace completes before any native query deadline");
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_exports_run_with_genuine_work_absence() {
    tokio::time::timeout(
        Duration::from_secs(10),
        complete(Presence::Absent, ProviderStage::Protection),
    )
    .await
    .expect("finite consumer trace completes before any native query deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_verification_allows_other_actor_requests() {
    tokio::time::timeout(
        Duration::from_secs(10),
        complete(Presence::Absent, ProviderStage::Verification),
    )
    .await
    .expect("finite consumer trace completes before any native query deadline");
}

#[expect(
    clippy::too_many_lines,
    reason = "one causal two-target trace retains all native, provider, family and cleanup originals"
)]
#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn complete(presence: Presence, pending: ProviderStage) {
    let address = "tls/localhost:0".to_owned();
    let reports = Arc::new(Mutex::new(Vec::new()));
    let scope = ApplicationScope::new();
    let mut exports = scope.external::<Exports>().unwrap();
    let mut values = scope.external::<CounterValue>().unwrap();
    let mut sibling_values = scope.external::<CounterValue>().unwrap();
    let application = scope
        .with_topology(
            Creator::default().stop_on_shutdown(),
            topology::Topology::new(),
        )
        .entity_family(
            CountersRole,
            Counters {
                reports: Arc::clone(&reports),
            },
            DirectoryConfig::default(),
            EntityCapacity::new(NonZeroUsize::new(1).unwrap(), NonZeroUsize::new(2).unwrap())
                .expect("valid entity capacity"),
        );
    let mut network = configuration(&address, &EndpointRole::Receiver);
    network.max_retained_queries = NonZeroUsize::new(16).unwrap();
    let node = application.open_node(network).await.unwrap_or_else(
        |NodeOpenError { cause: refusal, .. }| {
            let source = refusal.source();
            panic!("actual Node opens at {address}: {refusal}; source: {source:?}");
        },
    );
    let address = listener_address(node.listen_addresses().await);
    let receiver_id = node.runtime_id();
    let peer = peer::Peer::open(&address).await;
    let caller_id = peer.runtime_id();
    let requests = RefCell::new(Vec::new());
    let ledger_requests = RefCell::new(Vec::new());
    let replies = RefCell::new(Vec::new());
    let ledger_replies = RefCell::new(Vec::new());
    let decoded_allocation = RefCell::new(None);
    let (entered, observed_pending) = oneshot::channel();
    let (released, gate) = oneshot::channel();
    let provider_gate = RefCell::new(Some((entered, gate)));
    let deadline = Instant::now() + Duration::from_secs(30);
    let maximum = NonZeroUsize::new(8).unwrap();
    let verify_counter = async |bytes: &[u8], proof: &[u8]| {
        let gate = match pending {
            ProviderStage::Verification => provider_gate.borrow_mut().take(),
            ProviderStage::Protection => None,
        };
        if let Some((entered, gate)) = gate {
            let published = entered.send(());
            published.expect("private peer observes the pending verification producer");
            gate.await
                .expect("Ledger progress releases Counter verification");
        }
        let original = ProtectedMessage {
            protected: bytes.into(),
            proof: proof.into(),
        };
        let verification = recorded::verify::<CounterInput>(
            &original,
            &requests.borrow(),
            wire::binding("counter"),
        );
        verification.await
    };
    #[expect(
        clippy::await_holding_refcell_ref,
        reason = "Scheduled verification borrows its immutable registered table through the actual transfer"
    )]
    let verify_ledger = async |bytes: &[u8], proof: &[u8]| {
        let original = ProtectedMessage {
            protected: bytes.into(),
            proof: proof.into(),
        };
        scheduled::verify::<LedgerInput>(
            &original,
            &ledger_requests.borrow(),
            wire::binding("ledger"),
        )
        .await
    };
    let protect_counter = async |bytes: &[u8], receipt: &recorded::Receipt<CounterInput>| {
        let gate = match pending {
            ProviderStage::Protection => provider_gate.borrow_mut().take(),
            ProviderStage::Verification => None,
        };
        if let Some((entered, gate)) = gate {
            let published = entered.send(());
            published.expect("private peer observes the actual pending producer");
            gate.await
                .expect("Ledger progress releases Counter protection");
        }
        wire::protect(bytes, recorded::projection(receipt), &replies, maximum)
    };
    let protect_ledger = async |bytes: &[u8], receipt: &scheduled::Receipt<LedgerInput>| {
        let proof = wire::protect(
            bytes,
            scheduled::projection(receipt),
            &ledger_replies,
            maximum,
        );
        let (published, received) = oneshot::channel();
        let transferred = published.send(proof);
        transferred
            .unwrap_or_else(|_| panic!("the borrowed scheduled protector keeps its receiver"));
        received.await.expect("actual scheduled protector result")
    };
    let counter_authority = &RefCell::new(wire::binding("counter"));
    let ledger_authority = &RefCell::new(wire::binding("ledger"));
    let counter_construction = &RefCell::new(Vec::new());
    let ledger_construction = &RefCell::new(Vec::new());
    let current_counter =
        |receipt: &recorded::Receipt<CounterInput>, runtime: &str, target: MailAddr| {
            let permission = counter_authority.borrow();
            wire::current(
                recorded::projection(receipt),
                runtime,
                target,
                *permission,
                &caller_id,
                deadline,
            )?;
            Ok::<_, Refusal>(permission)
        };
    let current_ledger =
        |receipt: &scheduled::Receipt<LedgerInput>, runtime: &str, target: MailAddr| {
            let permission = ledger_authority.borrow();
            wire::current(
                scheduled::projection(receipt),
                runtime,
                target,
                *permission,
                &caller_id,
                deadline,
            )?;
            Ok::<_, Refusal>(permission)
        };
    let export_limits = ExportLimits {
        refusals: RefusalRetention::Retain,
        queued_queries: maximum,
        retained_queries: maximum,
        retained_requests: maximum,
        diagnostics: maximum,
    };
    let counter = Export::new(
        CallbackExportInputs {
            key: peer::COUNTER.to_owned(),
            limits: export_limits,
            json_limits: limits(),
            decode: wire::decode_counter,
            verify: &verify_counter,
            protect: &protect_counter,
            same_request: same_counter,
            current_request: &current_counter,
            current_reply: &current_counter,
        },
        (
            reply(
                |input| {
                    wire::increment(input).map(|command| {
                        move |reply_to| {
                            let loan = counter_authority
                                .try_borrow_mut()
                                .map(|permission| permission.protocol);
                            counter_construction.borrow_mut().push(loan);
                            command(reply_to)
                        }
                    })
                },
                wire::processed,
            ),
            (
                reply(
                    |input| {
                        wire::counter_read(input).map(|command| {
                            move |reply_to| {
                                let loan = counter_authority
                                    .try_borrow_mut()
                                    .map(|permission| permission.protocol);
                                counter_construction.borrow_mut().push(loan);
                                command(reply_to)
                            }
                        })
                    },
                    wire::value,
                ),
                stop(wire::counter_stop, wire::stopped),
            ),
        ),
    );
    let ledger = Export::new(
        CallbackExportInputs {
            key: peer::LEDGER.to_owned(),
            limits: export_limits,
            json_limits: limits(),
            decode: |bytes: &[u8]| wire::decode_ledger(bytes, &decoded_allocation),
            verify: &verify_ledger,
            protect: &protect_ledger,
            same_request: same_ledger,
            current_request: &current_ledger,
            current_reply: &current_ledger,
        },
        (
            submission(
                |input| {
                    wire::append(input).map(|command| {
                        move || {
                            let loan = ledger_authority
                                .try_borrow_mut()
                                .map(|permission| permission.protocol);
                            ledger_construction.borrow_mut().push(loan);
                            command()
                        }
                    })
                },
                wire::appended,
            ),
            reply(
                |input| {
                    wire::ledger_read(input).map(|command| {
                        move |reply_to| {
                            let loan = ledger_authority
                                .try_borrow_mut()
                                .map(|permission| permission.protocol);
                            ledger_construction.borrow_mut().push(loan);
                            command(reply_to)
                        }
                    })
                },
                wire::receipts,
            ),
        ),
    );
    let bound = RefCell::new(None);
    let (configured, configured_requests) = oneshot::channel();
    let (lifecycle, root_lifecycle) = oneshot::channel();
    let mut node = node.exports((counter, ledger), async |application| {
        let admitted = exports
            .send(
                &application.root().established_recipient(),
                exports.recipient(),
            )
            .await;
        let original = exports
            .receive()
            .await
            .expect("actual Creator returns its established child proofs");
        let ActorExports {
            counter,
            sibling,
            ledger,
        } = &original.message;
        let sibling_admission = sibling_values
            .send(
                &sibling.recipient(),
                CounterMessage::Read(sibling_values.recipient()),
            )
            .await;
        let sibling_value = sibling_values.receive().await;
        let counter_address = application
            .actor_address(&counter.recipient())
            .expect("actual owned Counter address");
        let ledger_address = application
            .actor_address(&ledger.recipient())
            .expect("actual owned Ledger address");
        let message = |profile, protocol, actor, sequence| {
            wire::claims(profile, protocol, &caller_id, &receiver_id, actor, sequence)
        };
        let increment = wire::register(
            message(ProviderProfile::Recorded, "counter", counter_address, 257),
            CounterInput::Increment(257),
            &requests,
        );
        let conflict = wire::conflict(&increment, &requests);
        let read = wire::register(
            message(ProviderProfile::Recorded, "counter", counter_address, 263),
            CounterInput::Read,
            &requests,
        );
        let stop = wire::register(
            message(ProviderProfile::Recorded, "counter", counter_address, 269),
            CounterInput::Stop,
            &requests,
        );
        let append = wire::register(
            message(ProviderProfile::Scheduled, "ledger", ledger_address, 271),
            LedgerInput::Append(Box::from([227, 229])),
            &ledger_requests,
        );
        let ledger_read = wire::register(
            message(ProviderProfile::Scheduled, "ledger", ledger_address, 277),
            LedgerInput::Read,
            &ledger_requests,
        );
        let publication = configured.send(peer::Requests {
            increment,
            conflict,
            read,
            stop,
            append,
            ledger_read,
        });
        publication.unwrap_or_else(|_| panic!("the native peer awaits actual scopes"));
        let publication = lifecycle.send(application.lifecycle());
        publication.unwrap_or_else(|_| panic!("the independent lifecycle consumer remains owned"));
        let interface = application.interface(());
        let account = application.entities(CountersRole).entity(281);
        let mut family = interface
            .client_to::<_, CounterProcessed>(account)
            .unwrap_or_else(|_| panic!("the actual family reply client allocates"));
        let family_admission = family
            .send(CounterMessage::IncrementAndReply {
                request_sequence: 283,
                reply_to: family.recipient(),
            })
            .await;
        let family_reply = family.receive().await;
        let targets = (counter.clone(), ledger.clone());
        *bound.borrow_mut() = Some((
            admitted,
            original,
            family_admission,
            family_reply,
            (sibling_admission, sibling_value),
        ));
        Ok::<_, Refusal>(targets)
    });
    let (finished, peer_finished) = oneshot::channel();
    let (server_closed, server_retired) = oneshot::channel();
    let exchange = async {
        let requests = configured_requests
            .await
            .expect("actual binder's configured requests");
        let lifecycle = root_lifecycle
            .await
            .expect("actual root lifecycle projection");
        peer.exchange(
            requests,
            observed_pending,
            released,
            pending,
            || match presence {
                Presence::Supplied => {
                    let published = finished.send(());
                    published.expect("supplied Work awaits actual peer completion");
                    None
                }
                Presence::Absent => Some(lifecycle.shutdown()),
            },
            server_retired,
        )
        .await
    };
    let configuration = String::from("borrowed caller configuration");
    let work_observations = RefCell::new(Vec::new());
    let running = async {
        let outcome = match presence {
            Presence::Supplied => {
                let configuration = &configuration;
                let bound = &bound;
                let work_observations = &work_observations;
                let values = &mut values;
                let outcome = node
                    .run_with(move |application| async move {
                        peer_finished
                            .await
                            .expect("real peer completed without a Work-owned service loop");
                        let sibling = {
                            let bound = bound.borrow();
                            let (_, exported, _, _, _) =
                                bound.as_ref().expect("binding precedes Work");
                            exported.message.sibling.recipient()
                        };
                        let admission = values
                            .send(&sibling, CounterMessage::Read(values.recipient()))
                            .await;
                        let value = values.receive().await;
                        work_observations.borrow_mut().push((admission, value));
                        let shutdown = application.shutdown();
                        (configuration.as_str(), shutdown)
                    })
                    .await
                    .unwrap_or_else(|_| panic!("supplied Node execution is issued"));
                let ApplicationParts {
                    disposition: work,
                    root_report,
                    root: native,
                    notifications: notes,
                    families,
                } = outcome.into_parts();
                let CompletedWork {
                    output: (configuration, shutdown),
                    cleanup,
                } = work
                    .try_into_completed()
                    .unwrap_or_else(|_| panic!("original borrowed Work result remains complete"));
                (
                    Some(configuration),
                    Some(shutdown),
                    cleanup,
                    root_report,
                    native,
                    notes,
                    families,
                )
            }
            Presence::Absent => {
                let outcome = node
                    .run()
                    .await
                    .unwrap_or_else(|_| panic!("genuine absent Node execution is issued"));
                let ApplicationParts {
                    disposition: work,
                    root_report,
                    root: native,
                    notifications: notes,
                    families,
                } = outcome.into_parts();
                let CompletedWork {
                    output: absence,
                    cleanup,
                } = work
                    .try_into_completed()
                    .unwrap_or_else(|_| panic!("actual startup grant retains work absence"));
                match absence {
                    None => {}
                    Some(never) => match never {},
                }
                (None, None, cleanup, root_report, native, notes, families)
            }
        };
        let publication = server_closed.send(());
        publication.expect("the private peer awaits actual Node completion and close");
        outcome
    };
    let (execution, (peer, absent_shutdown)) = tokio::join!(running, exchange);
    // No explicit drop, native close, undeclaration or borrow-ending scope.
    let NodeParts {
        exports: (counter, ledger),
        binding: binding_result,
        close: closed,
        execution_poll_panic: polling,
        execution_disposal_panic: disposal,
        withdrawal_poll_panic: withdrawal_polling,
        withdrawal_disposal_panic: withdrawal_disposal,
    } = node.into_parts().unwrap_or_else(|_| {
        panic!("actual joined Node has transferred its application and binder")
    });
    let (work, supplied_shutdown, cleanup, root_report, native, notifications, (family, ())) =
        execution;
    let RootRetirement {
        origin,
        retirement: native,
    } = native.expect("original joined root and descendant reports");
    let notifications = notifications.expect("both original notification results");
    let (_, family) = family.expect("the original nonempty family report");
    let (family_shutdown, family_metrics, family_disposal) = family.into_parts();
    let bound = bound.borrow();
    let bound = bound
        .as_ref()
        .expect("original binding observations remain independent");
    let counter_parts = counter.into_parts();
    let ledger_parts = ledger.into_parts();
    cleanup.expect("application cleanup joins");
    closed.expect("actual Node connection closes");
    peer.closed
        .as_ref()
        .expect("actual peer closes independently");
    let root_report = root_report.expect("the joined root retains its runtime report");
    assert_eq!(root_report.retirement(), RetirementAssessment::Established);
    assert_eq!(
        root_report.failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    assert!(polling.is_none() && disposal.is_none());
    assert!(withdrawal_polling.is_none() && withdrawal_disposal.is_none());
    let (counter_target, ledger_target) = binding_result
        .expect("actual binding was acquired")
        .expect("actual binding succeeds");
    assert_eq!(
        counter_target.recipient(),
        bound.1.message.counter.recipient()
    );
    assert_eq!(
        ledger_target.recipient(),
        bound.1.message.ledger.recipient()
    );
    assert!(bound.0.is_ok() && bound.2.is_ok() && bound.4.0.is_ok());
    let sibling_value = bound
        .4
        .1
        .as_ref()
        .expect("actual binding-time sibling read");
    assert_eq!(sibling_value.message, 0);
    assert_eq!(
        bound
            .3
            .as_ref()
            .expect("actual family increment reply")
            .message
            .request_sequence,
        283
    );
    assert_eq!(origin.address(), MailAddr::APPLICATION_ROOT);
    assert_retirement(&native);
    assert_eq!(native.completion(), Some(&Completion::Stopped));
    notifications
        .termination
        .expect("actual termination notification");
    notifications
        .retirement
        .expect("actual retirement notification");
    match presence {
        Presence::Supplied => {
            assert_eq!(work, Some(configuration.as_str()));
            assert_eq!(supplied_shutdown, Some(Ok(())));
            let observations = work_observations.borrow();
            let [(admission, Some(value))] = observations.as_slice() else {
                panic!("actual sibling isolation control");
            };
            assert!(admission.is_ok());
            assert_eq!((value.from, value.message), (sibling_value.from, 0));
            assert_ne!(value.from, bound.3.as_ref().unwrap().from);
        }
        Presence::Absent => {
            assert_eq!(absent_shutdown, Some(Ok(())));
            assert!(work.is_none() && supplied_shutdown.is_none());
            let observations = work_observations.borrow();
            assert!(observations.is_empty());
        }
    }
    assert_eq!(
        family_metrics,
        EntityMetrics {
            activations: 1,
            hydration_failures: 0,
            launch_failures: 0,
            capacity_refusals: 0,
            forced_retirements: 0,
            peak_hydrations: 1,
            residents: 0
        }
    );
    let EntityShutdown::Settled {
        represented,
        entities,
    } = family_shutdown
    else {
        panic!("the exact family reaches its real shutdown barrier");
    };
    assert_eq!(represented, 1);
    assert_eq!(entities, [EntityId::new(281)]);
    assert!(family_disposal.is_none());
    // Consuming extraction transfers the original native operation values only
    // after every independent application/family/notification/close fact is owned.
    let (
        _counter_inputs,
        _counter_declarations,
        counter_declared,
        counter_withdrawn,
        counter_ingress,
        counter_requests,
    ) = counter_parts;
    let (
        _ledger_inputs,
        _ledger_declarations,
        ledger_declared,
        ledger_withdrawn,
        ledger_ingress,
        ledger_requests,
    ) = ledger_parts;
    counter_declared
        .expect("actual Counter declaration attempted")
        .expect("Counter declaration succeeded");
    ledger_declared
        .expect("actual Ledger declaration attempted")
        .expect("Ledger declaration succeeded");
    counter_withdrawn
        .expect("actual Counter declaration withdrawn")
        .expect("Counter withdrawal succeeded");
    ledger_withdrawn
        .expect("actual Ledger declaration withdrawn")
        .expect("Ledger withdrawal succeeded");
    assert!(counter_ingress.is_empty() && ledger_ingress.is_empty());
    let wire_replies = peer.protected();
    assert_eq!(counter_requests.len(), 5);
    assert_eq!(ledger_requests.len(), 2);
    let mut processed = Vec::new();
    let mut read = Vec::new();
    let mut stopped = Vec::new();
    let mut reused = Vec::new();
    let mut conflicts = Vec::new();
    for request in counter_requests {
        let RequestParts {
            key,
            received: original,
            verified,
            decoded,
            native,
            encoding,
            protection,
            publications,
            refusals:
                ExportRefusals {
                    request: request_refusal,
                    reply: reply_refusal,
                    export: refusal,
                },
            panics:
                ExportPanics {
                    verification:
                        ProducerPanics {
                            factory: verification_factory,
                            poll: verification_poll,
                            disposal: verification_disposal,
                        },
                    protection:
                        ProducerPanics {
                            factory: protection_factory,
                            poll: protection_poll,
                            disposal: protection_disposal,
                        },
                },
        } = request
            .try_into_parts()
            .unwrap_or_else(|_| panic!("joined cleanup releases every actual request loan"));
        assert!(
            verification_factory.is_none()
                && verification_poll.is_none()
                && verification_disposal.is_none()
                && protection_factory.is_none()
                && protection_poll.is_none()
                && protection_disposal.is_none()
        );
        let receipt = verified
            .expect("Counter verification was attempted")
            .expect("actual original receipt");
        let registered = requests.borrow();
        assert!(
            registered
                .iter()
                .any(|registered| registered.protected == original.protected
                    && registered.proof == original.proof)
        );
        let declared: wire::Request<CounterInput> =
            serde_json::from_slice(&original.protected).unwrap();
        let scope = recorded::projection(&receipt);
        assert_eq!(scope.bombay, declared.bombay);
        assert_eq!(scope.kind, declared.kind);
        assert_eq!(scope.operation, declared.operation);
        assert!(decoded.is_none()); // Every successful input transferred to its native constructor.
        assert!(request_refusal.is_none() && reply_refusal.is_none());
        match native {
            Some(Either::Left(ReplyOriginal {
                construction: unsent,
                client,
                admission,
                received,
                tail,
            })) => {
                assert!(unsent.is_none() && refusal.is_none());
                assert_eq!(scope.bombay.request_sequence, 257);
                assert_eq!(scope.operation, CounterInput::Increment(257));
                assert!(matches!(admission, Attempt::Returned(Ok(()))));
                let Attempt::Returned(Ok(client)) = client else {
                    panic!("actual processing client");
                };
                let original = received
                    .expect("actual receive attempted")
                    .expect("actual correlated reply");
                assert_eq!(original.message.request_sequence, 257);
                assert!(matches!(tail.last(), Some(None)));
                assert_eq!(tail.len(), 1);
                processed.push((key.expect("installed logical request"), original, client));
            }
            Some(Either::Right(Either::Left(ReplyOriginal {
                construction: unsent,
                client,
                admission,
                received,
                tail,
            }))) => {
                assert!(unsent.is_none() && refusal.is_none());
                assert_eq!(scope.bombay.request_sequence, 263);
                assert_eq!(scope.operation, CounterInput::Read);
                assert!(matches!(client, Attempt::Returned(Ok(_))));
                assert!(matches!(admission, Attempt::Returned(Ok(()))));
                assert_eq!(tail.len(), 1);
                assert!(matches!(tail.last(), Some(None)));
                read.push((
                    key.expect("installed Read request"),
                    received
                        .expect("value receive attempted")
                        .expect("actual value reply"),
                ));
            }
            Some(Either::Right(Either::Right(StopOriginal {
                admission,
                retirement,
            }))) => {
                assert!(refusal.is_none());
                assert_eq!(scope.bombay.request_sequence, 269);
                assert_eq!(scope.operation, CounterInput::Stop);
                assert!(matches!(admission, Attempt::Returned(Ok(()))));
                let retirement =
                    retirement.expect("exact child joined report, independently acquired");
                assert_eq!(retirement.retirement(), RetirementAssessment::Established);
                assert_eq!(
                    retirement.failures(),
                    ActorFailureAssessment::NoFailuresFound
                );
                stopped.push((key.expect("installed Stop request"), retirement));
            }
            None => match refusal {
                Some(ExportError::Conflict) => {
                    assert!(encoding.is_none() && protection.is_none() && publications.is_empty());
                    assert_eq!(scope.bombay.request_sequence, 257);
                    assert_eq!(original.protected.last(), Some(&b' '));
                    assert!(key.is_none());
                    conflicts.push((receipt, original));
                    continue;
                }
                None => {
                    assert!(encoding.is_none() && protection.is_none());
                    assert_eq!(publications.len(), 1);
                    assert!(publications.iter().all(Result::is_ok));
                    assert_eq!(scope.bombay.request_sequence, 257);
                    assert_eq!(scope.operation, CounterInput::Increment(257));
                    reused.push(key.expect("duplicate points to the installed original key"));
                    continue;
                }
                original => panic!("unexpected original refusal: {original:?}"),
            },
        }
        let encoded = encoding
            .expect("actual encoder was invoked")
            .expect("actual encoded reply");
        let proof = protection
            .expect("actual borrowed protector was invoked")
            .expect("actual returned proof");
        let registered = replies.borrow();
        assert!(
            registered
                .iter()
                .any(|registered| registered.protected == encoded && registered.proof == proof)
        );
        assert_eq!(publications.len(), 1);
        assert!(publications.iter().all(Result::is_ok));
    }
    assert_eq!(
        (
            processed.len(),
            read.len(),
            stopped.len(),
            reused.len(),
            conflicts.len()
        ),
        (1, 1, 1, 1, 1)
    );
    assert_eq!(processed[0].0, reused[0]);
    assert_ne!(processed[0].0, read[0].0);
    assert_ne!(processed[0].0, stopped[0].0);
    assert_ne!(read[0].0, stopped[0].0);
    assert_eq!(
        (read[0].1.from, read[0].1.message),
        (processed[0].1.from, 1)
    );
    let mut append_sender = None;
    let mut ledger_reply = None;
    let mut append_key = None;
    let mut ledger_key = None;
    for request in ledger_requests {
        let RequestParts {
            key,
            received: original,
            verified,
            decoded,
            native,
            encoding,
            protection,
            publications,
            refusals:
                ExportRefusals {
                    request: request_refusal,
                    reply: reply_refusal,
                    export: refusal,
                },
            panics:
                ExportPanics {
                    verification:
                        ProducerPanics {
                            factory: verification_factory,
                            poll: verification_poll,
                            disposal: verification_disposal,
                        },
                    protection:
                        ProducerPanics {
                            factory: protection_factory,
                            poll: protection_poll,
                            disposal: protection_disposal,
                        },
                },
        } = request
            .try_into_parts()
            .unwrap_or_else(|_| panic!("joined cleanup releases every actual request loan"));
        assert!(
            verification_factory.is_none()
                && verification_poll.is_none()
                && verification_disposal.is_none()
                && protection_factory.is_none()
                && protection_poll.is_none()
                && protection_disposal.is_none()
        );
        let receipt = verified
            .expect("Ledger verification attempted")
            .expect("actual nominal scheduled receipt");
        let declared: wire::Request<LedgerInput> =
            serde_json::from_slice(&original.protected).unwrap();
        let scope = scheduled::projection(&receipt);
        assert_eq!(scope.bombay, declared.bombay);
        assert_eq!(scope.kind, declared.kind);
        assert_eq!(scope.operation, declared.operation);
        assert_eq!(scheduled::proof(&receipt), original.proof.as_ref());
        assert!(
            decoded.is_none()
                && request_refusal.is_none()
                && reply_refusal.is_none()
                && refusal.is_none()
        );
        match native.expect("both Ledger operations were selected") {
            Either::Left(SubmissionOriginal {
                construction: unsent,
                sender,
                admission,
            }) => {
                assert_eq!(scope.bombay.request_sequence, 271);
                let expected = LedgerInput::Append(Box::from([227, 229]));
                assert_eq!(scope.operation, expected);
                assert!(unsent.is_none() && matches!(admission, Attempt::Returned(Ok(()))));
                let Attempt::Returned(Ok(sender)) = sender else {
                    panic!("original native sender");
                };
                append_sender = Some(sender.address());
                append_key = key;
            }
            Either::Right(ReplyOriginal {
                construction: unsent,
                client,
                admission,
                received,
                tail,
            }) => {
                assert_eq!(scope.bombay.request_sequence, 277);
                assert_eq!(scope.operation, LedgerInput::Read);
                assert!(unsent.is_none() && matches!(client, Attempt::Returned(Ok(_))));
                assert!(matches!(admission, Attempt::Returned(Ok(()))));
                assert_eq!(tail.len(), 1);
                assert!(matches!(tail.last(), Some(None)));
                ledger_key = key;
                ledger_reply = Some(
                    received
                        .expect("terminal read attempted")
                        .expect("actual terminal reply"),
                );
            }
        }
        let encoded = encoding
            .expect("Ledger encoder invoked")
            .expect("actual encoded reply");
        let proof = protection
            .expect("scheduled protector invoked")
            .expect("actual scheduled proof");
        let registered = ledger_replies.borrow();
        assert!(
            registered
                .iter()
                .any(|registered| registered.protected == encoded && registered.proof == proof)
        );
        assert_eq!(publications.len(), 1);
        assert!(publications.iter().all(Result::is_ok));
    }
    let append_key = append_key.expect("installed Append request");
    let ledger_key = ledger_key.expect("installed terminal Read request");
    assert_ne!(append_key, ledger_key);
    let ledger_reply = ledger_reply.expect("actual terminal Ledger message");
    assert_eq!(
        ledger_reply.message,
        [append_sender.expect("actual one-way sender")]
    );
    assert_eq!(wire_replies.len(), 6);
    let registered_counter = replies.borrow();
    let registered_ledger = ledger_replies.borrow();
    for original in &wire_replies {
        assert!(
            registered_counter
                .iter()
                .chain(registered_ledger.iter())
                .any(|registered| registered.protected == original.protected
                    && registered.proof == original.proof)
        );
    }
    let increment = &processed[0].1;
    let expected = [
        serde_json::json!({ "kind":"admitted", "operation":{"append":[227,229]}, "value":"admitted", "sequence":271, "actor":ledger_reply.from.0 }),
        serde_json::json!({ "kind":"read_reply", "operation":"read", "value":[append_sender.unwrap().0], "sequence":277, "actor":ledger_reply.from.0 }),
        serde_json::json!({ "kind":"processed", "operation":{"increment":257}, "value":257, "sequence":257, "actor":increment.from.0 }),
        serde_json::json!({ "kind":"processed", "operation":{"increment":257}, "value":257, "sequence":257, "actor":increment.from.0 }),
        serde_json::json!({ "kind":"read_reply", "operation":"read", "value":1, "sequence":263, "actor":increment.from.0 }),
        serde_json::json!({ "kind":"stopped", "operation":"stop", "value":"retired", "sequence":269, "actor":increment.from.0 }),
    ];
    for (original, expected) in wire_replies.iter().zip(&expected) {
        let actual: serde_json::Value = serde_json::from_slice(&original.protected).unwrap();
        assert_eq!(actual["kind"], expected["kind"]);
        assert_eq!(actual["operation"], expected["operation"]);
        assert_eq!(actual["value"], expected["value"]);
        let protocol = if expected["actor"] == serde_json::json!(ledger_reply.from.0) {
            "ledger"
        } else {
            "counter"
        };
        let profile = match protocol {
            "ledger" => ProviderProfile::Scheduled,
            _ => ProviderProfile::Recorded,
        };
        let actor = MailAddr(expected["actor"].as_u64().unwrap());
        let claims = wire::claims(
            profile,
            protocol,
            &caller_id,
            &receiver_id,
            actor,
            expected["sequence"].as_u64().unwrap(),
        );
        let claims = serde_json::to_value(claims).unwrap();
        assert_eq!(actual["bombay"], claims);
        assert_eq!(actual.as_object().unwrap().len(), 4);
    }
    assert_eq!(wire_replies[2].protected, wire_replies[3].protected);
    assert_eq!(wire_replies[2].proof, wire_replies[3].proof);
    let observed_value: serde_json::Value =
        serde_json::from_slice(&wire_replies[4].protected).unwrap();
    assert_eq!(observed_value["value"], 1);
    let custody = native
        .custody()
        .expect("original Creator behavior and children");
    assert_exports(custody.behavior.base(), &bound.1.message);
    assert_eq!(custody.descendants.len(), 3);
    let allocation = *decoded_allocation.borrow();
    let allocation = allocation.expect("one actual selected Append allocation was decoded");
    let mut counter_origins = Vec::new();
    let mut ledger_origins = Vec::new();
    for child in &custody.descendants {
        match child {
            topology::RootRetirements::Counter { origin, retirement } => {
                assert_retirement(retirement);
                counter_origins.push(origin.address());
                if origin.address() == processed[0].1.from {
                    assert_eq!(retirement.completion(), Some(&Completion::Stopped));
                } else {
                    assert!(matches!(
                        retirement.as_ref(),
                        ActorRetirement::Retained {
                            outcome: RetirementOutcome::OwnerCancelled { .. },
                            ..
                        }
                    ));
                }
            }
            topology::RootRetirements::MailLedger { origin, retirement } => {
                ledger_origins.push(origin.address());
                assert_eq!(origin.address(), ledger_reply.from);
                assert_retirement(retirement);
                assert_eq!(retirement.completion(), Some(&Completion::Stopped));
                let [(sender, original)] = retirement
                    .custody()
                    .expect("original terminal ledger")
                    .behavior
                    .base()
                    .entries
                    .as_slice()
                else {
                    panic!("one actual original append");
                };
                assert_eq!(original.as_ptr(), allocation);
                assert_eq!(original.as_ref(), [227, 229]);
                assert_eq!(*sender, append_sender.unwrap());
            }
        }
    }
    counter_origins.sort_unstable();
    let mut expected_counters = vec![processed[0].1.from, sibling_value.from];
    expected_counters.sort_unstable();
    assert_eq!(counter_origins, expected_counters);
    assert_eq!(ledger_origins, [ledger_reply.from]);
    let reports = Arc::try_unwrap(reports)
        .unwrap_or_else(|_| panic!("joined family releases its definition"))
        .into_inner()
        .unwrap();
    let [super::actors::CounterReport::Retired(id, _, native, report)] = reports.as_slice() else {
        panic!("the original family callback receives exactly one actual retirement");
    };
    assert_eq!(*id.get(), 281);
    assert_retirement(native.as_ref().expect("actual native family original"));
    assert_eq!(report.retirement(), RetirementAssessment::Established);
    assert_eq!(report.failures(), ActorFailureAssessment::NoFailuresFound);
    let counter_loans = counter_construction.borrow();
    let ledger_loans = ledger_construction.borrow();
    let counter_current = counter_authority.try_borrow_mut();
    let ledger_current = ledger_authority.try_borrow_mut();
    assert_eq!(counter_loans.len(), 2);
    assert_eq!(ledger_loans.len(), 2);
    assert!(counter_loans.iter().all(Result::is_err));
    assert!(ledger_loans.iter().all(Result::is_err));
    assert!(counter_current.is_ok() && ledger_current.is_ok());
}
