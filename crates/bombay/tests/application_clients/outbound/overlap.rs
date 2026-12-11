//! The caller consumes a checked processing receipt before acknowledging it.

#![allow(
    clippy::unwrap_used,
    reason = "test fixtures assert successful setup and acquired results"
)]

use super::super::counter::CounterIncremented;
use super::custody::completed_actor;
use super::requester::{CounterProofPurpose, CounterRequests, CounterServiceInput};
use super::{Counter, CounterMessage, CounterValue};
use bombay::actors::ActorExt;
use bombay::behavior::{Never, Step, User};
use bombay::composition::MessageAdapter;
use bombay::prelude::{Activate, App, StopOnShutdown};
use bombay::remote::ReplyOriginal;
use bombay::remote::{
    Attempt, CallbackClientInputs, CallbackExportInputs, Client, ClientLimits, Export,
    ExportLimits, ExportPanics, ExportRefusals, Metadata, Node, NodeHandle, NodeOpenError,
    NodeParts, NodeRun, NodeWork, ProducerPanics, RefusalRetention, RequestParts, reply,
};
use bombay::{
    ActorFailureAssessment, MailAddr, RegisteredActor, RetirementAssessment, RunningApp,
    ShutdownError, ShutdownReport,
};
use futures_util::future::Either;
use proptest::arbitrary::any;
use proptest::strategy::Strategy;
use proptest::test_runner::{Config, FileFailurePersistence, RngSeed, TestError, TestRunner};
use proptest::{collection, sample};
use serde::{Deserialize, Serialize};
use std::cell::{Cell, RefCell};
use std::error::Error;
use std::future::{Future, poll_fn};
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::task::Poll;
use std::time::{Duration, Instant};
use tokio::runtime::Builder;
use tokio::sync::{mpsc, oneshot};
use zenoh::try_init_log_from_env;

#[path = "../protocol.rs"]
#[expect(
    clippy::duplicate_mod,
    reason = "independent public cohorts compile the same nominal provider and its existing TLS inputs"
)]
#[expect(
    dead_code,
    reason = "the same generic finite provider also owns read, Ledger and scheduled controls outside this fixed increment cohort"
)]
mod protocol;
use protocol::{
    Binding, EndpointRole, ProtectedMessage, ProviderProfile, Purpose, ReadReply, ReadReplyRef,
    ReadRequest, ReadRequestRef, VerificationError, configuration, current_scope, limits, metadata,
    recorded,
};

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Operation {
    Increment,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Delivery {
    Fresh(u64),
    Repeat,
}

fn consume(input: Either<u64, CounterIncremented>) -> CounterServiceInput {
    match input {
        Either::Left(correlation) => CounterServiceInput::Verify(correlation),
        Either::Right(receipt) => {
            let CounterIncremented { request_sequence } = receipt;
            CounterServiceInput::ProtectedConsumed {
                correlation: request_sequence,
                purpose: CounterProofPurpose::IncrementProcessed,
            }
        }
    }
}

/// The registered type of one root value whose behavior stack cannot be spelled.
fn registered<Actor>(_: &Actor) -> PhantomData<fn() -> Actor> {
    PhantomData
}

/// Attach exports for the registered root named by `registered`.
fn exports_of<Actor, Exports, BindingFn, Targets, BindError, Actors, Families>(
    node: Node<(), (), (), Never, Actors, Families>,
    _registered: PhantomData<fn() -> Actor>,
    exports: Exports,
    binding: BindingFn,
) -> Node<Actor, Exports, BindingFn, Result<Targets, BindError>, Actors, Families>
where
    Actor: RegisteredActor,
    BindingFn: for<'handle> AsyncFnOnce(&'handle NodeHandle<Actor>) -> Result<Targets, BindError>,
{
    node.exports::<Actor, _, _, _, _>(exports, binding)
}

/// The joined root row of one application: its retirement and failure assessments.
fn root_evidence(
    cleanup: &Result<ShutdownReport, ShutdownError>,
) -> Option<(RetirementAssessment, ActorFailureAssessment)> {
    cleanup
        .as_ref()
        .ok()
        .and_then(|report| report.actors().first())
        .map(|actor| {
            (
                actor.retirement().retirement(),
                actor.retirement().failures(),
            )
        })
}

#[test]
fn caller_actions_preserve_submitted_and_processed_correlations() {
    let application = App::new();
    let requests = application
        .external::<CounterRequests>()
        .expect("the actual outgoing source supplies its established recipient");
    let destination = requests.recipient();
    let sender = requests.address();
    let initialized = MessageAdapter::new(destination.clone(), consume)
        .initialize()
        .expect("the caller initializes without an effect");
    let mut caller = initialized.behavior;
    let initialization = initialized.actions;

    assert!(initialization.sends.is_empty());
    assert!(initialization.creates.is_empty());
    assert_eq!(initialization.become_, Step::Continue);

    // The returned sequence deliberately differs from the submitted sequence:
    // acknowledgement consumes the supplied receipt, never a cached request ID.
    for (submitted, processed) in [(23, 79), (24, 83), (u64::MAX, 0)] {
        let request = caller
            .receive(sender, Either::Left(submitted))
            .expect("the caller accepts one submitted correlation");
        let [delivery] = request
            .sends
            .try_into()
            .unwrap_or_else(|_| panic!("one typed request is the complete send lane"));
        let CounterServiceInput::Verify(correlation) = delivery.message else {
            panic!("submitting a request cannot acknowledge an unconsumed reply");
        };

        assert_eq!(delivery.to, destination);
        assert_eq!(correlation, submitted);
        assert!(request.creates.is_empty());
        assert_eq!(request.become_, Step::Continue);

        let receipt = CounterIncremented {
            request_sequence: processed,
        };
        let acknowledgement = caller
            .receive(sender, Either::Right(receipt))
            .expect("the caller consumes the complete checked processing receipt");
        let [delivery] = acknowledgement
            .sends
            .try_into()
            .unwrap_or_else(|_| panic!("one typed acknowledgement is the complete send lane"));
        let CounterServiceInput::ProtectedConsumed {
            correlation,
            purpose,
        } = delivery.message
        else {
            panic!("a consumed processing receipt must remain an acknowledgement");
        };

        assert_eq!(delivery.to, destination);
        assert_eq!(correlation, processed);
        assert_eq!(purpose, CounterProofPurpose::IncrementProcessed);
        assert!(acknowledgement.creates.is_empty());
        assert_eq!(acknowledgement.become_, Step::Continue);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overlapping_processed_increments_reuse_the_original_admission() {
    let deliveries = [Delivery::Fresh(24), Delivery::Repeat];
    tokio::time::timeout(Duration::from_secs(15), increments(&deliveries))
        .await
        .expect("both real Nodes and their original native queries finish before native expiry");

    // Keep the existing fixed CI entry; this is a second independent pair of
    // real Nodes. The exhaustive and generated orders still run unchanged.
    let deliveries = [
        Delivery::Fresh(24),
        Delivery::Fresh(25),
        Delivery::Fresh(26),
        Delivery::Repeat,
        Delivery::Fresh(27),
    ];
    tokio::time::timeout(
        Duration::from_secs(15),
        Box::pin(counter_trace(&deliveries, Some([24, 25]))),
    )
    .await
    .expect("the bounded reply-loss trace and its independent fresh work settle");
}

fn delivery_orders() -> Vec<Vec<Delivery>> {
    let permutations: &[&[u64]] = &[
        &[24],
        &[24, 25],
        &[25, 24],
        &[24, 25, 26],
        &[24, 26, 25],
        &[25, 24, 26],
        &[25, 26, 24],
        &[26, 24, 25],
        &[26, 25, 24],
    ];
    let mut orders = Vec::new();
    for fresh in permutations {
        for gap in 0..=fresh.len() {
            let mut deliveries = fresh
                .iter()
                .copied()
                .map(Delivery::Fresh)
                .collect::<Vec<_>>();
            deliveries.insert(gap, Delivery::Repeat);
            orders.push(deliveries);
        }
    }
    orders
}

#[test]
fn delivery_orders_cover_each_bounded_word_once() {
    let orders = delivery_orders();
    assert_eq!(orders.len(), 32);
    let mut groups = [0_usize; 3];
    let mut unique: Vec<&[Delivery]> = Vec::new();
    for deliveries in &orders {
        assert!((2..=4).contains(&deliveries.len()));
        let mut fresh = Vec::new();
        let mut repeats = 0;
        for delivery in deliveries {
            match delivery {
                Delivery::Fresh(sequence) => fresh.push(*sequence),
                Delivery::Repeat => repeats += 1,
            }
        }
        fresh.sort_unstable();
        let expected: &[u64] = match deliveries.len() {
            2 => &[24],
            3 => &[24, 25],
            4 => &[24, 25, 26],
            _ => unreachable!("each bounded word has two to four deliveries"),
        };
        let duplicate = unique.contains(&deliveries.as_slice());
        assert!(!duplicate, "a bounded word appears twice: {deliveries:?}");
        assert_eq!(repeats, 1);
        assert_eq!(fresh.as_slice(), expected);
        unique.push(deliveries);
        groups[deliveries.len() - 2] += 1;
    }
    assert_eq!(groups, [2, 6, 24]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn all_delivery_orders_preserve_processed_increments() {
    let orders = delivery_orders();
    let mut completed = 0;
    for deliveries in orders {
        println!("Client delivery input: {deliveries:?}");
        tokio::time::timeout(Duration::from_secs(15), Box::pin(increments(&deliveries)))
            .await
            .expect("each actual two-Node word finishes before native expiry");
        completed += 1;
        println!("Client delivery cases completed={completed}; input={deliveries:?}");
    }
    assert_eq!(completed, 32);
}

#[test]
fn generated_delivery_orders_preserve_processed_increments() {
    try_init_log_from_env();
    let orders = (
        sample::select(vec![
            vec![Delivery::Fresh(24), Delivery::Repeat],
            vec![Delivery::Repeat, Delivery::Fresh(24)],
        ]),
        collection::vec(any::<sample::Index>(), 0..=2),
    )
        .prop_map(|(mut deliveries, insertions)| {
            for (sequence, insertion) in [25, 26].into_iter().zip(insertions) {
                let gap = insertion.index(deliveries.len() + 1);
                deliveries.insert(gap, Delivery::Fresh(sequence));
            }
            deliveries
        });
    let mut configuration = Config::with_source_file(file!());
    if let RngSeed::Random = configuration.rng_seed {
        configuration.rng_seed = RngSeed::Fixed(20_261_113);
    }
    if configuration.failure_persistence.is_some() {
        configuration.failure_persistence = Some(Box::new(FileFailurePersistence::WithSource(
            "proptest-regressions",
        )));
    }
    let cases = configuration.cases;
    let shrink_iterations = configuration.max_shrink_iters();
    println!(
        "generated Client configuration: algorithm={:?}; seed={}; cases={cases}; shrink_iterations={} (effective {shrink_iterations}); shrink_time_ms={} (0 is unlimited); source_file={:?}; fork={}; timeout_ms={}; persistence={:?}",
        configuration.rng_algorithm,
        configuration.rng_seed,
        configuration.max_shrink_iters,
        configuration.max_shrink_time,
        configuration.source_file,
        configuration.fork(),
        configuration.timeout(),
        configuration.failure_persistence,
    );
    assert!(cases > 0, "the generated campaign requires positive cases");
    assert!(
        shrink_iterations > 0,
        "the generated campaign requires shrinking"
    );
    assert!(
        !configuration.fork(),
        "the generated campaign requires in-process observations"
    );
    assert!(
        configuration.failure_persistence.is_some(),
        "the generated campaign requires standard persistence"
    );
    let mut runner = TestRunner::new(configuration);
    let invocations = Cell::new(0_u64);
    let completed = Cell::new(0_u64);
    let result = runner.run(&orders, |deliveries| {
        invocations.set(invocations.get() + 1);
        {
            let host = Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("each generated word owns its ordinary Tokio host");
            host.block_on(async {
                tokio::time::timeout(Duration::from_secs(15), Box::pin(increments(&deliveries)))
                    .await
                    .expect("watchdog supplies no generated admission or cleanup credit");
            });
        }
        completed.set(completed.get() + 1);
        Ok(())
    });
    println!(
        "generated Client observations: invocations={}; completed={}",
        invocations.get(),
        completed.get(),
    );
    match result {
        Ok(()) => {
            assert_eq!(invocations.get(), completed.get());
            assert!(completed.get() >= u64::from(cases));
        }
        Err(TestError::Fail(reason, deliveries)) => panic!(
            "generated Client failure: {reason}; actual minimized deliveries: {deliveries:?}"
        ),
        Err(TestError::Abort(reason)) => panic!("generated Client campaign aborted: {reason}"),
    }
}

async fn increments(deliveries: &[Delivery]) {
    Box::pin(counter_trace(deliveries, None)).await;
}

#[expect(
    clippy::too_many_lines,
    reason = "the public two-Node trace keeps all original inputs, the independent Counter Read and joined custody together"
)]
#[expect(
    clippy::result_large_err,
    reason = "the owning command selector requires the complete original ReadRequest on rejection"
)]
#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn counter_trace(deliveries: &[Delivery], lost_replies: Option<[u64; 2]>) {
    println!("Client input: {deliveries:?}");
    if let Some(replies) = lost_replies {
        println!("Client test publication controls: {replies:?}");
    }
    let stable_request = lost_replies.map(|_| 27);
    let loses_reply = |sequence| lost_replies.is_some_and(|replies| replies.contains(&sequence));
    let fresh = deliveries
        .iter()
        .filter_map(|delivery| match delivery {
            Delivery::Fresh(sequence) => Some(*sequence),
            Delivery::Repeat => None,
        })
        .collect::<Vec<_>>();
    let mut identities = fresh.clone();
    identities.sort_unstable();
    let repeats = deliveries
        .iter()
        .filter(|delivery| matches!(delivery, Delivery::Repeat))
        .count();
    if let Some(lost_replies) = lost_replies {
        assert_eq!(lost_replies, [24, 25]);
        assert_eq!(fresh, [24, 25, 26, 27]);
    } else {
        assert!((1..=3).contains(&fresh.len()));
        assert_eq!(identities.as_slice(), &[24, 25, 26][..fresh.len()]);
    }
    assert_eq!(repeats, 1);
    let repeat_row = 1 + deliveries
        .iter()
        .position(|delivery| matches!(delivery, Delivery::Repeat))
        .expect("the validated word contains one repeated request");
    let expected_requests = [23]
        .into_iter()
        .chain(deliveries.iter().map(|delivery| match delivery {
            Delivery::Fresh(sequence) => *sequence,
            Delivery::Repeat => 23,
        }))
        .collect::<Vec<_>>();
    let expected_effects = [23]
        .into_iter()
        .chain(fresh.iter().copied())
        .collect::<Vec<_>>();
    let expected_acknowledgements = match lost_replies {
        Some(_) => vec![26, 23, 23, 27],
        None => fresh.iter().copied().chain([23, 23]).collect(),
    };
    let acknowledgement_count = expected_acknowledgements.len();
    let expected_value = u64::try_from(expected_effects.len()).unwrap();
    let query_count = expected_requests.len();
    let address = "tls/localhost:0".to_owned();
    let maximum = NonZeroUsize::new(query_count).unwrap();
    let records = &RefCell::new(Vec::<ProtectedMessage>::new());
    let claims = &RefCell::new(Vec::<Metadata>::new());
    let encoded = &RefCell::new(Vec::new());
    let protected = &RefCell::new(Vec::new());
    let verified = &RefCell::new(Vec::new());
    let checked = &RefCell::new(Vec::new());
    let consumed = &RefCell::new(Vec::new());
    let request_origins = &RefCell::new(Vec::new());
    let constructed = &Cell::new(0);
    let emitted = &RefCell::new(Vec::new());
    let reply_protections = &RefCell::new(Vec::new());
    let held_transfers = &RefCell::new(Vec::new());
    let reply_policy_transfers = &RefCell::new(Vec::new());
    let caller_address = &Cell::new(None);
    let (entered, entering) = oneshot::channel();
    let entered = &RefCell::new(Some(entered));
    let (release, released) = oneshot::channel();
    let released = &RefCell::new(Some(released));
    let reply_policy = &RefCell::new(None::<oneshot::Sender<(Binding, u64)>>);
    let (acknowledged, mut acknowledgements) = mpsc::channel(query_count);
    let (publication_permits, mut entered_replies) = mpsc::channel(2);
    let withheld_proofs = &RefCell::new(Vec::new());
    let withhold_confirmations = &RefCell::new(Vec::new());
    let current_authority = &Cell::new(None);
    let acknowledgements_sent = &RefCell::new(Vec::new());
    let (configured, configuration_ready) = oneshot::channel();
    let (ready, receiver_ready) = oneshot::channel();
    let (finished, receiver_finished) = oneshot::channel();
    let deadline = Instant::now() + Duration::from_secs(60);
    let binding = Binding {
        deployment: "two-node-read-study",
        caller: "caller",
        controller: "owner",
        actor: "counter",
        host: "receiver",
        protocol: "counter",
        target_assignment: "overlapping-counter",
        logical_session: 317,
    };
    let mut receiver_network = configuration(&address, &EndpointRole::Receiver);
    receiver_network.max_retained_queries = maximum;
    println!("Client await receiver Node opening: {deliveries:?}");
    let receiver = App::new()
        .actor(Counter::new().stop_on_shutdown())
        .open_node(receiver_network)
        .await
        .unwrap_or_else(|NodeOpenError { cause, .. }| {
            panic!(
                "the receiving Counter opens its actual TLS Session: {cause}; native: {:?}",
                cause.source()
            )
        });
    let addresses = receiver.listen_addresses().await;
    let [address]: [String; 1] = addresses
        .try_into()
        .expect("the receiver owns one actual TLS listener");
    let address = format!("tls/{address}");
    let receiver_id = receiver.runtime_id();
    let application = App::new();
    let requests = application.external::<CounterRequests>().unwrap();
    let source_address = requests.address();
    println!("Client await caller Node opening: {deliveries:?}");
    let adapter = MessageAdapter::new(requests.recipient(), consume).stop_on_shutdown();
    let caller_root = registered(&adapter);
    let caller = application
        .actor(adapter)
        .open_node({
            let mut network = configuration(&address, &EndpointRole::Caller);
            network.max_retained_queries = maximum;
            network
        })
        .await
        .unwrap_or_else(|NodeOpenError { cause, .. }| {
            panic!(
                "the caller opens a distinct actual TLS Session: {cause}; native: {:?}",
                cause.source()
            )
        });
    let caller_id = caller.runtime_id();
    let current = |receipt: &recorded::Receipt<Operation>, runtime: &str, target: MailAddr| {
        let actual = recorded::projection(receipt);
        let configured = claims.borrow();
        let expected = configured
            .iter()
            .find(|claim| claim.request_sequence == actual.bombay.request_sequence)
            .ok_or(VerificationError::Invalid)?;
        if recorded::identity(receipt).0 != &binding
            || runtime != receiver_id
            || expected.actor_generation != target.0
            || current_authority
                .get()
                .is_some_and(|generation| actual.bombay.authority_generation != generation)
        {
            return Err(VerificationError::Invalid);
        }
        current_scope(
            actual,
            expected,
            &Operation::Increment,
            Purpose::Request,
            deadline,
        )
    };
    let export = Export::new(
        CallbackExportInputs {
            key: "bombay/overlap/increment".to_owned(),
            limits: ExportLimits {
                queued_queries: maximum,
                retained_queries: maximum,
                retained_requests: maximum,
                diagnostics: maximum,
                refusals: RefusalRetention::Retain,
            },
            json_limits: limits(),
            decode: |bytes: &[u8]| serde_json::from_slice::<ReadRequest<Operation>>(bytes),
            verify: async |bytes: &[u8], proof: &[u8]| {
                let original = ProtectedMessage {
                    protected: bytes.into(),
                    proof: proof.into(),
                };
                let receipt = recorded::verify::<Operation>(&original, &records.borrow(), binding)
                    .into_inner()?;
                let actual = recorded::projection(&receipt);
                request_origins.borrow_mut().push((
                    actual.bombay.request_sequence,
                    bytes.as_ptr(),
                    proof.as_ptr(),
                    actual.bombay.caller.as_ptr(),
                    actual.bombay.runtime_generation.as_ptr(),
                ));
                Ok::<_, VerificationError>(receipt)
            },
            protect: async |bytes: &[u8], receipt: &recorded::Receipt<Operation>| {
                let original: ReadReply<u64, Operation> =
                    serde_json::from_slice(bytes).map_err(VerificationError::Declaration)?;
                if original.bombay != recorded::projection(receipt).bombay
                    || original.kind != Purpose::Processed
                    || original.operation != Operation::Increment
                    || original.value != original.bombay.request_sequence
                {
                    return Err(VerificationError::Invalid);
                }
                let proof = Box::<[u8]>::from([13, 17]);
                reply_protections.borrow_mut().push((
                    original.value,
                    bytes.as_ptr(),
                    proof.as_ptr(),
                ));
                records.borrow_mut().push(ProtectedMessage {
                    protected: bytes.into(),
                    proof: proof.clone(),
                });
                let gate = if original.value == 23 {
                    released.borrow_mut().take()
                } else {
                    None
                };
                if let Some(gate) = gate {
                    let mut gate = pin!(gate);
                    poll_fn(|context| {
                        let observation = gate.as_mut().poll(context);
                        if matches!(observation, Poll::Pending)
                            && let Some(entered) = entered.borrow_mut().take()
                        {
                            held_transfers
                                .borrow_mut()
                                .push(entered.send(original.value));
                        }
                        observation
                    })
                    .await
                    .map_err(VerificationError::Unavailable)?;
                }
                if loses_reply(original.value) {
                    let (permit, permission) = oneshot::channel::<()>();
                    let (confirmed, confirmation) = oneshot::channel();
                    publication_permits
                        .try_send((original.value, permit, confirmation))
                        .unwrap_or_else(|_| {
                            panic!("two actual reply controls fit the finite test queue")
                        });
                    let permission = permission.await;
                    withhold_confirmations.borrow_mut().push(confirmed.send(()));
                    if let Err(cause) = permission {
                        withheld_proofs.borrow_mut().push((original.value, proof));
                        return Err(VerificationError::Unavailable(cause));
                    }
                }
                Ok::<_, VerificationError>(proof)
            },
            same_request: |left, right| recorded::identity(left) == recorded::identity(right),
            current_request: &current,
            current_reply: |receipt: &recorded::Receipt<Operation>,
                            runtime: &str,
                            target: MailAddr| {
                let permission = current(receipt, runtime, target);
                let sequence = recorded::identity(receipt).1;
                if sequence == 23
                    && let Some(observed) = reply_policy.borrow_mut().take()
                {
                    match &permission {
                        Ok(()) => reply_policy_transfers
                            .borrow_mut()
                            .push(observed.send((*recorded::identity(receipt).0, sequence))),
                        Err(_) => drop(observed),
                    }
                }
                permission
            },
        },
        reply(
            |request: ReadRequest<Operation>| match request.operation {
                Operation::Increment => Ok::<_, ReadRequest<Operation>>(move |reply_to| {
                    constructed.set(constructed.get() + 1);
                    CounterMessage::IncrementAndReply {
                        request_sequence: request.bombay.request_sequence,
                        reply_to,
                    }
                }),
            },
            |receipt: &recorded::Receipt<Operation>,
             original: &User<MailAddr, CounterIncremented>| {
                emitted
                    .borrow_mut()
                    .push((original.from, original.message.request_sequence));
                serde_json::to_vec(&ReadReplyRef {
                    bombay: &recorded::projection(receipt).bombay,
                    kind: Purpose::Processed,
                    operation: Operation::Increment,
                    value: &original.message.request_sequence,
                })
                .map(Vec::into_boxed_slice)
            },
        ),
    );
    let mut receiver =
        receiver.exports::<StopOnShutdown<Counter>, _, _, _, _>(export, async |application| {
            let target = application.root().established_recipient();
            let target_address = application.actor_address(&target)?;
            for &sequence in &expected_effects {
                let mut declared = metadata(
                    ProviderProfile::Recorded,
                    "counter",
                    caller_id.clone(),
                    receiver_id.clone(),
                );
                declared.actor_generation = target_address.0;
                declared.request_sequence = sequence;
                if lost_replies.is_some() {
                    if sequence == 23 {
                        current_authority.set(Some(declared.authority_generation));
                    }
                    if Some(sequence) == stable_request {
                        declared.authority_generation += 1;
                    }
                }
                claims.borrow_mut().push(declared);
            }
            let reader = application
                .client::<CounterValue>()
                .unwrap_or_else(|_| panic!("the independent FIFO Counter reader allocates"));
            configured
                .send(())
                .unwrap_or_else(|()| panic!("caller binding retains configuration receiving"));
            ready
                .send((reader, application.lifecycle()))
                .unwrap_or_else(|_| panic!("caller Work retains the actual independent reader"));
            Ok::<_, bombay::remote::ExportError>(target)
        });
    let client = Client::new(
        requests,
        CallbackClientInputs {
            key: "bombay/overlap/increment".to_owned(),
            limits: ClientLimits {
                concurrent_requests: maximum,
                retained_requests: NonZeroUsize::new(2 * query_count + 1).unwrap(),
                retained_responses: NonZeroUsize::new(1).unwrap(),
            },
            json_limits: limits(),
            timeout: Duration::from_secs(60),
            encode: |original: &User<MailAddr, CounterServiceInput>,
                     runtime: &str,
                     target: MailAddr| {
                if original.from != target || runtime != caller_id {
                    return Err(VerificationError::Invalid);
                }
                match &original.message {
                    CounterServiceInput::Verify(sequence) => {
                        let configured = claims.borrow();
                        let declared = configured
                            .iter()
                            .find(|claim| claim.request_sequence == *sequence)
                            .ok_or(VerificationError::Invalid)?;
                        let bytes = serde_json::to_vec(&ReadRequestRef {
                            bombay: declared,
                            kind: Purpose::Request,
                            operation: Operation::Increment,
                        })
                        .map_err(VerificationError::Declaration)?
                        .into_boxed_slice();
                        encoded
                            .borrow_mut()
                            .push((original.from, *sequence, bytes.as_ptr()));
                        Ok(Some(bytes))
                    }
                    CounterServiceInput::ProtectedConsumed {
                        correlation,
                        purpose,
                    } => {
                        if *purpose != CounterProofPurpose::IncrementProcessed {
                            return Err(VerificationError::Invalid);
                        }
                        // The original whole User remains in Client's row. Observe
                        // its actual actor-consumed payload before selecting no Get.
                        consumed
                            .borrow_mut()
                            .push((original.from, *correlation, *purpose));
                        acknowledgements_sent
                            .borrow_mut()
                            .push(acknowledged.try_send(*correlation));
                        Ok(None)
                    }
                    CounterServiceInput::ReportConsumed(_)
                    | CounterServiceInput::ReadObserved { .. } => Err(VerificationError::Invalid),
                }
            },
            protect: async |bytes: &[u8], original: &User<MailAddr, CounterServiceInput>| {
                let CounterServiceInput::Verify(sequence) = &original.message else {
                    return Err(VerificationError::Invalid);
                };
                let proof = Box::<[u8]>::from([7, 11]);
                protected
                    .borrow_mut()
                    .push((*sequence, bytes.as_ptr(), proof.as_ptr()));
                records.borrow_mut().push(ProtectedMessage {
                    protected: bytes.into(),
                    proof: proof.clone(),
                });
                Ok::<_, VerificationError>(proof)
            },
            verify: async |bytes: &[u8], proof: &[u8]| {
                let original = ProtectedMessage {
                    protected: bytes.into(),
                    proof: proof.into(),
                };
                let receipt = recorded::verify::<Operation>(&original, &records.borrow(), binding)
                    .into_inner()?;
                let actual = recorded::projection(&receipt);
                verified.borrow_mut().push((
                    actual.bombay.request_sequence,
                    bytes.as_ptr(),
                    proof.as_ptr(),
                    actual.bombay.caller.as_ptr(),
                ));
                Ok::<_, VerificationError>(receipt)
            },
            decode: |receipt: &recorded::Receipt<Operation>,
                     bytes: &[u8],
                     original: &User<MailAddr, CounterServiceInput>| {
                let CounterServiceInput::Verify(sequence) = &original.message else {
                    return Err(VerificationError::Invalid);
                };
                let actual = recorded::projection(receipt);
                let reply: ReadReply<u64, Operation> =
                    serde_json::from_slice(bytes).map_err(VerificationError::Declaration)?;
                if actual.bombay != reply.bombay
                    || actual.kind != Purpose::Processed
                    || reply.kind != Purpose::Processed
                    || actual.operation != Operation::Increment
                    || reply.operation != Operation::Increment
                    || reply.value != *sequence
                    || reply.bombay.request_sequence != *sequence
                {
                    return Err(VerificationError::Invalid);
                }
                checked
                    .borrow_mut()
                    .push((original.from, *sequence, reply.value));
                Ok(Either::Right(CounterIncremented {
                    request_sequence: reply.value,
                }))
            },
            current_request: |original: &User<MailAddr, CounterServiceInput>,
                              runtime: &str,
                              target: MailAddr| {
                if original.from == target && runtime == caller_id {
                    Ok(())
                } else {
                    Err(VerificationError::Invalid)
                }
            },
            current_reply: |receipt: &recorded::Receipt<Operation>,
                            original: &User<MailAddr, CounterServiceInput>,
                            runtime: &str,
                            target: MailAddr| {
                let CounterServiceInput::Verify(sequence) = &original.message else {
                    return Err(VerificationError::Invalid);
                };
                let actual = recorded::projection(receipt);
                let configured = claims.borrow();
                let declared = configured
                    .iter()
                    .find(|claim| claim.request_sequence == *sequence)
                    .ok_or(VerificationError::Invalid)?;
                if original.from != target
                    || runtime != caller_id
                    || recorded::identity(receipt).0 != &binding
                {
                    return Err(VerificationError::Invalid);
                }
                current_scope(
                    actual,
                    declared,
                    &Operation::Increment,
                    Purpose::Processed,
                    deadline,
                )
            },
        },
    );
    let caller_handle = RefCell::new(None);
    let caller_work_handle = &caller_handle;
    let mut caller = exports_of(caller, caller_root, client, async |application| {
        *caller_handle.borrow_mut() = Some(application.clone());
        configuration_ready
            .await
            .map_err(VerificationError::Unavailable)?;
        let target = application.root().established_recipient();
        let actual = application
            .actor_address(&target)
            .map_err(|_outside_application| VerificationError::Invalid)?;
        caller_address.set(Some(actual));
        Ok::<_, VerificationError>(target)
    });
    let outgoing = caller.run_with(async move |_: &RunningApp<_, _>| {
        let application = caller_work_handle
            .borrow_mut()
            .take()
            .expect("the actual binding retains the caller handle before Work");
        println!("Client await receiver binding: {deliveries:?}");
        let (mut reader, receiver_lifecycle) = receiver_ready
            .await
            .expect("receiver binding supplies actual custody");
        let sender = application.sender().unwrap();
        println!("Client await initial admission: {deliveries:?}");
        let first = sender.send(Either::Left(23)).await;
        println!("Client await provider pause: {deliveries:?}");
        let held = entering.await;
        let mut submissions = Vec::new();
        let mut acknowledgements_received = Vec::new();
        let mut fresh_progress = Vec::new();
        let mut policy_observation = None;
        let mut release = Some(release);
        let mut released = None;
        let mut before_release = Vec::new();
        let mut pending_losses = Vec::new();
        let mut lost_publications = Vec::new();
        for delivery in deliveries {
            match *delivery {
                Delivery::Fresh(sequence) => {
                    if !loses_reply(sequence) {
                        // Both original response operations are entered before
                        // dropping their permits. Settle the later one first.
                        while let Some((sequence, permit, confirmation)) = pending_losses.pop() {
                            drop(permit);
                            lost_publications.push((sequence, confirmation.await));
                        }
                    }
                    if Some(sequence) == stable_request {
                        let configured = claims.borrow();
                        let claim = configured
                            .iter()
                            .find(|claim| claim.request_sequence == sequence)
                            .expect("the independently configured stable grant remains");
                        current_authority.set(Some(claim.authority_generation));
                    }
                    println!("Client await fresh admission {sequence}: {deliveries:?}");
                    submissions.push(sender.send(Either::Left(sequence)).await);
                    if loses_reply(sequence) {
                        if let Some(control) = entered_replies.recv().await {
                            pending_losses.push(control);
                        }
                        continue;
                    }
                    let arrived = loop {
                        println!("Client await fresh acknowledgement {sequence}: {deliveries:?}");
                        match acknowledgements.recv().await {
                            Some(correlation) => {
                                // An omitted canonical lookup may already have
                                // delivered A. Retain it while waiting for this
                                // actual fresh correlation, without rejecting it.
                                acknowledgements_received.push(correlation);
                                if correlation == sequence {
                                    break Some(correlation);
                                }
                            }
                            None => break None,
                        }
                    };
                    fresh_progress.push(arrived);
                }
                Delivery::Repeat => {
                    if lost_replies.is_some() {
                        before_release.clone_from(&acknowledgements_received);
                        released = release.take().map(|release| release.send(()));
                        // Only the acknowledged original is issued again.
                        // The two uncertain commands are never retried.
                        let initial = acknowledgements.recv().await;
                        acknowledgements_received.extend(initial);
                        if initial != Some(23) {
                            continue;
                        }
                    }
                    let (observed, replay_observed) = oneshot::channel();
                    *reply_policy.borrow_mut() = Some(observed);
                    println!("Client await repeat admission: {deliveries:?}");
                    submissions.push(sender.send(Either::Left(23)).await);
                    println!("Client await repeat permission: {deliveries:?}");
                    policy_observation = Some(replay_observed.await);
                    if lost_replies.is_some() {
                        let duplicate = acknowledgements.recv().await;
                        acknowledgements_received.extend(duplicate);
                    }
                }
            }
        }
        if let Some(release) = release {
            before_release.clone_from(&acknowledgements_received);
            released = Some(release.send(()));
        }
        while lost_replies.is_none() && acknowledgements_received.len() < acknowledgement_count {
            println!("Client await remaining acknowledgement: {deliveries:?}");
            match acknowledgements.recv().await {
                Some(correlation) => acknowledgements_received.push(correlation),
                None => break,
            }
        }
        println!("Client await Read admission: {deliveries:?}");
        let read_admission = reader.send(CounterMessage::Read(reader.recipient())).await;
        println!("Client await Read reply: {deliveries:?}");
        let value = reader.receive().await;
        reader.close_admission();
        println!("Client await Read terminal: {deliveries:?}");
        let read_tail = reader.receive().await;
        let receiver_shutdown = receiver_lifecycle.shutdown();
        println!("Client await receiver retirement: {deliveries:?}");
        let receiver_report = receiver_lifecycle.retirement().await;
        let finished = finished.send(());
        let caller_shutdown = application.shutdown();
        (
            first,
            held,
            submissions,
            fresh_progress,
            policy_observation,
            released,
            before_release,
            acknowledgements_received,
            read_admission,
            value,
            read_tail,
            receiver_shutdown,
            receiver_report,
            finished,
            caller_shutdown,
            sender.address(),
            lost_publications,
        )
    });
    let incoming = receiver.run_with(async move |_: &RunningApp<_, _>| receiver_finished.await);
    println!("Client await Node runs: {deliveries:?}");
    let (incoming, outgoing) = tokio::join!(incoming, outgoing);
    println!("Client Node runs returned: {deliveries:?}");
    let incoming = incoming.unwrap_or_else(|_| panic!("actual receiving Node host entry"));
    let outgoing = outgoing.unwrap_or_else(|_| panic!("actual caller Node host entry"));
    let NodeParts {
        exports: export,
        binding: receiver_bound,
        close: receiver_closed,
        execution_poll_panic: receiver_poll,
        execution_disposal_panics: receiver_drop,
        withdrawal_poll_panic: receiver_withdrawal_polling,
        withdrawal_disposal_panic: receiver_withdrawal_disposal,
    } = receiver
        .into_parts()
        .unwrap_or_else(|_| panic!("receiving Node owns actual withdrawal and close"));
    let NodeParts {
        exports: client,
        binding: caller_bound,
        close: caller_closed,
        execution_poll_panic: caller_poll,
        execution_disposal_panics: caller_drop,
        withdrawal_poll_panic: caller_withdrawal_polling,
        withdrawal_disposal_panic: caller_withdrawal_disposal,
    } = caller
        .into_parts()
        .unwrap_or_else(|_| panic!("caller Node owns actual withdrawal and close"));
    let NodeRun {
        work: incoming_work,
        shutdown: incoming_cleanup,
    } = incoming;
    let NodeRun {
        work: outgoing_work,
        shutdown: outgoing_cleanup,
    } = outgoing;
    let NodeWork::Completed(receiver_finished) = incoming_work else {
        panic!("receiving Work original survives its joined cleanup");
    };
    let NodeWork::Completed(observations) = outgoing_work else {
        panic!("all original caller observations survive joined cleanup");
    };
    let (
        first,
        held,
        submissions,
        fresh_progress,
        policy_observation,
        released,
        before_release,
        acknowledgements_received,
        read_admission,
        value,
        read_tail,
        receiver_shutdown,
        receiver_report,
        finished,
        caller_shutdown,
        work_sender,
        lost_publications,
    ) = observations;
    let value = value.expect("the independent actual FIFO Counter reply is acquired");

    // Both Node futures, original Work/native products and native closes are
    // acquired. This is the first semantic assertion, independent of replay labels.
    eprintln!(
        "deliveries={deliveries:?} acknowledgements_before_release={before_release:?} acknowledgements_received={acknowledgements_received:?} counter_read={} cleanup={}/{} close={}/{} poll_panic_absent={}/{} disposal_panic_absent={}/{} roots={:?}/{:?}",
        value.message,
        incoming_cleanup.is_ok(),
        outgoing_cleanup.is_ok(),
        receiver_closed.is_ok(),
        caller_closed.is_ok(),
        receiver_poll.is_none(),
        caller_poll.is_none(),
        receiver_drop.is_empty(),
        caller_drop.is_empty(),
        root_evidence(&incoming_cleanup),
        root_evidence(&outgoing_cleanup),
    );
    assert_eq!(
        value.message, expected_value,
        "a replay cannot increment the actual Counter again"
    );

    assert!(incoming_cleanup.is_ok() && outgoing_cleanup.is_ok());
    let receiver_close_source = receiver_closed.as_ref().err().and_then(Error::source);
    let caller_close_source = caller_closed.as_ref().err().and_then(Error::source);
    assert!(
        receiver_closed.is_ok() && caller_closed.is_ok(),
        "receiver native close: {receiver_closed:?}, id: {receiver_id}, source: {receiver_close_source:?}; \
         caller native close: {caller_closed:?}, id: {caller_id}, source: {caller_close_source:?}"
    );
    assert!(
        receiver_poll.is_none()
            && receiver_drop.is_empty()
            && caller_poll.is_none()
            && caller_drop.is_empty()
    );
    assert!(receiver_withdrawal_polling.is_none() && receiver_withdrawal_disposal.is_none());
    assert!(caller_withdrawal_polling.is_none() && caller_withdrawal_disposal.is_none());
    assert!(first.is_ok() && read_admission.is_ok());
    assert_eq!(submissions.len(), deliveries.len());
    assert!(submissions.iter().all(Result::is_ok));
    assert_eq!(held, Ok(23));
    assert_eq!(
        fresh_progress,
        fresh
            .iter()
            .copied()
            .filter(|sequence| !loses_reply(*sequence))
            .map(Some)
            .collect::<Vec<_>>()
    );
    match lost_replies {
        Some([first, second]) => {
            assert_eq!(before_release, [26]);
            assert!(
                matches!(
                    lost_publications.as_slice(),
                    [(later, Ok(())), (earlier, Ok(()))]
                        if (*later, *earlier) == (second, first)
                ),
                "the later publication must be lost first: {lost_publications:?}"
            );
        }
        None => {
            assert!(before_release == fresh && lost_publications.is_empty());
        }
    }
    assert_eq!(policy_observation, Some(Ok((binding, 23))));
    assert_eq!(acknowledgements_received, expected_acknowledgements);
    assert!(
        matches!(released, Some(Ok(())))
            && receiver_shutdown.is_ok()
            && caller_shutdown.is_ok()
            && finished.is_ok()
    );
    assert!(receiver_finished.is_ok() && read_tail.is_none());
    assert_ne!(caller_id, receiver_id);
    let incoming_shutdown = incoming_cleanup.expect("receiving report remains acquired");
    let outgoing_shutdown = outgoing_cleanup.expect("caller report remains acquired");
    let [counter_root] = incoming_shutdown.actors() else {
        panic!("the complete native Counter remains");
    };
    let [adapter_root] = outgoing_shutdown.actors() else {
        panic!("the complete native caller remains");
    };
    let incoming_report = counter_root.retirement();
    let outgoing_report = adapter_root.retirement();
    assert_eq!(incoming_report, receiver_report);
    for report in [incoming_report, outgoing_report] {
        assert_eq!(report.retirement(), RetirementAssessment::Established);
        assert_eq!(report.failures(), ActorFailureAssessment::NoFailuresFound);
    }
    for notes in [counter_root.notifications(), adapter_root.notifications()] {
        assert!(notes.termination.is_ok() && notes.retirement.is_ok());
    }
    completed_actor(&incoming_shutdown, counter_root.address());
    completed_actor(&outgoing_shutdown, adapter_root.address());
    assert_eq!(value.from, counter_root.address());
    assert_eq!(caller_address.get(), Some(adapter_root.address()));
    assert_ne!(work_sender, adapter_root.address());
    assert!(matches!(receiver_bound, Some(Ok(_))) && matches!(caller_bound, Some(Ok(_))));
    let (_, _, startup, withdrawal, diagnostics, requests) = export.into_parts();
    assert!(matches!(startup, Some(Ok(()))) && matches!(withdrawal, Some(Ok(()))));
    assert!(diagnostics.is_empty());
    let rows = requests
        .into_iter()
        .map(|request| {
            request
                .try_into_parts()
                .unwrap_or_else(|_| panic!("joined producers relinquish each actual request"))
        })
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), query_count);
    assert_eq!(rows[0].key, rows[repeat_row].key);
    for (index, row) in rows.iter().enumerate() {
        assert!(row.key.is_some());
        if index != repeat_row {
            for (previous, original) in rows[..index].iter().enumerate() {
                if previous != repeat_row {
                    assert_ne!(row.key, original.key);
                }
            }
        }
    }
    let request_origins = request_origins.borrow();
    let claims = claims.borrow();
    if let Some(sequence) = stable_request {
        let previous = claims[0].authority_generation;
        let fresh = claims
            .iter()
            .find(|claim| claim.request_sequence == sequence)
            .expect("the stable request retains its fresh grant");
        assert_eq!(previous.checked_add(1), Some(fresh.authority_generation));
        assert_eq!(current_authority.get(), Some(fresh.authority_generation));
    }
    let reply_protections = reply_protections.borrow();
    let mut withheld_proofs = withheld_proofs.borrow_mut();
    assert_eq!(request_origins.len(), query_count);
    assert_eq!(constructed.get(), expected_effects.len());
    assert_eq!(
        emitted.borrow().as_slice(),
        expected_effects
            .iter()
            .map(|sequence| (counter_root.address(), *sequence))
            .collect::<Vec<_>>()
    );
    assert_eq!(reply_protections.len(), expected_effects.len());
    let mut incoming_originals = Vec::new();
    let mut produced = Vec::new();
    let mut reply_addresses = Vec::new();
    for (index, row) in rows.into_iter().enumerate() {
        let RequestParts {
            key,
            received: raw,
            verified: receipt,
            decoded,
            native,
            encoding,
            protection,
            publications,
            refusals,
            panics,
        } = row;
        let receipt = receipt
            .expect("actual verification remains")
            .unwrap_or_else(|_| panic!("finite exact provider accepts"));
        let actual = recorded::projection(&receipt);
        let sequence = expected_requests[index];
        let expected = claims
            .iter()
            .find(|claim| claim.request_sequence == sequence)
            .expect("the actual request retains its configured identity");
        let declared: ReadRequest<Operation> = serde_json::from_slice(&raw.protected).unwrap();
        assert_eq!(actual.bombay, *expected);
        assert_eq!(actual.kind, Purpose::Request);
        assert_eq!(actual.operation, Operation::Increment);
        assert_eq!(recorded::identity(&receipt), (&binding, sequence));
        assert_eq!(declared.bombay, *expected);
        assert_eq!(declared.kind, Purpose::Request);
        assert_eq!(declared.operation, Operation::Increment);
        assert_eq!(raw.proof.as_ref(), [7, 11]);
        assert_eq!(
            (
                sequence,
                raw.protected.as_ptr(),
                raw.proof.as_ptr(),
                actual.bombay.caller.as_ptr(),
                actual.bombay.runtime_generation.as_ptr()
            ),
            request_origins[index]
        );
        assert!(key.is_some() && decoded.is_none());
        assert!(matches!(
            refusals,
            ExportRefusals {
                request: None,
                reply: None,
                export: None
            }
        ));
        assert!(matches!(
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
        ));
        if loses_reply(sequence) {
            assert_eq!(publications.len(), 0);
        } else {
            assert_eq!(publications.len(), 1);
            assert!(publications.iter().all(Result::is_ok));
        }
        if index == repeat_row {
            assert!(native.is_none() && encoding.is_none() && protection.is_none());
        } else {
            let ReplyOriginal {
                construction: constructor,
                client,
                admission,
                received: reply,
                tail,
            } = native.expect("actual native increment owner remains");
            let reply = reply
                .expect("actual native receive returned")
                .expect("actual processed User remains");
            let Attempt::Returned(Ok(client)) = client else {
                panic!("native reply client construction succeeds");
            };
            let protection = protection.expect("actual reply protection remains");
            let protected = if loses_reply(sequence) {
                assert!(matches!(protection, Err(VerificationError::Unavailable(_))));
                let withheld = withheld_proofs
                    .iter()
                    .position(|(correlation, _)| *correlation == sequence)
                    .expect("the test owns the actual withheld proof");
                withheld_proofs.remove(withheld).1
            } else {
                protection.unwrap_or_else(|_| panic!("finite protection succeeds"))
            };
            let bytes = encoding
                .expect("actual encoding remains")
                .expect("processing receipt encodes");
            let encoded_reply: ReadReply<u64, Operation> = serde_json::from_slice(&bytes).unwrap();
            let snapshot = reply_protections
                .iter()
                .find(|entry| entry.0 == sequence)
                .expect("each actual processing receipt retains its own protection inputs");
            assert!(constructor.is_none() && matches!(admission, Attempt::Returned(Ok(()))));
            assert_eq!(
                (reply.from, reply.message.request_sequence),
                (counter_root.address(), sequence)
            );
            assert!(matches!(tail.as_slice(), [None]));
            assert_ne!(client.address(), counter_root.address());
            reply_addresses.push(client.address());
            assert_eq!(encoded_reply.bombay, *expected);
            assert_eq!(
                (
                    encoded_reply.kind,
                    encoded_reply.operation,
                    encoded_reply.value
                ),
                (Purpose::Processed, Operation::Increment, sequence)
            );
            assert_eq!((sequence, bytes.as_ptr(), protected.as_ptr()), *snapshot);
            assert_eq!(protected.as_ref(), [13, 17]);
            if !loses_reply(sequence) {
                produced.push((sequence, bytes, protected));
            }
        }
        incoming_originals.push(raw);
    }
    assert_eq!(withheld_proofs.len(), 0);
    assert_eq!(reply_addresses.len(), expected_effects.len());
    for (index, address) in reply_addresses.iter().enumerate() {
        for previous in &reply_addresses[..index] {
            assert_ne!(address, previous);
        }
    }
    let (source, _, startup, withdrawal, joined, source_eof, rows, routes) = client.into_parts();
    let (listener, visible, listener_withdrawal) = routes;
    assert_eq!(source.address(), source_address);
    assert!(matches!(startup, Some(Ok(()))) && matches!(withdrawal, Some(Ok(()))));
    assert!(matches!(joined, Some(Ok(()))) && source_eof.is_some());
    assert!(
        matches!(listener, Some(Ok(())))
            && matches!(visible, Some(Ok(())))
            && matches!(listener_withdrawal, Some(Ok(())))
    );
    assert_eq!(rows.len(), query_count + expected_acknowledgements.len());
    assert_eq!(
        consumed.borrow().as_slice(),
        expected_acknowledgements
            .iter()
            .map(|correlation| (
                adapter_root.address(),
                *correlation,
                CounterProofPurpose::IncrementProcessed,
            ))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        checked.borrow().as_slice(),
        expected_acknowledgements
            .iter()
            .map(|correlation| (adapter_root.address(), *correlation, *correlation,))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        acknowledgements_sent.borrow().len(),
        expected_acknowledgements.len()
    );
    assert_eq!(
        withhold_confirmations.borrow().len(),
        lost_replies.map_or(0, |replies| replies.len())
    );
    assert!(withhold_confirmations.borrow().iter().all(Result::is_ok));
    assert!(acknowledgements_sent.borrow().iter().all(Result::is_ok));
    assert_eq!(held_transfers.borrow().len(), 1);
    assert!(held_transfers.borrow().iter().all(Result::is_ok));
    assert_eq!(reply_policy_transfers.borrow().len(), 1);
    assert!(reply_policy_transfers.borrow().iter().all(Result::is_ok));
    let mut requests = Vec::new();
    let mut acknowledged = Vec::new();
    for row in rows {
        let (
            original,
            refusal,
            encoding,
            protection,
            permission,
            capacity,
            query,
            callback,
            responses,
            eof,
            protection_panics,
            operation_panics,
            completed,
        ) = row;
        assert_eq!(original.from, adapter_root.address());
        assert!(
            refusal.is_none() && permission.is_none() && capacity.is_none() && callback.is_none()
        );
        assert!(
            matches!(protection_panics, (None, None, None))
                && matches!(operation_panics, (None, None, None))
        );
        match original.message {
            CounterServiceInput::Verify(sequence) => {
                let encoding = encoding
                    .expect("actual selected encoding remains")
                    .unwrap_or_else(|_| panic!("request encodes"))
                    .expect("real Get selected");
                let protection = protection
                    .expect("actual acquired proof remains")
                    .unwrap_or_else(|_| panic!("request protects"));
                assert!(matches!(query, Attempt::Returned(Ok(()))) && eof.is_some());
                if loses_reply(sequence) {
                    assert_eq!(responses.len(), 0);
                    assert!(completed.is_some());
                } else {
                    assert_eq!(responses.len(), 1);
                }
                requests.push((sequence, encoding, protection, completed));
                for response in responses {
                    let raw = response.payload().flatten().copied().collect::<Vec<_>>();
                    let proof = response
                        .proof()
                        .expect("actual response attachment remains")
                        .flatten()
                        .copied()
                        .collect::<Vec<_>>();
                    let (cause, wire, shape, receipt, decoded, permission, panics) =
                        response.into_parts();
                    let (bytes, attachment) =
                        wire.expect("actual wire retained before verification");
                    let receipt = receipt
                        .expect("actual verified response remains")
                        .unwrap_or_else(|_| panic!("exact registered processed reply verifies"));
                    let actual = recorded::projection(&receipt);
                    let expected = claims
                        .iter()
                        .find(|claim| claim.request_sequence == sequence)
                        .expect("the actual response retains its configured identity");
                    let observed = verified.borrow();
                    let snapshot = observed
                        .iter()
                        .find(|entry| entry.1 == bytes.as_ptr())
                        .expect("the exact verification input was observed");
                    let reply: ReadReply<u64, Operation> = serde_json::from_slice(&bytes).unwrap();
                    let (_, emitted_bytes, emitted_proof) = produced
                        .iter()
                        .find(|(correlation, _, _)| *correlation == sequence)
                        .expect("the exact processed publication remains owned");
                    assert!(
                        cause.is_none() && matches!(shape, Some(Ok(()))) && permission.is_none()
                    );
                    assert!(matches!(panics, (None, None, None)));
                    assert!(matches!(
                        decoded,
                        Some(Ok(Either::Right(Attempt::Returned(Ok(())))))
                    ));
                    assert_eq!(bytes.as_ref(), raw);
                    assert_eq!(attachment.as_ref(), proof);
                    assert_eq!(attachment.as_ref(), [13, 17]);
                    assert_eq!(bytes, *emitted_bytes);
                    assert_eq!(attachment, *emitted_proof);
                    assert_eq!(actual.bombay, *expected);
                    assert_eq!(
                        (actual.kind, actual.operation),
                        (Purpose::Processed, Operation::Increment)
                    );
                    assert_eq!(
                        (
                            sequence,
                            bytes.as_ptr(),
                            attachment.as_ptr(),
                            actual.bombay.caller.as_ptr()
                        ),
                        *snapshot
                    );
                    assert_eq!(reply.bombay, *expected);
                    assert_eq!(
                        (reply.kind, reply.operation, reply.value),
                        (Purpose::Processed, Operation::Increment, sequence)
                    );
                    assert_eq!(recorded::identity(&receipt), (&binding, sequence));
                }
            }
            CounterServiceInput::ProtectedConsumed {
                correlation,
                purpose,
            } => {
                assert!(matches!(encoding, Some(Ok(None))));
                assert!(protection.is_none() && matches!(query, Attempt::Unattempted));
                assert!(responses.is_empty() && eof.is_none());
                acknowledged.push((correlation, purpose, completed));
            }
            CounterServiceInput::ReportConsumed(_) | CounterServiceInput::ReadObserved { .. } => {
                panic!("no unrelated requester protocol is introduced")
            }
        }
    }
    assert_eq!(requests.len(), query_count);
    assert_eq!(
        acknowledged
            .iter()
            .map(|(correlation, purpose, _completed)| (*correlation, *purpose))
            .collect::<Vec<_>>(),
        expected_acknowledgements
            .iter()
            .map(|correlation| (*correlation, CounterProofPurpose::IncrementProcessed,))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        requests.iter().map(|request| request.0).collect::<Vec<_>>(),
        expected_requests
    );
    assert_eq!(requests[0].1, requests[repeat_row].1);
    assert_eq!(requests[0].2, requests[repeat_row].2);
    if lost_replies.is_some() {
        println!(
            "Client deliberate publication losses: {lost_publications:?}; checked replies: {acknowledgements_received:?}; independent counter: {}; current authority: {:?}",
            value.message,
            current_authority.get()
        );
    }
    let encoded = encoded.borrow();
    let protected = protected.borrow();
    for (index, (sequence, bytes, proof, _completed)) in requests.iter().enumerate() {
        assert_eq!(
            (adapter_root.address(), *sequence, bytes.as_ptr()),
            encoded[index]
        );
        assert_eq!(
            (*sequence, bytes.as_ptr(), proof.as_ptr()),
            protected[index]
        );
        assert_eq!(proof.as_ref(), [7, 11]);
        assert_eq!(*bytes, incoming_originals[index].protected);
        assert_eq!(*proof, incoming_originals[index].proof);
    }
}
