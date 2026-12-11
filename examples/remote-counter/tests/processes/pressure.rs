//! Actual held-reply pressure across two independent public Nodes and OS processes.
#![allow(
    clippy::unwrap_used,
    reason = "test fixtures assert successful setup and acquired results"
)]

use super::bounded_output;
use super::{
    Mode, Program, ProgramRole, ReplyProof, counter, deployment, network, protocol, provision,
};
use bombay::actors::ActorExt;
use bombay::behavior::{MessageProtocol, Step, Stopped, User};
use bombay::prelude::*;
use bombay::remote::{
    Attempt, CallbackClientInputs, CallbackExportInputs, Client, ClientError, ClientLimits, Export,
    ExportLimits, ExportPanics, ExportRefusals, NodeOpenError, NodeParts, NodeRun, NodeWork,
    ProducerPanics, ReceivedPair, RefusalRetention, RequestParts, json, reply, stop,
};
use bombay::remote::{ReplyOriginal, StopOriginal};
use bombay::timing::Deadline;
use bombay::{MailboxCapacity, SendError, TrySendError};
use counter::{Counter, CounterMessage, CounterValue};
use deployment::{Binding, Deployment, Operation, Purpose, Receipt, Role};
use futures_util::future::Either;
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::env;
use std::fmt;
use std::fs::{File, Permissions};
use std::future::{Future, poll_fn};
use std::io;
use std::net::TcpListener;
use std::num::NonZeroUsize;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::process::{self, Command, Stdio};
use std::task::Poll;
use std::time::{Duration, Instant};
use tempfile::Builder;
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{UnixListener, UnixStream};
use tokio::runtime::Builder as RuntimeBuilder;
use tokio::sync::oneshot;
use tokio::task::unconstrained;

#[path = "../../../../crates/bombay/tests/protected_counter/custody.rs"]
mod custody;

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
enum Control {
    MailboxReady {
        before: Option<(u64, u64)>,
        after: Option<(u64, u64)>,
        returned: Option<Operation>,
    },
    Held {
        response: Box<[u8]>,
        proof: Box<[u8]>,
        value: Option<u64>,
    },
    Unavailable,
    BorrowEnded,
    CompletedBeforeHeld,
    Release,
    Shutdown,
}

#[derive(Error)]
enum Refusal {
    #[error("the actual finite deployment has not been acquired")]
    NotConfigured,
    #[error("the actual counter operation is outside the declared scope")]
    Scope,
    #[error("the actual finite deployment refused its input")]
    Deployment {
        #[source]
        cause: deployment::Refusal,
    },
    #[error("the actual protected response JSON was refused")]
    Json {
        #[source]
        cause: serde_json::Error,
    },
    #[error("the actual counter request encoding was refused")]
    Protocol {
        #[source]
        cause: protocol::Refusal,
    },
    #[error("the held native reply lost its release owner")]
    Release {
        #[source]
        cause: oneshot::error::RecvError,
    },
}

impl fmt::Debug for Refusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("Refusal")
            .field(&format_args!("{self}"))
            .finish()
    }
}

fn limits() -> json::Limits {
    json::Limits {
        input_bytes: NonZeroUsize::new(8192).unwrap(),
        proof_bytes: NonZeroUsize::new(32).unwrap(),
        token_bytes: NonZeroUsize::new(1024).unwrap(),
        nesting: NonZeroUsize::new(8).unwrap(),
        parser_states: NonZeroUsize::new(32).unwrap(),
    }
}

// Concrete bounded test control, never called from a Behavior fold. Keep this
// SAME reader across configuration and subsequent notices: it may prefetch.
async fn read_control(input: &mut BufReader<OwnedReadHalf>) -> io::Result<Control> {
    let mut original = Vec::new();
    input.take(8193).read_until(b'\n', &mut original).await?;
    if original.len() > 8192 || original.last() != Some(&b'\n') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "one bounded control notice is required",
        ));
    }
    // Explicit fixture disposition: surrender unverified framing after parsing.
    serde_json::from_slice(&original).map_err(io::Error::other)
}

async fn write_control(output: &mut OwnedWriteHalf, control: &Control) -> io::Result<()> {
    let mut original = serde_json::to_vec(control).map_err(io::Error::other)?;
    original.push(b'\n');
    if original.len() > 8192 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "control notice exceeds its finite limit",
        ));
    }
    output.write_all(&original).await?;
    output.flush().await
}

async fn binding(
    listener: &UnixListener,
) -> io::Result<(Binding, BufReader<OwnedReadHalf>, OwnedWriteHalf)> {
    let (stream, _) = listener.accept().await?;
    let (input, output) = stream.into_split();
    let mut input = BufReader::new(input);
    let mut original = Vec::new();
    (&mut input)
        .take(8193)
        .read_until(b'\n', &mut original)
        .await?;
    if original.len() > 8192 || original.last() != Some(&b'\n') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "one bounded actual binding is required",
        ));
    }
    let actual = serde_json::from_slice(&original).map_err(io::Error::other)?;
    Ok((actual, input, output))
}

/// Every reply the Burst received, in its original envelope and arrival order.
type Received = MessageProtocol<MailAddr, User<MailAddr, protocol::Reply>>;

struct Burst {
    requests: EstablishedRecipient<protocol::Requests>,
    received: EstablishedRecipient<Received>,
    origins: Vec<MailAddr>,
}

#[bombay::actor(sends = {
    requests: Vec<EstablishedDelivery<protocol::Requests>>,
    received: Vec<EstablishedDelivery<Received>>,
})]
impl Burst {
    #[expect(
        clippy::unnecessary_wraps,
        reason = "the owning Behavior initialization contract returns Result even with an uninhabited error"
    )]
    fn init(&mut self) -> BehaviorActed<Self> {
        Ok(Actions::cont()
            .send_requests(EstablishedDelivery::new(
                self.requests.clone(),
                Operation::Increment,
            ))
            .send_requests(EstablishedDelivery::new(
                self.requests.clone(),
                Operation::Read,
            )))
    }

    fn receive(&mut self, from: MailAddr, reply: protocol::Reply) -> BehaviorActed<Self> {
        self.origins.push(from);
        let step = if self.origins.len() == 2 {
            Actions::stop()
        } else {
            Actions::cont()
        };
        Ok(step.send_received(EstablishedDelivery::new(
            self.received.clone(),
            User {
                from,
                message: reply,
            },
        )))
    }
}

/// The registered Counter's exact recipient and one fresh local Read mailbox.
fn reader<Actors, Families, Index>(
    application: &RunningApp<Actors, Families>,
) -> (
    EstablishedRecipient<<Counter as bombay::behavior::Behavior>::Protocol>,
    ExternalActor<CounterValue>,
)
where
    Actors: HasActor<StopOnShutdown<Counter>, Index>,
    Families: FamilyDeclarations,
{
    let target = application
        .actor::<StopOnShutdown<Counter>, _>()
        .recipient()
        .expect("a single Counter has its exact recipient");
    let reader = application
        .external::<CounterValue>()
        .expect("a real independent local Read mailbox");
    (target, reader)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "executed only by the exact-named pressure parent"]
#[expect(
    clippy::too_many_lines,
    reason = "one actual receiver trace retains both original requests and held proof through release and joined native cleanup"
)]
async fn held_receiver() {
    let address =
        env::var("BOMBAY_COUNTER_PRESSURE_ADDRESS").expect("the parent's reserved native endpoint");
    let certificates = PathBuf::from(
        env::var_os("BOMBAY_COUNTER_PRESSURE_CERTIFICATES").expect("actual TLS credentials"),
    );
    let socket = PathBuf::from(
        env::var_os("BOMBAY_COUNTER_PRESSURE_ASSIGNMENT")
            .expect("the parent's private assignment socket"),
    );
    let identity = RefCell::new(None::<Deployment>);
    let (processed, acknowledged) = oneshot::channel();
    let processed = RefCell::new(Some(processed));
    let (release, released) = oneshot::channel();
    let released = RefCell::new(Some(released));
    let (handoff, control) = oneshot::channel();
    let handoff = RefCell::new(Some(handoff));
    let node = App::new()
        .actor(Counter::new().stop_on_shutdown())
        .open_node(network::configuration(address, &certificates, Role::Serve))
        .await
        .unwrap_or_else(|_| panic!("the actual receiving Node opens"));
    let runtime = node.runtime_id();
    let current = |receipt: &Receipt, actual_runtime: &str, target: MailAddr| {
        let configured = identity.borrow();
        let configured = configured
            .as_ref()
            .ok_or(Refusal::NotConfigured)?
            .metadata(receipt.operation())
            .map_err(|cause| Refusal::Deployment { cause })?;
        if receipt.metadata() == configured
            && configured.runtime_generation.as_ref() == actual_runtime
            && configured.actor_generation == target.0
        {
            Ok(())
        } else {
            Err(Refusal::Scope)
        }
    };
    let maximum = NonZeroUsize::new(3).unwrap();
    let export = Export::new(
        CallbackExportInputs {
            key: protocol::KEY.to_owned(),
            limits: ExportLimits {
                refusals: RefusalRetention::Discharge,
                queued_queries: maximum,
                retained_queries: maximum,
                retained_requests: maximum,
                diagnostics: maximum,
            },
            json_limits: limits(),
            decode: |bytes: &[u8]| serde_json::from_slice::<protocol::Request>(bytes),
            verify: async |bytes: &[u8], proof: &[u8]| {
                identity
                    .borrow()
                    .as_ref()
                    .ok_or(Refusal::NotConfigured)?
                    .verify(Purpose::Request, bytes, proof)
                    .map_err(|cause| Refusal::Deployment { cause })
            },
            protect: async |bytes: &[u8], receipt: &Receipt| {
                let parsed: protocol::Response =
                    serde_json::from_slice(bytes).map_err(|cause| Refusal::Json { cause })?;
                if parsed.bombay != *receipt.metadata()
                    || parsed.kind != Purpose::Reply
                    || parsed.operation != receipt.operation()
                {
                    return Err(Refusal::Scope);
                }
                let proof = identity
                    .borrow()
                    .as_ref()
                    .ok_or(Refusal::NotConfigured)?
                    .protect(Purpose::Reply, bytes)
                    .map_err(|cause| Refusal::Deployment { cause })?;
                match parsed.operation {
                    Operation::Increment => {
                        let observation = (
                            bytes.to_vec().into_boxed_slice(),
                            proof.as_ptr(),
                            proof.to_vec().into_boxed_slice(),
                        );
                        let publication = processed.borrow_mut().take().ok_or(Refusal::Scope)?;
                        publication.send(observation).unwrap_or_else(|original| {
                            // Fixture setup failure: explicitly dispose this copied observation.
                            drop(original);
                            panic!("the actual Work observation receiver remains owned");
                        });
                        let released = released.borrow_mut().take().ok_or(Refusal::Scope)?;
                        released.await.map_err(|cause| Refusal::Release { cause })?;
                    }
                    Operation::Read => {}
                    Operation::Stop => return Err(Refusal::Scope),
                }
                // The SAME actual allocated proof leaves this producer after release.
                Ok(proof)
            },
            same_request: |left: &Receipt, right: &Receipt| {
                left.operation() == right.operation() && left.metadata() == right.metadata()
            },
            current_request: &current,
            current_reply: &current,
        },
        (
            reply(protocol::increment, protocol::processed),
            reply(protocol::read, protocol::value),
        ),
    );
    let mut node =
        node.exports::<StopOnShutdown<Counter>, _, _, _, _>(export, async |application| {
            let target = application.root().established_recipient();
            let address = application
                .actor_address(&target)
                .expect("the actual Counter is locally owned");
            let actual = Binding {
                role: Role::Serve,
                runtime,
                actor: address.0,
            };
            let stream = UnixStream::connect(&socket)
                .await
                .expect("the parent accepts this native binding");
            let (input, mut output) = stream.into_split();
            let mut input = BufReader::new(input);
            let configured =
                deployment::configure(&actual, &mut input, &mut output, &limits()).await?;
            *identity.borrow_mut() = Some(configured);
            handoff
                .borrow_mut()
                .take()
                .expect("one concrete control handoff")
                .send((input, output))
                .unwrap_or_else(|original| {
                    drop(original);
                    panic!("the receiving Work retains its control receiver");
                });
            Ok::<_, deployment::Refusal>(target)
        });
    let run = node
        .run_with(async move |application: &RunningApp<_, _>| {
            let (mut input, mut output) = control
                .await
                .expect("binding handed off its original control stream");
            let acknowledged = acknowledged.await;
            let (target, mut reader) = reader(application);
            let admitted = reader
                .send(&target, CounterMessage::Read(reader.recipient()))
                .await;
            let before = reader.receive().await;
            let notice = match &acknowledged {
                Ok((response, _, proof)) => Control::Held {
                    response: response.to_vec().into_boxed_slice(),
                    proof: proof.to_vec().into_boxed_slice(),
                    value: before.as_ref().map(|original| original.message),
                },
                Err(_) => Control::Unavailable,
            };
            let notified = write_control(&mut output, &notice).await;
            let release_notice = read_control(&mut input).await;
            // This release is unconditional with respect to the saved observations.
            let released = release.send(());
            let shutdown_notice = read_control(&mut input).await;
            let admitted_after = reader
                .send(&target, CounterMessage::Read(reader.recipient()))
                .await;
            let after = reader.receive().await;
            let control_closed = output.shutdown().await;
            (
                acknowledged,
                admitted,
                before,
                notice,
                notified,
                release_notice,
                released,
                shutdown_notice,
                admitted_after,
                after,
                control_closed,
            )
        })
        .await
        .unwrap_or_else(|_| panic!("the actual receiving application executes"));
    let NodeParts {
        exports: export,
        binding,
        close: closed,
        execution_poll_panic: poll,
        execution_disposal_panics: disposal,
        withdrawal_poll_panic: withdrawal_polling,
        withdrawal_disposal_panic: withdrawal_disposal,
    } = node
        .into_parts()
        .unwrap_or_else(|_| panic!("receiver joins native cleanup before extraction"));
    let NodeRun {
        work:
            NodeWork::Completed((
                acknowledged,
                admitted,
                before,
                notice,
                notified,
                release_notice,
                released,
                shutdown_notice,
                admitted_after,
                after,
                control_closed,
            )),
        shutdown,
    } = run
    else {
        panic!("the real release and shutdown Work completed");
    };
    let shutdown = shutdown.expect("the Node joins the actual Counter shutdown");
    let (_inputs, _declarations, declared, withdrawn, diagnostics, rows) = export.into_parts();
    let acknowledged = acknowledged.expect("actual processing/proof reached the held producer");
    let before = before.expect("the independent pre-release Read returns an original User");
    let after = after.expect("the independent terminal Read returns an original User");
    let configured = identity.borrow();
    let configured = configured
        .as_ref()
        .expect("the original finite configuration remains owned");
    // All original provider/native/Work/Node resources are joined before oracles.
    assert!(closed.is_ok() && poll.is_none() && disposal.is_empty());
    assert!(withdrawal_polling.is_none() && withdrawal_disposal.is_none());
    assert!(matches!(binding, Some(Ok(_))));
    assert!(matches!(declared, Some(Ok(()))) && matches!(withdrawn, Some(Ok(()))));
    assert!(diagnostics.is_empty());
    assert!(admitted.is_ok() && admitted_after.is_ok());
    assert!(notified.is_ok() && released.is_ok() && control_closed.is_ok());
    assert!(
        matches!(release_notice, Ok(Control::Release))
            && matches!(shutdown_notice, Ok(Control::Shutdown))
    );
    let increment_grant = configured
        .metadata(Operation::Increment)
        .expect("actual Increment grant");
    let address = MailAddr(increment_grant.actor_generation);
    assert_eq!(shutdown.actors().len(), 1);
    custody::completed_actor(&shutdown, address);
    assert_eq!((before.from, before.message), (address, 1));
    assert_eq!((after.from, after.message), (address, 1));
    assert!(matches!(notice, Control::Held { value: Some(1), .. }));
    assert_eq!(rows.len(), 2);
    let mut operations = Vec::new();
    for row in rows {
        let parts = row
            .try_into_parts()
            .unwrap_or_else(|_| panic!("both original request rows surrender joined custody"));
        assert_eq!(format!("{parts:?}"), "RequestParts { .. }");
        let RequestParts {
            key,
            received: raw,
            verified,
            decoded,
            native: native_reply,
            encoding,
            protection,
            publications,
            refusals,
            panics,
        } = parts;
        let verified = verified
            .expect("actual request verification returned")
            .unwrap_or_else(|_| panic!("the exact configured pair verifies"));
        let operation = verified.operation();
        operations.push(operation);
        let grant = configured
            .metadata(operation)
            .expect("the actual row's finite grant");
        let expected_request = protocol::request(grant, operation)
            .unwrap_or_else(|_| panic!("the exact request encodes"));
        let expected_proof = configured
            .protect(Purpose::Request, &expected_request)
            .unwrap_or_else(|_| panic!("the exact request proof is configured"));
        let encoding = encoding
            .expect("actual native reply encoding returned")
            .unwrap_or_else(|_| panic!("the actual reply encodes"));
        let protection = protection
            .expect("actual protection returned")
            .unwrap_or_else(|_| panic!("the full exact reply pair is configured"));
        let expected_reply_proof = configured
            .protect(Purpose::Reply, &encoding)
            .unwrap_or_else(|_| panic!("the actual full reply pair matches"));
        assert!(key.is_some() && decoded.is_none());
        assert_eq!(
            raw,
            ReceivedPair {
                protected: expected_request,
                proof: expected_proof
            }
        );
        assert_eq!(verified.metadata(), grant);
        assert_eq!(protection.as_ref(), expected_reply_proof.as_ref());
        assert!(matches!(publications.as_slice(), [Ok(())]));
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
        match native_reply.expect("the complete actual native reply lane") {
            Either::Left(ReplyOriginal {
                construction: constructor,
                client,
                admission,
                received,
                tail,
            }) => {
                let received = received
                    .expect("actual Increment receive")
                    .expect("the actual processed User");
                assert_eq!(operation, Operation::Increment);
                assert!(constructor.is_none() && matches!(client, Attempt::Returned(Ok(_))));
                assert!(matches!(admission, Attempt::Returned(Ok(()))));
                assert_eq!(
                    (received.from, received.message.request_sequence),
                    (address, 101)
                );
                assert!(matches!(tail.as_slice(), [None]));
                assert_eq!(encoding.as_ref(), acknowledged.0.as_ref());
                assert_eq!(protection.as_ptr(), acknowledged.1);
                assert_eq!(protection.as_ref(), acknowledged.2.as_ref());
            }
            Either::Right(ReplyOriginal {
                construction: constructor,
                client,
                admission,
                received,
                tail,
            }) => {
                let received = received
                    .expect("actual Read receive")
                    .expect("the actual value User");
                assert_eq!(operation, Operation::Read);
                assert!(constructor.is_none() && matches!(client, Attempt::Returned(Ok(_))));
                assert!(matches!(admission, Attempt::Returned(Ok(()))));
                assert_eq!((received.from, received.message), (address, 1));
                assert!(matches!(tail.as_slice(), [None]));
            }
        }
    }
    operations.sort_unstable();
    assert_eq!(operations, [Operation::Increment, Operation::Read]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "executed only by the exact-named pressure parent"]
#[expect(
    clippy::too_many_lines,
    reason = "one actual caller retains a pending borrowed Node wait, complete public rows and original actor replies through joined cleanup"
)]
async fn waiting_caller() {
    let address = env::var("BOMBAY_COUNTER_PRESSURE_ADDRESS")
        .expect("the parent's actual listening endpoint");
    let certificates = PathBuf::from(
        env::var_os("BOMBAY_COUNTER_PRESSURE_CERTIFICATES").expect("actual TLS credentials"),
    );
    let socket = PathBuf::from(
        env::var_os("BOMBAY_COUNTER_PRESSURE_ASSIGNMENT").expect("the private assignment socket"),
    );
    let identity = RefCell::new(None::<Deployment>);
    let (handoff, control) = oneshot::channel();
    let handoff = RefCell::new(Some(handoff));
    let (verifying, verification) = oneshot::channel();
    let (selected_read, reading) = oneshot::channel();
    let selected_read = RefCell::new(Some(selected_read));
    let (resume, resumed) = oneshot::channel();
    let reply_gate = RefCell::new(Some((verifying, resumed)));
    let application = App::new();
    let requests = application
        .external::<protocol::Requests>()
        .expect("the actual outgoing Source");
    let source_address = requests.address();
    let destination = requests.recipient();
    let producer = application
        .external::<protocol::Requests>()
        .expect("the independent test producer owns its real identity");
    let producer_address = producer.address();
    let mut received = application
        .external::<Received>()
        .expect("the test-owned record of every reply the Burst receives");
    let actor = Burst {
        requests: destination.clone(),
        received: received.recipient(),
        origins: Vec::new(),
    }
    .with_deadline(Some(Instant::now() + Duration::from_secs(10)), |_| {
        Step::Stop(Stopped)
    })
    .stop_on_shutdown();
    let node = application
        .actor(actor)
        .open_node(network::configuration(address, &certificates, Role::Call))
        .await
        .unwrap_or_else(|_| panic!("the actual calling Node opens"));
    let runtime = node.runtime_id();
    let client = Client::new(
        requests,
        CallbackClientInputs {
            key: protocol::KEY.to_owned(),
            limits: ClientLimits {
                concurrent_requests: NonZeroUsize::new(1).unwrap(),
                retained_requests: NonZeroUsize::new(4).unwrap(),
                retained_responses: NonZeroUsize::new(1).unwrap(),
            },
            json_limits: limits(),
            timeout: Duration::from_secs(20),
            encode: |original: &User<MailAddr, Operation>, _: &str, _: MailAddr| {
                let configured = identity.borrow();
                let configured = configured.as_ref().ok_or(Refusal::NotConfigured)?;
                let metadata = configured
                    .metadata(original.message)
                    .map_err(|cause| Refusal::Deployment { cause })?;
                let encoded = protocol::request(metadata, original.message)
                    .map_err(|cause| Refusal::Protocol { cause })?;
                if original.message == Operation::Read
                    && let Some(selected) = selected_read.borrow_mut().take()
                {
                    let _notice = selected.send(());
                }
                Ok::<_, Refusal>(Some(encoded))
            },
            protect: async |bytes: &[u8], _: &User<MailAddr, Operation>| {
                identity
                    .borrow()
                    .as_ref()
                    .ok_or(Refusal::NotConfigured)?
                    .protect(Purpose::Request, bytes)
                    .map_err(|cause| Refusal::Deployment { cause })
            },
            verify: async |bytes: &[u8], proof: &[u8]| {
                let receipt = identity
                    .borrow()
                    .as_ref()
                    .ok_or(Refusal::NotConfigured)?
                    .verify(Purpose::Reply, bytes, proof)
                    .map_err(|cause| Refusal::Deployment { cause })?;
                let gate = reply_gate.borrow_mut().take();
                if let Some((verifying, resumed)) = gate {
                    let _verification = verifying.send(receipt.operation());
                    resumed.await.map_err(|cause| Refusal::Release { cause })?;
                }
                Ok::<_, Refusal>(receipt)
            },
            decode: |receipt: &Receipt, bytes: &[u8], original: &User<MailAddr, Operation>| {
                let parsed: protocol::Response =
                    serde_json::from_slice(bytes).map_err(|cause| Refusal::Json { cause })?;
                if parsed.bombay != *receipt.metadata()
                    || parsed.kind != Purpose::Reply
                    || parsed.operation != receipt.operation()
                    || original.message != parsed.operation
                {
                    return Err(Refusal::Scope);
                }
                Ok(protocol::Reply {
                    operation: parsed.operation,
                    sequence: parsed.bombay.request_sequence,
                    value: parsed.value,
                })
            },
            current_request: |original: &User<MailAddr, Operation>,
                              actual_runtime: &str,
                              target: MailAddr| {
                let configured = identity.borrow();
                let configured = configured.as_ref().ok_or(Refusal::NotConfigured)?;
                if original.from == target
                    && configured.caller().runtime == actual_runtime
                    && configured.caller().actor == target.0
                {
                    Ok(())
                } else {
                    Err(Refusal::Scope)
                }
            },
            current_reply: |receipt: &Receipt,
                            original: &User<MailAddr, Operation>,
                            actual_runtime: &str,
                            target: MailAddr| {
                let configured = identity.borrow();
                let configured = configured.as_ref().ok_or(Refusal::NotConfigured)?;
                let metadata = configured
                    .metadata(receipt.operation())
                    .map_err(|cause| Refusal::Deployment { cause })?;
                if original.from == target
                    && configured.caller().runtime == actual_runtime
                    && configured.caller().actor == target.0
                    && receipt.metadata() == metadata
                    && original.message == receipt.operation()
                {
                    Ok(())
                } else {
                    Err(Refusal::Scope)
                }
            },
        },
    );
    let mut node =
        node.exports::<StopOnShutdown<Deadline<Burst>>, _, _, _, _>(client, async |application| {
            let target = application.root().established_recipient();
            let address = application
                .actor_address(&target)
                .expect("the actual Burst is locally owned");
            let actual = Binding {
                role: Role::Call,
                runtime,
                actor: address.0,
            };
            let stream = UnixStream::connect(&socket)
                .await
                .expect("the parent receives this actual binding");
            let (input, mut output) = stream.into_split();
            let mut input = BufReader::new(input);
            let configured =
                deployment::configure(&actual, &mut input, &mut output, &limits()).await?;
            *identity.borrow_mut() = Some(configured);
            handoff
                .borrow_mut()
                .take()
                .expect("one original control handoff")
                .send((input, output))
                .unwrap_or_else(|original| {
                    drop(original);
                    panic!("the calling test retains its control receiver");
                });
            Ok::<_, deployment::Refusal>(target)
        });
    let mut waiting = pin!(unconstrained(
        producer.send(&destination, Operation::Increment)
    ));
    let (outcome, selected, pressure) = {
        // Keep BOTH original futures outside select's disposable borrowed waits.
        // The caller has no Work of its own: it waits until its Burst stops.
        let mut running = pin!(unconstrained(
            node.run_with(async |application: &RunningApp<_, _>| application.stopped().await)
        ));
        let mut notice = pin!(async {
            let (mut input, output) = control
                .await
                .expect("binding handed off its SAME buffered stream");
            let notice = read_control(&mut input).await;
            (input, output, notice)
        });
        let selected = tokio::select! {
            biased;
            actual = running.as_mut() => Either::Left(actual),
            actual = notice.as_mut() => Either::Right(actual),
        };
        match selected {
            Either::Left(outcome) => {
                // Unexpected early completion remains owned, and is never repolled.
                // Still tell the parent to release the actual held receiver.
                let (_input, mut output, held) = notice.await;
                let notified = write_control(&mut output, &Control::CompletedBeforeHeld).await;
                let control_closed = output.shutdown().await;
                (
                    outcome,
                    Either::Left((held, notified, control_closed)),
                    None,
                )
            }
            Either::Right((_input, mut output, held)) => {
                // Biased select polled the Node branch Pending before this actual
                // held notice won. That borrowed wait has now been cancelled;
                // the SAME pinned original Node future is still owned above.
                let notified = write_control(&mut output, &Control::BorrowEnded).await;
                let (outcome, pressure) = tokio::select! {
                    biased;
                    (verified, read_selected) = async { tokio::join!(verification, reading) } => {
                        // Only this task polls the Node future. Its first
                        // verified TLS reply stays held throughout the source
                        // observations, including this uninterrupted fill.
                        let admitted = (0..1_024)
                            .map(|_| producer.try_send(&destination, Operation::Stop))
                            .collect::<Vec<_>>();
                        let initial_send =
                            poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx))).await;
                        let waited = initial_send.is_pending();
                        let node_poll =
                            poll_fn(|cx| Poll::Ready(running.as_mut().poll(cx))).await;
                        let admitted_waiter = match initial_send {
                            Poll::Pending =>
                                poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx))).await,
                            ready @ Poll::Ready(_) => ready,
                        };
                        let fresh = producer.try_send(&destination, Operation::Read);
                        let released = resume.send(());
                        let outcome = match node_poll {
                            Poll::Ready(actual) => actual,
                            Poll::Pending => running.await,
                        };
                        (outcome, Some((verified, read_selected, admitted, waited, admitted_waiter, fresh, released)))
                    }
                    actual = running.as_mut() => (actual, None),
                };
                let control_closed = output.shutdown().await;
                (
                    outcome,
                    Either::Right((held, notified, control_closed)),
                    pressure,
                )
            }
        }
    };
    let run = outcome.unwrap_or_else(|_| panic!("the actual no-Work caller executes"));
    let NodeParts {
        exports: client,
        binding: bound,
        close: closed,
        execution_poll_panic: poll,
        execution_disposal_panics: disposal,
        withdrawal_poll_panic: withdrawal_polling,
        withdrawal_disposal_panic: withdrawal_disposal,
    } = node
        .into_parts()
        .unwrap_or_else(|_| panic!("caller joins every native owner before extraction"));
    let NodeRun {
        work: NodeWork::Completed(()),
        shutdown,
    } = run
    else {
        panic!("the actual caller waited for its Burst to stop");
    };
    let shutdown = shutdown.expect("the Node joins the actual Burst shutdown");
    received.close_admission();
    let mut replies = Vec::new();
    while let Some(original) = received.receive().await {
        replies.push(original);
    }
    let (mut source, _inputs, startup, withdrawal, joined, source_eof, rows, routes) =
        client.into_parts();
    let pending = pressure
        .as_ref()
        .is_some_and(|(_, _, _, _, admitted, _, _)| admitted.is_pending());
    let ((unread, acquired_eof), completed_waiter) = tokio::join!(
        async {
            let mut unread = Vec::new();
            if source_eof.is_none() {
                while let Some(original) = source.receive().await {
                    unread.push(original);
                }
                (unread, Some(()))
            } else {
                (unread, None)
            }
        },
        async { if pending { Some(waiting.await) } else { None } },
    );
    let configured = identity.borrow();
    let configured = configured
        .as_ref()
        .expect("the complete original finite deployment remains owned");
    // No semantic assertion happened before A's release.
    // These are the whole original Node/native/actor/Source owners, not a report callback.
    assert!(closed.is_ok() && poll.is_none() && disposal.is_empty());
    assert!(withdrawal_polling.is_none() && withdrawal_disposal.is_none());
    assert!(matches!(bound, Some(Ok(_))));
    let burst = MailAddr(configured.caller().actor);
    assert_eq!(shutdown.actors().len(), 1);
    custody::completed_actor(&shutdown, burst);
    assert!(replies.iter().all(|published| published.from == burst));
    let actual = replies
        .iter()
        .map(|published| {
            let original = &published.message;
            (
                original.from,
                original.message.operation,
                original.message.sequence,
                &original.message.value,
            )
        })
        .collect::<Vec<_>>();
    let expected = [
        (
            source_address,
            Operation::Increment,
            101,
            &protocol::Value::Processed(101),
        ),
        (
            source_address,
            Operation::Read,
            102,
            &protocol::Value::Read(1),
        ),
    ];
    // Primary end-to-end delivery oracle; the retained-message/no-native-send
    // inverse reaches this AFTER actual deadline retirement and all cleanup.
    assert_eq!(actual.as_slice(), expected);
    match selected {
        Either::Right((
            Ok(Control::Held {
                response,
                proof,
                value,
            }),
            notified,
            control_closed,
        )) => {
            let receipt = configured
                .verify(Purpose::Reply, &response, &proof)
                .unwrap_or_else(|_| panic!("the actual held pair verifies independently"));
            let actual: protocol::Response =
                serde_json::from_slice(&response).expect("the actual held response parses");
            assert!(notified.is_ok() && control_closed.is_ok());
            assert_eq!(value, Some(1));
            assert_eq!(actual.operation, Operation::Increment);
            assert_eq!(actual.bombay, *receipt.metadata());
            assert_eq!(actual.value, protocol::Value::Processed(101));
        }
        Either::Right(_) => {
            panic!("the borrowed Node wait selected its actual held-response notice")
        }
        Either::Left(_) => panic!("the actual Node must remain Pending while the reply is held"),
    }
    assert!(matches!(startup, Some(Ok(()))) && matches!(withdrawal, Some(Ok(()))));
    assert!(matches!(routes, (Some(Ok(())), Some(Ok(())), Some(Ok(())))));
    assert!(matches!(joined, Some(Ok(()))));
    assert!(source_eof.is_some() || acquired_eof.is_some());
    let (verified, read_selected, admitted, waited, admitted_waiter, fresh, released) =
        pressure.expect("source pressure was observed while the first verified reply waited");
    assert!(
        matches!(verified, Ok(Operation::Increment)) && read_selected.is_ok() && released.is_ok()
    );
    assert_eq!(admitted.len(), 1_024);
    assert!(admitted.iter().all(Result::is_ok));
    assert!(
        waited && admitted_waiter.is_pending(),
        "source outcomes: waited {waited}, acquired {admitted_waiter:?}, fresh {fresh:?}"
    );
    assert!(
        matches!(fresh, Err(TrySendError::Closed(Operation::Read))),
        "the fresh original must be closed at the fourth row before joined shutdown: {fresh:?}"
    );
    assert!(matches!(completed_waiter, Some(Ok(()))));
    assert!(source_eof.is_none() && acquired_eof.is_some());
    assert_eq!(unread.len(), 1_023);
    let (waiting, tail) = unread
        .split_last()
        .expect("the acquired sender contributes one original");
    assert_eq!(
        (waiting.from, waiting.message),
        (producer_address, Operation::Increment)
    );
    assert!(tail.iter().all(|original| {
        original.from == producer_address && original.message == Operation::Stop
    }));
    assert_eq!(rows.len(), 4);
    let mut pressure_rows = 0;
    let mut operations = Vec::new();
    for row in rows {
        let (
            original,
            refusal,
            encoded,
            protected,
            permission,
            capacity,
            query,
            callback,
            replies,
            eof,
            protection_panics,
            operation_panics,
            _completed,
        ) = row;
        let operation = original.message;
        if original.from == producer_address {
            pressure_rows += 1;
            assert_eq!(operation, Operation::Stop);
            assert!(matches!(
                refusal,
                Some(ClientError::Origin { expected }) if expected == MailAddr(configured.caller().actor)
            ));
            assert!(encoded.is_none() && protected.is_none() && permission.is_none());
            assert!(
                capacity.is_none() && callback.is_none() && replies.is_empty() && eof.is_none()
            );
            assert!(matches!(query, Attempt::Unattempted));
            assert!(matches!(protection_panics, (None, None, None)));
            assert!(matches!(operation_panics, (None, None, None)));
            continue;
        }
        operations.push(operation);
        let grant = configured
            .metadata(operation)
            .expect("the original operation's configured metadata");
        let expected_request = protocol::request(grant, operation)
            .unwrap_or_else(|_| panic!("the configured original request encodes"));
        let expected_proof = configured
            .protect(Purpose::Request, &expected_request)
            .unwrap_or_else(|_| panic!("the exact original request proof is configured"));
        let encoded = encoded
            .expect("actual encoding returned")
            .unwrap_or_else(|_| panic!("the actual request encoding succeeded"))
            .expect("these two original Actions select actual Gets");
        let protected = protected
            .expect("actual protection returned")
            .unwrap_or_else(|_| panic!("the actual full pair matched"));
        assert_eq!(original.from, MailAddr(configured.caller().actor));
        assert_eq!(encoded.as_ref(), expected_request.as_ref());
        assert_eq!(protected.as_ref(), expected_proof.as_ref());
        assert!(
            refusal.is_none() && permission.is_none() && capacity.is_none() && callback.is_none()
        );
        assert!(matches!(query, Attempt::Returned(Ok(()))) && eof.is_some());
        assert!(
            matches!(protection_panics, (None, None, None))
                && matches!(operation_panics, (None, None, None))
        );
        assert_eq!(replies.len(), 1);
        for response in replies {
            let payload = response.payload().flatten().copied().collect::<Vec<_>>();
            let proof = response
                .proof()
                .expect("actual native proof attachment")
                .flatten()
                .copied()
                .collect::<Vec<_>>();
            let (cause, wire, shape, verified, decoded, permission, panics) = response.into_parts();
            let wire = wire.expect("the actual processed protected pair remains owned");
            let receipt = verified
                .expect("actual response verification returned")
                .unwrap_or_else(|_| panic!("the exact finite response pair verifies"));
            let independently_verified = configured
                .verify(Purpose::Reply, &payload, &proof)
                .unwrap_or_else(|_| {
                    panic!("the borrowed actual native bytes match the configured pair")
                });
            assert_eq!(wire.0.as_ref(), payload.as_slice());
            assert_eq!(wire.1.as_ref(), proof.as_slice());
            assert_eq!(receipt.operation(), operation);
            assert_eq!(receipt.metadata(), grant);
            assert_eq!(independently_verified.metadata(), receipt.metadata());
            assert!(cause.is_none() && permission.is_none() && matches!(shape, Some(Ok(()))));
            assert!(matches!(
                decoded,
                Some(Ok(Either::Right(Attempt::Returned(Ok(())))))
            ));
            assert!(matches!(panics, (None, None, None)));
        }
    }
    assert_eq!(pressure_rows, 2);
    operations.sort_unstable();
    assert_eq!(operations, [Operation::Increment, Operation::Read]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::too_many_lines,
    reason = "the complete separate-process pressure trace retains both actual bindings, finite controls and child reaps before its oracles"
)]
async fn queued_requests_resume_after_held_reply_and_borrowed_wait() {
    let directory = Builder::new()
        .prefix("counter-")
        .permissions(Permissions::from_mode(0o700))
        .tempdir()
        .expect("this trace owns a private bounded assignment directory");
    let socket = directory.path().join("p.sock");
    let certificates =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/transport-custody/certificates");
    let trace = tokio::time::timeout(Duration::from_secs(40), async {
        let listener = UnixListener::bind(&socket)?;
        let port = {
            let reservation = TcpListener::bind(("localhost", 0))?;
            reservation.local_addr()?.port()
        };
        let address = format!("localhost:{port}");
        let mut children = Vec::new();
        for (leaf, role) in [
            ("pressure::held_receiver", Role::Serve),
            ("pressure::waiting_caller", Role::Call),
        ] {
            let name = match role {
                Role::Serve => "pressure-receiver",
                Role::Call => "pressure-caller",
            };
            let output = directory.path().join(format!("{name}.stdout"));
            let diagnostics = directory.path().join(format!("{name}.stderr"));
            let child = Command::new(env::current_exe()?)
                .args(["--ignored", "--exact", leaf])
                .env("BOMBAY_COUNTER_PRESSURE_ADDRESS", &address)
                .env("BOMBAY_COUNTER_PRESSURE_CERTIFICATES", &certificates)
                .env("BOMBAY_COUNTER_PRESSURE_ASSIGNMENT", &socket)
                .stdin(Stdio::null())
                .stdout(File::create(&output)?)
                .stderr(File::create(&diagnostics)?)
                .spawn()?;
            let program = Program {
                child,
                output,
                diagnostics,
            };
            println!(
                "pressure parent: waiting for {name} binding (child {})",
                program.child.id()
            );
            let actual = binding(&listener).await?;
            println!("pressure parent: {name} binding returned");
            children.push((program, actual));
        }
        let [
            (mut receiver, (receiver_binding, mut receiver_control, mut receiver_input)),
            (mut caller, (caller_binding, mut caller_control, mut caller_input)),
        ]: [_; 2] = children
            .try_into()
            .unwrap_or_else(|_| panic!("exactly two actual child owners were constructed"));
        let receiver_pid = receiver.child.id();
        let caller_pid = caller.child.id();
        let configuration = provision(&caller_binding, &receiver_binding, ReplyProof::Matching)?;
        receiver_input.write_all(&configuration).await?;
        receiver_input.flush().await?;
        caller_input.write_all(&configuration).await?;
        caller_input.flush().await?;
        println!("pressure parent: configuration writes complete; waiting for held receiver notice");
        let held = read_control(&mut receiver_control).await;
        println!("pressure parent: held receiver notice returned: {held:?}");
        let forwarded = match &held {
            Ok(held) => write_control(&mut caller_input, held).await,
            Err(_) => write_control(&mut caller_input, &Control::Unavailable).await,
        };
        println!("pressure parent: caller notice write returned: {forwarded:?}");
        println!("pressure parent: waiting for caller borrowed-wait notice");
        let borrowed = read_control(&mut caller_control).await;
        println!("pressure parent: caller borrowed-wait notice returned: {borrowed:?}");
        // Parent release never depends on a law assertion or predicted delay.
        let released = write_control(&mut receiver_input, &Control::Release).await;
        println!("pressure parent: receiver release write returned: {released:?}");
        let caller_control_closed = caller_input.shutdown().await;
        println!(
            "pressure parent: caller control close returned: {caller_control_closed:?}; waiting for exit"
        );
        let caller_output = caller.finish().await?;
        println!("pressure parent: caller exit acquired: {:?}", caller_output.status);
        let shutdown = write_control(&mut receiver_input, &Control::Shutdown).await;
        println!("pressure parent: receiver shutdown write returned: {shutdown:?}");
        let receiver_control_closed = receiver_input.shutdown().await;
        println!(
            "pressure parent: receiver control close returned: {receiver_control_closed:?}; waiting for exit"
        );
        let receiver_output = receiver.finish().await?;
        println!(
            "pressure parent: receiver exit acquired: {:?}",
            receiver_output.status
        );
        Ok::<_, io::Error>((
            receiver_pid,
            caller_pid,
            receiver_binding,
            caller_binding,
            held,
            forwarded,
            borrowed,
            released,
            shutdown,
            caller_control_closed,
            receiver_control_closed,
            receiver_output,
            caller_output,
        ))
    })
    .await;
    // Timeout/error cancellation also invokes the existing kill-AND-reap guards.
    match &trace {
        Ok(Ok(_)) => {}
        Ok(Err(_)) | Err(_) => {
            for program in ["pressure-receiver", "pressure-caller"] {
                for stream in ["stdout", "stderr"] {
                    let path = directory.path().join(format!("{program}.{stream}"));
                    match bounded_output(&path) {
                        Ok(bytes) => println!(
                            "pressure parent: {program} {stream}: {}",
                            String::from_utf8_lossy(&bytes)
                        ),
                        Err(reason) => {
                            println!("pressure parent: {program} {stream} read refused: {reason}");
                        }
                    }
                }
            }
        }
    }
    let removed = directory.close();
    let (
        receiver_pid,
        caller_pid,
        receiver_binding,
        caller_binding,
        held,
        forwarded,
        borrowed,
        released,
        shutdown,
        caller_control_closed,
        receiver_control_closed,
        receiver_output,
        caller_output,
    ) = trace
        .expect("the complete process/control/native trace remains finite")
        .expect("both actual native programs finish");
    removed.expect("both children have been reaped before private path removal");
    let receiver_stdout =
        String::from_utf8(receiver_output.stdout).expect("bounded child output is UTF-8");
    let caller_stdout =
        String::from_utf8(caller_output.stdout).expect("bounded child output is UTF-8");
    let parent_pid = process::id();
    assert_ne!(receiver_pid, caller_pid);
    assert_ne!(receiver_pid, parent_pid);
    assert_ne!(caller_pid, parent_pid);
    assert_eq!(receiver_binding.role, Role::Serve);
    assert_eq!(caller_binding.role, Role::Call);
    assert!(!receiver_binding.runtime.is_empty() && !caller_binding.runtime.is_empty());
    assert_ne!(receiver_binding.runtime, caller_binding.runtime);
    assert!(matches!(held, Ok(Control::Held { value: Some(1), .. })));
    assert!(forwarded.is_ok() && released.is_ok() && shutdown.is_ok());
    assert!(matches!(borrowed, Ok(Control::BorrowEnded)));
    assert!(caller_control_closed.is_ok() && receiver_control_closed.is_ok());
    assert!(
        receiver_output.status.success(),
        "receiver stdout: {receiver_stdout}\nreceiver stderr: {:?}",
        receiver_output.stderr
    );
    assert!(
        caller_output.status.success(),
        "caller stdout: {caller_stdout}\ncaller stderr: {:?}",
        caller_output.stderr
    );
    let receiver_name = receiver_stdout
        .matches("test pressure::held_receiver ... ok")
        .count();
    let caller_name = caller_stdout
        .matches("test pressure::waiting_caller ... ok")
        .count();
    assert_eq!(receiver_name, 1);
    assert_eq!(caller_name, 1);
    assert!(receiver_stdout.contains("test result: ok. 1 passed; 0 failed; 0 ignored;"));
    assert!(caller_stdout.contains("test result: ok. 1 passed; 0 failed; 0 ignored;"));
}

#[test]
#[ignore = "executed only by the exact-named actor mailbox pressure parent"]
fn full_counter_recovers_before_the_shipping_caller() {
    RuntimeBuilder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("the supported host has one worker for the indivisible mailbox prefix")
        .block_on(mailbox_receiver());
}

#[expect(
    clippy::too_many_lines,
    reason = "actual mailbox admissions, original retry, remote operations and every native owner remain retained through cleanup"
)]
#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn mailbox_receiver() {
    let address =
        env::var("BOMBAY_COUNTER_PRESSURE_ADDRESS").expect("the parent's native endpoint");
    let certificates = PathBuf::from(
        env::var_os("BOMBAY_COUNTER_PRESSURE_CERTIFICATES").expect("actual TLS credentials"),
    );
    let socket = PathBuf::from(
        env::var_os("BOMBAY_COUNTER_PRESSURE_ASSIGNMENT").expect("the private assignment socket"),
    );
    let identity = RefCell::new(None::<Deployment>);
    let (handoff, control) = oneshot::channel();
    let handoff = RefCell::new(Some(handoff));
    let node = App::new()
        .mailbox_capacity(MailboxCapacity::new(2).expect("two actual actor slots"))
        .actor(Counter::new().stop_on_shutdown())
        .open_node(network::configuration(address, &certificates, Role::Serve))
        .await
        .unwrap_or_else(|NodeOpenError { cause, .. }| {
            panic!("the ordinary Counter Node opens: {cause:?}")
        });
    let runtime = node.runtime_id();
    let current = |receipt: &Receipt, runtime: &str, target: MailAddr| {
        let identity = identity.borrow();
        let configured = identity
            .as_ref()
            .ok_or(Refusal::NotConfigured)?
            .metadata(receipt.operation())
            .map_err(|cause| Refusal::Deployment { cause })?;
        if receipt.metadata() == configured
            && configured.runtime_generation.as_ref() == runtime
            && configured.actor_generation == target.0
        {
            Ok(())
        } else {
            Err(Refusal::Scope)
        }
    };
    let maximum = NonZeroUsize::new(3).unwrap();
    let export = Export::new(
        CallbackExportInputs {
            key: protocol::KEY.to_owned(),
            limits: ExportLimits {
                refusals: RefusalRetention::Retain,
                queued_queries: maximum,
                retained_queries: maximum,
                retained_requests: maximum,
                diagnostics: maximum,
            },
            json_limits: limits(),
            decode: |bytes: &[u8]| serde_json::from_slice::<protocol::Request>(bytes),
            verify: async |bytes: &[u8], proof: &[u8]| {
                identity
                    .borrow()
                    .as_ref()
                    .ok_or(Refusal::NotConfigured)?
                    .verify(Purpose::Request, bytes, proof)
                    .map_err(|cause| Refusal::Deployment { cause })
            },
            protect: async |bytes: &[u8], receipt: &Receipt| {
                let response: protocol::Response =
                    serde_json::from_slice(bytes).map_err(|cause| Refusal::Json { cause })?;
                if response.bombay != *receipt.metadata()
                    || response.kind != Purpose::Reply
                    || response.operation != receipt.operation()
                {
                    return Err(Refusal::Scope);
                }
                identity
                    .borrow()
                    .as_ref()
                    .ok_or(Refusal::NotConfigured)?
                    .protect(Purpose::Reply, bytes)
                    .map_err(|cause| Refusal::Deployment { cause })
            },
            same_request: |left: &Receipt, right: &Receipt| {
                left.operation() == right.operation() && left.metadata() == right.metadata()
            },
            current_request: &current,
            current_reply: &current,
        },
        (
            reply(protocol::increment, protocol::processed),
            (
                reply(protocol::read, protocol::value),
                stop(protocol::stop, protocol::stopped),
            ),
        ),
    );
    let mut node =
        node.exports::<StopOnShutdown<Counter>, _, _, _, _>(export, async |application| {
            let target = application.root().established_recipient();
            let actor = application
                .actor_address(&target)
                .expect("the actual Counter is certified");
            let actual = Binding {
                role: Role::Serve,
                runtime,
                actor: actor.0,
            };
            let stream = UnixStream::connect(&socket)
                .await
                .expect("the parent accepts the actual binding");
            let (input, mut output) = stream.into_split();
            let mut input = BufReader::new(input);
            let configured =
                deployment::configure(&actual, &mut input, &mut output, &limits()).await?;
            *identity.borrow_mut() = Some(configured);
            let published = handoff
                .borrow_mut()
                .take()
                .expect("one owning control handoff")
                .send((input, output));
            published.unwrap_or_else(|_| panic!("the actual Work retains its control stream"));
            Ok::<_, deployment::Refusal>(target)
        });
    let run = node
        .run_with(async |application: &RunningApp<_, _>| {
            let (input, mut output) = control
                .await
                .expect("the original binding reader remains owned");
            let (target, reader) = reader(application);
            // Work runs on block_on's thread; the actual actor shares the single
            // worker with this joined prefix. No await or blocking call occurs
            // in that worker poll, so the actor cannot drain between these sends.
            // The ordinary caller still has no assignment or remote request.
            let prefix = target.clone();
            let (mut reader, first, second, overflow) = tokio::spawn(async move {
                let first = reader.try_send(&prefix, CounterMessage::Increment);
                let second = reader.try_send(&prefix, CounterMessage::Increment);
                let overflow = reader.try_send(&prefix, CounterMessage::Increment);
                (reader, first, second, overflow)
            })
            .await
            .expect("the finite native mailbox prefix is actually joined");
            let first_read = reader
                .send(&target, CounterMessage::Read(reader.recipient()))
                .await;
            let before = reader.receive().await;
            let retry: Either<_, Result<(), SendError<CounterMessage>>> = match overflow {
                Err(TrySendError::Full(original @ CounterMessage::Increment)) => {
                    Either::Right(reader.send(&target, original).await)
                }
                original => Either::Left(original),
            };
            let second_read = reader
                .send(&target, CounterMessage::Read(reader.recipient()))
                .await;
            let after = reader.receive().await;
            let returned = match &retry {
                Either::Right(_) => Some(Operation::Increment),
                Either::Left(_) => None,
            };
            let notice = Control::MailboxReady {
                before: before
                    .as_ref()
                    .map(|original| (original.from.0, original.message)),
                after: after
                    .as_ref()
                    .map(|original| (original.from.0, original.message)),
                returned,
            };
            let notified = write_control(&mut output, &notice).await;
            // The separate shipping caller now owns Increment/Read/Stop; Work never
            // shuts the Counter down merely to manufacture a successful process exit.
            application.stopped().await;
            reader.close_admission();
            let mut tail = Vec::new();
            let eof = loop {
                match reader.receive().await {
                    Some(original) => tail.push(original),
                    original @ None => break original,
                }
            };
            let control_closed = output.shutdown().await;
            (
                first,
                second,
                first_read,
                before,
                retry,
                second_read,
                after,
                notice,
                notified,
                tail,
                eof,
                reader,
                input,
                control_closed,
            )
        })
        .await
        .unwrap_or_else(|_| panic!("the actual Counter Work executes"));
    let NodeParts {
        exports: export,
        binding: bound,
        close: closed,
        execution_poll_panic: poll,
        execution_disposal_panics: disposal,
        withdrawal_poll_panic: withdrawal_poll,
        withdrawal_disposal_panic: withdrawal_disposal,
    } = node
        .into_parts()
        .unwrap_or_else(|_| panic!("all Node owners return after joined retirement"));
    let NodeRun {
        work:
            NodeWork::Completed((
                first,
                second,
                first_read,
                before,
                retry,
                second_read,
                after,
                notice,
                notified,
                tail,
                eof,
                _reader,
                _input,
                control_closed,
            )),
        shutdown,
    } = run
    else {
        panic!("the actual remote Stop and complete Work return");
    };
    let shutdown = shutdown.expect("the Node joins the actual Counter shutdown");
    let [root] = shutdown.actors() else {
        panic!("the Counter is the application's only actor");
    };
    let actor = root.address();
    let (inputs, declarations, declared, withdrawn, diagnostics, rows) = export.into_parts();
    drop((inputs, declarations));
    let rows = rows
        .into_iter()
        .map(|row| {
            row.try_into_parts().unwrap_or_else(|_| {
                panic!("every original request returns from its native producer")
            })
        })
        .collect::<Vec<_>>();
    // Acquisition of all lifecycle and native originals precedes this complete
    // pressure oracle. The omitted capacity cut genuinely yields before=3.
    let returned = match &retry {
        Either::Right(_) => Some(Operation::Increment),
        Either::Left(_) => None,
    };
    assert_eq!(
        (before.as_ref(), after.as_ref(), returned),
        (
            Some(&User::new(actor, 2)),
            Some(&User::new(actor, 3)),
            Some(Operation::Increment)
        )
    );
    assert!(first.is_ok() && second.is_ok() && first_read.is_ok() && second_read.is_ok());
    assert!(matches!(retry, Either::Right(Ok(()))));
    assert!(notified.is_ok() && control_closed.is_ok() && tail.is_empty() && eof.is_none());
    assert!(matches!(
        notice,
        Control::MailboxReady {
            before: Some((_, 2)),
            after: Some((_, 3)),
            returned: Some(Operation::Increment)
        }
    ));
    closed.expect("the real receiving Session closes");
    assert!(
        poll.is_none()
            && disposal.is_empty()
            && withdrawal_poll.is_none()
            && withdrawal_disposal.is_none()
    );
    assert!(
        matches!(bound, Some(Ok(_)))
            && matches!(declared, Some(Ok(())))
            && matches!(withdrawn, Some(Ok(())))
    );
    assert_eq!(diagnostics.len(), 0);
    let report = root.retirement();
    custody::completed_actor(&shutdown, actor);
    assert_eq!(rows.len(), 3);
    let configured = identity.borrow();
    let configured = configured
        .as_ref()
        .expect("the exact finite deployment remains");
    let mut operations = Vec::new();
    for RequestParts {
        key,
        received: raw,
        verified,
        decoded,
        native,
        encoding,
        protection,
        publications,
        refusals,
        panics,
    } in rows
    {
        let verified = verified
            .expect("actual verification returns")
            .unwrap_or_else(|_| panic!("the configured pair authenticates"));
        let operation = verified.operation();
        operations.push(operation);
        let grant = configured
            .metadata(operation)
            .expect("the original operation grant remains");
        let expected_request = protocol::request(grant, operation)
            .unwrap_or_else(|_| panic!("the actual request encodes"));
        let expected_proof = configured
            .protect(Purpose::Request, &expected_request)
            .unwrap_or_else(|_| panic!("the original request proof remains"));
        assert_eq!(
            raw,
            ReceivedPair {
                protected: expected_request,
                proof: expected_proof
            }
        );
        assert_eq!(verified.metadata(), grant);
        assert!(key.is_some() && decoded.is_none());
        assert!(
            matches!(
                refusals,
                ExportRefusals {
                    request: None,
                    reply: None,
                    export: None
                }
            ) && matches!(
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
        let encoding = encoding
            .expect("actual encoding returns")
            .unwrap_or_else(|_| panic!("the native result encodes"));
        let protection = protection
            .expect("actual proof returns")
            .unwrap_or_else(|_| panic!("the native result is protected"));
        let expected_value = match operation {
            Operation::Increment => protocol::Value::Processed(101),
            Operation::Read => protocol::Value::Read(4),
            Operation::Stop => protocol::Value::Stopped,
        };
        let expected_reply = protocol::response(grant, operation, expected_value)
            .unwrap_or_else(|_| panic!("the exact native response encodes"));
        assert_eq!(encoding, expected_reply);
        let expected_proof = configured
            .protect(Purpose::Reply, &encoding)
            .unwrap_or_else(|_| panic!("the whole actual reply is registered"));
        assert_eq!(protection.as_ref(), expected_proof.as_ref());
        assert!(matches!(publications.as_slice(), [Ok(())]));
        match (operation, native.expect("the actual native lane remains")) {
            (
                Operation::Increment,
                Either::Left(ReplyOriginal {
                    construction: constructor,
                    client,
                    admission,
                    received,
                    tail,
                }),
            ) => {
                assert!(
                    constructor.is_none()
                        && matches!(client, Attempt::Returned(Ok(_)))
                        && matches!(admission, Attempt::Returned(Ok(())))
                );
                let received = received
                    .expect("native receive completed")
                    .expect("the actual processing User remains");
                assert_eq!(
                    (received.from, received.message.request_sequence),
                    (actor, 101)
                );
                assert!(matches!(tail.as_slice(), [None]));
            }
            (
                Operation::Read,
                Either::Right(Either::Left(ReplyOriginal {
                    construction: constructor,
                    client,
                    admission,
                    received,
                    tail,
                })),
            ) => {
                assert!(
                    constructor.is_none()
                        && matches!(client, Attempt::Returned(Ok(_)))
                        && matches!(admission, Attempt::Returned(Ok(())))
                );
                assert_eq!(received, Some(Some(User::new(actor, 4))));
                assert!(matches!(tail.as_slice(), [None]));
            }
            (
                Operation::Stop,
                Either::Right(Either::Right(StopOriginal {
                    admission,
                    retirement: stopped,
                })),
            ) => {
                assert!(matches!(admission, Attempt::Returned(Ok(()))));
                assert_eq!(stopped, Some(report));
            }
            _ => panic!("the actual native leaf must match the authenticated operation"),
        }
    }
    operations.sort_unstable();
    assert_eq!(
        operations,
        [Operation::Increment, Operation::Read, Operation::Stop]
    );
}

fn mailbox_configuration(caller: &Binding, receiver: &Binding) -> io::Result<Vec<u8>> {
    let original = provision(caller, receiver, ReplyProof::Matching)?;
    let mut configured: serde_json::Value =
        serde_json::from_slice(&original).map_err(io::Error::other)?;
    let records = configured["records"]
        .as_array_mut()
        .ok_or_else(|| io::Error::other("the actual pair catalog remains an array"))?;
    let mut changed = 0;
    for record in records {
        let bytes: Vec<u8> =
            serde_json::from_value(record["protected"].clone()).map_err(io::Error::other)?;
        let claims: serde_json::Value = serde_json::from_slice(&bytes).map_err(io::Error::other)?;
        let operation: Operation =
            serde_json::from_value(claims["operation"].clone()).map_err(io::Error::other)?;
        let purpose: Purpose =
            serde_json::from_value(claims["kind"].clone()).map_err(io::Error::other)?;
        if (operation, purpose) == (Operation::Read, Purpose::Reply) {
            let response: protocol::Response =
                serde_json::from_slice(&bytes).map_err(io::Error::other)?;
            let response =
                protocol::response(&response.bombay, Operation::Read, protocol::Value::Read(4))
                    .map_err(io::Error::other)?;
            record["protected"] = serde_json::to_value(response).map_err(io::Error::other)?;
            changed += 1;
        }
    }
    if changed != 1 {
        return Err(io::Error::other(
            "exactly one real Read response is configured",
        ));
    }
    let mut configured = serde_json::to_vec(&configured).map_err(io::Error::other)?;
    configured.push(b'\n');
    Ok(configured)
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "two actual process reaps and pressure originals precede the first complete domain oracle"
)]
fn actor_mailbox_pressure_recovers_across_real_counter_programs() {
    RuntimeBuilder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("the parent owns its ordinary native runtime")
        .block_on(async {
            let directory = Builder::new()
                .prefix("counter-mailbox-")
                .permissions(Permissions::from_mode(0o700))
                .tempdir()
                .expect("the parent owns a private directory");
            eprintln!("counter mailbox trace: {}", directory.path().display());
            let socket = directory.path().join("mailbox.sock");
            let certificates = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../tests/transport-custody/certificates");
            let trace = tokio::time::timeout(Duration::from_secs(40), async {
                let listener = UnixListener::bind(&socket)?;
                let port = {
                    let reservation = TcpListener::bind(("localhost", 0))?;
                    reservation.local_addr()?.port()
                };
                let address = format!("localhost:{port}");
                let output = directory.path().join("mailbox.stdout");
                let diagnostics = directory.path().join("mailbox.stderr");
                let child = Command::new(env::current_exe()?)
                    .args([
                        "--ignored",
                        "--exact",
                        "pressure::full_counter_recovers_before_the_shipping_caller",
                    ])
                    .env("BOMBAY_COUNTER_PRESSURE_ADDRESS", &address)
                    .env("BOMBAY_COUNTER_PRESSURE_CERTIFICATES", &certificates)
                    .env("BOMBAY_COUNTER_PRESSURE_ASSIGNMENT", &socket)
                    .stdin(Stdio::null())
                    .stdout(File::create(&output)?)
                    .stderr(File::create(&diagnostics)?)
                    .spawn()?;
                let mut receiver = Program {
                    child,
                    output,
                    diagnostics,
                };
                let receiver_pid = receiver.child.id();
                eprintln!("counter mailbox receiver binding pending: {receiver_pid}");
                let (receiver_binding, mut receiver_control, mut receiver_input) =
                    binding(&listener).await?;
                eprintln!("counter mailbox receiver binding acquired");
                let mut caller = Program::start(
                    ProgramRole::Call(Duration::from_secs(20)),
                    Mode::Test,
                    &address,
                    &certificates,
                    &socket,
                    directory.path(),
                )?;
                let caller_pid = caller.child.id();
                let (caller_binding, caller_control, mut caller_input) = binding(&listener).await?;
                eprintln!("counter mailbox caller binding acquired");
                let configuration = mailbox_configuration(&caller_binding, &receiver_binding)?;
                receiver_input.write_all(&configuration).await?;
                receiver_input.flush().await?;
                // The caller remains unconfigured until actual Full and both
                // native FIFO Reads are acquired by the receiver Work.
                eprintln!("counter mailbox pressure pending");
                let pressure = read_control(&mut receiver_control).await;
                caller_input.write_all(&configuration).await?;
                caller_input.shutdown().await?;
                receiver_input.shutdown().await?;
                eprintln!("counter mailbox shipping caller released");
                let caller_output = caller.finish().await?;
                eprintln!("counter mailbox shipping caller reaped");
                let receiver_kill = if caller_output.status.success() {
                    None
                } else {
                    Some(receiver.child.kill())
                };
                let receiver_output = receiver.finish().await?;
                Ok::<_, io::Error>((
                    receiver_pid,
                    caller_pid,
                    receiver_binding,
                    caller_binding,
                    pressure,
                    receiver_output,
                    caller_output,
                    receiver_kill,
                    caller_control,
                ))
            })
            .await;
            let removed = match &trace {
                Ok(Ok((_, _, _, _, _, receiver, caller, _, _)))
                    if receiver.status.success() && caller.status.success() =>
                {
                    Either::Left(directory.close())
                }
                _ => {
                    let retained = directory.keep();
                    eprintln!(
                        "counter mailbox failed trace retained: {}",
                        retained.display()
                    );
                    for name in [
                        "mailbox.stdout",
                        "mailbox.stderr",
                        "call.stdout",
                        "call.stderr",
                    ] {
                        let path = retained.join(name);
                        if path.is_file() {
                            match bounded_output(&path) {
                                Ok(bytes) => eprintln!(
                                    "counter mailbox {name}: {}",
                                    String::from_utf8_lossy(&bytes)
                                ),
                                Err(cause) => {
                                    eprintln!("counter mailbox {name} unavailable: {cause}");
                                }
                            }
                        }
                    }
                    Either::Right(retained)
                }
            };
            let (
                receiver_pid,
                caller_pid,
                receiver_binding,
                caller_binding,
                pressure,
                receiver_output,
                caller_output,
                receiver_kill,
                _caller_control,
            ) = trace
                .expect("the complete process trace is finite")
                .expect("both programs are actually reaped");
            if let Either::Left(removed) = removed {
                removed.expect("both process owners are reaped before private directory removal");
            }
            // First complete parent law oracle; inverse observations reach this
            // AFTER both actual reaps, not a premature child-success assertion.
            assert_eq!(
                (pressure.as_ref().ok(), caller_output.stdout.as_slice()),
                (
                    Some(&Control::MailboxReady {
                        before: Some((receiver_binding.actor, 2)),
                        after: Some((receiver_binding.actor, 3)),
                        returned: Some(Operation::Increment)
                    }),
                    b"counter value: 4\ncounter stopped\n".as_slice()
                )
            );
            assert_ne!(receiver_pid, caller_pid);
            assert_ne!(receiver_pid, process::id());
            assert_ne!(caller_pid, process::id());
            assert_ne!(receiver_binding.runtime, caller_binding.runtime);
            assert_eq!(receiver_binding.role, Role::Serve);
            assert_eq!(caller_binding.role, Role::Call);
            assert!(receiver_kill.is_none());
            assert!(
                receiver_output.status.success(),
                "receiver stdout: {}\nreceiver stderr: {}",
                String::from_utf8_lossy(&receiver_output.stdout),
                String::from_utf8_lossy(&receiver_output.stderr)
            );
            assert!(
                caller_output.status.success(),
                "caller stderr: {}",
                String::from_utf8_lossy(&caller_output.stderr)
            );
            assert_eq!(caller_output.stderr.as_slice(), b"");
            let receiver_stdout =
                String::from_utf8(receiver_output.stdout).expect("the libtest output is UTF8");
            assert_eq!(
                receiver_stdout
                    .matches(
                        "test pressure::full_counter_recovers_before_the_shipping_caller ... ok"
                    )
                    .count(),
                1
            );
            assert!(receiver_stdout.contains("test result: ok. 1 passed; 0 failed; 0 ignored;"));
        });
}
