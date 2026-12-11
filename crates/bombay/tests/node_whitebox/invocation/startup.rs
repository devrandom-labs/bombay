//! Binding completes before the original caller-local Work is invoked.
use super::super::counter::CounterValue;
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

use crate::MailAddr;
use crate::behavior::{Behavior, EstablishedRecipient, Never, User};
use crate::remote::{
    CallbackExportInputs, Export, ExportLimits, NodeParts, RefusalRetention, reply,
};
use crate::remote::{NodeRun, NodeWork};
use behavior_actors::StopOnShutdown;
use core::future::{Future, poll_fn, ready};
use core::pin::{Pin, pin};
use core::task::{Context, Poll};
use std::cell::{Cell, RefCell};
use std::num::NonZeroUsize;
use std::panic::panic_any;
use std::ptr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;

type CounterHandle = NodeHandle<StopOnShutdown<Counter>>;

struct BindingDisposal<Binding> {
    binding: Pin<Box<Binding>>,
    cause: Option<Arc<Vec<u8>>>,
    polls: Rc<Cell<usize>>,
    disposals: Rc<Cell<usize>>,
}

impl<Binding: Future> Future for BindingDisposal<Binding> {
    type Output = Binding::Output;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let binding = self.get_mut();
        binding.polls.set(binding.polls.get() + 1);
        binding.binding.as_mut().poll(context)
    }
}

impl<Binding> Drop for BindingDisposal<Binding> {
    fn drop(&mut self) {
        self.disposals.set(self.disposals.get() + 1);
        if let Some(cause) = self.cause.take() {
            panic_any(cause);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_binding_refusal_preserves_its_original_after_disposal() {
    public_binding_refusal(None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_binding_refusal_preserves_its_original_after_disposal_panic() {
    public_binding_refusal(Some(Arc::new(vec![229, 233]))).await;
}

#[expect(
    clippy::too_many_lines,
    reason = "one actual cold Node retains the original binder result, unused Work, panic and every joined cleanup before extraction"
)]
async fn public_binding_refusal(disposal: Option<Arc<Vec<u8>>>) {
    timeout(Duration::from_secs(10), async {
        let expected_panic = disposal.as_ref().map(Arc::clone);
        let original_refusal = Box::<[u8]>::from([223, 227]);
        let refusal_allocation = original_refusal.as_ptr();
        let verified = Cell::new(0);
        let protected = Cell::new(0);
        let constructions = Cell::new(0);
        let registered: [ProtectedMessage; 0] = [];
        let binding = protocol::Binding {
            deployment: "binding-disposal", caller: "caller", controller: "owner",
            actor: "counter", host: "receiver", protocol: "counter",
            target_assignment: "counter", logical_session: 257,
        };
        let verify = async |bytes: &[u8], proof: &[u8]| {
            verified.set(verified.get() + 1);
            recorded::verify::<CounterOperation>(
                &ProtectedMessage { protected: bytes.into(), proof: proof.into() },
                &registered, binding,
            ).await
        };
        let protect = async |_: &[u8], _: &recorded::Receipt<CounterOperation>| {
            protected.set(protected.get() + 1);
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
                key: "bombay/binding-disposal/read".to_owned(),
                limits: ExportLimits { refusals: RefusalRetention::Retain,
    queued_queries: maximum, retained_queries: maximum,
                    retained_requests: maximum, diagnostics: maximum },
                json_limits: limits(),
                decode: |bytes: &[u8]| serde_json::from_slice::<ReadRequest<CounterOperation>>(bytes)
                    .map(|request| request.operation),
                verify: &verify,
                protect: &protect,
                same_request: |left: &recorded::Receipt<CounterOperation>, right: &recorded::Receipt<CounterOperation>| {
                    recorded::identity(left) == recorded::identity(right)
                },
                current_request: &current,
                current_reply: &current,
            },
            reply(
                |CounterOperation::Read| Ok::<_, CounterOperation>(|reply_to: EstablishedRecipient<CounterValue>| {
                    constructions.set(constructions.get() + 1);
                    CounterMessage::Read(reply_to)
                }),
                |receipt: &recorded::Receipt<CounterOperation>, original: &User<MailAddr, u64>| {
                    let scope = recorded::projection(receipt);
                    serde_json::to_vec(&ReadReplyRef {
                        bombay: &scope.bombay, kind: Purpose::ReadReply,
                        operation: &scope.operation, value: &original.message,
                    }).map(Vec::into_boxed_slice)
                },
            ),
        );
        let withdraw = export.take_withdrawal()
            .expect("the cold export retains its exact withdrawal authority");
        let mut withdrawal = pin!(withdraw());
        let before_startup = poll_fn(|context| {
            Poll::Ready(withdrawal.as_mut().poll(context))
        }).await;
        assert!(before_startup.is_pending(), "pre-start intent has no native withdrawal result");
        let calls = Rc::new(Cell::new(0));
        let invoked = Rc::clone(&calls);
        let output = Box::new(239_u64);
        let output_allocation = ptr::from_ref(output.as_ref());
        let work = Box::new(move |running: &RunningApp<_, _>| { let application = whitebox::handle::<StopOnShutdown<Counter>, _, _, _>(running);
            invoked.set(invoked.get() + 1);
            async move {
                let shutdown = application.shutdown();
                let retired = application.retirement().await;
                (output, shutdown, retired)
            }
        });
        let work_allocation = ptr::from_ref(work.as_ref()).cast::<()>();
        let polls = Rc::new(Cell::new(0));
        let disposals = Rc::new(Cell::new(0));
        let polled = Rc::clone(&polls);
        let disposed = Rc::clone(&disposals);
        let application = &RefCell::new(None);
        let acquired = application;
        let refusal = &original_refusal;
        let node = App::new().actor(Counter::new().stop_on_shutdown())
            .open_node(configuration("tls/localhost:0", &EndpointRole::Receiver)).await
            .unwrap_or_else(|_| panic!("the actual cold Counter Node opens"));
        let connection = node.session.raw_session().clone();
        let initially_closed = connection.is_closed();
        let mut node = node.exports::<StopOnShutdown<Counter>, _, _, _, _>(export, move |application: &CounterHandle| {
            *acquired.borrow_mut() = Some(application.clone());
            BindingDisposal {
                binding: Box::pin(ready(Err::<EstablishedRecipient<<Counter as Behavior>::Protocol>, _>(refusal))),
                cause: disposal, polls: polled, disposals: disposed,
            }
        });
        let outcome = node.run_with(work).await
            .unwrap_or_else(|_| panic!("the actual cold declaration accepts execution"));
        let settled = poll_fn(|context| {
            Poll::Ready(withdrawal.as_mut().poll(context))
        }).await;
        let NodeRun { work, shutdown: shutdown_report } = outcome;
        let shutdown_report =
        shutdown_report.expect("the application joins every registered actor");
        let native = whitebox::root(&shutdown_report);
        let root_report = Some(native.retirement());
        let notifications = native.notifications();
        let application = application.borrow_mut().take()
            .expect("the actual binder acquired its root handle");
        let retired = application.retirement().await;
        let origin = native;
        let closed = node.closed.as_ref().expect("Node acquires native close before returning");
        assert!(!initially_closed && connection.is_closed() && closed.is_ok());
        assert!(matches!(settled, Poll::Ready(None)), "settled binding refusal acquired no native declaration");
        assert_eq!(root_report, Some(retired));
        assert_eq!(origin.address(), application.root().address());
        assert!(notifications.termination.is_ok() && notifications.retirement.is_ok());
        assert_eq!(polls.get(), 1);
        assert_eq!(disposals.get(), 1);
        assert_eq!(calls.get(), 0);
        assert_eq!((verified.get(), protected.get(), constructions.get()), (0, 0, 0));
        assert!(node.unwinds.disposals.is_empty());
        match (&expected_panic, &node.unwinds.poll) {
            (Some(expected), Some(original)) => {
                let original = original.downcast_ref::<Arc<Vec<u8>>>()
                    .expect("the actual original binder disposal panic remains typed");
                assert!(Arc::ptr_eq(original, expected));
                assert_eq!(original.as_slice(), [229, 233]);
            }
            (None, None) => {}
            _ => panic!("the actual binder disposal determines the original poll panic"),
        }
        let NodeWork::NotInvoked(work) = work else {
            panic!("binding refusal returns the original unused Work after actual cleanup");
        };
        assert_eq!(ptr::from_ref(work.as_ref()).cast::<()>(), work_allocation);
        let fresh = App::new().actor(Counter::new().stop_on_shutdown()).start().await
            .unwrap_or_else(|_| panic!("a fresh application starts for the recovered Work"));
        let work = *work;
        let recovered = work(&fresh).await;
        let fresh = fresh.shutdown_with_report().await
            .unwrap_or_else(|_| panic!("the fresh application joins its Counter"));
        assert_eq!(calls.get(), 1);
        assert_eq!(ptr::from_ref(recovered.0.as_ref()), output_allocation);
        assert_eq!(*recovered.0, 239);
        assert_eq!(recovered.2, whitebox::root(&fresh).retirement());
        let NodeParts {
            exports: export,
            binding: bound,
            close: closed,
            execution_poll_panic: polling,
            execution_disposal_panics: disposal,
            withdrawal_poll_panic: withdrawal_polling,
            withdrawal_disposal_panic: withdrawal_disposal,
        } = match node.into_parts() {
            Ok(originals) => originals,
            Err(node) => {
                let closed = node.closed.as_ref().expect("the refused extraction still owns close");
                assert!(closed.is_ok() && connection.is_closed());
                assert!(node.unwinds.disposals.is_empty());
                assert_eq!(node.unwinds.poll.is_some(), expected_panic.is_some());
                panic!("the actual Ready binding refusal must survive producer disposal for public extraction");
            }
        };
        let Err(refusal) = bound.expect("the actual binder returned its original result") else {
            panic!("the actual binder returned the original borrowed refusal");
        };
        assert_eq!(refusal.as_ptr(), refusal_allocation);
        assert!(ptr::eq(refusal, ptr::from_ref(&original_refusal)));
        assert_eq!(refusal.as_ref(), [223, 227]);
        assert!(closed.is_ok() && disposal.is_empty());
        assert!(withdrawal_polling.is_none() && withdrawal_disposal.is_none());
        assert_eq!(polling.is_some(), expected_panic.is_some());
        let (_inputs, _declarations, startup, withdrawal, diagnostics, requests) = export.into_parts();
        assert!(startup.is_none() && withdrawal.is_none());
        assert!(diagnostics.is_empty() && requests.is_empty());
    }).await.expect("failure-only watchdog; actual binding and cleanup supply the oracles");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::too_many_lines,
    reason = "one genuine absent Work trace retains actual successful binding, its producer panic and every independent cleanup before extraction"
)]
async fn public_binding_target_survives_disposal_with_genuine_work_absence() {
    timeout(Duration::from_secs(10), async {
        let verified = Cell::new(0);
        let protected = Cell::new(0);
        let constructions = Cell::new(0);
        let registered: [ProtectedMessage; 0] = [];
        let binding = protocol::Binding {
            deployment: "binding-disposal", caller: "caller", controller: "owner",
            actor: "counter", host: "receiver", protocol: "counter",
            target_assignment: "counter", logical_session: 263,
        };
        let verify = async |bytes: &[u8], proof: &[u8]| {
            verified.set(verified.get() + 1);
            recorded::verify::<CounterOperation>(
                &ProtectedMessage { protected: bytes.into(), proof: proof.into() },
                &registered, binding,
            ).await
        };
        let protect = async |_: &[u8], _: &recorded::Receipt<CounterOperation>| {
            protected.set(protected.get() + 1);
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
                key: "bombay/binding-disposal/absent-read".to_owned(),
                limits: ExportLimits { refusals: RefusalRetention::Retain,
    queued_queries: maximum, retained_queries: maximum,
                    retained_requests: maximum, diagnostics: maximum },
                json_limits: limits(),
                decode: |bytes: &[u8]| serde_json::from_slice::<ReadRequest<CounterOperation>>(bytes)
                    .map(|request| request.operation),
                verify: &verify,
                protect: &protect,
                same_request: |left: &recorded::Receipt<CounterOperation>, right: &recorded::Receipt<CounterOperation>| {
                    recorded::identity(left) == recorded::identity(right)
                },
                current_request: &current,
                current_reply: &current,
            },
            reply(
                |CounterOperation::Read| Ok::<_, CounterOperation>(|reply_to: EstablishedRecipient<CounterValue>| {
                    constructions.set(constructions.get() + 1);
                    CounterMessage::Read(reply_to)
                }),
                |receipt: &recorded::Receipt<CounterOperation>, original: &User<MailAddr, u64>| {
                    let scope = recorded::projection(receipt);
                    serde_json::to_vec(&ReadReplyRef {
                        bombay: &scope.bombay, kind: Purpose::ReadReply,
                        operation: &scope.operation, value: &original.message,
                    }).map(Vec::into_boxed_slice)
                },
            ),
        );
        let cause = Arc::new(vec![241_u8, 251]);
        let expected_cause = Arc::clone(&cause);
        let polls = Rc::new(Cell::new(0));
        let disposals = Rc::new(Cell::new(0));
        let polled = Rc::clone(&polls);
        let disposed = Rc::clone(&disposals);
        let application = &RefCell::new(None);
        let acquired = application;
        let expected_target = &RefCell::new(None);
        let observed_target = expected_target;
        let node = App::new().actor(Counter::new().stop_on_shutdown())
            .open_node(configuration("tls/localhost:0", &EndpointRole::Receiver)).await
            .unwrap_or_else(|_| panic!("the actual absent Work Counter Node opens"));
        let connection = node.session.raw_session().clone();
        let initially_closed = connection.is_closed();
        let mut node = node.exports::<StopOnShutdown<Counter>, _, _, _, _>(export, move |application: &CounterHandle| {
            let target = application.root().established_recipient();
            *observed_target.borrow_mut() = Some(target.clone());
            *acquired.borrow_mut() = Some(application.clone());
            BindingDisposal {
                binding: Box::pin(ready(Ok::<_, Never>(target))),
                cause: Some(cause), polls: polled, disposals: disposed,
            }
        });
        let invoked = Cell::new(0);
        let outcome = node.run_with(async |_: &RunningApp<_, _>| invoked.set(invoked.get() + 1)).await
            .unwrap_or_else(|_| panic!("actual Node issues execution without supplied Work"));
        let NodeRun { work, shutdown: shutdown_report } = outcome;
        let shutdown_report =
        shutdown_report.expect("the application joins every registered actor");
        let native = whitebox::root(&shutdown_report);
        let root_report = Some(native.retirement());
        let notifications = native.notifications();
        let application = application.borrow_mut().take()
            .expect("the actual binder acquired its root handle before Ready");
        let retired = application.retirement().await;
        let origin = native;
        let closed = node.closed.as_ref().expect("actual Node acquired native close");
        let panic = node.unwinds.poll.as_ref()
            .expect("the actual successful binder producer panics during disposal");
        let panic = panic.downcast_ref::<Arc<Vec<u8>>>()
            .expect("the original binder disposal payload retains its type");
        assert!(!initially_closed && connection.is_closed() && closed.is_ok());
        assert_eq!(root_report, Some(retired));
        assert_eq!(origin.address(), application.root().address());
        assert!(notifications.termination.is_ok() && notifications.retirement.is_ok());
        assert!(matches!(&work, NodeWork::NotInvoked(_)));
        assert_eq!(invoked.get(), 0);
        assert_eq!(polls.get(), 1);
        assert_eq!(disposals.get(), 1);
        assert!(Arc::ptr_eq(panic, &expected_cause));
        assert_eq!(panic.as_slice(), [241, 251]);
        assert!(node.unwinds.disposals.is_empty());
        assert_eq!((verified.get(), protected.get(), constructions.get()), (0, 0, 0));
        let NodeParts {
            exports: export,
            binding: bound,
            close: closed,
            execution_poll_panic: polling,
            execution_disposal_panics: disposal,
            withdrawal_poll_panic: withdrawal_polling,
            withdrawal_disposal_panic: withdrawal_disposal,
        } = match node.into_parts() {
            Ok(originals) => originals,
            Err(node) => {
                let closed = node.closed.as_ref().expect("refused extraction still owns native close");
                assert!(closed.is_ok() && connection.is_closed());
                assert!(node.unwinds.poll.is_some() && node.unwinds.disposals.is_empty());
                panic!("the actual Ready binding target must survive producer disposal for public extraction");
            }
        };
        let target = bound.expect("the actual successful binding result remains")
            .expect("the binder returned its actual root target");
        let expected_target = expected_target.borrow();
        let expected_target = expected_target.as_ref().expect("actual target was observed before Ready");
        let root_target = application.root().established_recipient();
        assert_eq!(&target, expected_target);
        assert_eq!(target, root_target);
        assert!(closed.is_ok() && polling.is_some() && disposal.is_empty());
        assert!(withdrawal_polling.is_none() && withdrawal_disposal.is_none());
        let (_inputs, _declarations, startup, withdrawal, diagnostics, requests) = export.into_parts();
        assert!(startup.is_none() && withdrawal.is_none());
        assert!(diagnostics.is_empty() && requests.is_empty());
    }).await.expect("failure-only watchdog; actual absent Work and binding originals supply the oracles");
}
