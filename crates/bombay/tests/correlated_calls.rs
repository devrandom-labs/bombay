//! Correlated local calls through the public handle, actor and Entity entry points.

use bombay::behavior::{Behavior, BehaviorBase, InterpreterRequests, Never};
use bombay::entity::{
    ActivationId, AdmissionFailure, DrainFailure, EntityActivationError, EntityCapacity,
    EntityDefinition, EntityId, EntityRef, EntityRetirement,
};
use bombay::prelude::*;
use bombay::{ActorRetirementReport, ActorSpace, ApplicationParts, CompletedWork};
use core::cell::Cell;
use core::future::Future;
use futures_util::FutureExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Semaphore;

/// A move-only response whose heap allocation and disposal are observable.
struct Payload {
    allocation: Box<u64>,
    disposals: Option<Arc<AtomicUsize>>,
}

impl Payload {
    fn new(value: u64) -> Self {
        Self {
            allocation: Box::new(value),
            disposals: None,
        }
    }

    fn witnessed(value: u64, disposals: &Arc<AtomicUsize>) -> Self {
        Self {
            allocation: Box::new(value),
            disposals: Some(Arc::clone(disposals)),
        }
    }

    fn address(&self) -> *const u64 {
        &raw const *self.allocation
    }

    fn value(&self) -> u64 {
        *self.allocation
    }
}

impl Drop for Payload {
    fn drop(&mut self) {
        if let Some(disposals) = &self.disposals {
            disposals.fetch_add(1, Ordering::Release);
        }
    }
}

enum Command {
    Echo {
        payload: Payload,
        reply: Reply<Payload>,
    },
    Hold {
        payload: Payload,
        reply: Reply<Payload>,
    },
    ReleaseReversed(Reply<Payload>),
    RecordThenDecline(Reply<Payload>),
    Effects(Reply<Payload>),
    Held(Reply<Payload>),
    Received(Reply<Payload>),
}

struct HeldCall {
    payload: Payload,
    reply: Reply<Payload>,
}

struct Ledger {
    held: Vec<HeldCall>,
    effects: u64,
    received: u64,
}

impl Ledger {
    const fn new() -> Self {
        Self {
            held: Vec::new(),
            effects: 0,
            received: 0,
        }
    }
}

#[bombay::actor(sends = { replies: InterpreterRequests<ReplyToCaller<Payload>> })]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the Behavior fold returns the typed action algebra"
)]
impl Ledger {
    fn receive(&mut self, command: Command) -> BehaviorActed<Self> {
        self.received += 1;
        let replies = match command {
            Command::Echo { payload, reply } => vec![reply.respond(payload)],
            Command::Hold { payload, reply } => {
                self.held.push(HeldCall { payload, reply });
                Vec::new()
            }
            Command::ReleaseReversed(reply) => {
                let count = self.held.len() as u64;
                let mut replies: Vec<_> = self
                    .held
                    .drain(..)
                    .rev()
                    .map(|held| held.reply.respond(held.payload))
                    .collect();
                replies.push(reply.respond(Payload::new(count)));
                replies
            }
            Command::RecordThenDecline(reply) => {
                self.effects += 1;
                vec![reply.decline()]
            }
            Command::Effects(reply) => vec![reply.respond(Payload::new(self.effects))],
            Command::Held(reply) => {
                vec![reply.respond(Payload::new(self.held.len() as u64))]
            }
            Command::Received(reply) => vec![reply.respond(Payload::new(self.received))],
        };
        Ok(replies.into_iter().fold(Actions::cont(), |actions, reply| {
            actions.send_replies(reply)
        }))
    }
}

type LedgerProtocol = <StopOnShutdown<Ledger> as Behavior>::Protocol;

/// A family role that can move to another task but cannot be shared.
#[derive(Clone)]
struct LedgersRole {
    _unshared: Cell<u8>,
}

impl LedgersRole {
    const fn new() -> Self {
        Self {
            _unshared: Cell::new(0),
        }
    }
}

struct Ledgers {
    hydrations: Arc<AtomicUsize>,
    entered: Arc<Semaphore>,
    release: Arc<Semaphore>,
}

impl Ledgers {
    fn open() -> Self {
        Self {
            hydrations: Arc::new(AtomicUsize::new(0)),
            entered: Arc::new(Semaphore::new(0)),
            release: Arc::new(Semaphore::new(1)),
        }
    }

    fn gated() -> Self {
        Self {
            release: Arc::new(Semaphore::new(0)),
            ..Self::open()
        }
    }
}

impl EntityDefinition for Ledgers {
    type Id = u64;
    type Behavior = StopOnShutdown<Ledger>;
    type Hosts = ActorSpace<LedgerProtocol>;
    type HydrationError = Never;
    type Terminal = Never;

    async fn hydrate(&self, _: EntityId<u64>) -> Result<Self::Behavior, Never> {
        self.entered.add_permits(1);
        if self.hydrations.fetch_add(1, Ordering::AcqRel) == 0 {
            self.release
                .acquire()
                .await
                .expect("the test-owned hydration gate remains open")
                .forget();
        }
        Ok(Ledger::new().stop_on_shutdown())
    }

    fn activation_failed(
        &self,
        _: EntityId<u64>,
        _: ActivationId,
        _: EntityActivationError<Never, Self::Behavior, Never>,
    ) {
    }

    fn admission_refused(&self, _: EntityId<u64>, _: AdmissionFailure<Command>) {}

    fn forced_retirement(&self, _: &EntityId<u64>, _: ActivationId, _: DrainFailure) {}

    fn retired(
        &self,
        _: &EntityId<u64>,
        _: ActivationId,
        _: EntityRetirement<Self>,
        _: ActorRetirementReport,
    ) {
    }
}

/// A downstream caller generic over any Entity reachable through the public target bound.
fn echo_through<'call, Definition, Root, Event, Families>(
    entity: &'call EntityRef<Definition>,
    application: &'call ApplicationHandle<Root, Event, Families>,
    payload: Payload,
) -> impl Future<Output = Option<Payload>> + Send + 'call
where
    Definition: EntityDefinition,
    EntityRef<Definition>: ExternalTarget<Message = Command> + Sync,
    Root: Protocol,
{
    let call = entity.call(application, move |reply| Command::Echo { payload, reply });
    async move { call.await.ok() }
}

#[tokio::test(flavor = "current_thread")]
async fn overlapping_calls_answered_in_reverse_order_keep_their_payloads() {
    let outcome = Application::new(Ledger::new().stop_on_shutdown())
        .run_with(|application| async move {
            let first = Payload::new(3);
            let second = Payload::new(5);
            let first_address = first.address();
            let second_address = second.address();
            let (first, second, released) = tokio::join!(
                application.call(move |reply| Command::Hold {
                    payload: first,
                    reply
                }),
                application.call(move |reply| Command::Hold {
                    payload: second,
                    reply
                }),
                application.call(Command::ReleaseReversed),
            );
            let first = first.unwrap_or_else(|_| panic!("the first call is answered"));
            let second = second.unwrap_or_else(|_| panic!("the second call is answered"));
            let released = released.unwrap_or_else(|_| panic!("the release is answered"));
            assert_eq!(released.value(), 2);
            assert_eq!(first.value(), 3);
            assert_eq!(first.address(), first_address);
            assert_eq!(second.value(), 5);
            assert_eq!(second.address(), second_address);
            application.shutdown().expect("shutdown admitted");
        })
        .await;
    assert!(outcome.is_ok());
}

#[tokio::test(flavor = "current_thread")]
async fn refused_calls_return_the_exact_original_command() {
    let outcome = Application::new(Ledger::new().stop_on_shutdown())
        .run_with(|application| async move {
            application.shutdown().expect("shutdown admitted");
            let direct = Payload::new(7);
            let direct_address = direct.address();
            let refused = application
                .root()
                .call(MailAddr(91), move |reply| Command::Echo {
                    payload: direct,
                    reply,
                })
                .await;
            let Err(CallError::Refused(refusal)) = refused else {
                panic!("a closed root refuses the direct call");
            };
            let Command::Echo { payload, .. } = refusal.into_message() else {
                panic!("the refusal returns the original command");
            };
            assert_eq!(payload.address(), direct_address);

            let handled = Payload::new(11);
            let handled_address = handled.address();
            let refused = application
                .call(move |reply| Command::Echo {
                    payload: handled,
                    reply,
                })
                .await;
            let Err(CallError::Refused(ApplicationCallRefusal::Admission(refusal))) = refused
            else {
                panic!("a closed root refuses the handle call at admission");
            };
            let Command::Echo { payload, .. } = refusal.into_message() else {
                panic!("the refusal returns the original command");
            };
            assert_eq!(payload.address(), handled_address);
        })
        .await;
    assert!(outcome.is_ok());
}

#[tokio::test(flavor = "current_thread")]
async fn explicit_decline_follows_visible_actor_effects() {
    let outcome = Application::new(Ledger::new().stop_on_shutdown())
        .run_with(|application| async move {
            let declined = application
                .root()
                .call(MailAddr(92), Command::RecordThenDecline)
                .await;
            assert!(matches!(declined, Err(CallError::Declined)));
            let effects = application
                .call(Command::Effects)
                .await
                .unwrap_or_else(|_| panic!("the effects read is answered"));
            assert_eq!(effects.value(), 1);
            application.shutdown().expect("shutdown admitted");
        })
        .await;
    assert!(outcome.is_ok());
}

async fn held_count<Event>(application: &ApplicationHandle<LedgerProtocol, Event>) -> u64 {
    application
        .call(Command::Held)
        .await
        .unwrap_or_else(|_| panic!("the held count is answered"))
        .value()
}

#[tokio::test(flavor = "current_thread")]
async fn cancelled_wait_disposes_its_response_while_the_actor_lives() {
    let disposals = Arc::new(AtomicUsize::new(0));
    let witness = Payload::witnessed(13, &disposals);
    let observed = Arc::clone(&disposals);
    let outcome = Application::new(Ledger::new().stop_on_shutdown())
        .run_with(|application| async move {
            let caller = application.clone();
            let waiting = tokio::spawn(async move {
                caller
                    .call(move |reply| Command::Hold {
                        payload: witness,
                        reply,
                    })
                    .await
                    .is_ok()
            });
            while held_count(&application).await == 0 {
                tokio::task::yield_now().await;
            }
            waiting.abort();
            let cancelled = waiting.await;
            assert!(cancelled.is_err_and(|error| error.is_cancelled()));
            assert_eq!(observed.load(Ordering::Acquire), 0);
            let released = application
                .call(Command::ReleaseReversed)
                .await
                .unwrap_or_else(|_| panic!("the release is answered"));
            assert_eq!(released.value(), 1);
            assert_eq!(observed.load(Ordering::Acquire), 1);
            assert!(application.termination().now_or_never().is_none());
            let independent = application
                .call(|reply| Command::Echo {
                    payload: Payload::new(17),
                    reply,
                })
                .await
                .unwrap_or_else(|_| panic!("an independent call succeeds"));
            assert_eq!(independent.value(), 17);
            application.shutdown().expect("shutdown admitted");
        })
        .await;
    assert!(outcome.is_ok());
    assert_eq!(disposals.load(Ordering::Acquire), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn generic_entity_caller_runs_from_a_send_task_with_an_unshared_role() {
    let outcome = Application::new(Ledger::new().stop_on_shutdown())
        .entity_family(
            LedgersRole::new(),
            Ledgers::open(),
            bombay::entity::DirectoryConfig::default(),
            EntityCapacity::standard(),
        )
        .run_with(|application| async move {
            let entity = application.entities(LedgersRole::new()).entity(7);
            let caller = application.clone();
            let payload = Payload::new(23);
            let address = payload.address();
            let echoed = tokio::spawn(async move {
                echo_through(&entity, &caller, payload)
                    .await
                    .map(|payload| (payload.value(), payload.address() as usize))
            })
            .await
            .expect("the caller task completes");
            assert_eq!(echoed, Some((23, address as usize)));
            application.shutdown().expect("shutdown admitted");
        })
        .await;
    assert!(outcome.is_ok());
}

#[tokio::test(flavor = "current_thread")]
async fn cancelled_entity_hydration_wait_never_reaches_the_mailbox() {
    let definition = Ledgers::gated();
    let entered = Arc::clone(&definition.entered);
    let release = Arc::clone(&definition.release);
    let disposals = Arc::new(AtomicUsize::new(0));
    let cancelled = Payload::witnessed(29, &disposals);
    let observed = Arc::clone(&disposals);
    let outcome = Application::new(Ledger::new().stop_on_shutdown())
        .entity_family(
            LedgersRole::new(),
            definition,
            bombay::entity::DirectoryConfig::default(),
            EntityCapacity::standard(),
        )
        .run_with(|application| async move {
            let entity = application.entities(LedgersRole::new()).entity(9);
            let mut waiting = Box::pin(entity.call(&application, move |reply| Command::Echo {
                payload: cancelled,
                reply,
            }));
            assert!(waiting.as_mut().now_or_never().is_none());
            entered
                .acquire()
                .await
                .expect("the hydration entry gate remains open")
                .forget();
            drop(waiting);
            assert_eq!(observed.load(Ordering::Acquire), 1);
            release.add_permits(1);
            let received = entity
                .call(&application, Command::Received)
                .await
                .unwrap_or_else(|_| panic!("the later call is answered"));
            assert_eq!(received.value(), 1);
            application.shutdown().expect("shutdown admitted");
        })
        .await;
    assert!(outcome.is_ok());
}

#[tokio::test(flavor = "current_thread")]
async fn cancelled_entity_wait_after_admission_keeps_the_command_and_disposes_the_answer() {
    let disposals = Arc::new(AtomicUsize::new(0));
    let witness = Payload::witnessed(31, &disposals);
    let observed = Arc::clone(&disposals);
    let outcome = Application::new(Ledger::new().stop_on_shutdown())
        .entity_family(
            LedgersRole::new(),
            Ledgers::open(),
            bombay::entity::DirectoryConfig::default(),
            EntityCapacity::standard(),
        )
        .run_with(|application| async move {
            let entity = application.entities(LedgersRole::new()).entity(11);
            let caller = application.clone();
            let target = entity.clone();
            let waiting = tokio::spawn(async move {
                target
                    .call(&caller, move |reply| Command::Hold {
                        payload: witness,
                        reply,
                    })
                    .await
                    .is_ok()
            });
            let held = loop {
                let held = entity
                    .call(&application, Command::Held)
                    .await
                    .unwrap_or_else(|_| panic!("the held count is answered"))
                    .value();
                if held > 0 {
                    break held;
                }
                tokio::task::yield_now().await;
            };
            assert_eq!(held, 1);
            waiting.abort();
            let cancelled = waiting.await;
            assert!(cancelled.is_err_and(|error| error.is_cancelled()));
            assert_eq!(observed.load(Ordering::Acquire), 0);
            let released = entity
                .call(&application, Command::ReleaseReversed)
                .await
                .unwrap_or_else(|_| panic!("the release is answered"));
            assert_eq!(released.value(), 1);
            assert_eq!(observed.load(Ordering::Acquire), 1);
            application.shutdown().expect("shutdown admitted");
        })
        .await;
    assert!(outcome.is_ok());
}

#[tokio::test(flavor = "current_thread")]
async fn termination_ends_the_wait_and_joined_retirement_keeps_the_unread_call() {
    let ApplicationParts {
        disposition,
        root_report: _root_report,
        root,
        notifications: _notifications,
        families: (),
    } = Application::new(Ledger::new().stop_on_shutdown())
        .run_with(|application| async move {
            let payload = Payload::new(37);
            let address = payload.address() as usize;
            let mut waiting =
                Box::pin(application.call(move |reply| Command::Echo { payload, reply }));
            assert!(waiting.as_mut().now_or_never().is_none());
            application.shutdown().expect("shutdown admitted");
            let answered = tokio::select! {
                biased;
                answer = &mut waiting => Some(answer.is_ok()),
                _terminated = application.termination() => None,
            };
            assert_eq!(answered, None);
            drop(waiting);
            address
        })
        .await
        .unwrap_or_else(|_| panic!("the application starts"))
        .into_parts();
    let CompletedWork {
        output: address,
        cleanup,
    } = disposition
        .try_into_completed()
        .unwrap_or_else(|_| panic!("the caller work finishes"));
    assert!(cleanup.is_ok());
    let RootRetirement { retirement, .. } =
        root.expect("the joined root retirement remains available");
    let custody = retirement
        .custody()
        .expect("the root retains its unread input");
    assert_eq!(custody.user.len(), 1);
    let Command::Echo { payload, reply } = &custody.user[0].message else {
        panic!("the joined custody holds the original unread call");
    };
    assert_eq!(payload.address() as usize, address);
    assert_eq!(format!("{reply:?}"), "Reply { .. }");
    assert_eq!(custody.behavior.base().received, 0);
}

#[test]
fn reply_capability_is_affine_and_its_answers_must_be_emitted() {
    let cases = trybuild::TestCases::new();
    cases.compile_fail("tests/compile/fail/reply_reused.rs");
    cases.compile_fail("tests/compile/fail/reply_respond_discarded.rs");
    cases.compile_fail("tests/compile/fail/reply_decline_discarded.rs");
}
