#[path = "../../../tests/axum/echoes.rs"]
mod echoes;

use self::echoes::{Echo, EchoCounts, EchoProtocol, EchoRole, Echoes};
use super::{
    Application, ApplicationScope, HttpInputs, HttpOpenError, HttpStagingRejection, HttpWork,
    MailAddr, MailboxCapacity, TcpListener, WorkOutcome, bind_listener,
};
use crate::actors::ActorExt;
use crate::address::ApplicationAddresses;
use crate::entity::{DirectoryConfig, EntityCapacity, EntityShutdown, FamilyRetirement};
use crate::http::Router;
use crate::local::endpoint::ActorSpace;
use crate::{
    ActorNotificationReceipts, ActorRetirement, ApplicationCleanupError, ApplicationParts,
    ApplicationStagingError, ApplicationTopology, CompletedWork, Completion,
    EntityStagingRejection, Hosts, NativeHost, RetirementOutcome, RootRegistration, Runtime,
    SettlementFailure,
};
use behavior::{
    Actions, AllocationRejection, Behavior, BehaviorActed, BehaviorBase, ChildChoice,
    ChildCreationOutcome, CreationKind, CreationRejection, CreationSettlement, ItemSettlement,
    Never, SettledItem,
};
use behavior_actors::StopOnShutdown;
use bombay::RootRetirement;
use futures_util::FutureExt;
use std::cell::Cell;
use std::io::ErrorKind;
use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, panic_any};
use std::sync::{Arc, Mutex, atomic::Ordering};
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::sync::oneshot::{self, error::RecvError};
use tokio::time::timeout;

const ADDRESS: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
const WATCHDOG: Duration = Duration::from_secs(10);
const CAPACITY: EntityCapacity = match EntityCapacity::new(NonZeroUsize::MIN, NonZeroUsize::MIN) {
    Ok(capacity) => capacity,
    Err(_) => panic!("one permit fits the native maximum"),
};

struct Prebind {
    address: SocketAddr,
    ttl: u32,
}

thread_local! {
    // The fatal startup tests drive prebind and receive its result on the same thread.
    static PREBIND_PROBE: Cell<Option<oneshot::Sender<Prebind>>> = const { Cell::new(None) };
}

fn probe_prebind() -> oneshot::Receiver<Prebind> {
    let (probe, observed) = oneshot::channel();
    PREBIND_PROBE.set(Some(probe));
    observed
}

pub(super) fn record_prebind(listener: &TcpListener) {
    if let Some(probe) = PREBIND_PROBE.take() {
        let address = listener.local_addr().expect("prebind acquired a socket");
        // Mark the original socket so rebinding the same port cannot masquerade as returning it.
        let ttl = match listener.ttl().expect("the loopback socket has a TTL") {
            17 => 19,
            _ => 17,
        };
        listener
            .set_ttl(ttl)
            .expect("set the original socket's TTL");
        let sent = probe.send(Prebind { address, ttl });
        assert!(sent.is_ok(), "the test still owns the prebind observation");
    }
}

struct Root;

#[crate::actor(message = Never)]
impl Root {}

struct StartupActor {
    payload: Box<[u8]>,
    refusal: Option<InitRefusal>,
}

#[derive(Debug, PartialEq, Eq)]
struct InitRefusal(u8);

#[crate::actor(message = Never, error = InitRefusal)]
impl StartupActor {
    fn init(&mut self) -> BehaviorActed<Self> {
        match self.refusal.take() {
            Some(refusal) => Err(refusal),
            None => Ok(Actions::cont()),
        }
    }
}

struct Worker;
struct Auditor;

crate::topology! {
    exhaustion_application {
        root: Root {}
        members { Worker(Worker) => worker; }
        worker {}
    }
}

crate::topology! {
    startup_application {
        root: Root {}
        members {
            Worker(Worker) => worker;
            Auditor(Auditor) => worker;
        }
        worker {}
    }
}

async fn assert_listener_released(listener: TcpListener, prebind: Prebind) {
    let Prebind { address, ttl } = prebind;
    assert_eq!(address.ip(), ADDRESS.ip());
    assert_ne!(address.port(), 0);
    let returned = listener
        .local_addr()
        .expect("the returned listener is bound");
    assert_eq!(
        returned, address,
        "startup retains the listener from prebind"
    );
    let returned_ttl = listener.ttl().expect("the returned socket has a TTL");
    assert_eq!(
        returned_ttl, ttl,
        "startup retains the marked prebind socket"
    );
    let occupied = bind_listener(address).await;
    let occupied = occupied.expect_err("the returned listener still holds its port");
    assert_eq!(occupied.kind(), ErrorKind::AddrInUse);
    drop(listener);
    let rebound = bind_listener(address)
        .await
        .expect("dropping the listener releases its port");
    assert_eq!(rebound.local_addr().expect("rebound address"), address);
}

#[tokio::test(flavor = "current_thread")]
async fn root_init_refusal_returns_the_bound_listener_and_native_error() {
    let calls = Cell::new(0);
    let payload = Box::<[u8]>::from([17, 19]);
    let allocation = payload.as_ptr();
    let root = StartupActor {
        payload,
        refusal: Some(InitRefusal(17)),
    }
    .stop_on_shutdown();
    let mut prebind = probe_prebind();
    let result = timeout(
        WATCHDOG,
        Application::new(root).run_axum(ADDRESS, |_| {
            calls.set(calls.get() + 1);
            Router::new()
        }),
    )
    .await
    .expect("root refusal and cleanup finish")
    .unwrap_or_else(|_| panic!("Axum has an entered Tokio host"));
    assert_eq!(calls.get(), 0, "fatal startup leaves the router uninvoked");
    let ApplicationParts {
        disposition:
            WorkOutcome::NotInvoked {
                work:
                    super::HttpWork {
                        router: _router,
                        listener,
                    },
                startup_error: Some(_),
                cleanup: Ok(()),
            },
        root_report: _report,
        root:
            Ok(RootRetirement {
                origin,
                retirement:
                    ActorRetirement::Retained {
                        custody,
                        outcome: RetirementOutcome::InitializationRejected { error },
                    },
            }),
        notifications:
            Ok(ActorNotificationReceipts {
                termination: Ok(()),
                retirement: Ok(()),
            }),
        families: (),
    } = result.into_parts()
    else {
        panic!("the bound listener and typed root refusal return after cleanup");
    };
    assert_eq!(origin.address(), MailAddr::APPLICATION_ROOT);
    assert_eq!(error, InitRefusal(17));
    assert_eq!(custody.behavior.base().payload.as_ptr(), allocation);
    assert_eq!(*custody.behavior.base().payload, [17, 19]);
    let prebind = prebind
        .try_recv()
        .expect("startup acquired a bound listener");
    assert_listener_released(listener, prebind).await;
}

#[tokio::test(flavor = "current_thread")]
async fn exhausted_cold_child_allocation_returns_the_bound_listener_and_creation() {
    let calls = Cell::new(0);
    let payload = Box::<[u8]>::from([23, 29]);
    let allocation = payload.as_ptr();
    let mut scope = ApplicationScope::new();
    scope.allocations = ApplicationAddresses::from_next(u64::MAX);
    let application = scope
        .with_topology(
            Root.stop_on_shutdown(),
            exhaustion_application::Topology::new(),
        )
        .child(
            Worker,
            StartupActor {
                payload,
                refusal: Some(InitRefusal(23)),
            }
            .stop_on_shutdown(),
        );
    let mut prebind = probe_prebind();
    let result = timeout(
        WATCHDOG,
        application.run_axum(ADDRESS, |_| {
            calls.set(calls.get() + 1);
            Router::new()
        }),
    )
    .await
    .expect("allocation refusal and cleanup finish")
    .unwrap_or_else(|_| panic!("Axum has an entered Tokio host"));
    assert_eq!(calls.get(), 0, "fatal startup leaves the router uninvoked");
    let ApplicationParts {
        disposition:
            WorkOutcome::NotInvoked {
                work:
                    super::HttpWork {
                        router: _router,
                        listener,
                    },
                startup_error: Some(_),
                cleanup: Ok(()),
            },
        root_report: _report,
        root:
            Ok(RootRetirement {
                origin,
                retirement:
                    ActorRetirement::Retained {
                        custody,
                        outcome:
                            RetirementOutcome::EffectsFailed {
                                settlements,
                                error: SettlementFailure::Rejected,
                                ..
                            },
                    },
            }),
        notifications:
            Ok(ActorNotificationReceipts {
                termination: Ok(()),
                retirement: Ok(()),
            }),
        families: (),
    } = result.into_parts()
    else {
        panic!("the bound listener and typed allocation failure return after cleanup");
    };
    assert_eq!(origin.address(), MailAddr::APPLICATION_ROOT);
    assert!(custody.descendants.is_empty());
    let [initialized]: [_; 1] = settlements.try_into().unwrap_or_else(|_| {
        panic!("startup retains exactly one rejected initialization settlement");
    });
    let CreationSettlement::Settled(creations) = initialized.creations.into_settlement() else {
        panic!("allocation was attempted for the routed cold child");
    };
    assert_eq!(creations.len(), 1);
    let Some(SettledItem::Attempted(ItemSettlement::Rejected {
        item: creation,
        reason: CreationRejection::Allocation(AllocationRejection::Exhausted),
    })) = creations.into_iter().next()
    else {
        panic!("the cold child retains its original exhaustion rejection at the worker position");
    };
    let (creation, _) = creation.into_parts();
    let (_, ChildChoice::Head(child), kind) = creation.into_parts();
    assert_eq!(kind, CreationKind::Birth);
    assert_eq!(child.base().payload.as_ptr(), allocation);
    assert_eq!(*child.base().payload, [23, 29]);
    let prebind = prebind
        .try_recv()
        .expect("startup acquired a bound listener");
    assert_listener_released(listener, prebind).await;
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "single end-to-end child initialization refusal and Axum serving custody check"
)]
async fn cold_child_init_refusal_stays_at_its_position_and_axum_serves() {
    let calls = Cell::new(0);
    let worker = StartupActor {
        payload: Box::from([31, 37]),
        refusal: Some(InitRefusal(31)),
    };
    let auditor = StartupActor {
        payload: Box::from([41, 43]),
        refusal: None,
    };
    let allocation = worker.payload.as_ptr();
    let audit_allocation = auditor.payload.as_ptr();
    let application = Application::with_topology(
        Root.stop_on_shutdown(),
        startup_application::Topology::new(),
    )
    .child(Worker, worker.stop_on_shutdown())
    .child(Auditor, auditor.stop_on_shutdown());
    let result = timeout(
        WATCHDOG,
        application.run_axum(ADDRESS, |application| {
            calls.set(calls.get() + 1);
            assert_eq!(application.root().address(), MailAddr::APPLICATION_ROOT);
            application
                .shutdown()
                .expect("the published root accepts shutdown");
            Router::new()
        }),
    )
    .await
    .expect("serving and root retirement finish")
    .unwrap_or_else(|_| panic!("Axum has an entered Tokio host"));
    assert_eq!(calls.get(), 1);
    let ApplicationParts {
        disposition: work,
        root_report: _,
        root: native,
        notifications,
        families: (),
    } = result.into_parts();
    let CompletedWork {
        output: serving,
        cleanup,
    } = work
        .try_into_completed()
        .unwrap_or_else(|_| panic!("the router served with a published root"));
    serving.expect("Axum serving completes normally");
    cleanup.expect("application cleanup completes");
    let notifications = notifications.expect("retirement notices were received");
    notifications
        .termination
        .expect("root termination published");
    notifications.retirement.expect("root retirement published");
    let RootRetirement { retirement, .. } = native.expect("the published root joins");
    let ActorRetirement::Retained {
        custody,
        outcome:
            RetirementOutcome::Completed {
                completion: Completion::Stopped,
                settlements,
                ..
            },
    } = retirement
    else {
        panic!("child init refusal still allows normal root retirement");
    };
    let [_, initialized]: [_; 2] = settlements.try_into().unwrap_or_else(|_| {
        panic!("the root retains shutdown and startup settlements");
    });
    let CreationSettlement::Settled(creations) = initialized.creations.into_settlement() else {
        panic!("the root retains its routed cold-child settlement");
    };
    assert_eq!(creations.len(), 2);
    let mut creations = creations.into_iter();
    let Some(SettledItem::Attempted(ItemSettlement::Accepted(ChildChoice::Tail(
        ChildChoice::Head(ChildCreationOutcome::InitializationRejected { creation, error }),
    )))) = creations.next()
    else {
        panic!("the original child init refusal stays at the worker position");
    };
    let (creation, _) = creation.into_parts();
    let (_, child, kind) = creation.into_parts();
    assert_eq!(kind, CreationKind::Birth);
    assert_eq!(error, InitRefusal(31));
    assert_eq!(child.base().payload.as_ptr(), allocation);
    assert_eq!(*child.base().payload, [31, 37]);
    let Some(SettledItem::Attempted(ItemSettlement::Accepted(ChildChoice::Head(
        ChildCreationOutcome::Established(established),
    )))) = creations.next()
    else {
        panic!("the successful auditor retains its established receipt at the head position");
    };
    let (id, kind, _) = established.into_parts();
    assert_eq!(kind, CreationKind::Birth);
    let [startup_application::RootRetirements::Auditor { origin, retirement }] =
        custody.descendants.as_slice()
    else {
        panic!("only the established auditor joins as a descendant");
    };
    assert_eq!(id, origin.creation_id());
    let audit = retirement
        .custody()
        .expect("auditor retains its original actor");
    assert_eq!(audit.behavior.base().payload.as_ptr(), audit_allocation);
    assert_eq!(*audit.behavior.base().payload, [41, 43]);
    assert!(custody.child_failures.is_empty());
}

type StartupProtocol = <StartupActor as Behavior>::Protocol;

struct EchoSpaces {
    root: ActorSpace<StartupProtocol>,
    echoes: ActorSpace<EchoProtocol>,
    setup_panic: Mutex<Option<Arc<[u8]>>>,
    marker: Box<[u8]>,
}

impl EchoSpaces {
    fn new(setup_panic: Option<Arc<[u8]>>) -> Self {
        Self {
            root: ActorSpace::new(),
            echoes: ActorSpace::new(),
            setup_panic: Mutex::new(setup_panic),
            marker: Box::from([107, 109]),
        }
    }
}

impl Hosts<EchoProtocol> for EchoSpaces {
    fn space(&self) -> &ActorSpace<EchoProtocol> {
        &self.echoes
    }
}

impl NativeHost for EchoSpaces {
    type Runtime = Runtime;

    fn runtime(&self) -> &Runtime {
        const RUNTIME: Runtime = Runtime::new();
        &RUNTIME
    }
}

impl RootRegistration<StartupProtocol> for EchoSpaces {
    fn root_space(&self) -> &ActorSpace<StartupProtocol> {
        let cause = self
            .setup_panic
            .lock()
            .expect("setup control is available")
            .take();
        if let Some(cause) = cause {
            panic_any(cause);
        }
        &self.root
    }
}

impl ApplicationTopology<StopOnShutdown<StartupActor>, ()> for EchoSpaces {
    type Descendants = Never;
}

fn startup_actor(refusal: Option<InitRefusal>) -> StopOnShutdown<StartupActor> {
    StartupActor {
        payload: Box::from([67, 71]),
        refusal,
    }
    .stop_on_shutdown()
}

async fn closed_receipt() -> RecvError {
    let (publication, receiving) = oneshot::channel::<()>();
    drop(publication);
    receiving.await.expect_err("the unpublished channel closes")
}

fn assert_empty_family(report: &FamilyRetirement<u64>, counts: &EchoCounts) {
    assert!(matches!(
        report.shutdown(),
        EntityShutdown::Settled { represented: 0, entities } if entities.is_empty()
    ));
    assert_eq!(report.metrics().activations, 0);
    assert_eq!(report.metrics().residents, 0);
    assert!(report.disposal_failure().is_none());
    assert_eq!(counts.retired.load(Ordering::Relaxed), 0);
    assert_eq!(counts.dropped.load(Ordering::Relaxed), 1);
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one ownership journey retries each original HTTP input"
)]
fn cold_http_cuts_return_the_same_family_router_and_scope_for_retry() {
    let occupied = std::net::TcpListener::bind(ADDRESS).expect("fixture occupies a port");
    let address = occupied.local_addr().expect("the occupied address");
    let counts = Arc::new(EchoCounts::default());
    let scope = ApplicationScope::new();
    let mut notice = scope.external::<echoes::Reply>().expect("early recipient");
    let early_address = notice.address();
    let recipient = notice.recipient();
    let application = scope
        .with_topology(startup_actor(None), EchoSpaces::new(None))
        .entity_family(
            EchoRole,
            Echoes::new(&counts),
            DirectoryConfig::default(),
            CAPACITY,
        );
    let allocation = application.root().base().payload.as_ptr();
    let calls = Cell::new(0);
    let observed_calls = &calls;
    let router = move |application: crate::ApplicationHandle<_, _, _>| {
        observed_calls.set(observed_calls.get() + 1);
        let sender = application
            .sender_to(recipient)
            .expect("the retained scope opens its sender");
        sender
            .try_send(211)
            .expect("the early recipient is still live");
        application.shutdown().expect("the retried root is running");
        Router::new()
    };
    let Err(HttpOpenError { inputs, cause }) = application.execute_axum(address, router) else {
        panic!("paired construction outside Tokio returns the original inputs");
    };
    assert!(cause.is_missing_context());
    let HttpInputs {
        application,
        router,
        address: returned_address,
    } = inputs;
    assert_eq!(returned_address, address);
    assert_eq!(application.root().base().payload.as_ptr(), allocation);
    let missing = application.run_axum(address, router).now_or_never();
    let Some(Err(HttpOpenError { inputs, cause })) = missing else {
        panic!("the combined future checks the host on its first poll");
    };
    assert!(cause.is_missing_context());
    let HttpInputs {
        application,
        router,
        address: returned_address,
    } = inputs;
    assert_eq!(returned_address, address);

    Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("caller host")
        .block_on(async {
            let closed = closed_receipt().await;
            let (execution, receiving) = application
                .execute_axum(address, router)
                .expect("the host is entered");
            drop(execution);
            let ApplicationParts {
                disposition,
                root,
                notifications,
                families: (family, ()),
                ..
            } = receiving.await.into_parts();
            assert_eq!(root.err(), Some(closed.clone()));
            assert_eq!(notifications.err(), Some(closed.clone()));
            assert_eq!(family.err(), Some(closed.clone()));
            let WorkOutcome::Unstarted {
                application:
                    HttpInputs {
                        application,
                        router,
                        address: unpolled,
                    },
                work: (),
            } = disposition
            else {
                panic!("unpolled execution returns the untouched cold application");
            };
            assert_eq!(unpolled, address);
            assert_eq!(application.root().base().payload.as_ptr(), allocation);
            let (execution, receiving) = application
                .execute_axum(address, router)
                .expect("the host is entered");
            execution.await;
            let ApplicationParts {
                disposition,
                root,
                notifications,
                families: (family, ()),
                ..
            } = receiving.await.into_parts();
            assert_eq!(root.err(), Some(closed.clone()));
            assert_eq!(notifications.err(), Some(closed.clone()));
            assert_eq!(family.err(), Some(closed));
            let WorkOutcome::StagingRejected {
                inputs:
                    HttpStagingRejection::Bind {
                        inputs:
                            HttpInputs {
                                application,
                                router,
                                address: refused,
                            },
                        cause,
                    },
            } = disposition
            else {
                panic!("binding returns the exact cold application and socket refusal");
            };
            assert_eq!(refused, address);
            assert_eq!(cause.kind(), ErrorKind::AddrInUse);
            assert_eq!(application.root().base().payload.as_ptr(), allocation);
            assert_eq!(calls.get(), 0);
            assert_eq!(counts.dropped.load(Ordering::Relaxed), 0);
            drop(occupied);

            let result = timeout(WATCHDOG, application.run_axum(address, router))
                .await
                .expect("the original inputs serve and retire")
                .expect("host entered");
            assert_empty_family(
                result
                    .family(EchoRole)
                    .expect("the returned declaration installs"),
                &counts,
            );
            assert!(matches!(result.work_output(), Some(Ok(()))));
            assert_eq!(
                result
                    .retirement()
                    .as_ref()
                    .expect("the root retires")
                    .retirement
                    .behavior()
                    .expect("the root is retained")
                    .base()
                    .payload
                    .as_ptr(),
                allocation
            );
            let notice = timeout(WATCHDOG, notice.receive())
                .await
                .expect("the original scope receives a reply")
                .expect("the exact sender reached the early recipient");
            assert_eq!(notice.message, 211);
            assert_eq!(notice.from.0, early_address.0 + 1);
        });
    assert_eq!(calls.get(), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn family_install_unwind_keeps_prepared_http_inputs() {
    let root = startup_actor(None);
    let allocation = root.base().payload.as_ptr();
    let spaces = EchoSpaces::new(None);
    let marker = spaces.marker.as_ptr();
    let counts = Arc::new(EchoCounts::default());
    let mailbox_capacity = MailboxCapacity::new(7).expect("valid mailbox capacity");
    let client_capacity = MailboxCapacity::new(5).expect("valid client capacity");
    let scope = ApplicationScope::new()
        .mailbox_capacity(mailbox_capacity)
        .client_capacity(client_capacity);
    let allocations = scope.allocations.clone();
    let application = scope.with_topology(root, spaces).entity_family(
        EchoRole,
        Echoes::new(&counts),
        DirectoryConfig::default(),
        EntityCapacity::OVERFLOWING_HYDRATIONS,
    );
    let calls = Cell::new(0);
    let mut prebind = probe_prebind();
    let (execution, receiving) = application
        .execute_axum(ADDRESS, |_| {
            calls.set(calls.get() + 1);
            Router::new()
        })
        .expect("the host is entered");
    let cause = AssertUnwindSafe(execution)
        .catch_unwind()
        .await
        .expect_err("native permits are bounded");
    let cause = cause
        .downcast::<String>()
        .expect("the native semaphore panic is preserved");
    assert!(cause.starts_with("a semaphore may not have more than MAX_PERMITS permits"));
    let closed = closed_receipt().await;
    let ApplicationParts {
        disposition,
        root,
        notifications,
        families: (family, ()),
        ..
    } = timeout(WATCHDOG, receiving)
        .await
        .expect("the prepared publication resolves")
        .into_parts();
    let WorkOutcome::Prepared {
        work: HttpWork {
            router: _router,
            listener,
        },
        inputs: (actor, spaces, scope),
        cleanup: Err(ApplicationCleanupError::PublicationClosed(cleanup_error)),
    } = disposition
    else {
        panic!("installation unwind returns original actor, shared hosts, scope and HTTP work");
    };
    assert_eq!(root.err(), Some(closed.clone()));
    assert_eq!(notifications.err(), Some(closed.clone()));
    assert_eq!(family.err(), Some(closed.clone()));
    assert_eq!(cleanup_error, closed);
    assert_eq!(actor.base().payload.as_ptr(), allocation);
    assert_eq!(spaces.marker.as_ptr(), marker);
    assert_eq!(Arc::strong_count(&spaces), 1);
    assert_eq!(scope.mailbox_capacity, mailbox_capacity);
    assert_eq!(scope.client_capacity, client_capacity);
    let original = allocations
        .allocate()
        .expect("the original scope allocates");
    let returned = scope
        .allocations
        .allocate()
        .expect("the returned scope allocates");
    assert_eq!(returned.0, original.0 + 1);
    assert_eq!(calls.get(), 0);
    assert_eq!(counts.dropped.load(Ordering::Relaxed), 1);
    assert_listener_released(
        listener,
        prebind.try_recv().expect("the original bound socket"),
    )
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn root_init_refusal_retires_the_installed_http_family() {
    let counts = Arc::new(EchoCounts::default());
    let calls = Cell::new(0);
    let mut prebind = probe_prebind();
    let outcome = timeout(
        WATCHDOG,
        Application::with_topology(startup_actor(Some(InitRefusal(73))), EchoSpaces::new(None))
            .entity_family(
                EchoRole,
                Echoes::new(&counts),
                DirectoryConfig::default(),
                CAPACITY,
            )
            .run_axum(ADDRESS, |_| {
                calls.set(calls.get() + 1);
                Router::new()
            }),
    )
    .await
    .expect("family retirement and startup refusal finish")
    .expect("the host is entered");
    assert_empty_family(
        outcome
            .family(EchoRole)
            .expect("the installed family returns its report"),
        &counts,
    );
    let ApplicationParts {
        disposition,
        root,
        notifications,
        ..
    } = outcome.into_parts();
    let WorkOutcome::NotInvoked {
        work: HttpWork {
            router: _router,
            listener,
        },
        startup_error: Some(_),
        cleanup: Ok(()),
    } = disposition
    else {
        panic!("the original bound work survives root initiation refusal");
    };
    let RootRetirement {
        retirement:
            ActorRetirement::Retained {
                outcome: RetirementOutcome::InitializationRejected { error },
                ..
            },
        ..
    } = root.expect("the refusing root joins")
    else {
        panic!("the native root refuses initialization");
    };
    assert_eq!(error, InitRefusal(73));
    assert!(matches!(
        notifications,
        Ok(ActorNotificationReceipts {
            termination: Ok(()),
            retirement: Ok(())
        })
    ));
    assert_eq!(calls.get(), 0);
    assert_listener_released(
        listener,
        prebind.try_recv().expect("the original bound socket"),
    )
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn family_http_setup_unwind_joins_early_cleanup() {
    let counts = Arc::new(EchoCounts::default());
    let root = startup_actor(None);
    let allocation = root.base().payload.as_ptr();
    let cause = Arc::<[u8]>::from([79, 83]);
    let spaces = EchoSpaces::new(Some(Arc::clone(&cause)));
    let marker = spaces.marker.as_ptr();
    let application = Application::with_topology(root, spaces).entity_family(
        EchoRole,
        Echoes::new(&counts),
        DirectoryConfig::default(),
        CAPACITY,
    );
    let calls = Cell::new(0);
    let mut prebind = probe_prebind();
    let (execution, receiving) = application
        .execute_axum(ADDRESS, |_| {
            calls.set(calls.get() + 1);
            Router::new()
        })
        .expect("the host is entered");
    let original = AssertUnwindSafe(execution)
        .catch_unwind()
        .await
        .expect_err("the host accessor panics");
    let original = original
        .downcast::<Arc<[u8]>>()
        .expect("the original panic payload");
    assert!(Arc::ptr_eq(&cause, &original));
    let outcome = timeout(WATCHDOG, receiving)
        .await
        .expect("early family cleanup joins");
    assert_empty_family(
        outcome
            .family(EchoRole)
            .expect("the installed family returns its report"),
        &counts,
    );
    let closed = closed_receipt().await;
    let ApplicationParts {
        disposition,
        root,
        notifications,
        ..
    } = outcome.into_parts();
    let WorkOutcome::Prepared {
        work: HttpWork {
            router: _router,
            listener,
        },
        inputs: (actor, spaces, _scope),
        cleanup: Ok(()),
    } = disposition
    else {
        panic!("setup unwind retains prepared ownership and the actual cleanup");
    };
    assert_eq!(root.err(), Some(closed.clone()));
    assert_eq!(notifications.err(), Some(closed));
    assert_eq!(actor.base().payload.as_ptr(), allocation);
    assert_eq!(spaces.marker.as_ptr(), marker);
    assert_eq!(Arc::strong_count(&spaces), 1);
    assert_eq!(calls.get(), 0);
    assert_listener_released(
        listener,
        prebind.try_recv().expect("the original bound socket"),
    )
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn unit_http_setup_unwind_keeps_owned_hosts_and_closed_cleanup() {
    let root = startup_actor(None);
    let allocation = root.base().payload.as_ptr();
    let cause = Arc::<[u8]>::from([89, 97]);
    let spaces = EchoSpaces::new(Some(Arc::clone(&cause)));
    let marker = spaces.marker.as_ptr();
    let calls = Cell::new(0);
    let mut prebind = probe_prebind();
    let (execution, receiving) = Application::with_topology(root, spaces)
        .execute_axum(ADDRESS, |_| {
            calls.set(calls.get() + 1);
            Router::new()
        })
        .expect("the host is entered");
    let original = AssertUnwindSafe(execution)
        .catch_unwind()
        .await
        .expect_err("the host accessor panics");
    let original = original
        .downcast::<Arc<[u8]>>()
        .expect("the original panic payload");
    assert!(Arc::ptr_eq(&cause, &original));
    let closed = closed_receipt().await;
    let ApplicationParts {
        disposition,
        root,
        notifications,
        families: (),
        ..
    } = timeout(WATCHDOG, receiving)
        .await
        .expect("the prepared publication resolves")
        .into_parts();
    let WorkOutcome::Prepared {
        work: HttpWork {
            router: _router,
            listener,
        },
        inputs:
            (
                actor,
                EchoSpaces {
                    marker: returned, ..
                },
                _scope,
            ),
        cleanup: Err(ApplicationCleanupError::PublicationClosed(cleanup_error)),
    } = disposition
    else {
        panic!("unit setup unwind keeps owned hosts and the actual cleanup refusal");
    };
    assert_eq!(root.err(), Some(closed.clone()));
    assert_eq!(notifications.err(), Some(closed.clone()));
    assert_eq!(cleanup_error, closed);
    assert_eq!(actor.base().payload.as_ptr(), allocation);
    assert_eq!(returned.as_ptr(), marker);
    assert_eq!(calls.get(), 0);
    assert_listener_released(
        listener,
        prebind.try_recv().expect("the original bound socket"),
    )
    .await;
}

enum ComposeRole {
    Declared,
    RefusesDisposal,
}

impl Drop for ComposeRole {
    fn drop(&mut self) {
        if matches!(self, Self::RefusesDisposal) {
            panic!("the original child role refuses disposal");
        }
    }
}

crate::topology! {
    compose_application {
        root: Root {}
        hosts { echoes: Echo; }
        members { Worker(ComposeRole) => worker; }
        worker {}
    }
}

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one journey proves custody and retries the original HTTP inputs"
)]
async fn http_compose_refusal_returns_the_uninstalled_family_for_retry() {
    let counts = Arc::new(EchoCounts::default());
    let scope = ApplicationScope::new();
    let allocations = scope.allocations.clone();
    let mut early = scope
        .external::<echoes::Reply>()
        .expect("the scope owns an early recipient");
    let recipient = early.recipient();
    let worker = startup_actor(None);
    let payload = worker.base().payload.as_ptr();
    let application = scope
        .with_topology(
            Root.stop_on_shutdown(),
            compose_application::Topology::new(),
        )
        .child(ComposeRole::RefusesDisposal, worker)
        .entity_family(
            EchoRole,
            Echoes::new(&counts),
            DirectoryConfig::default(),
            CAPACITY,
        );
    let closed = closed_receipt().await;
    let mut prebind = probe_prebind();
    let (execution, receiving) = application
        .execute_axum(ADDRESS, move |application| {
            let sender = application
                .sender_to(recipient)
                .expect("the original scope opens its sender");
            sender
                .try_send(151)
                .expect("the early recipient accepts the original router's message");
            application
                .shutdown()
                .expect("the retried root accepts shutdown");
            Router::new()
        })
        .expect("the host is entered");
    execution.await;
    let ApplicationParts {
        disposition,
        root,
        notifications,
        families: (family, ()),
        ..
    } = receiving.await.into_parts();
    assert_eq!(root.err(), Some(closed.clone()));
    assert_eq!(notifications.err(), Some(closed.clone()));
    assert_eq!(family.err(), Some(closed));
    let WorkOutcome::StagingRejected {
        inputs:
            HttpStagingRejection::Compose(EntityStagingRejection {
                root,
                spaces,
                families: (role, family, directory, capacity, ()),
                work: HttpWork { router, listener },
                failure,
                scope,
            }),
    } = disposition
    else {
        panic!("composition refusal returns the bound work and uninstalled declaration");
    };
    let ApplicationStagingError::RoleDisposalPanicked { actor, .. } = failure else {
        panic!("the exact cold member disposal refuses composition");
    };
    assert_eq!(actor.base().payload.as_ptr(), payload);
    assert!(Arc::ptr_eq(&counts, &family.counts));
    assert_eq!(counts.dropped.load(Ordering::Relaxed), 0);
    assert_listener_released(
        listener,
        prebind.try_recv().expect("the original bound socket"),
    )
    .await;
    let previous = allocations
        .allocate()
        .expect("the original scope allocates");
    let next = scope
        .allocations
        .allocate()
        .expect("the returned scope allocates");
    assert_eq!(next.0, previous.0 + 1);
    let outcome = timeout(
        WATCHDOG,
        scope
            .with_topology(root, spaces)
            .child(ComposeRole::Declared, actor)
            .entity_family(role, family, directory, capacity)
            .run_axum(ADDRESS, router),
    )
    .await
    .expect("the original inputs serve and join")
    .expect("the host is entered");
    let report = outcome
        .family(EchoRole)
        .expect("the returned family installs and retires");
    assert_empty_family(report, &counts);
    assert!(matches!(outcome.work_output(), Some(Ok(()))));
    let notice = timeout(WATCHDOG, early.receive())
        .await
        .expect("the returned router sends")
        .expect("the original early recipient receives");
    assert_eq!(notice.message, 151);
}
