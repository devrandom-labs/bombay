use super::{Application, ApplicationScope, MailAddr, TcpListener, WorkOutcome, bind_listener};
use crate::actors::ActorExt;
use crate::address::ApplicationAddresses;
use crate::http::Router;
use crate::{
    ActorNotificationReceipts, ActorRetirement, ApplicationParts, CompletedWork, Completion,
    RetirementOutcome, SettlementFailure,
};
use behavior::{
    Actions, AllocationRejection, BehaviorActed, BehaviorBase, ChildChoice, ChildCreationOutcome,
    CreationKind, CreationRejection, CreationSettlement, ItemSettlement, Never, SettledItem,
};
use std::cell::Cell;
use std::io::ErrorKind;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::timeout;

const ADDRESS: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
const WATCHDOG: Duration = Duration::from_secs(10);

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
                work: (_router, listener),
                startup_error: Some(_),
                cleanup: Ok(()),
            },
        root_report: _report,
        root:
            Ok((
                origin,
                ActorRetirement::Retained {
                    custody,
                    outcome: RetirementOutcome::InitializationRejected { error },
                },
            )),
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
                work: (_router, listener),
                startup_error: Some(_),
                cleanup: Ok(()),
            },
        root_report: _report,
        root:
            Ok((
                origin,
                ActorRetirement::Retained {
                    custody,
                    outcome:
                        RetirementOutcome::EffectsFailed {
                            settlements,
                            error: SettlementFailure::Rejected,
                            ..
                        },
                },
            )),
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
    let (_, retirement) = native.expect("the published root joins");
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
