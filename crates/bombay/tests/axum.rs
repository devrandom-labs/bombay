//! `RunningApp::serve`: a refused bind or startup serves nothing and retires the actors, and shutdown refuses new work while
//! the admitted prefix drains.

#![cfg(feature = "axum")]

mod application_support;

use application_support::within;
use behavior_actors::ShutdownRequested;
use bombay::behavior::{
    ActiveTurn, Behavior, BehaviorBase, EventLayer, MessageProtocol, NoBirths, User,
};
use bombay::http::{
    BoundLocalIpcAddr, LocalIpcBindError, LocalIpcEndpoint, LoopbackIpcPolicy, Router,
};
use bombay::prelude::*;
use bombay::{LocalClient, MailboxCapacity, ServeError, StopHandle, TrySendError};
use core::mem;
use futures_util::FutureExt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use tokio::task::yield_now;

type StallReceipts = MessageProtocol<MailAddr, u8>;
type Silent = MessageProtocol<MailAddr, Never>;
type DrainProtocol = MessageProtocol<MailAddr, DrainCommand>;

const STALL_RECEIPTS: [u8; 4] = [2, 3, 5, 7];
const DRAIN_PREFIX: [[u8; 2]; 2] = [[11, 13], [17, 19]];
const ANY_LOOPBACK: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
/// The first registration takes the application's first allocated address.
const FIRST_ACTOR: MailAddr = MailAddr(1);

fn listening(address: SocketAddr) -> io::Result<TcpListener> {
    TcpListener::bind(address)
}

/// A loopback address no listener holds once this returns.
fn free_loopback_address() -> SocketAddr {
    listening(ANY_LOOPBACK)
        .and_then(|reserved| reserved.local_addr())
        .expect("a free loopback port is available")
}

#[derive(Debug)]
enum DrainCommand {
    Stall(EstablishedRecipient<StallReceipts>),
    Append(Box<[u8]>),
}

/// What the drain root held when the runtime destroyed it.
struct Drained {
    entries: Vec<Box<[u8]>>,
    shutdown: Option<ShutdownRequested>,
}

struct DrainRoot {
    entries: Vec<Box<[u8]>>,
    shutdown: Option<ShutdownRequested>,
    destroyed: Arc<Mutex<Vec<Drained>>>,
}

impl Drop for DrainRoot {
    fn drop(&mut self) {
        self.destroyed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Drained {
                entries: mem::take(&mut self.entries),
                shutdown: self.shutdown.take(),
            });
    }
}

impl Behavior for DrainRoot {
    type Protocol = DrainProtocol;
    type Event = EventLayer<ShutdownRequested, User<MailAddr, DrainCommand>>;
    type Sends = Vec<EstablishedDelivery<StallReceipts>>;
    type Birth = NoBirths;
    type Ph = Never;
    type Error = Never;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Inner(User {
                message: DrainCommand::Stall(receipts),
                ..
            }) => {
                return Ok(STALL_RECEIPTS
                    .into_iter()
                    .fold(Actions::cont(), |actions, receipt| {
                        actions.with_send(EstablishedDelivery::new(receipts.clone(), receipt))
                    }));
            }
            EventLayer::Inner(User {
                message: DrainCommand::Append(entry),
                ..
            }) => {
                self.entries.push(entry);
            }
            EventLayer::Owned(request) => self.shutdown = Some(request),
        }
        if self.shutdown.is_some() && self.entries.len() >= DRAIN_PREFIX.len() {
            Ok(Actions::stop())
        } else {
            Ok(Actions::cont())
        }
    }
}

impl BehaviorBase for DrainRoot {
    type Base = Self;

    fn base(&self) -> &Self::Base {
        self
    }
}

impl RegisteredActor for DrainRoot {
    type Behavior = Self;
    type Client = LocalClient<Self>;

    fn into_behavior(self) -> Self {
        self
    }
}

/// The live authority the router hands to the test.
struct LiveDrain {
    root: EstablishedRecipient<DrainProtocol>,
    receipts: ExternalActor<StallReceipts>,
    caller: ExternalActor<Silent>,
    stop: StopHandle,
}

impl LiveDrain {
    fn of(app: &RunningApp, root: &ActorRef<DrainRoot>) -> Self {
        Self {
            root: root
                .recipient()
                .expect("a single actor has an exact recipient"),
            receipts: app.external().expect("stall receipts open"),
            caller: app.external().expect("the caller opens"),
            stop: app.stop_handle(),
        }
    }
}

#[tokio::test]
async fn axum_shutdown_refuses_new_work_while_the_admitted_prefix_drains() {
    let capacity = MailboxCapacity::new(2).expect("two mailbox slots");
    let destroyed = Arc::new(Mutex::new(Vec::new()));
    let root = DrainRoot {
        entries: Vec::new(),
        shutdown: None,
        destroyed: Arc::clone(&destroyed),
    };
    let mut app = App::begin()
        .mailbox_capacity(capacity)
        .open()
        .await
        .expect("the application opens");
    let root = app.actor(root).await.expect("the root starts");
    let app = app.ready().await.expect("the application is ready");
    let LiveDrain {
        root,
        mut receipts,
        caller,
        stop,
    } = LiveDrain::of(&app, &root);
    let serving = app.serve(ANY_LOOPBACK, Router::new());
    let exercise = async {
        caller
            .send(&root, DrainCommand::Stall(receipts.recipient()))
            .await
            .expect("stall admitted");
        let first = receipts.receive().await.expect("the root began sending");
        assert_eq!(first.message, STALL_RECEIPTS[0]);
        assert_eq!(first.from, FIRST_ACTOR);
        // With only two slots and one read, the fourth send holds the root's turn.
        for entry in DRAIN_PREFIX {
            caller
                .send(&root, DrainCommand::Append(Box::from(entry)))
                .await
                .expect("prefix admitted");
        }
        stop.stop();
        // The held turn keeps both prefix entries queued, so the full mailbox
        // returns every attempt until shutdown closes admission.
        let mut entry = Box::<[u8]>::from([23, 29]);
        let allocation = entry.as_ptr();
        let refused = loop {
            match caller.try_send(&root, DrainCommand::Append(entry)) {
                Err(TrySendError::Full(DrainCommand::Append(returned))) => {
                    entry = returned;
                    yield_now().await;
                }
                Err(TrySendError::Closed(DrainCommand::Append(returned))) => break returned,
                Ok(()) => panic!("the full mailbox must not admit a third entry"),
                Err(
                    TrySendError::Full(DrainCommand::Stall(_))
                    | TrySendError::Closed(DrainCommand::Stall(_)),
                ) => panic!("a refused attempt must return the original append command"),
            }
        };
        assert_eq!(refused.as_ptr(), allocation);
        let attempt = caller
            .send(&root, DrainCommand::Append(refused))
            .now_or_never();
        let Some(Err(error)) = attempt else {
            panic!("closed ingress must return SendError on the first poll");
        };
        let DrainCommand::Append(entry) = error.into_message() else {
            panic!("SendError must return the original append command");
        };
        assert_eq!(entry.as_ptr(), allocation);
        assert_eq!(*entry, [23, 29]);
        for expected in &STALL_RECEIPTS[1..] {
            let receipt = receipts
                .receive()
                .await
                .expect("draining capacity releases the root");
            assert_eq!(receipt.message, *expected);
            assert_eq!(receipt.from, FIRST_ACTOR);
        }
    };
    let (served, ()) = within(async { tokio::join!(serving, exercise) }).await;
    served.expect("serving ends and the root retires clean after the stall is released");

    let destroyed = mem::take(&mut *destroyed.lock().unwrap_or_else(PoisonError::into_inner));
    let [drained] = <[Drained; 1]>::try_from(destroyed)
        .unwrap_or_else(|_| panic!("the runtime destroys the one root exactly once"));
    assert_eq!(drained.shutdown, Some(ShutdownRequested));
    let entries: Vec<_> = drained.entries.iter().map(Box::as_ref).collect();
    assert_eq!(entries, DRAIN_PREFIX.each_ref().map(<[u8; 2]>::as_slice));
}

struct Root {
    initialized: Arc<AtomicUsize>,
}

impl Root {
    fn counting(initialized: &Arc<AtomicUsize>) -> Self {
        Self {
            initialized: Arc::clone(initialized),
        }
    }
}

#[bombay::behavior::behavior(addr = MailAddr, message = Never)]
impl Root {
    #[allow(
        clippy::unnecessary_wraps,
        reason = "the Behavior initialization contract returns its exact error type"
    )]
    fn init(&mut self) -> BehaviorActed<Self> {
        self.initialized.fetch_add(1, Ordering::SeqCst);
        Ok(Actions::cont())
    }

    #[allow(
        clippy::unused_self,
        reason = "the Behavior receive signature owns self"
    )]
    fn receive(&mut self, _: MailAddr, message: Never) -> BehaviorActed<Self> {
        match message {}
    }
}

/// Open an application with one counting root.
async fn counted(initialized: &Arc<AtomicUsize>) -> (RunningApp, ActorRef<StopOnShutdown<Root>>) {
    let mut app = within(App::begin().open())
        .await
        .expect("the application opens");
    let root = within(app.actor(Root::counting(initialized).stop_on_shutdown()))
        .await
        .expect("the root starts");
    let app = within(app.ready()).await.expect("the application is ready");
    (app, root)
}

/// The runtime destroyed every root started so far: only the test counts now.
fn assert_retired(initialized: &Arc<AtomicUsize>) {
    assert_eq!(Arc::strong_count(initialized), 1);
}

/// The loopback endpoint of `address`, whose router is built after the bind.
fn endpoint(address: SocketAddr) -> LocalIpcEndpoint {
    LocalIpcEndpoint::LoopbackV4Only {
        port: address.port(),
        policy: LoopbackIpcPolicy::default(),
    }
}

#[tokio::test]
async fn axum_router_is_built_from_the_bound_address_exactly_once() {
    let initialized = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&calls);
    let (app, root) = counted(&initialized).await;
    assert!(
        root.recipient().is_some(),
        "a single actor is reached through its exact recipient"
    );
    let stop = app.stop_handle();

    let served = within(app.serve_local_ipc(endpoint(ANY_LOOPBACK), move |bound| {
        observed.fetch_add(1, Ordering::SeqCst);
        assert!(matches!(
            bound,
            BoundLocalIpcAddr::LoopbackV4(address) if address.port() != 0
        ));
        stop.stop();
        // A repeated request stays the one retained stop.
        stop.stop();
        Router::new()
    }))
    .await;

    served.expect("a requested stop ends serving and the root retires clean");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(initialized.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn bind_failure_retires_the_application_and_does_not_build_the_router() {
    let occupied = listening(ANY_LOOPBACK).expect("test port binds");
    let address = occupied.local_addr().expect("bound address is available");
    let initialized = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&calls);

    let (app, _root) = counted(&initialized).await;
    let refused = within(app.serve_local_ipc(endpoint(address), move |_bound| {
        observed.fetch_add(1, Ordering::SeqCst);
        Router::new()
    }))
    .await;
    let Err(ServeError::LocalIpcBind {
        error: LocalIpcBindError::Io(error),
        shutdown: Ok(()),
    }) = refused
    else {
        panic!("the occupied endpoint must reject a second listener: {refused:?}");
    };
    assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_retired(&initialized);

    let (app, _root) = counted(&initialized).await;
    let refused = within(app.serve(address, Router::new())).await;
    let Err(ServeError::Bind {
        error,
        shutdown: Ok(()),
    }) = refused
    else {
        panic!("the occupied address must reject a second listener: {refused:?}");
    };
    assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
    assert_retired(&initialized);
    assert_eq!(initialized.load(Ordering::SeqCst), 2);
    drop(occupied);
}

#[tokio::test]
async fn startup_refusal_retires_the_earlier_actor_and_holds_no_listener() {
    let address = free_loopback_address();
    let initialized = Arc::new(AtomicUsize::new(0));

    let mut app = within(App::begin().open())
        .await
        .expect("the application opens");
    within(app.actor(Root::counting(&initialized).stop_on_shutdown()))
        .await
        .expect("the first registration starts");
    let refused = within(app.actor(Root::counting(&initialized).stop_on_shutdown())).await;
    let Err(StartupError::DuplicateActor { actor, started }) = refused else {
        panic!("the repeated registration must refuse startup");
    };
    assert_eq!(actor, core::any::type_name::<StopOnShutdown<Root>>());
    // The earlier registration was running, so its retirement is reported.
    assert_eq!(started.actors().len(), 1);
    assert_retired(&initialized);
    assert!(matches!(
        within(app.ready()).await,
        Err(StartupError::RolledBack)
    ));
    // The refused duplicate itself never ran.
    assert_eq!(initialized.load(Ordering::SeqCst), 1);
    let rebound = listening(address).expect("the refused startup holds no listener");
    assert_eq!(rebound.local_addr().ok(), Some(address));
}
