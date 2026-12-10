//! Repeated startup refusals and cancellations return to a process resource baseline.
#![cfg(feature = "remote")]

#[path = "../../../examples/counter/src/counter.rs"]
mod counter;
mod network_support;

use bombay::Application;
use bombay::actors::ActorExt;
use bombay::behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, Births, ChildChoice,
    ChildCreationOutcome, ChildHead, ChildOccurrence, ChildRole, CreateChild, CreationEvent,
    CreationSequence, CreationSettlement, CreationSettlements, Creations, DeclaredChildOccurrence,
    EstablishedActor, EstablishedDelivery, EstablishedRecipient, InitializationTurn,
    ItemSettlement, MessageProtocol, Never, Protocol, SettledItem, Step,
};
use bombay::prelude::{MailAddr, StopOnShutdown};
use bombay::remote::{
    Attempt, CallbackExportInputs, Export, ExportError, ExportLimits, Network, NetworkLayout,
    NodeOpenError, NodeParts, NodeStartupRefusal, json, key, submission,
};
use communication::TrySendError;
use core::convert::Infallible;
use core::time::Duration;
use counter::{Counter, CounterMessage};
use network_support::certificates::{self, Holder, endpoints};
use network_support::network::{network, reserve_listener};
use std::env::{self, VarError};
use std::fs;
use std::io::{self, Read};
use std::mem;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::process::Command;
use std::thread;
use tokio::task;
use tokio::time::{Instant, sleep, timeout};

#[global_allocator]
static ALLOCATOR: dhat::Alloc = dhat::Alloc;

/// Rounds run as 1, this, and this plus 1 against one fixed baseline.
const REPEATED_ROUNDS: usize = 16;
const QUIESCENCE_DEADLINE: Duration = Duration::from_secs(5);
/// The SDK finishes a handshake already in progress, even when cancelled, so
/// its socket lives until the 10 s transport open timeout.
const HANDSHAKE_EXPIRY: Duration = Duration::from_secs(20);
const QUIESCENCE_POLL: Duration = Duration::from_millis(20);
const STEADY_POLLS: usize = 10;
const ROLE: &str = "BOMBAY_STARTUP_BASELINE_ROLE";
const ISOLATED: &str = "isolated";
const COMPLETED: &str = "isolated startup baseline completed";

#[derive(Clone, Copy, Debug)]
struct Baseline {
    open_fds: usize,
    heap_bytes: usize,
}

#[derive(Debug)]
struct Residue {
    baseline: Baseline,
    observed: Baseline,
}

#[derive(Clone, Copy, Debug)]
enum StartupFailure {
    TlsRefusal,
    BindRefusal,
    CancelledMidHandshake,
    PartialExportRollback,
}

#[derive(Clone, Copy)]
enum ProcessRole {
    Launcher,
    Isolated,
}

fn open_fds() -> usize {
    fs::read_dir("/dev/fd")
        .expect("the process descriptor directory")
        .count()
}

fn sample() -> Baseline {
    Baseline {
        open_fds: open_fds(),
        heap_bytes: dhat::HeapStats::get().curr_bytes,
    }
}

/// The SDK tears a dropped or refused session down in a detached task.
async fn quiesce(baseline: Baseline, heap_bound: usize) -> Result<Baseline, Residue> {
    let started = Instant::now();
    loop {
        let observed = sample();
        let growth = observed.heap_bytes.saturating_sub(baseline.heap_bytes);
        if observed.open_fds == baseline.open_fds && growth <= heap_bound {
            return Ok(observed);
        }
        if started.elapsed() >= QUIESCENCE_DEADLINE {
            return Err(Residue { baseline, observed });
        }
        sleep(QUIESCENCE_POLL).await;
    }
}

/// The post-warm-up baseline, once the descriptor count stops moving.
async fn settled() -> Baseline {
    let started = Instant::now();
    let mut previous = open_fds();
    let mut steady = 0;
    while steady < STEADY_POLLS {
        assert!(
            started.elapsed() < QUIESCENCE_DEADLINE,
            "the warm-up round never settled"
        );
        sleep(QUIESCENCE_POLL).await;
        let current = open_fds();
        steady = if current == previous { steady + 1 } else { 0 };
        previous = current;
    }
    sample()
}

fn rebind(address: SocketAddr) -> io::Result<()> {
    TcpListener::bind(address).map(drop)
}

fn unused_address() -> SocketAddr {
    reserve_listener()
        .local_addr()
        .expect("the reserved listener address")
}

fn listening_at(address: SocketAddr) -> Network {
    network(NetworkLayout::Peer {
        connect: None,
        listen: Some(endpoints(&Holder::Recipient, vec![address.to_string()])),
    })
}

fn mismatched_key_at(address: SocketAddr) -> Network {
    let mut listen = endpoints(&Holder::Recipient, vec![address.to_string()]);
    listen.private_key = endpoints(&Holder::Caller, Vec::new()).private_key;
    network(NetworkLayout::Peer {
        connect: None,
        listen: Some(listen),
    })
}

async fn refused_open(configuration: Network) -> NodeStartupRefusal {
    let application = Application::new(Counter::new().stop_on_shutdown());
    let opening = timeout(QUIESCENCE_DEADLINE, application.open_node(configuration))
        .await
        .expect("a refused startup finishes");
    match opening {
        Ok(_) => panic!("the startup must be refused"),
        Err(NodeOpenError { cause, .. }) => cause,
    }
}

async fn tls_refusal() {
    let address = unused_address();
    let cause = refused_open(mismatched_key_at(address)).await;
    assert!(
        matches!(cause, NodeStartupRefusal::Open { .. }),
        "a mismatched key is a native open refusal: {cause}"
    );
    rebind(address).expect("the refused TLS listener port is free");
}

async fn bind_refusal() {
    let holder = reserve_listener();
    let address = holder.local_addr().expect("the held listener address");
    let cause = refused_open(listening_at(address)).await;
    assert!(
        matches!(cause, NodeStartupRefusal::Open { .. }),
        "a held port is a native open refusal: {cause}"
    );
    drop(holder);
    rebind(address).expect("only the fixture held the refused port");
}

/// A peer that accepts TCP and never answers the TLS `ClientHello`.
struct SilentPeer {
    listener: TcpListener,
    address: SocketAddr,
}

impl SilentPeer {
    /// The TLS client refuses a bracketed IPv6 address as its server name.
    fn locator(&self) -> String {
        format!("localhost:{}", self.address.port())
    }

    fn bind() -> Self {
        let listener = reserve_listener();
        let address = listener.local_addr().expect("the silent peer address");
        Self { listener, address }
    }

    async fn accept_client_hello(self) -> TcpStream {
        let accepting = task::spawn_blocking(move || {
            let mut stream = accept_within_deadline(&self.listener);
            stream
                .set_read_timeout(Some(HANDSHAKE_EXPIRY))
                .expect("a bounded handshake read");
            let mut record = [0_u8; 1];
            stream
                .read_exact(&mut record)
                .expect("the opening sends its ClientHello");
            assert_eq!(record, [0x16], "a TLS handshake record");
            stream
        });
        accepting.await.expect("the accepting task joins")
    }
}

/// A blocking `accept` would hold the runtime open after a failed assertion.
fn accept_within_deadline(listener: &TcpListener) -> TcpStream {
    listener
        .set_nonblocking(true)
        .expect("a pollable silent peer");
    let started = std::time::Instant::now();
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream
                    .set_nonblocking(false)
                    .expect("a blocking handshake stream");
                return stream;
            }
            Err(cause) if cause.kind() == io::ErrorKind::WouldBlock => {
                assert!(
                    started.elapsed() < QUIESCENCE_DEADLINE,
                    "the opening never connected"
                );
                thread::sleep(QUIESCENCE_POLL);
            }
            Err(cause) => panic!("the silent peer accept failed: {cause}"),
        }
    }
}

/// Reads the rest of the handshake until the opening's socket closes.
async fn closed_by_opening(mut stream: TcpStream) -> io::Result<()> {
    task::spawn_blocking(move || stream.read_to_end(&mut Vec::new()).map(drop))
        .await
        .expect("the draining task joins")
}

/// Only a client waits for its connection; a peer's open returns at once.
fn client_connecting(peer: &SilentPeer) -> Network {
    network(NetworkLayout::RouterClient {
        connect: endpoints(&Holder::Caller, vec![peer.locator()]),
    })
}

/// Drops a pending opening once it is inside the TLS handshake.
async fn cancelled_mid_handshake() -> TcpStream {
    let peer = SilentPeer::bind();
    let configuration = client_connecting(&peer);
    let application = Application::new(Counter::new().stop_on_shutdown());
    let mut opening = Box::pin(application.open_node(configuration));
    let stream = tokio::select! {
        _ = &mut opening => panic!("the opening finished against a silent peer"),
        stream = peer.accept_client_hello() => stream,
    };
    drop(opening);
    stream
}

/// The cancellations are issued back to back so their expiries overlap.
async fn cancelled_handshakes(rounds: usize) {
    let mut streams = Vec::with_capacity(rounds);
    for _ in 0..rounds {
        streams.push(cancelled_mid_handshake().await);
    }
    for stream in streams {
        closed_by_opening(stream)
            .await
            .expect("the cancelled opening closes its handshaking socket");
    }
}

type Child = StopOnShutdown<Counter>;
type Children = ChildChoice<Child, Never>;
type ChildCreations = <Births<Children> as CreationSettlements<MailAddr>>::Settlements;
type Published = MessageProtocol<MailAddr, Vec<EstablishedActor<Child>>>;

/// Two exports need two distinct actors; one target is refused before declaration.
#[derive(Default)]
struct Pair {
    established: Vec<EstablishedActor<Child>>,
    creations: Vec<ChildCreations>,
}

struct CounterChild;

impl ChildRole<Pair> for CounterChild {
    type Child = Child;
    type Position = ChildHead;
}

impl ChildOccurrence<Pair> for CounterChild {
    type Resolution = DeclaredChildOccurrence;
}

impl Protocol for Pair {
    type Addr = MailAddr;
    type Msg = EstablishedRecipient<Published>;
}

impl BehaviorBase for Pair {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for Pair {
    type Protocol = Self;
    type Event = CreationEvent<MailAddr, Children, EstablishedRecipient<Published>>;
    type Sends = Vec<EstablishedDelivery<Published>>;
    type Ph = Never;
    type Error = Never;
    type Birth = Births<Children>;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        let mut sequence = CreationSequence::new();
        let first = sequence.issue().expect("two child IDs fit");
        let second = sequence.issue().expect("two child IDs fit");
        Ok(Actions::create(
            Creations::one(CreateChild::birth(
                first,
                Children::Head(Counter::new().stop_on_shutdown()),
            ))
            .and(CreateChild::birth(
                second,
                Children::Head(Counter::new().stop_on_shutdown()),
            )),
        ))
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            CreationEvent::Settlements(settled) => {
                let original = settled.into_settlement();
                if let CreationSettlement::Settled(children) = &original {
                    for child in children {
                        if let SettledItem::Attempted(ItemSettlement::Accepted(
                            ChildChoice::Head(ChildCreationOutcome::Established(committed)),
                        )) = child
                        {
                            self.established.push(committed.actor());
                        }
                    }
                }
                self.creations.push(original);
                Ok(Actions::cont())
            }
            CreationEvent::User(request) => Ok(Actions::new(
                vec![EstablishedDelivery::new(
                    request.message,
                    self.established.clone(),
                )],
                Creations::empty(),
                Step::Continue,
            )),
        }
    }
}

bombay::topology! {
    pair_topology {
        root: Pair { Counter(CounterChild) => counter; }
        counter {}
    }
}

/// No query is ever sent, so every callback only has to refuse.
fn refuse<Value>() -> io::Result<Value> {
    Err(io::Error::from(io::ErrorKind::Unsupported))
}

async fn partial_export_rollback() {
    let verify = async |_: &[u8], _: &[u8]| refuse::<()>();
    let protect = async |_: &[u8], (): &()| refuse::<Box<[u8]>>();
    let current = |(): &(), _: &str, _: MailAddr| refuse::<()>();
    let export = |key: &str| {
        Export::new(
            CallbackExportInputs {
                key: key.to_owned(),
                limits: ExportLimits::standard(),
                json_limits: json::Limits::standard(),
                decode: |_: &[u8]| refuse::<()>(),
                verify: &verify,
                protect: &protect,
                same_request: |(): &(), (): &()| true,
                current_request: &current,
                current_reply: &current,
            },
            submission(
                |()| Ok::<_, ()>(|| CounterMessage::Increment),
                |(): &(), _: &Attempt<Result<(), TrySendError<CounterMessage>>>| {
                    refuse::<Box<[u8]>>()
                },
            ),
        )
    };
    let address = unused_address();
    let scope = bombay::ApplicationScope::new();
    let node = scope
        .with_topology(
            Pair::default().stop_on_shutdown(),
            pair_topology::Topology::new(),
        )
        .open_node(listening_at(address))
        .await
        .unwrap_or_else(|NodeOpenError { cause, .. }| panic!("the exporting Node opens: {cause}"));
    rebind(address).expect_err("the open Node holds its listener");
    let mut node = node.exports(
        (
            export("bombay/baseline/declared"),
            export("bombay//refused"),
        ),
        async |application| {
            let mut published = application
                .external::<Published>()
                .expect("a publication endpoint");
            let requested = published
                .send(
                    &application.root().established_recipient(),
                    published.recipient(),
                )
                .await;
            assert!(requested.is_ok(), "the root admits the publication request");
            let children = published.receive().await.expect("both children").message;
            let Ok([first, second]) = <[_; 2]>::try_from(children) else {
                panic!("two established children");
            };
            Ok::<_, Infallible>((first, second))
        },
    );
    let outcome = timeout(
        QUIESCENCE_DEADLINE,
        node.run_with(|_| async { panic!("a refused declaration must not invoke Work") }),
    )
    .await
    .expect("the refused Node run joins")
    .unwrap_or_else(|_| panic!("the host accepts execution"));
    drop(outcome);
    let NodeParts {
        exports: (declared, refused),
        binding,
        close,
        execution_poll_panic,
        execution_disposal_panic,
        withdrawal_poll_panic,
        withdrawal_disposal_panic,
    } = node
        .into_parts()
        .unwrap_or_else(|_| panic!("the refused Node bound and closed"));
    assert!(matches!(binding, Some(Ok(_))));
    close.expect("the native session closes");
    assert!(execution_poll_panic.is_none() && execution_disposal_panic.is_none());
    assert!(withdrawal_poll_panic.is_none() && withdrawal_disposal_panic.is_none());
    let (_, _, startup, withdrawal, _, _) = declared.into_parts();
    assert!(matches!(startup, Some(Ok(()))), "{startup:?}");
    assert!(matches!(withdrawal, Some(Ok(()))), "{withdrawal:?}");
    let (_, _, startup, withdrawal, _, _) = refused.into_parts();
    let Some(Err(ExportError::Declaration { cause })) = startup else {
        panic!("the second declaration is refused: {startup:?}");
    };
    assert_eq!(
        cause.downcast_ref::<key::Error>(),
        Some(&key::Error::EmptySegment)
    );
    assert!(withdrawal.is_none(), "{withdrawal:?}");
    rebind(address).expect("the closed Node released its listener port");
}

impl StartupFailure {
    /// Twice the largest growth measured over 1, 16 and 17 rounds on
    /// aarch64-darwin: 320, 320, 32 155 and 3 928 bytes.
    const fn heap_growth_bound(self) -> usize {
        match self {
            Self::TlsRefusal | Self::BindRefusal => 640,
            Self::CancelledMidHandshake => 64_310,
            Self::PartialExportRollback => 7_856,
        }
    }

    async fn run(self, rounds: usize) {
        match self {
            Self::TlsRefusal => {
                for _ in 0..rounds {
                    tls_refusal().await;
                }
            }
            Self::BindRefusal => {
                for _ in 0..rounds {
                    bind_refusal().await;
                }
            }
            Self::CancelledMidHandshake => cancelled_handshakes(rounds).await,
            Self::PartialExportRollback => {
                for _ in 0..rounds {
                    partial_export_rollback().await;
                }
            }
        }
    }
}

async fn repeat(failure: StartupFailure, baseline: Baseline, rounds: usize) {
    failure.run(rounds).await;
    let observed = quiesce(baseline, failure.heap_growth_bound())
        .await
        .unwrap_or_else(|residue| panic!("{failure:?} left resources behind: {residue:?}"));
    println!(
        "{failure:?} rounds={rounds} fds={}->{} heap={}->{} delta={}",
        baseline.open_fds,
        observed.open_fds,
        baseline.heap_bytes,
        observed.heap_bytes,
        observed.heap_bytes.cast_signed() - baseline.heap_bytes.cast_signed(),
    );
}

async fn leaks_nothing(failure: StartupFailure) {
    let _profiler = dhat::Profiler::builder().testing().build();
    failure.run(1).await;
    let baseline = settled().await;
    for rounds in [1, REPEATED_ROUNDS, REPEATED_ROUNDS + 1] {
        repeat(failure, baseline, rounds).await;
    }
}

/// Descriptor and heap counts are process-wide, so each measurement owns a process.
fn isolate(test: &str) -> ProcessRole {
    match env::var(ROLE) {
        Ok(value) if value == ISOLATED => return ProcessRole::Isolated,
        Err(VarError::NotPresent) => {}
        other => panic!("unknown baseline process role: {other:?}"),
    }
    let output = Command::new(env::current_exe().expect("the owning test executable"))
        .args([test, "--exact", "--test-threads=1", "--nocapture"])
        .env(ROLE, ISOLATED)
        .output()
        .expect("the isolated measurement runs");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    print!("{stdout}");
    eprint!("{stderr}");
    assert!(output.status.success(), "{:?}", output.status);
    assert_eq!(stdout.matches("running 1 test").count(), 1);
    assert_eq!(stdout.matches(COMPLETED).count(), 1);
    ProcessRole::Launcher
}

macro_rules! isolated_baseline {
    ($name:ident, $body:expr) => {
        #[tokio::test(flavor = "multi_thread")]
        async fn $name() {
            match isolate(stringify!($name)) {
                ProcessRole::Launcher => {}
                ProcessRole::Isolated => {
                    $body.await;
                    println!("{COMPLETED}");
                }
            }
        }
    };
}

isolated_baseline!(
    tls_refusals_return_to_the_baseline,
    leaks_nothing(StartupFailure::TlsRefusal)
);
isolated_baseline!(
    bind_refusals_return_to_the_baseline,
    leaks_nothing(StartupFailure::BindRefusal)
);
isolated_baseline!(
    cancelled_handshakes_return_to_the_baseline,
    leaks_nothing(StartupFailure::CancelledMidHandshake)
);
isolated_baseline!(
    partial_export_rollbacks_return_to_the_baseline,
    leaks_nothing(StartupFailure::PartialExportRollback)
);
isolated_baseline!(
    a_forgotten_opening_fails_the_baseline_check,
    forgotten_opening_is_detected()
);

fn native_listener(listen: SocketAddr) -> zenoh::Config {
    let directory = certificates::directory();
    let file = |name: &str| format!("\"{}\"", directory.join(name).display());
    let mut config = zenoh::Config::default();
    for (path, value) in [
        ("mode", "\"peer\"".to_owned()),
        ("scouting/multicast/enabled", "false".to_owned()),
        ("listen/endpoints", format!("[\"tls/{listen}\"]")),
        ("transport/link/tls/enable_mtls", "true".to_owned()),
        (
            "transport/link/tls/root_ca_certificate",
            file("root-ca.pem"),
        ),
        (
            "transport/link/tls/listen_certificate",
            file("caller-certificate.pem"),
        ),
        (
            "transport/link/tls/listen_private_key",
            file("caller-private-key.pem"),
        ),
    ] {
        config
            .insert_json5(path, &value)
            .unwrap_or_else(|cause| panic!("native setting {path}: {cause}"));
    }
    config
}

async fn bound(listen: SocketAddr) {
    let started = Instant::now();
    while rebind(listen).is_ok() {
        assert!(
            started.elapsed() < QUIESCENCE_DEADLINE,
            "the opening never bound its listener"
        );
        sleep(QUIESCENCE_POLL).await;
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "the inversion needs the SDK handle the adapter keeps private"
)]
async fn dropped_opening() {
    let listen = unused_address();
    let opening = zenoh::open(native_listener(listen)).start();
    bound(listen).await;
    drop(opening);
}

#[expect(
    clippy::disallowed_methods,
    reason = "the inversion needs the SDK handle the adapter keeps private"
)]
/// Inversion: forgetting the SDK handle skips its closing `Drop`, and the same
/// checks that pass for a dropped handle must report what stays held.
async fn forgotten_opening_is_detected() {
    let _profiler = dhat::Profiler::builder().testing().build();
    let heap_bound = StartupFailure::CancelledMidHandshake.heap_growth_bound();
    dropped_opening().await;
    let baseline = settled().await;
    dropped_opening().await;
    quiesce(baseline, heap_bound)
        .await
        .expect("a dropped opening releases its resources");
    let listen = unused_address();
    let opening = zenoh::open(native_listener(listen)).start();
    bound(listen).await;
    mem::forget(opening);
    let residue = quiesce(baseline, heap_bound)
        .await
        .expect_err("the descriptor check detects the forgotten opening");
    println!("forgotten opening residue: {residue:?}");
    assert!(residue.observed.open_fds > residue.baseline.open_fds);
    let port = rebind(listen).expect_err("the forgotten opening keeps its listener");
    assert_eq!(port.kind(), io::ErrorKind::AddrInUse);
}
