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
use std::cell::{Cell, RefCell};
use std::env::{self, VarError};
use std::fs;
use std::future::ready;
use std::io::{self, Read};
use std::mem;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::process::Command;
use std::thread;
use tokio::task;
use tokio::time::{Instant, sleep, timeout};

#[global_allocator]
static ALLOCATOR: dhat::Alloc = dhat::Alloc;

/// Batches run 1, this, and this plus 1 rounds against one fixed baseline.
const REPEATED_ROUNDS: usize = 16;
/// Peak concurrency first, so pools are not counted as growth.
const WARM_UP_ROUNDS: usize = REPEATED_ROUNDS + 1;
const QUIESCENCE_DEADLINE: Duration = Duration::from_secs(5);
/// The SDK finishes a handshake already in progress, even when cancelled, so
/// its socket lives until the 10 s transport open timeout.
const HANDSHAKE_EXPIRY: Duration = Duration::from_secs(20);
/// Heap growth allowed over the baseline. At most 64 bytes was measured on
/// aarch64-darwin.
const HEAP_GROWTH_BOUND_BYTES: usize = 1024;
/// Largest growth that is rechecked instead of refused. A Linux coverage run
/// grew 2 211 bytes in its last batch; the allocation has not been identified.
const RECHECKED_GROWTH_BOUND_BYTES: usize = 8 * 1024;
const QUIESCENCE_POLL: Duration = Duration::from_millis(20);
const STEADY_POLLS: usize = 10;
const ROLE: &str = "BOMBAY_STARTUP_BASELINE_ROLE";
const ISOLATED: &str = "isolated";
const COMPLETED: &str = "isolated startup baseline completed";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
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
    CancelledListeningPeer,
    PartialExportRollback,
}

#[derive(Clone, Copy)]
enum IsolationRole {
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

/// A dropped opening is torn down by a detached SDK task.
async fn quiesce(baseline: Baseline) -> Result<Baseline, Residue> {
    let started = Instant::now();
    loop {
        let observed = sample();
        let growth = observed.heap_bytes.saturating_sub(baseline.heap_bytes);
        if observed.open_fds <= baseline.open_fds && growth <= HEAP_GROWTH_BOUND_BYTES {
            return Ok(observed);
        }
        if started.elapsed() >= QUIESCENCE_DEADLINE {
            return Err(Residue { baseline, observed });
        }
        sleep(QUIESCENCE_POLL).await;
    }
}

/// The post-warm-up baseline, once both counts stop moving.
async fn settled() -> Baseline {
    let started = Instant::now();
    let mut previous = sample();
    let mut steady = 0;
    while steady < STEADY_POLLS {
        assert!(
            started.elapsed() < QUIESCENCE_DEADLINE,
            "the warm-up round never settled"
        );
        sleep(QUIESCENCE_POLL).await;
        let current = sample();
        steady = if current == previous { steady + 1 } else { 0 };
        previous = current;
    }
    previous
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

/// Only a client waits for its connection until the transport gives up; a
/// peer's open returns after the 500 ms scouting delay.
fn client_connecting(peer: &SilentPeer) -> Network {
    network(NetworkLayout::RouterClient {
        connect: endpoints(&Holder::Caller, vec![peer.locator()]),
    })
}

/// Drops a pending opening once it is inside the TLS handshake. The socket
/// closes at the transport timeout with or without cancellation, so this proves
/// that the caller can drop the opening, not that the handshake is cut short.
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

/// A peer binds its listener before connecting, so cancelling it must release
/// both. The opening is dropped inside the peer's 500 ms scouting delay.
async fn cancelled_listening_peer() -> (TcpStream, SocketAddr) {
    let peer = SilentPeer::bind();
    let listen = unused_address();
    let configuration = network(NetworkLayout::Peer {
        connect: Some(endpoints(&Holder::Caller, vec![peer.locator()])),
        listen: Some(endpoints(&Holder::Caller, vec![listen.to_string()])),
    });
    let application = Application::new(Counter::new().stop_on_shutdown());
    let mut opening = Box::pin(application.open_node(configuration));
    let stream = tokio::select! {
        _ = &mut opening => panic!("the opening finished before it was dropped"),
        stream = peer.accept_client_hello() => stream,
    };
    rebind(listen).expect_err("the pending opening holds its listener");
    tokio::select! {
        biased;
        _ = &mut opening => panic!("the opening finished before it was dropped"),
        () = ready(()) => {}
    }
    drop(opening);
    (stream, listen)
}

async fn released(listen: SocketAddr) {
    let started = Instant::now();
    while let Err(cause) = rebind(listen) {
        assert!(
            started.elapsed() < HANDSHAKE_EXPIRY,
            "the listener port stayed bound: {cause}"
        );
        sleep(QUIESCENCE_POLL).await;
    }
}

async fn cancelled_listening_peers(rounds: usize) {
    let mut openings = Vec::with_capacity(rounds);
    for _ in 0..rounds {
        openings.push(cancelled_listening_peer().await);
    }
    for (stream, listen) in openings {
        closed_by_opening(stream)
            .await
            .expect("the cancelled peer closes its handshaking socket");
        released(listen).await;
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
            Self::CancelledListeningPeer => cancelled_listening_peers(rounds).await,
            Self::PartialExportRollback => {
                for _ in 0..rounds {
                    partial_export_rollback().await;
                }
            }
        }
    }
}

/// Heap growth past the bound is rechecked once: from a new anchor, at least as
/// many rounds again as have already run, no more at once than the warm-up. A
/// container that grows by doubling reallocates within that, and so does a
/// steady leak; a one-time allocation stays flat. The batches that remain are
/// then held to the new anchor. A held descriptor is never rechecked.
async fn batches(run: impl AsyncFn(usize)) -> Result<(), Residue> {
    run(WARM_UP_ROUNDS).await;
    let baseline = settled().await;
    let mut completed = WARM_UP_ROUNDS;
    let mut remaining = [1, REPEATED_ROUNDS, REPEATED_ROUNDS + 1].into_iter();
    while let Some(rounds) = remaining.next() {
        run(rounds).await;
        completed += rounds;
        let Err(residue) = quiesce(baseline).await else {
            continue;
        };
        if residue.observed.open_fds > baseline.open_fds {
            return Err(residue);
        }
        let anchor = settled().await;
        let growth = anchor.heap_bytes.saturating_sub(baseline.heap_bytes);
        if anchor.open_fds > baseline.open_fds || growth > RECHECKED_GROWTH_BOUND_BYTES {
            return Err(residue);
        }
        println!("rechecking {residue:?} over {completed} rounds from {anchor:?}");
        for _ in 0..completed.div_ceil(WARM_UP_ROUNDS) {
            run(WARM_UP_ROUNDS).await;
        }
        quiesce(anchor).await?;
        for rounds in remaining.by_ref() {
            run(rounds).await;
            quiesce(anchor).await?;
        }
    }
    Ok(())
}

async fn leaks_nothing(failure: StartupFailure) {
    let _profiler = dhat::Profiler::builder().testing().build();
    batches(async |rounds| failure.run(rounds).await)
        .await
        .unwrap_or_else(|residue| panic!("{failure:?} left resources behind: {residue:?}"));
}

/// Inversions of the batch rule, and the one shape it must accept.
async fn the_batch_rule_separates_leaks_from_one_allocation() {
    let _profiler = dhat::Profiler::builder().testing().build();

    batches(async |rounds| {
        for _ in 0..rounds {
            vec![0_u8; 64].leak();
        }
    })
    .await
    .expect_err("a steady leak of 64 bytes per round");

    let retained = RefCell::new(Vec::new());
    batches(async |rounds| {
        for _ in 0..rounds {
            retained.borrow_mut().push([0_u8; 128]);
        }
    })
    .await
    .expect_err("a leak into a growing container");

    let held = RefCell::new(Vec::with_capacity(8 * WARM_UP_ROUNDS));
    batches(async |rounds| {
        for _ in 0..rounds {
            held.borrow_mut()
                .push(fs::File::open("/dev/null").expect("a descriptor"));
        }
    })
    .await
    .expect_err("a descriptor held per round");

    // Round 40 falls in the last batch, as the Linux observation did.
    let completed = Cell::new(0);
    allocating(&completed, &[40], 2_211)
        .await
        .expect("one late allocation");
    assert!(
        completed.get() > 2 * 40,
        "the late allocation was rechecked"
    );

    let completed = Cell::new(0);
    allocating(&completed, &[40], RECHECKED_GROWTH_BOUND_BYTES + 1)
        .await
        .expect_err("one allocation above the recheck ceiling");
    assert_eq!(completed.get(), 3 * WARM_UP_ROUNDS, "it was not rechecked");

    // Round 60 falls inside the recheck.
    let completed = Cell::new(0);
    allocating(&completed, &[40, 60], 2_211)
        .await
        .expect_err("a second allocation during the recheck");
}

/// Retains `bytes` once at each of the named rounds.
async fn allocating(completed: &Cell<usize>, at: &[usize], bytes: usize) -> Result<(), Residue> {
    batches(async |rounds| {
        for _ in 0..rounds {
            completed.set(completed.get() + 1);
            if at.contains(&completed.get()) {
                vec![0_u8; bytes].leak();
            }
        }
    })
    .await
}

/// Descriptor and heap counts are process-wide, so each measurement owns a process.
fn isolate(test: &str) -> IsolationRole {
    match env::var(ROLE) {
        Ok(value) if value == ISOLATED => return IsolationRole::Isolated,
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
    IsolationRole::Launcher
}

macro_rules! isolated_baseline {
    ($name:ident, $body:expr) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $name() {
            match isolate(stringify!($name)) {
                IsolationRole::Launcher => {}
                IsolationRole::Isolated => {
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
    cancelled_listening_peers_return_to_the_baseline,
    leaks_nothing(StartupFailure::CancelledListeningPeer)
);
isolated_baseline!(
    partial_export_rollbacks_return_to_the_baseline,
    leaks_nothing(StartupFailure::PartialExportRollback)
);
isolated_baseline!(
    the_baseline_check_separates_leaks_from_one_allocation,
    the_batch_rule_separates_leaks_from_one_allocation()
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
    // Probe by connecting: binding would race the SDK's single bind attempt.
    while TcpStream::connect(listen).is_err() {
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
    released(listen).await;
}

#[expect(
    clippy::disallowed_methods,
    reason = "the inversion needs the SDK handle the adapter keeps private"
)]
/// Inversion: forgetting the SDK handle skips its closing `Drop`, and the same
/// checks that pass for a dropped handle must report what stays held.
async fn forgotten_opening_is_detected() {
    let _profiler = dhat::Profiler::builder().testing().build();
    dropped_opening().await;
    let baseline = settled().await;
    dropped_opening().await;
    quiesce(baseline)
        .await
        .expect("a dropped opening releases its resources");
    let listen = unused_address();
    let opening = zenoh::open(native_listener(listen)).start();
    bound(listen).await;
    mem::forget(opening);
    let residue = quiesce(baseline)
        .await
        .expect_err("the descriptor check detects the forgotten opening");
    println!("forgotten opening residue: {residue:?}");
    assert!(residue.observed.open_fds > residue.baseline.open_fds);
    let port = rebind(listen).expect_err("the forgotten opening keeps its listener");
    assert_eq!(port.kind(), io::ErrorKind::AddrInUse);
}
