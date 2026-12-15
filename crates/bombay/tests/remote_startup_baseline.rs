//! Repeated `App::start` refusals and cancellations return to a process resource baseline.
#![cfg(feature = "remote")]

#[path = "network_support/baseline.rs"]
mod baseline;
mod network_support;

use baseline::{QUIESCENCE_POLL, Residue, Schedule, batches, isolated_baseline, quiesce};
use bombay::remote::{
    CallOutput, DeploymentId, DispatchError, InboundCall, MeshIdentity, MeshStartupError, Network,
    NetworkLayout, NodeAid, OperationPermission, RemoteActor, RemoteCaller, TransportStartupError,
    key,
};
use bombay::testing::SimulatedMeshIdentity;
use bombay::{ActorFailureAssessment, ActorRef, App, RetirementAssessment, StartupError};
use core::cell::{Cell, RefCell};
use core::future::{Future, ready};
use core::mem;
use core::time::Duration;
use network_support::certificates::{self, Holder, endpoints};
use network_support::network::{network, reserve_listener};
use std::fs;
use std::io::{self, Read};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::thread;
use tokio::task;
use tokio::time::{Instant, sleep, timeout};

#[global_allocator]
static ALLOCATOR: dhat::Alloc = dhat::Alloc;

const HOST: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECRET: u64 = 0x5eed;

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
/// Largest growth that is rechecked instead of refused. Linux coverage runs
/// grew ~2.2 KiB once mid-batch (including `parking_lot_core`'s global hash
/// table doubling from 16 to 32 buckets); one-time growth under this ceiling is
/// rechecked over doubled rounds while steady leaks still fail.
const RECHECKED_GROWTH_BOUND_BYTES: usize = 8 * 1024;

const SCHEDULE: Schedule = Schedule {
    repeated_rounds: REPEATED_ROUNDS,
    warm_up_rounds: WARM_UP_ROUNDS,
    heap_growth_bytes: HEAP_GROWTH_BOUND_BYTES,
    rechecked_growth_bytes: RECHECKED_GROWTH_BOUND_BYTES,
    deadline: QUIESCENCE_DEADLINE,
};

/// Positive-control schedule for the forgotten-opening inversion: same heap
/// and recheck bounds as [`SCHEDULE`], with fewer rounds per batch.
const DROPPED_OPENING_SCHEDULE: Schedule = Schedule {
    repeated_rounds: 2,
    warm_up_rounds: 2,
    heap_growth_bytes: HEAP_GROWTH_BOUND_BYTES,
    rechecked_growth_bytes: RECHECKED_GROWTH_BOUND_BYTES,
    deadline: QUIESCENCE_DEADLINE,
};

#[derive(Default)]
struct Counter {
    value: u64,
}

#[bombay::actor(remote)]
impl Counter {
    const fn value(&self) -> u64 {
        self.value
    }
}

#[derive(Default)]
struct First {
    value: u64,
}

#[bombay::actor(remote)]
impl First {
    const fn value(&self) -> u64 {
        self.value
    }
}

/// Passes `App::check` and `ProtocolName::try_from`, then fails `actor_key` with `EmptySegment`.
#[derive(Default)]
struct InvalidRouteActor {
    value: u64,
}

#[bombay::actor]
impl InvalidRouteActor {
    const fn value(&self) -> u64 {
        self.value
    }
}

#[derive(Clone)]
struct InvalidRouteClient;

impl<Id: MeshIdentity> From<RemoteCaller<Id>> for InvalidRouteClient {
    fn from(_caller: RemoteCaller<Id>) -> Self {
        Self
    }
}

impl RemoteActor for InvalidRouteActor {
    const PROTOCOL: &'static str = "bad//route";
    type RemoteClient<Id: MeshIdentity> = InvalidRouteClient;

    fn operation_permission(_method: &str) -> Option<OperationPermission> {
        None
    }

    fn dispatch(
        _actor: &ActorRef<Self>,
        call: InboundCall,
    ) -> impl Future<Output = Result<CallOutput, DispatchError>> + Send + '_ {
        ready(Err(DispatchError::UnknownMethod(call.method().into())))
    }
}

#[derive(Clone, Copy, Debug)]
enum StartupFailure {
    TlsRefusal,
    BindRefusal,
    CancelledMidHandshake,
    CancelledListeningPeer,
    PartialExposureRollback,
}

struct CancelledPeer {
    stream: TcpStream,
    listen: SocketAddr,
}

fn aid(qb64: &str) -> NodeAid {
    qb64.parse().expect("a valid test node AID")
}

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("startup-baseline")).expect("a valid test deployment")
}

fn test_identity(configuration: Network) -> SimulatedMeshIdentity {
    SimulatedMeshIdentity::new(aid(HOST), deployment(), configuration, SECRET)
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

async fn refused_open(configuration: Network) -> TransportStartupError {
    let opening = timeout(
        QUIESCENCE_DEADLINE,
        App::new()
            .test_identity(test_identity(configuration))
            .actor(Counter::default().expose())
            .start(),
    )
    .await
    .expect("a refused startup finishes");
    match opening {
        Ok(_) => panic!("the startup must be refused"),
        Err(StartupError::Mesh {
            error: MeshStartupError::Transport(cause),
            started,
        }) => {
            assert!(
                started.actors().is_empty(),
                "no actor starts before mesh open succeeds"
            );
            cause
        }
        Err(other) => panic!("expected transport startup refusal, got: {other:?}"),
    }
}

async fn tls_refusal() {
    let address = unused_address();
    let cause = refused_open(mismatched_key_at(address)).await;
    assert!(
        matches!(cause, TransportStartupError::Open { .. }),
        "a mismatched key is a native open refusal: {cause}"
    );
    rebind(address).expect("the refused TLS listener port is free");
}

async fn bind_refusal() {
    let holder = reserve_listener();
    let address = holder.local_addr().expect("the held listener address");
    let cause = refused_open(listening_at(address)).await;
    assert!(
        matches!(cause, TransportStartupError::Open { .. }),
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
    network(NetworkLayout::Client {
        connect: endpoints(&Holder::Caller, vec![peer.locator()]),
    })
}

/// Drops a pending opening once it is inside the TLS handshake. The socket
/// closes at the transport timeout with or without cancellation, so this proves
/// that the caller can drop the opening, not that the handshake is cut short.
async fn cancelled_mid_handshake() -> TcpStream {
    let peer = SilentPeer::bind();
    let configuration = client_connecting(&peer);
    let mut opening = Box::pin(
        App::new()
            .test_identity(test_identity(configuration))
            .actor(Counter::default().expose())
            .start(),
    );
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
/// both. The SDK opens on its own executor and, since the silent peer never
/// meets its start conditions, returns after the 500 ms scouting delay whether
/// or not the `ClientHello` was sent. So the opening is polled exactly once:
/// everything before the SDK spawn is synchronous, so that `Pending` poll
/// started it, and, never polled again, it is pending when dropped. If the SDK
/// session has opened by then, the drop closes it instead of cancelling the
/// open; both must release the listener and the handshaking socket.
async fn cancelled_listening_peer() -> CancelledPeer {
    let peer = SilentPeer::bind();
    let listen = unused_address();
    let configuration = network(NetworkLayout::Peer {
        connect: Some(endpoints(&Holder::Caller, vec![peer.locator()])),
        listen: Some(endpoints(&Holder::Caller, vec![listen.to_string()])),
    });
    let mut opening = Box::pin(
        App::new()
            .test_identity(test_identity(configuration))
            .actor(Counter::default().expose())
            .start(),
    );
    tokio::select! {
        biased;
        started = &mut opening => {
            panic!("the opening finished on its first poll: {:?}", started.err())
        }
        () = ready(()) => {}
    }
    let stream = peer.accept_client_hello().await;
    let held_port = rebind(listen).expect_err("the pending opening holds its listener");
    assert_eq!(held_port.kind(), io::ErrorKind::AddrInUse);
    drop(opening);
    CancelledPeer { stream, listen }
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
    for CancelledPeer { stream, listen } in openings {
        closed_by_opening(stream)
            .await
            .expect("the cancelled peer closes its handshaking socket");
        released(listen).await;
    }
}

async fn partial_exposure_rollback() {
    let address = unused_address();
    let refused = timeout(
        QUIESCENCE_DEADLINE,
        App::new()
            .test_identity(test_identity(listening_at(address)))
            .actor(First::default().expose())
            .actor(InvalidRouteActor::default().expose())
            .start(),
    )
    .await
    .expect("a refused partial exposure finishes");
    let Err(StartupError::Mesh { error, started }) = refused else {
        panic!("the second exposure must be refused");
    };
    assert!(
        matches!(error, MeshStartupError::Key(key::Error::EmptySegment)),
        "the second exposure is refused by key validation: {error:?}"
    );
    assert_eq!(
        started.actors().len(),
        2,
        "both started actors retired during rollback"
    );
    let assessment = started.assessment();
    assert_eq!(
        assessment.retirement(),
        RetirementAssessment::Established,
        "rolled-back actors established clean retirement"
    );
    assert_eq!(
        assessment.failures(),
        ActorFailureAssessment::NoFailuresFound,
        "rolled-back actors retired without failure"
    );
    rebind(address).expect("the rolled-back mesh released its listener port");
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
            Self::PartialExposureRollback => {
                for _ in 0..rounds {
                    partial_exposure_rollback().await;
                }
            }
        }
    }
}

async fn leaks_nothing(failure: StartupFailure) {
    let _profiler = dhat::Profiler::builder().testing().build();
    let _baseline = batches(&SCHEDULE, async |rounds| failure.run(rounds).await)
        .await
        .unwrap_or_else(|residue| panic!("{failure:?} left resources behind: {residue:?}"));
}

/// Retains `bytes` once at each of the named rounds.
async fn allocating(completed: &Cell<usize>, at: &[usize], bytes: usize) -> Result<(), Residue> {
    batches(&SCHEDULE, async |rounds| {
        for _ in 0..rounds {
            completed.set(completed.get() + 1);
            if at.contains(&completed.get()) {
                vec![0_u8; bytes].leak();
            }
        }
    })
    .await
    .map(|_| ())
}

/// Inversions of the batch rule, and the one shape it must accept.
async fn the_batch_rule_separates_leaks_from_one_allocation() {
    let _profiler = dhat::Profiler::builder().testing().build();

    batches(&SCHEDULE, async |rounds| {
        for _ in 0..rounds {
            vec![0_u8; 64].leak();
        }
    })
    .await
    .expect_err("a steady leak of 64 bytes per round");

    let retained = RefCell::new(Vec::new());
    batches(&SCHEDULE, async |rounds| {
        for _ in 0..rounds {
            retained.borrow_mut().push([0_u8; 128]);
        }
    })
    .await
    .expect_err("a leak into a growing container");

    let held = RefCell::new(Vec::with_capacity(8 * WARM_UP_ROUNDS));
    batches(&SCHEDULE, async |rounds| {
        for _ in 0..rounds {
            held.borrow_mut()
                .push(fs::File::open("/dev/null").expect("a descriptor"));
        }
    })
    .await
    .expect_err("a descriptor held per round");
    assert_eq!(
        held.borrow().len(),
        WARM_UP_ROUNDS + 1,
        "a held descriptor is never rechecked"
    );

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

fn native_listener(listen: SocketAddr) -> zenoh::Config {
    let directory = certificates::directory();
    let file = |name: &str| {
        let path = directory.join(name);
        let text = path.to_str().expect("UTF-8 fixture certificate path");
        serde_json::to_string(text).expect("JSON-encoded fixture certificate path")
    };
    let mut config = zenoh::Config::default();
    for (path, value) in [
        ("mode", "\"peer\"".to_owned()),
        ("scouting/multicast/enabled", "false".to_owned()),
        ("scouting/gossip/enabled", "false".to_owned()),
        ("listen/endpoints", format!("[\"tls/{listen}\"]")),
        ("transport/link/tls/enable_mtls", "true".to_owned()),
        ("transport/link/tls/use_public_pki", "false".to_owned()),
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
    loop {
        let connected = task::spawn_blocking(move || TcpStream::connect(listen).is_ok())
            .await
            .expect("the bind probe task joins");
        if connected {
            return;
        }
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
    let baseline = batches(&DROPPED_OPENING_SCHEDULE, async |rounds| {
        for _ in 0..rounds {
            dropped_opening().await;
        }
    })
    .await
    .expect("a dropped opening releases its resources");
    let listen = unused_address();
    let opening = zenoh::open(native_listener(listen)).start();
    bound(listen).await;
    mem::forget(opening);
    let residue = quiesce(baseline, HEAP_GROWTH_BOUND_BYTES, QUIESCENCE_DEADLINE)
        .await
        .expect_err("the descriptor check detects the forgotten opening");
    println!("forgotten opening residue: {residue:?}");
    assert!(residue.observed.open_fds > residue.baseline.open_fds);
    let port = rebind(listen).expect_err("the forgotten opening keeps its listener");
    assert_eq!(port.kind(), io::ErrorKind::AddrInUse);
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
    partial_exposure_rollbacks_return_to_the_baseline,
    leaks_nothing(StartupFailure::PartialExposureRollback)
);
isolated_baseline!(
    the_baseline_check_separates_leaks_from_one_allocation,
    the_batch_rule_separates_leaks_from_one_allocation()
);
isolated_baseline!(
    a_forgotten_opening_fails_the_baseline_check,
    forgotten_opening_is_detected()
);
