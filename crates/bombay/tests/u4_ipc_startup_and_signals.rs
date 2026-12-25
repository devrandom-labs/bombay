//! Red-Team adversarial integration witnesses for `U4`:
//! - `0 ms` scouting delay (5-app boot below the old scouting floor + immediate upstream router RPC, `R1`/`M5`)
//! - Configurable `Network::open_timeout` fast blackhole failover (`M4`)
//! - Non-Axum `0700`/`0600` framed Unix IPC (`bombay::ipc::{FramedUnixIpcServer, FramedUnixIpcClient}` + `Service`)
//! - Cloneable `ShutdownSignal` on `StopHandle::stop()` and actor fault termination (`M3`)
//! - `bombay::http::extract::ws::WebSocketUpgrade` over `LocalIpcServer`.
//!
//! `remote_topic.rs` owns the `StartupContext::replayable_topic_capability_service` witness.

mod application_support;
#[cfg(feature = "remote")]
mod network_support;

use core::num::NonZeroUsize;
use core::time::Duration;
#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, PermissionsExt};
#[cfg(unix)]
use std::path::PathBuf;
#[cfg(unix)]
use std::sync::Arc;

use application_support::within;
#[cfg(unix)]
use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EventLayer, InterpreterRequests,
    MessageProtocol, Never, NoBirths, User,
};
#[cfg(unix)]
use behavior_actors::StopOnShutdown;
use bombay::ShutdownSignal;
#[cfg(unix)]
use bombay::actors::external::{AsyncRequest, Outcome};
#[cfg(all(feature = "axum", unix))]
use bombay::http::extract::ws::WebSocketUpgrade;
#[cfg(all(feature = "axum", unix))]
use bombay::http::response::Response;
#[cfg(all(feature = "axum", unix))]
use bombay::http::{LocalIpcEndpoint, LocalIpcServer, Router, routing};
#[cfg(unix)]
use bombay::ipc::{
    FramedIpcCallError, FramedIpcConfig, FramedIpcError, FramedIpcRequest, FramedUnixIpcClient,
    LocalIpcPolicy, PeerCredentialPolicy, UnixSocketEndpoint,
};
use bombay::prelude::*;
#[cfg(feature = "remote")]
use bombay::remote::{ConnectStrategy, DeploymentId, Network, NodeAid};
#[cfg(feature = "remote")]
use bombay::testing::SimulatedMeshIdentity;
#[cfg(feature = "remote")]
use network_support::certificates::{Holder, deployment_roots, endpoints};
#[cfg(feature = "remote")]
use network_support::network::reserve_localhost_addresses;
#[cfg(feature = "remote")]
use network_support::silent_peer::SilentPeer;
#[cfg(all(feature = "axum", unix))]
use tokio::io::{AsyncReadExt, AsyncWriteExt};
#[cfg(all(feature = "axum", unix))]
use tokio::net::UnixStream;
#[cfg(feature = "remote")]
use tokio::time::Instant;

#[derive(Default)]
struct PingActor;

#[cfg_attr(feature = "remote", bombay::actor(remote))]
#[cfg_attr(not(feature = "remote"), bombay::actor)]
impl PingActor {
    pub const fn ping(&self, v: u64) -> u64 {
        v + 1
    }
}

#[derive(Default)]
struct FaultingActor;

#[bombay::actor]
impl FaultingActor {
    pub fn boom(&self) -> u64 {
        panic!("simulated actor fault")
    }
}

#[cfg(unix)]
struct IpcCallerCommand {
    payload: Bytes,
    reply: tokio::sync::oneshot::Sender<Result<Bytes, String>>,
}

#[cfg(unix)]
#[derive(Default)]
struct IpcCallerActor {
    pending: Option<tokio::sync::oneshot::Sender<Result<Bytes, String>>>,
}

#[cfg(unix)]
impl BehaviorBase for IpcCallerActor {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

#[cfg(unix)]
impl Behavior for IpcCallerActor {
    type Protocol = MessageProtocol<MailAddr, IpcCallerCommand>;
    type Event =
        EventLayer<Outcome<FramedIpcRequest, FramedIpcError>, User<MailAddr, IpcCallerCommand>>;
    type Sends = InterpreterRequests<AsyncRequest<FramedIpcRequest, FramedIpcError>>;
    type Ph = Never;
    type Birth = NoBirths;
    type Error = Never;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Inner(User { message, .. }) => {
                self.pending = Some(message.reply);
                Ok(Actions::send(InterpreterRequests::one(AsyncRequest::new(
                    FramedIpcRequest {
                        frame: message.payload,
                    },
                ))))
            }
            EventLayer::Owned(outcome) => {
                if let Some(reply) = self.pending.take() {
                    let mapped = match outcome {
                        Outcome::Completed(bytes) => Ok(bytes),
                        Outcome::Rejected { reason, .. } | Outcome::Uncertain { reason, .. } => {
                            Err(format!("{reason:?}"))
                        }
                    };
                    drop(reply.send(mapped));
                }
                Ok(Actions::cont())
            }
        }
    }
}

/// A fresh directory that only this user can enter.
#[cfg(unix)]
fn private_directory(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("bombay-u4-{name}-{}", std::process::id()));
    drop(std::fs::remove_dir_all(&dir));
    std::fs::create_dir_all(&dir).expect("mkdir");
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).expect("chmod 0700");
    dir
}

#[cfg(all(feature = "axum", unix))]
async fn echo_frames(upgrade: WebSocketUpgrade) -> Response {
    upgrade.on_upgrade(|mut socket| async move {
        while let Some(Ok(message)) = socket.recv().await {
            if socket.send(message).await.is_err() {
                break;
            }
        }
    })
}

/// The key, its accept value and the masked frame are the examples of RFC 6455,
/// sections 1.3 and 5.7.
#[cfg(all(feature = "axum", unix))]
#[tokio::test]
async fn a_websocket_upgrades_and_echoes_a_frame_over_the_local_socket() {
    let dir = private_directory("ws");
    let server = LocalIpcServer::bind(LocalIpcEndpoint::UnixDomainSocket(UnixSocketEndpoint::new(
        &dir, "ws",
    )))
    .await
    .expect("bind");
    let router = Router::new().route("/ws", routing::get(echo_frames));
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let exchange = async {
        let mut stream = UnixStream::connect(dir.join("ws")).await.expect("connect");
        stream
            .write_all(
                b"GET /ws HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\n\
                Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
                Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
            )
            .await
            .expect("the upgrade request");
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(stream.read_u8().await.expect("the response head"));
        }
        let head = String::from_utf8(head).expect("an ASCII head");
        assert!(head.starts_with("HTTP/1.1 101 "), "{head}");
        let accept = head.lines().find_map(|line| {
            let (name, value) = line.split_once(": ")?;
            name.eq_ignore_ascii_case("sec-websocket-accept")
                .then_some(value)
        });
        assert_eq!(accept, Some("s3pPLMBiTxaQ9kYGzzhZRbK+xOo="));

        stream
            .write_all(b"\x81\x85\x37\xfa\x21\x3d\x7f\x9f\x4d\x51\x58")
            .await
            .expect("a masked text frame");
        let mut echoed = [0; 7];
        stream.read_exact(&mut echoed).await.expect("the echo");
        assert_eq!(&echoed, b"\x81\x05Hello");
        drop(stop);
    };
    let (ended, ()) = within(async {
        tokio::join!(
            server.serve_until_shutdown(router, async { drop(stopped.await) }),
            exchange
        )
    })
    .await;
    ended.expect("clean exit");
    drop(std::fs::remove_dir_all(&dir));
}

#[tokio::test]
async fn shutdown_signal_clones_resolve_on_stop_and_on_actor_fault() {
    let app = App::new().actor(PingActor).start().await.expect("start");
    let sig_a: ShutdownSignal = app.shutdown_signal();
    let sig_b = sig_a.clone();
    assert!(!sig_a.is_triggered());
    let stop = app.stop_handle();
    stop.stop();
    within(sig_a.wait()).await;
    within(sig_b.wait()).await;
    assert!(sig_b.is_triggered());
    app.shutdown().await.expect("clean shutdown");

    let fault_app = App::new()
        .actor(FaultingActor)
        .start()
        .await
        .expect("start");
    let fault_sig = fault_app.shutdown_signal();
    let actor: ActorRef<FaultingActor> = fault_app.actor();
    drop(actor.boom().await);
    within(fault_sig.wait()).await;
    assert!(fault_sig.is_triggered());
    let _report = fault_app.shutdown_with_report().await.expect("report");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn framed_unix_ipc_serves_without_axum_verifies_peer_uid_and_bounds_frames() {
    let dir = private_directory("ipc");
    let sock_path: PathBuf = dir.join("kms.sock");
    let expected_sock = sock_path.clone();
    let endpoint = UnixSocketEndpoint {
        parent_dir: dir.clone(),
        socket_filename: "kms.sock".into(),
        policy: LocalIpcPolicy::standard(),
    };
    let config = FramedIpcConfig {
        max_frame_bytes: NonZeroUsize::new(256).expect("256"),
        exchange_deadline: Duration::from_secs(2),
    };
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<StopHandle>();
    let server_fut = App::new().actor(PingActor).serve_framed_unix_ipc(
        endpoint,
        config,
        move |app, bound_path| {
            assert_eq!(bound_path, expected_sock.as_path());
            let ping: ActorRef<PingActor> = app.actor();
            drop(ready_tx.send(app.stop_handle()));
            move |frame: Bytes| {
                let ping = ping.clone();
                async move {
                    let n = u64::from(frame.first().copied().unwrap_or(0));
                    let out = ping.ping(n).await.expect("actor call");
                    Bytes::copy_from_slice(&out.to_be_bytes())
                }
            }
        },
    );
    let ((), served_res) = tokio::join!(
        async {
            let stop = within(ready_rx).await.expect("ready");
            let mode = std::fs::metadata(&sock_path).expect("stat").mode() & 0o777;
            assert_eq!(mode, 0o600);

            // 1. Direct client call + Service<FramedIpcRequest, FramedIpcError> actor interpreter call
            let client = FramedUnixIpcClient::new(
                &sock_path,
                PeerCredentialPolicy::SameEffectiveUid,
                config,
            );
            let direct = within(client.call(Bytes::from_static(&[41])))
                .await
                .expect("direct call");
            assert_eq!(&direct[..], &42u64.to_be_bytes());

            let caller_app = App::new()
                .actor(
                    IpcCallerActor::default()
                        .stop_on_shutdown()
                        .with_interpreter(move || client.clone()),
                )
                .start()
                .await
                .expect("start caller");
            let caller = caller_app.actor::<StopOnShutdown<IpcCallerActor>, _>();
            let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
            within(ActorRef::local(&caller).send(IpcCallerCommand {
                payload: Bytes::from_static(&[9]),
                reply: reply_tx,
            }))
            .await
            .expect("mailbox");
            let via_service = within(reply_rx)
                .await
                .expect("reply channel")
                .expect("ipc service");
            assert_eq!(&via_service[..], &10u64.to_be_bytes());
            caller_app.shutdown().await.expect("shutdown caller");

            // 2. Client-side peer_cred UID check MUST reject an unexpected server UID before sending!
            let euid = unsafe { libc::geteuid() };
            let wrong_uid_client = FramedUnixIpcClient::new(
                &sock_path,
                PeerCredentialPolicy::AllowExplicitUids(Arc::from([euid.wrapping_add(1)])),
                config,
            );
            assert!(matches!(
                within(wrong_uid_client.call(Bytes::from_static(b"hi"))).await,
                Err(FramedIpcCallError::Rejected(FramedIpcError::PeerRejected))
            ));

            // 3. Oversized request frame MUST fail closed before I/O!
            let good_client = FramedUnixIpcClient::new(
                &sock_path,
                PeerCredentialPolicy::SameEffectiveUid,
                config,
            );
            assert!(matches!(
                within(good_client.call(Bytes::from(vec![0u8; 257]))).await,
                Err(FramedIpcCallError::Rejected(
                    FramedIpcError::FrameTooLarge {
                        observed_bytes: 257,
                        max_bytes: 256
                    }
                ))
            ));

            stop.stop();
        },
        server_fut
    );
    served_res.expect("ipc server clean exit");
    assert!(!sock_path.exists(), "socket must be unlinked on shutdown");
    drop(std::fs::remove_dir_all(&dir));
}

#[cfg(feature = "remote")]
async fn boot_witness_router(
    aid: NodeAid,
    dep: DeploymentId,
    addr: String,
    secret: u64,
) -> RunningApp<
    (bombay::remote::Exposed<PingActor>, ()),
    (),
    bombay::remote::ConfiguredIdentity<SimulatedMeshIdentity>,
> {
    App::new()
        .test_identity(SimulatedMeshIdentity::new(
            aid,
            dep,
            Network::router(
                endpoints(&Holder::Router, vec![addr]),
                None,
                deployment_roots(),
            ),
            secret,
        ))
        .actor(PingActor.expose())
        .start()
        .await
        .expect("witness router starts")
}

#[cfg(feature = "remote")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn five_app_mesh_boots_below_the_scouting_floor_with_immediate_upstream_rpc() {
    const SHARED_SECRET: u64 = 0x5100_u64;

    // Boot 3 witness routers + 1 hub router (connected upstream to w0) + 1 client gateway. The four
    // routers alone used to sleep 4 x 500 ms = 2 s of scouting delay.
    let addrs = reserve_localhost_addresses::<4>();
    let aids: [NodeAid; 5] = [
        "EGhvc3QwAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("0"),
        "EGhvc3QxAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("1"),
        "EGhvc3QyAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("2"),
        "EGhvc3QzAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("3"),
        "EGhvc3Q0AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("4"),
    ];
    let dep = DeploymentId::try_from(Box::<str>::from("u4-fast-boot")).expect("dep");

    let t0 = Instant::now();
    let w0 = boot_witness_router(
        aids[0].clone(),
        dep.clone(),
        addrs[0].clone(),
        SHARED_SECRET,
    )
    .await;
    let w1 = boot_witness_router(
        aids[1].clone(),
        dep.clone(),
        addrs[1].clone(),
        SHARED_SECRET,
    )
    .await;
    let w2 = boot_witness_router(
        aids[2].clone(),
        dep.clone(),
        addrs[2].clone(),
        SHARED_SECRET,
    )
    .await;
    let hub = App::new()
        .test_identity(SimulatedMeshIdentity::new(
            aids[3].clone(),
            dep.clone(),
            Network::router(
                endpoints(&Holder::Router, vec![addrs[3].clone()]),
                Some(endpoints(&Holder::Caller, vec![addrs[0].clone()])),
                deployment_roots(),
            ),
            SHARED_SECRET,
        ))
        .actor(PingActor.expose())
        .start()
        .await
        .expect("hub");
    // Immediate RPC from hub router to upstream w0 router (`M5`)!
    assert_eq!(
        hub.remote::<PingActor>(aids[0].clone())
            .ping(10)
            .await
            .expect("upstream rpc"),
        11
    );

    let gw = App::new()
        .test_identity(SimulatedMeshIdentity::new(
            aids[4].clone(),
            dep.clone(),
            Network::client(
                endpoints(&Holder::Caller, vec![addrs[3].clone()]),
                deployment_roots(),
            ),
            SHARED_SECRET,
        ))
        .actor_with(|ctx| {
            let _sig: ShutdownSignal = ctx.shutdown_signal();
            PingActor
        })
        .start()
        .await
        .expect("gw");
    assert_eq!(
        gw.remote::<PingActor>(aids[3].clone())
            .ping(99)
            .await
            .expect("gw->hub rpc"),
        100
    );
    let boot_elapsed = t0.elapsed();
    assert!(
        boot_elapsed < Duration::from_millis(1_000),
        "5-app mesh boot + RPCs took {boot_elapsed:?} (must be < 1s with 0ms scouting delay)"
    );

    gw.shutdown().await.expect("gw");
    hub.shutdown().await.expect("hub");
    w2.shutdown().await.expect("w2");
    w1.shutdown().await.expect("w1");
    w0.shutdown().await.expect("w0");
}

#[cfg(feature = "remote")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn configurable_open_timeout_validates_bounds_and_fails_over_past_blackhole() {
    const SHARED_SECRET: u64 = 0x5101_u64;

    let mut zero_net = Network::mobile_client(
        endpoints(&Holder::Caller, vec!["127.0.0.1:7447".into()]),
        deployment_roots(),
    );
    assert_eq!(zero_net.open_timeout, Duration::from_secs(10));
    zero_net.open_timeout = Duration::ZERO;
    assert!(
        App::new()
            .test_identity(SimulatedMeshIdentity::new(
                "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                    .parse()
                    .expect("aid"),
                DeploymentId::try_from(Box::<str>::from("u4-zero")).expect("dep"),
                zero_net,
                SHARED_SECRET,
            ))
            .start()
            .await
            .is_err()
    );

    let addrs = reserve_localhost_addresses::<1>();
    let dep = DeploymentId::try_from(Box::<str>::from("u4-failover")).expect("dep");
    let host_aid: NodeAid = "EGhvc3QzAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse()
        .expect("host");
    let hub = App::new()
        .test_identity(SimulatedMeshIdentity::new(
            host_aid.clone(),
            dep.clone(),
            Network::router(
                endpoints(&Holder::Router, vec![addrs[0].clone()]),
                None,
                deployment_roots(),
            ),
            SHARED_SECRET,
        ))
        .actor(PingActor.expose())
        .start()
        .await
        .expect("hub");

    // Prove configurable `open_timeout` fails over past a blackholed `SilentPeer` in < 1.5s!
    let blackhole = SilentPeer::bind();
    let mut failover_net = Network::client_with_strategy(
        endpoints(&Holder::Caller, vec![blackhole.locator(), addrs[0].clone()]),
        ConnectStrategy::PriorityFailover,
        deployment_roots(),
    );
    failover_net.open_timeout = Duration::from_millis(250);
    let tf = Instant::now();
    let fast_client = App::new()
        .test_identity(SimulatedMeshIdentity::new(
            "EGhvc3Q1AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                .parse()
                .expect("5"),
            dep,
            failover_net,
            SHARED_SECRET,
        ))
        .start()
        .await
        .expect("fast failover client");
    assert!(tf.elapsed() < Duration::from_millis(1_500));
    assert_eq!(
        fast_client
            .remote::<PingActor>(host_aid)
            .ping(7)
            .await
            .expect("failover rpc"),
        8
    );

    fast_client.shutdown().await.expect("fast_client");
    hub.shutdown().await.expect("hub");
}
