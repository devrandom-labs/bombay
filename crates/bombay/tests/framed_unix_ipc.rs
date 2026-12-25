//! Framed Unix IPC against hostile, slow and failing ends, on real sockets.
#![cfg(unix)]

mod application_support;

use core::future::{Ready, pending, ready};
use core::num::NonZeroUsize;
use core::panic::AssertUnwindSafe;
use core::time::Duration;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use application_support::within;
use bombay::actors::external::{Outcome, Service};
use bombay::ipc::{
    FramedIpcCallError, FramedIpcConfig, FramedIpcError, FramedIpcRequest, FramedIpcServeError,
    FramedUnixIpcClient, FramedUnixIpcServer, LocalIpcBindError, LocalIpcPolicy,
    PeerCredentialPolicy, UnixSocketEndpoint,
};
use bombay::prelude::*;
use futures_util::FutureExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Notify, Semaphore, oneshot};

const CONFIG: FramedIpcConfig = FramedIpcConfig {
    max_frame_bytes: NonZeroUsize::new(16).unwrap(),
    exchange_deadline: Duration::from_secs(2),
};

/// A private directory, removed with everything in it on drop.
struct PrivateDirectory(PathBuf);

impl PrivateDirectory {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("bfi-{}-{name}", std::process::id()));
        fs::create_dir_all(&path).expect("the test directory");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).expect("0700");
        Self(path)
    }

    fn socket(&self) -> PathBuf {
        self.0.join("s")
    }

    fn server(&self, policy: LocalIpcPolicy, config: FramedIpcConfig) -> FramedUnixIpcServer {
        let endpoint = UnixSocketEndpoint {
            policy,
            ..UnixSocketEndpoint::new(&self.0, "s")
        };
        FramedUnixIpcServer::bind(endpoint, config).expect("the socket binds")
    }

    fn client(&self, config: FramedIpcConfig) -> FramedUnixIpcClient {
        FramedUnixIpcClient::new(
            self.socket(),
            PeerCredentialPolicy::SameEffectiveUid,
            config,
        )
    }
}

impl Drop for PrivateDirectory {
    fn drop(&mut self) {
        drop(fs::remove_dir_all(&self.0));
    }
}

async fn echo(frame: Bytes) -> Bytes {
    frame
}

/// Accept one connection, read a one-byte request and answer with raw `reply` bytes.
async fn answer_raw(listener: &UnixListener, reply: &[u8]) {
    let (mut stream, _) = listener.accept().await.expect("the client connects");
    let mut request = [0; 5];
    stream.read_exact(&mut request).await.expect("a request");
    assert_eq!(request, [0, 0, 0, 1, 7]);
    stream.write_all(reply).await.expect("the raw reply");
}

#[tokio::test]
async fn client_refuses_a_declared_oversized_reply_and_reports_a_truncated_one() {
    let directory = PrivateDirectory::new("reply");
    let listener = UnixListener::bind(directory.socket()).expect("a raw server");
    let client = directory.client(CONFIG);
    let request = Bytes::from_static(&[7]);

    let (oversized, ()) = within(async {
        tokio::join!(
            client.call(request.clone()),
            answer_raw(&listener, &[0xff; 4])
        )
    })
    .await;
    assert!(matches!(
        oversized,
        Err(FramedIpcCallError::Uncertain(
            FramedIpcError::FrameTooLarge {
                observed_bytes: 0xffff_ffff,
                max_bytes: 16
            }
        ))
    ));

    let (truncated, ()) = within(async {
        tokio::join!(
            client.call(request),
            answer_raw(&listener, &[0, 0, 0, 2, 1])
        )
    })
    .await;
    assert!(matches!(
        truncated,
        Err(FramedIpcCallError::Uncertain(FramedIpcError::UnexpectedEof))
    ));
}

#[tokio::test]
async fn frames_up_to_the_limit_pass_and_larger_ones_are_refused_at_both_ends() {
    let directory = PrivateDirectory::new("limit");
    let server = directory.server(LocalIpcPolicy::standard(), CONFIG);
    let (stop, stopped) = oneshot::channel::<()>();
    let calls = async {
        let client = directory.client(CONFIG);
        for length in [0, 1, 15, 16] {
            let frame = Bytes::from(vec![3; length]);
            let reply = client.call(frame.clone()).await.expect("a frame in bounds");
            assert_eq!(reply, frame);
        }
        assert!(matches!(
            client.call(Bytes::from(vec![3; 17])).await,
            Err(FramedIpcCallError::Rejected(
                FramedIpcError::FrameTooLarge {
                    observed_bytes: 17,
                    max_bytes: 16
                }
            ))
        ));
        // A client with a larger limit is still refused by the server's own.
        let lenient = directory.client(FramedIpcConfig::standard());
        assert!(matches!(
            lenient.call(Bytes::from(vec![3; 17])).await,
            Err(FramedIpcCallError::Uncertain(
                FramedIpcError::UnexpectedEof | FramedIpcError::Io(_)
            ))
        ));
        assert_eq!(
            &client
                .call(Bytes::from_static(b"ok"))
                .await
                .expect("still serving")[..],
            b"ok"
        );
        drop(stop);
    };
    within(async {
        tokio::join!(
            calls,
            server.serve_until_shutdown(echo, async { drop(stopped.await) })
        )
    })
    .await;
    assert!(!directory.socket().exists());
}

#[tokio::test]
async fn a_stalled_client_loses_its_only_slot_and_a_panicking_responder_loses_one_call() {
    let directory = PrivateDirectory::new("stall");
    let policy = LocalIpcPolicy {
        max_concurrent_connections: NonZeroUsize::MIN,
        first_frame_deadline: Duration::from_millis(100),
        ..LocalIpcPolicy::standard()
    };
    let server = directory.server(policy, CONFIG);
    let (stop, stopped) = oneshot::channel::<()>();
    let calls = async {
        let mut stalled = UnixStream::connect(directory.socket())
            .await
            .expect("connect");
        stalled.write_all(&[0, 0]).await.expect("half a length");
        let client = directory.client(CONFIG);
        let after_stall = client.call(Bytes::from_static(b"next")).await;
        assert_eq!(
            &after_stall.expect("the stalled client was dropped")[..],
            b"next"
        );
        assert_eq!(stalled.read(&mut [0; 1]).await.expect("closed"), 0);

        assert!(matches!(
            client.call(Bytes::from_static(b"panic")).await,
            Err(FramedIpcCallError::Uncertain(FramedIpcError::UnexpectedEof))
        ));
        assert_eq!(
            &client
                .call(Bytes::from_static(b"ok"))
                .await
                .expect("still serving")[..],
            b"ok"
        );
        drop(stop);
    };
    let responder = |frame: Bytes| async move {
        assert_ne!(&frame[..], b"panic", "the simulated responder defect");
        frame
    };
    within(async {
        tokio::join!(
            calls,
            server.serve_until_shutdown(responder, async { drop(stopped.await) })
        )
    })
    .await;
}

#[tokio::test]
async fn exchanges_overlap_and_shutdown_unlinks_before_draining_them() {
    let directory = PrivateDirectory::new("drain");
    let server = directory.server(LocalIpcPolicy::standard(), CONFIG);
    let (arrived, release, stop) = (Semaphore::new(0), Semaphore::new(0), Notify::new());
    let responder = |frame: Bytes| {
        let (arrived, release) = (&arrived, &release);
        async move {
            arrived.add_permits(1);
            release.acquire().await.expect("open").forget();
            frame
        }
    };
    let client = directory.client(CONFIG);
    let control = async {
        // Both requests are being answered at once.
        arrived.acquire_many(2).await.expect("open").forget();
        stop.notify_one();
        while directory.socket().exists() {
            tokio::task::yield_now().await;
        }
        release.add_permits(2);
    };
    let (first, second, (), ()) = within(async {
        tokio::join!(
            client.call(Bytes::from_static(b"a")),
            client.call(Bytes::from_static(b"b")),
            control,
            server.serve_until_shutdown(responder, stop.notified()),
        )
    })
    .await;
    assert_eq!(&first.expect("drained")[..], b"a");
    assert_eq!(&second.expect("drained")[..], b"b");
}

#[tokio::test]
async fn service_rejects_unsent_requests_and_leaves_sent_ones_uncertain() {
    let directory = PrivateDirectory::new("service");
    let config = FramedIpcConfig {
        exchange_deadline: Duration::from_millis(100),
        ..CONFIG
    };
    let run = |policy| {
        let mut client = FramedUnixIpcClient::new(directory.socket(), policy, config);
        let request = FramedIpcRequest {
            frame: Bytes::from_static(&[7]),
        };
        <FramedUnixIpcClient as Service<_, _>>::run(
            <FramedUnixIpcClient as Service<FramedIpcRequest, FramedIpcError>>::prepare(
                &mut client,
            ),
            request,
        )
    };
    let nobody_listens = within(run(PeerCredentialPolicy::SameEffectiveUid)).await;
    assert!(matches!(
        nobody_listens,
        Outcome::Rejected {
            reason: FramedIpcError::Io(_),
            ..
        }
    ));

    let listener = UnixListener::bind(directory.socket()).expect("a raw server");
    let refused = within(run(PeerCredentialPolicy::AllowExplicitUids(Arc::from([])))).await;
    assert!(matches!(
        refused,
        Outcome::Rejected {
            reason: FramedIpcError::PeerRejected,
            ..
        }
    ));
    let (mut refused_stream, _) = listener.accept().await.expect("the refused connection");
    let mut sent = Vec::new();
    refused_stream.read_to_end(&mut sent).await.expect("closed");
    assert!(sent.is_empty(), "a refused server must see no byte");

    let silent = within(run(PeerCredentialPolicy::SameEffectiveUid)).await;
    let Outcome::Uncertain { operation, reason } = silent else {
        panic!("a sent request without a reply is uncertain");
    };
    assert_eq!(&operation.frame[..], &[7]);
    assert!(matches!(reason, FramedIpcError::TimedOut));

    let (completed, ()) = within(async {
        // The silent call's connection is still first in the backlog.
        drop(listener.accept().await.expect("the timed-out connection"));
        tokio::join!(
            run(PeerCredentialPolicy::SameEffectiveUid),
            answer_raw(&listener, &[0, 0, 0, 1, 8])
        )
    })
    .await;
    let Outcome::Completed(reply) = completed else {
        panic!("an answered request completes");
    };
    assert_eq!(&reply[..], &[8]);
}

#[tokio::test]
async fn a_server_closes_a_refused_user_without_calling_its_responder() {
    let directory = PrivateDirectory::new("refused");
    // SAFETY: `geteuid` has no preconditions and cannot fail.
    let own_uid = unsafe { libc::geteuid() };
    let policy = LocalIpcPolicy {
        peer_policy: PeerCredentialPolicy::AllowExplicitUids(Arc::from([own_uid.wrapping_add(1)])),
        ..LocalIpcPolicy::standard()
    };
    let server = directory.server(policy, CONFIG);
    let answered = AtomicUsize::new(0);
    let responder = |frame: Bytes| {
        answered.fetch_add(1, Ordering::SeqCst);
        echo(frame)
    };
    let (stop, stopped) = oneshot::channel::<()>();
    let calls = async {
        let refused = directory
            .client(CONFIG)
            .call(Bytes::from_static(b"hi"))
            .await;
        assert!(
            matches!(
                refused,
                Err(FramedIpcCallError::Uncertain(
                    FramedIpcError::UnexpectedEof | FramedIpcError::Io(_)
                )
                // macOS: the server had closed before the client could check its user.
                | FramedIpcCallError::Rejected(FramedIpcError::Io(_)))
            ),
            "{refused:?}"
        );
        drop(stop);
    };
    within(async {
        tokio::join!(
            calls,
            server.serve_until_shutdown(responder, async { drop(stopped.await) })
        )
    })
    .await;
    assert_eq!(answered.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_responder_past_the_exchange_deadline_loses_only_its_own_call() {
    let directory = PrivateDirectory::new("deadline");
    let config = FramedIpcConfig {
        exchange_deadline: Duration::from_millis(100),
        ..CONFIG
    };
    let server = directory.server(LocalIpcPolicy::standard(), config);
    let responder = |frame: Bytes| async move {
        if &frame[..] == b"stall" {
            pending::<()>().await;
        }
        frame
    };
    let (stop, stopped) = oneshot::channel::<()>();
    let calls = async {
        // The client's own deadline is 2 s, so the server is the one that gives up.
        let client = directory.client(CONFIG);
        let stalled = client.call(Bytes::from_static(b"stall")).await;
        assert!(
            matches!(
                stalled,
                Err(FramedIpcCallError::Uncertain(FramedIpcError::UnexpectedEof))
            ),
            "{stalled:?}"
        );
        let next = client.call(Bytes::from_static(b"ok")).await;
        assert_eq!(&next.expect("still serving")[..], b"ok");
        drop(stop);
    };
    within(async {
        tokio::join!(
            calls,
            server.serve_until_shutdown(responder, async { drop(stopped.await) })
        )
    })
    .await;
}

/// Counts how many of its kind started and how many were destroyed.
#[derive(Clone, Default)]
struct Lifetimes {
    started: Arc<AtomicUsize>,
    destroyed: Arc<AtomicUsize>,
}

impl Lifetimes {
    fn observed(&self) -> [usize; 2] {
        [&self.started, &self.destroyed].map(|count| count.load(Ordering::SeqCst))
    }
}

struct Witness(Lifetimes);

impl Drop for Witness {
    fn drop(&mut self) {
        self.0.destroyed.fetch_add(1, Ordering::SeqCst);
    }
}

#[bombay::actor(error = &'static str)]
impl Witness {
    fn init(&mut self) -> BehaviorActed<Self> {
        self.0.started.fetch_add(1, Ordering::SeqCst);
        Ok(Actions::cont())
    }

    fn receive(&mut self, _message: u8) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

struct RefusesToStart;

#[bombay::actor(error = &'static str)]
impl RefusesToStart {
    fn init(&mut self) -> BehaviorActed<Self> {
        Err("simulated startup failure")
    }

    fn receive(&mut self, _message: u8) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

#[tokio::test]
async fn an_application_whose_socket_cannot_be_bound_starts_no_actor() {
    let directory = PrivateDirectory::new("bind");
    fs::set_permissions(&directory.0, fs::Permissions::from_mode(0o755)).expect("0755");
    let lifetimes = Lifetimes::default();
    let built = AtomicUsize::new(0);
    let served = within(
        App::new()
            .actor(Witness(lifetimes.clone()).stop_on_shutdown())
            .serve_framed_unix_ipc(
                UnixSocketEndpoint::new(&directory.0, "s"),
                CONFIG,
                |_, _| {
                    built.fetch_add(1, Ordering::SeqCst);
                    echo
                },
            ),
    )
    .await;
    assert!(
        matches!(
            served,
            Err(FramedIpcServeError::Bind(
                LocalIpcBindError::InsecureParentDirectory { .. }
            ))
        ),
        "{served:?}"
    );
    assert_eq!(lifetimes.started.load(Ordering::SeqCst), 0);
    assert_eq!(built.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_failed_application_start_unlinks_the_socket_and_retires_started_actors() {
    let directory = PrivateDirectory::new("startup");
    let lifetimes = Lifetimes::default();
    let built = AtomicUsize::new(0);
    let socket = directory.socket();
    let served = within(
        App::new()
            .actor(Witness(lifetimes.clone()).stop_on_shutdown())
            .actor_with(move |_| {
                assert!(socket.exists(), "the socket is bound before actors start");
                RefusesToStart.stop_on_shutdown()
            })
            .serve_framed_unix_ipc(
                UnixSocketEndpoint::new(&directory.0, "s"),
                CONFIG,
                |_, _| {
                    built.fetch_add(1, Ordering::SeqCst);
                    echo
                },
            ),
    )
    .await;
    assert!(
        matches!(
            served,
            Err(FramedIpcServeError::Startup(StartupError::Actor { .. }))
        ),
        "{served:?}"
    );
    assert!(!directory.socket().exists());
    assert_eq!(lifetimes.observed(), [1, 1]);
    assert_eq!(built.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_panicking_responder_factory_unwinds_only_after_actors_are_joined() {
    let directory = PrivateDirectory::new("factory");
    let lifetimes = Lifetimes::default();
    let serving = App::new()
        .actor(Witness(lifetimes.clone()).stop_on_shutdown())
        .serve_framed_unix_ipc(
            UnixSocketEndpoint::new(&directory.0, "s"),
            CONFIG,
            |_, path| -> fn(Bytes) -> Ready<Bytes> {
                assert!(!path.exists(), "the simulated factory defect");
                ready
            },
        );
    let panic = within(AssertUnwindSafe(serving).catch_unwind())
        .await
        .expect_err("the factory's panic reaches the caller");
    assert_eq!(
        panic.downcast_ref::<&str>(),
        Some(&"the simulated factory defect")
    );
    // This runtime has one thread, so an actor that was only cancelled still exists here.
    assert_eq!(lifetimes.observed(), [1, 1]);
    assert!(!directory.socket().exists());
}
