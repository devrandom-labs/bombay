//! Finite native count/disposal controls; no actor, flood or stalled-egress claim.
use super::super::super::ingress::{Charged, IngressError, try_retain_charged};
use super::super::{ConnectStrategy, ConnectionEndpoints, Network, NetworkLayout};
use super::network_support::certificates::{Holder, endpoints};
use super::network_support::network::network as shared_network;
use std::collections::BTreeSet;
use std::error::Error;
use std::net::TcpListener;
use std::num::{NonZeroU16, NonZeroU32, NonZeroUsize};
use std::ptr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::lookup_host;
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::sync::{Semaphore, TryAcquireError};
use zenoh::qos::CongestionControl;
use zenoh::query::{ConsolidationMode, Reply};
use zenoh::{Error as ZenohError, Session};
use zenoh_config::WhatAmI;

#[derive(Debug, PartialEq)]
enum Refusal {
    Capacity(TryAcquireError),
    QueueFull,
    QueueClosed,
}

#[derive(Debug, PartialEq)]
enum Transfer {
    Accepted,
    Refused {
        cause: Refusal,
        available_before: usize,
        available_after_query: usize,
        available_after_permit: Option<usize>,
    },
}

struct Counted {
    bytes: Box<[u8]>,
    capacity: Arc<Semaphore>,
    disposed: Arc<Mutex<Vec<usize>>>,
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.disposed
            .lock()
            .unwrap()
            .push(self.capacity.available_permits());
    }
}

#[test]
fn charged_original_drops_before_its_permit() {
    let capacity = Arc::new(Semaphore::new(1));
    let disposed = Arc::new(Mutex::new(Vec::new()));
    let (ingress, mut incoming) = mpsc::channel(1);
    let original = Counted {
        bytes: Box::from([41_u8]),
        capacity: Arc::clone(&capacity),
        disposed: Arc::clone(&disposed),
    };

    try_retain_charged(&ingress, &capacity, original).unwrap();
    let charged = incoming.try_recv().expect("the charged original");
    assert_eq!(capacity.available_permits(), 0);
    drop(charged);
    assert_eq!(*disposed.lock().unwrap(), [0], "direct drop");
    assert_eq!(capacity.available_permits(), 1);
}

#[test]
fn abandoning_charged_queue_drops_original_before_its_permit() {
    let capacity = Arc::new(Semaphore::new(1));
    let disposed = Arc::new(Mutex::new(Vec::new()));
    let (ingress, incoming) = mpsc::channel(1);
    try_retain_charged(
        &ingress,
        &capacity,
        Counted {
            bytes: Box::from([43_u8]),
            capacity: Arc::clone(&capacity),
            disposed: Arc::clone(&disposed),
        },
    )
    .unwrap();
    assert_eq!(capacity.available_permits(), 0);
    drop(incoming);
    assert_eq!(*disposed.lock().unwrap(), [0], "abandoned receiver");
    assert_eq!(capacity.available_permits(), 1);
}

#[derive(Debug)]
enum Queue {
    Full,
    Closed,
}

fn assert_charged_refusal(error: &IngressError<Counted>, refusal: &Queue, allocation: *const u8) {
    let native = error
        .source()
        .unwrap()
        .downcast_ref::<TrySendError<Charged<Counted>>>()
        .expect("the native Tokio queue error");
    let IngressError::Queue { cause } = error else {
        panic!("queue refusal retains the actual native cause");
    };
    assert!(ptr::eq(native, cause));
    let retained = match (refusal, cause) {
        (Queue::Full, TrySendError::Full(charged))
        | (Queue::Closed, TrySendError::Closed(charged)) => &charged.original,
        other => panic!("queue refusal changed its variant: {other:?}"),
    };
    assert_eq!(retained.bytes.as_ptr(), allocation);
    assert_eq!(retained.bytes.as_ref(), [53]);
}

#[test]
fn charged_queue_refusals_keep_the_native_variant_original_and_permit() {
    for refusal in [Queue::Full, Queue::Closed] {
        let capacity = Arc::new(Semaphore::new(match refusal {
            Queue::Full => 2,
            Queue::Closed => 1,
        }));
        let disposed = Arc::new(Mutex::new(Vec::new()));
        let (ingress, mut incoming) = mpsc::channel(1);
        let original = |byte| Counted {
            bytes: Box::from([byte]),
            capacity: Arc::clone(&capacity),
            disposed: Arc::clone(&disposed),
        };
        match refusal {
            Queue::Full => try_retain_charged(&ingress, &capacity, original(47)).unwrap(),
            Queue::Closed => incoming.close(),
        }

        let refused = original(53);
        let allocation = refused.bytes.as_ptr();
        let error = try_retain_charged(&ingress, &capacity, refused)
            .expect_err("the native queue refused the charged original");
        assert_charged_refusal(&error, &refusal, allocation);
        assert_eq!(capacity.available_permits(), 0);
        drop(error);
        assert_eq!(*disposed.lock().unwrap(), [0], "refused original");
        assert_eq!(capacity.available_permits(), 1);
        match refusal {
            Queue::Full => {
                let queued = incoming
                    .try_recv()
                    .expect("the first original stays queued");
                assert_eq!(queued.original.bytes.as_ref(), [47]);
                drop(queued);
                assert_eq!(*disposed.lock().unwrap(), [0, 1], "queued original");
                assert_eq!(capacity.available_permits(), 2);
            }
            Queue::Closed => {
                let closed = incoming.try_recv();
                assert!(matches!(
                    closed,
                    Err(mpsc::error::TryRecvError::Disconnected)
                ));
            }
        }
    }
}

fn caller(address: String) -> ConnectionEndpoints {
    endpoints(&Holder::Caller, vec![address])
}

fn network(layout: NetworkLayout) -> Network {
    Network {
        max_retained_queries: NonZeroUsize::new(16).unwrap(),
        ..shared_network(layout)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(
    clippy::disallowed_methods,
    reason = "exercise the native transport with a directly owned test session"
)]
async fn registered_session_limit_refuses_an_extra_client_and_releases_capacity() {
    for limit in [1, 2] {
        tokio::time::timeout(Duration::from_secs(10), async {
            let mut listening = network(NetworkLayout::Router {
                listen: endpoints(&Holder::Router, vec!["localhost:0".into()]),
                connect: None,
            });
            listening.max_sessions = NonZeroUsize::new(limit).unwrap();
            // Leave a pending slot for the attempt refused by the session limit.
            listening.max_pending_links = NonZeroUsize::new(limit + 1).unwrap();
            listening.batch_bytes = NonZeroU16::new(4_096).unwrap();
            let receive_buffer_bytes = NonZeroU32::new(256 * 1_024).unwrap();
            listening.receive_buffer_bytes = receive_buffer_bytes;
            listening.reassembly_bytes = NonZeroUsize::new(32_768).unwrap();
            let config = listening.to_configuration().unwrap();
            let router = zenoh::open(config).await.unwrap();
            let initial_receive_bytes = router.info().unicast_receive_bytes();
            let [locator]: [_; 1] = router.info().locators().await.try_into().unwrap();
            let connect = || {
                let layout = NetworkLayout::Client {
                    connect: caller(locator.address().as_str().to_owned()),
                    strategy: ConnectStrategy::All,
                };
                zenoh::open(network(layout).to_configuration().unwrap())
            };

            let transports = || async {
                router
                    .info()
                    .transports()
                    .await
                    .map(|peer| *peer.zid())
                    .collect::<BTreeSet<_>>()
            };
            let mut clients = Vec::with_capacity(limit);
            for _ in 0..limit {
                clients.push(connect().await.unwrap());
            }
            let client = clients.pop().unwrap();
            let original = client.zid();
            let other_peers: BTreeSet<_> = clients.iter().map(Session::zid).collect();
            let mut initial_peers = other_peers.clone();
            initial_peers.insert(original);
            let at_capacity = transports().await;
            // The native 65,535-byte default reserves 15 whole 4 KiB batches per link.
            let reserved_receive_bytes = 61_440 * u32::try_from(limit).unwrap();
            let receive_bytes_at_capacity = loop {
                let charged = router.info().unicast_receive_bytes();
                if charged.is_none_or(|bytes| bytes >= reserved_receive_bytes) {
                    break charged;
                }
                tokio::task::yield_now().await;
            };
            let excess = connect().await;
            let while_full = transports().await;
            let excess = match excess {
                Ok(extra) => Ok(extra.close().await),
                Err(cause) => Err(cause),
            };

            let client_closed = client.close().await;
            let after_close = loop {
                let peers = transports().await;
                if !peers.contains(&original) {
                    break peers;
                }
                tokio::task::yield_now().await;
            };
            let replacement = connect().await.unwrap();
            let next = replacement.zid();
            let after_replacement = transports().await;
            let replacement_closed = replacement.close().await;
            let mut other_closes = Vec::new();
            for client in clients {
                other_closes.push(client.close().await);
            }
            let router_closed = router.close().await;

            assert_eq!(initial_receive_bytes, Some(0));
            assert!(receive_bytes_at_capacity.is_some_and(|bytes| {
                (reserved_receive_bytes..=receive_buffer_bytes.get()).contains(&bytes)
            }));
            assert_eq!(initial_peers.len(), limit);
            assert_eq!(at_capacity, initial_peers);
            assert!(
                excess.is_err(),
                "the extra authenticated client must be refused"
            );
            assert_eq!(while_full, initial_peers);
            assert_eq!(after_close, other_peers);
            assert!(!initial_peers.contains(&next));
            let mut replacement_peers = other_peers;
            replacement_peers.insert(next);
            assert_eq!(after_replacement, replacement_peers);
            client_closed.unwrap();
            replacement_closed.unwrap();
            for outcome in other_closes {
                outcome.unwrap();
            }
            router_closed.unwrap();
        })
        .await
        .expect("the finite TLS session-limit check completes");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(
    clippy::disallowed_methods,
    reason = "exercise the native transport with a directly owned test session"
)]
async fn tls_connection_limit_refuses_an_extra_client_and_preserves_the_original_link() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut listening = network(NetworkLayout::Router {
            listen: endpoints(&Holder::Router, vec!["localhost:0".into()]),
            connect: None,
        });
        listening.max_sessions = NonZeroUsize::new(3).unwrap();
        listening.max_pending_links = NonZeroUsize::new(3).unwrap();
        listening.max_tls_connections = NonZeroUsize::MIN;
        let config = listening.to_configuration().unwrap();
        let router = zenoh::open(config).await.unwrap();
        let [locator]: [_; 1] = router.info().locators().await.try_into().unwrap();
        let connect = || {
            let layout = NetworkLayout::Client {
                connect: caller(locator.address().as_str().to_owned()),
                strategy: ConnectStrategy::All,
            };
            zenoh::open(network(layout).to_configuration().unwrap())
        };

        let client = connect().await.unwrap();
        let original_peer = client.zid();
        let before: Vec<_> = router.info().links().await.collect();
        let extra = connect().await;
        let after: Vec<_> = router.info().links().await.collect();
        let extra = match extra {
            Ok(extra) => Ok(extra.close().await),
            Err(refusal) => Err(refusal),
        };
        let client_closed = client.close().await;
        let router_closed = router.close().await;

        client_closed.unwrap();
        router_closed.unwrap();
        assert!(extra.is_err(), "the extra TLS connection must be refused");
        let [original]: [_; 1] = before.try_into().unwrap();
        assert_eq!(*original.zid(), original_peer);
        assert_eq!(after, [original]);
    })
    .await
    .expect("the finite TLS connection-limit check completes");
}

async fn submit_query(
    session: &Session,
    key: &str,
    marker: u8,
) -> (
    Result<(), ZenohError>,
    mpsc::Receiver<Reply>,
    Arc<Mutex<Option<TrySendError<Reply>>>>,
    Instant,
) {
    let (publication, receiving) = mpsc::channel(1);
    let refused = Arc::new(Mutex::new(None));
    let original_refusal = Arc::clone(&refused);
    let issued = Instant::now();
    let submitted = session
        .get(key)
        .payload(vec![marker])
        .timeout(Duration::from_secs(60))
        .congestion_control(CongestionControl::Drop)
        .consolidation(ConsolidationMode::None)
        .callback(move |original| {
            if let Err(cause) = publication.try_send(original) {
                let mut retained = original_refusal.lock().unwrap();
                if retained.is_none() {
                    *retained = Some(cause);
                }
            }
        })
        .await;
    (submitted, receiving, refused, issued)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::too_many_lines,
    reason = "one finite native transfer trace acquires all EOF and cleanup results before its oracles"
)]
#[allow(
    clippy::disallowed_methods,
    reason = "exercise the native transport with a directly owned test session"
)]
async fn refused_queries_complete_while_accepted_queries_remain_retained() {
    let observations = tokio::time::timeout(Duration::from_secs(10), async {
        let mut observations = Vec::new();
        for (role, certificate) in [
            (WhatAmI::Peer, Holder::Recipient),
            (WhatAmI::Router, Holder::Router),
        ] {
            let address = lookup_host(("localhost", 0)).await.unwrap().next().unwrap();
            let reservation = TcpListener::bind(address).unwrap();
            let endpoint = reservation.local_addr().unwrap();
            drop(reservation);
            let listen = endpoints(&certificate, vec![endpoint.to_string()]);
            let connection = caller(format!("localhost:{}", endpoint.port()));
            let (listener_layout, layout) = if role == WhatAmI::Router {
                (
                    NetworkLayout::Router {
                        listen,
                        connect: None,
                    },
                    NetworkLayout::Client {
                        connect: connection,
                        strategy: ConnectStrategy::All,
                    },
                )
            } else {
                (
                    NetworkLayout::Peer {
                        connect: None,
                        listen: Some(listen),
                    },
                    NetworkLayout::Peer {
                        connect: Some(connection),
                        listen: None,
                    },
                )
            };
            let configuration = network(listener_layout).to_configuration().unwrap();
            let serving = zenoh::open(configuration).await.unwrap();
            let outgoing = zenoh::open(network(layout).to_configuration().unwrap())
                .await
                .unwrap();
            let mut transfers_observed = Vec::new();
            for (retention, expected) in [
                (2, Refusal::Capacity(TryAcquireError::NoPermits)),
                (3, Refusal::QueueFull),
            ] {
                let key = format!("bombay/ingress/{role}/{retention}");
                let capacity = Arc::new(Semaphore::new(retention));
                let retained_capacity = Arc::clone(&capacity);
                let (ingress, mut incoming) = mpsc::channel(1);
                let (publication, mut transfers) = mpsc::channel(1);
                let undelivered = Arc::new(Mutex::new(None));
                let original_transfer = Arc::clone(&undelivered);
                let queryable = serving
                    .declare_queryable(&key)
                    .callback(move |query| {
                        let transfer = match try_retain_charged(&ingress, &retained_capacity, query)
                        {
                            Ok(()) => Transfer::Accepted,
                            Err(original) => {
                                let available_before = retained_capacity.available_permits();
                                let (cause, available_after_query, available_after_permit) =
                                    match original {
                                        IngressError::Capacity { original, cause } => {
                                            drop(original);
                                            (
                                                Refusal::Capacity(cause),
                                                retained_capacity.available_permits(),
                                                None,
                                            )
                                        }
                                        IngressError::Queue { cause } => {
                                            let (cause, Charged { original, permit }) = match cause
                                            {
                                                TrySendError::Full(original) => {
                                                    (Refusal::QueueFull, original)
                                                }
                                                TrySendError::Closed(original) => {
                                                    (Refusal::QueueClosed, original)
                                                }
                                            };
                                            drop(original);
                                            let after_query = retained_capacity.available_permits();
                                            drop(permit);
                                            (
                                                cause,
                                                after_query,
                                                Some(retained_capacity.available_permits()),
                                            )
                                        }
                                    };
                                Transfer::Refused {
                                    cause,
                                    available_before,
                                    available_after_query,
                                    available_after_permit,
                                }
                            }
                        };
                        if let Err(cause) = publication.try_send(transfer) {
                            let mut retained = original_transfer.lock().unwrap();
                            if retained.is_none() {
                                *retained = Some(cause);
                            }
                        }
                    })
                    .await
                    .unwrap();
                let querier = outgoing.declare_querier(&key).await.unwrap();
                let (route_updates, mut notices) = mpsc::channel(4);
                let matching = querier
                    .matching_listener()
                    .callback(move |status| {
                        let _status_transfer = route_updates.try_send(status);
                    })
                    .await
                    .unwrap();
                while let Some(status) = notices.recv().await {
                    if status.matching() {
                        break;
                    }
                }
                let (active_submission, mut active_replies, active_errors, _) =
                    submit_query(&outgoing, &key, 0).await;
                let active_transfer = if active_submission.is_ok() {
                    transfers.recv().await
                } else {
                    None
                };
                let active = if matches!(active_transfer, Some(Transfer::Accepted)) {
                    incoming.recv().await
                } else {
                    None
                };
                let active_marker = active
                    .as_ref()
                    .and_then(|charged| charged.original.payload())
                    .map(|original| original.to_bytes().to_vec());
                let (queued_submission, mut queued_replies, queued_errors, _) =
                    submit_query(&outgoing, &key, 1).await;
                let queued_transfer = if queued_submission.is_ok() {
                    transfers.recv().await
                } else {
                    None
                };
                let before_overflow = capacity.available_permits();
                let overflow = if matches!(queued_transfer, Some(Transfer::Accepted)) {
                    let (submitted, mut replies, errors, issued) =
                        submit_query(&outgoing, &key, 2).await;
                    let transferred = if submitted.is_ok() {
                        transfers.recv().await
                    } else {
                        None
                    };
                    let mut originals = Vec::new();
                    while let Some(original) = replies.recv().await {
                        originals.push(original);
                    }
                    Some((submitted, transferred, originals, errors, issued.elapsed()))
                } else {
                    None
                };
                // Overflow completion precedes releasing either accepted original.
                drop(active);
                let mut queued_markers = Vec::new();
                while let Ok(charged) = incoming.try_recv() {
                    queued_markers.push(
                        charged
                            .original
                            .payload()
                            .map(|original| original.to_bytes().to_vec()),
                    );
                    drop(charged);
                }
                let mut active_outputs = Vec::new();
                while let Some(original) = active_replies.recv().await {
                    active_outputs.push(original);
                }
                let mut queued_outputs = Vec::new();
                while let Some(original) = queued_replies.recv().await {
                    queued_outputs.push(original);
                }
                let matching_withdrawal = matching.undeclare().await;
                let querier_withdrawal = querier.undeclare().await;
                let queryable_withdrawal = queryable.undeclare().await;
                let incoming_end = incoming.try_recv();
                transfers_observed.push((
                    retention,
                    expected,
                    capacity.available_permits(),
                    before_overflow,
                    active_submission,
                    active_transfer,
                    active_marker,
                    active_outputs,
                    active_errors,
                    queued_submission,
                    queued_transfer,
                    queued_markers,
                    queued_outputs,
                    queued_errors,
                    overflow,
                    undelivered,
                    matching_withdrawal,
                    querier_withdrawal,
                    queryable_withdrawal,
                    incoming_end,
                ));
            }
            let outgoing_close = outgoing.close().await;
            let serving_close = serving.close().await;
            observations.push((transfers_observed, outgoing_close, serving_close));
        }
        observations
    })
    .await
    .expect("finite TLS setup/query/cleanup watchdog; never a semantic inverse oracle");
    assert_eq!(observations.len(), 2);
    for (transfers_observed, outgoing_close, serving_close) in observations {
        assert!(outgoing_close.is_ok() && serving_close.is_ok());
        assert_eq!(transfers_observed.len(), 2);
        for (
            retention,
            expected,
            released,
            before_overflow,
            active_submission,
            active_transfer,
            active_marker,
            active_outputs,
            active_errors,
            queued_submission,
            queued_transfer,
            queued_markers,
            queued_outputs,
            queued_errors,
            overflow,
            undelivered,
            matching_withdrawal,
            querier_withdrawal,
            queryable_withdrawal,
            incoming_end,
        ) in transfers_observed
        {
            assert!(
                matching_withdrawal.is_ok()
                    && querier_withdrawal.is_ok()
                    && queryable_withdrawal.is_ok()
            );
            assert!(active_submission.is_ok() && queued_submission.is_ok());
            assert_eq!(active_transfer, Some(Transfer::Accepted));
            assert_eq!(queued_transfer, Some(Transfer::Accepted));
            assert_eq!(active_marker, Some(vec![0]));
            assert_eq!(queued_markers, [Some(vec![1])]);
            assert_eq!((before_overflow, released), (retention - 2, retention));
            let (submitted, transferred, replies, errors, elapsed) =
                overflow.expect("actual second transfer permits overflow probe");
            assert!(submitted.is_ok());
            let expected_after_permit = match &expected {
                Refusal::Capacity(_) => None,
                Refusal::QueueFull | Refusal::QueueClosed => Some(retention - 2),
            };
            assert_eq!(
                transferred,
                Some(Transfer::Refused {
                    cause: expected,
                    available_before: 0,
                    available_after_query: 0,
                    available_after_permit: expected_after_permit
                })
            );
            assert!(
                elapsed < Duration::from_secs(60),
                "native EOF precedes configured query expiry"
            );
            assert!(replies.is_empty() && active_outputs.is_empty() && queued_outputs.is_empty());
            let overflow_delivery = errors.lock().unwrap();
            let active_delivery = active_errors.lock().unwrap();
            let queued_delivery = queued_errors.lock().unwrap();
            let transfer_delivery = undelivered.lock().unwrap();
            assert!(
                overflow_delivery.is_none()
                    && active_delivery.is_none()
                    && queued_delivery.is_none()
                    && transfer_delivery.is_none()
            );
            assert!(matches!(
                incoming_end,
                Err(mpsc::error::TryRecvError::Disconnected)
            ));
        }
    }
}

struct Payload {
    marker: u8,
    bytes: Box<[u8]>,
    disposed: Arc<Mutex<Vec<u8>>>,
}

impl Payload {
    fn new(marker: u8, disposed: &Arc<Mutex<Vec<u8>>>) -> Self {
        Self {
            marker,
            bytes: vec![marker; 3].into_boxed_slice(),
            disposed: Arc::clone(disposed),
        }
    }
}

impl Drop for Payload {
    fn drop(&mut self) {
        self.disposed.lock().unwrap().push(self.marker);
    }
}

#[test]
fn count_covers_active_and_unread_originals() {
    let disposed = Arc::new(Mutex::new(Vec::new()));
    let capacity = Arc::new(Semaphore::new(2));
    let (ingress, mut incoming) = mpsc::channel(1);
    let first = try_retain_charged(&ingress, &capacity, Payload::new(0, &disposed));
    let unread = incoming.try_recv().unwrap();
    let second = try_retain_charged(&ingress, &capacity, Payload::new(1, &disposed));
    let active = incoming.try_recv().unwrap();
    let original = Payload::new(2, &disposed);
    let pointer = original.bytes.as_ptr();
    let refused = try_retain_charged(&ingress, &capacity, original);
    let charged = capacity.available_permits();
    let Err(IngressError::Capacity { original, cause }) = refused else {
        panic!("third original must be refused while two outside originals remain owned");
    };
    let refused_pointer = original.bytes.as_ptr();
    let refused_bytes = original.bytes.to_vec();
    let before_disposal = disposed.lock().unwrap().clone();
    drop(original);
    drop(active);
    let after_active = capacity.available_permits();
    drop(unread);
    let after_unread = capacity.available_permits();
    let after_disposal = disposed.lock().unwrap().clone();

    assert!(first.is_ok() && second.is_ok());
    assert!(matches!(cause, TryAcquireError::NoPermits));
    assert_eq!(refused_pointer, pointer);
    assert_eq!(refused_bytes, [2, 2, 2]);
    assert_eq!((charged, after_active, after_unread), (0, 1, 2));
    assert_eq!(before_disposal, [] as [u8; 0]);
    assert_eq!(after_disposal, [2, 1, 0]);
}

#[test]
fn closed_capacity_preserves_the_unqueued_original() {
    let disposed = Arc::new(Mutex::new(Vec::new()));
    let capacity = Arc::new(Semaphore::new(1));
    let (ingress, mut incoming) = mpsc::channel(1);
    capacity.close();
    let original = Payload::new(3, &disposed);
    let pointer = original.bytes.as_ptr();
    let refused = try_retain_charged(&ingress, &capacity, original);
    let source_keeps_cause = match &refused {
        Err(error @ IngressError::Capacity { cause, .. }) => error
            .source()
            .and_then(|source| source.downcast_ref::<TryAcquireError>())
            .is_some_and(|source| ptr::eq(source, cause)),
        _ => false,
    };
    let Err(IngressError::Capacity { original, cause }) = refused else {
        panic!("closed capacity must retain the original with its actual closure");
    };
    let refused_pointer = original.bytes.as_ptr();
    let queued = incoming.try_recv();
    let before_disposal = disposed.lock().unwrap().clone();
    drop(original);
    let after_disposal = disposed.lock().unwrap().clone();

    assert!(matches!(cause, TryAcquireError::Closed));
    assert!(
        source_keeps_cause,
        "source retains the actual native capacity cause"
    );
    assert_eq!(refused_pointer, pointer);
    assert!(queued.is_err());
    assert_eq!(before_disposal, [] as [u8; 0]);
    assert_eq!(after_disposal, [3]);
}

#[test]
fn full_channel_preserves_its_original_and_charge() {
    let disposed = Arc::new(Mutex::new(Vec::new()));
    let capacity = Arc::new(Semaphore::new(2));
    let (ingress, mut incoming) = mpsc::channel(1);
    let accepted = try_retain_charged(&ingress, &capacity, Payload::new(4, &disposed));
    let original = Payload::new(5, &disposed);
    let pointer = original.bytes.as_ptr();
    let refused = try_retain_charged(&ingress, &capacity, original);
    let Err(error @ IngressError::Queue { .. }) = refused else {
        panic!("full channel must retain its native refusal");
    };
    let diagnostic = format!("{error:?}: {error}");
    let source = error
        .source()
        .expect("source retains the actual native channel cause");
    let source_cause = source
        .downcast_ref::<TrySendError<Charged<Payload>>>()
        .expect("source retains the actual native channel error type");
    let IngressError::Queue { cause } = &error else {
        panic!("the native channel cause remains owned by its queue refusal");
    };
    let source_keeps_cause = ptr::eq(source_cause, cause);
    let source_message = source.to_string();
    let IngressError::Queue {
        cause: TrySendError::Full(Charged { original, permit }),
    } = error
    else {
        panic!("native Full must not become a capacity failure or closure");
    };
    let refused_pointer = original.bytes.as_ptr();
    let charged = capacity.available_permits();
    let charge = permit.num_permits();
    let queued = incoming.try_recv().unwrap();
    let before_disposal = disposed.lock().unwrap().clone();
    drop((original, permit));
    drop(queued);
    let after_disposal = disposed.lock().unwrap().clone();
    let released = capacity.available_permits();

    assert!(accepted.is_ok());
    assert_eq!(refused_pointer, pointer);
    assert_eq!((charged, charge, released), (0, 1, 2));
    assert!(source_keeps_cause);
    assert_eq!(source_message, "no available capacity");
    assert!(diagnostic.contains("Full(..)"));
    assert_eq!(before_disposal, [] as [u8; 0]);
    assert_eq!(after_disposal, [5, 4]);
}

#[test]
fn closed_channel_preserves_its_original_and_charge() {
    let disposed = Arc::new(Mutex::new(Vec::new()));
    let capacity = Arc::new(Semaphore::new(1));
    let (ingress, mut incoming) = mpsc::channel(1);
    incoming.close();
    let original = Payload::new(6, &disposed);
    let pointer = original.bytes.as_ptr();
    let refused = try_retain_charged(&ingress, &capacity, original);
    let Err(IngressError::Queue {
        cause: TrySendError::Closed(Charged { original, permit }),
    }) = refused
    else {
        panic!("native Closed must retain the original and its charge");
    };
    let refused_pointer = original.bytes.as_ptr();
    let charged = capacity.available_permits();
    let charge = permit.num_permits();
    let before_disposal = disposed.lock().unwrap().clone();
    drop((original, permit));
    let after_disposal = disposed.lock().unwrap().clone();
    let released = capacity.available_permits();

    assert_eq!(refused_pointer, pointer);
    assert_eq!((charged, charge, released), (0, 1, 1));
    assert_eq!(before_disposal, [] as [u8; 0]);
    assert_eq!(after_disposal, [6]);
}
