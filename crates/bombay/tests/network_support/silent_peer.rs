//! Shared non-TLS TCP listener that accepts connections without answering TLS `ClientHello`,
//! or asserts that no TCP dial reached it during a quiet window.

use super::network::reserve_listener;
use core::time::Duration;
use std::io::{self, Read};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::thread;
use tokio::task;
use tokio::time::{Instant, sleep};

const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// A peer that accepts TCP and never answers the TLS `ClientHello`.
pub(crate) struct SilentPeer {
    listener: TcpListener,
    address: SocketAddr,
}

impl SilentPeer {
    /// The TLS client refuses a bracketed IPv6 address as its server name.
    pub(crate) fn locator(&self) -> String {
        format!("localhost:{}", self.address.port())
    }

    pub(crate) fn bind() -> Self {
        let listener = reserve_listener();
        let address = listener.local_addr().expect("the silent peer address");
        Self { listener, address }
    }

    pub(crate) async fn accept_client_hello(
        self,
        accept_deadline: Duration,
        read_timeout: Duration,
    ) -> TcpStream {
        let accepting = task::spawn_blocking(move || {
            let mut stream = accept_within_deadline(&self.listener, accept_deadline);
            stream
                .set_read_timeout(Some(read_timeout))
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

    /// Assert that no TCP connection attempt arrives during `window`.
    pub(crate) async fn assert_no_dial_within(&self, window: Duration) {
        self.listener
            .set_nonblocking(true)
            .expect("a pollable silent peer");
        let started = Instant::now();
        loop {
            match self.listener.accept() {
                Ok((_stream, peer_addr)) => {
                    panic!(
                        "unexpected TCP dial reached silent peer {} from {peer_addr} after {:?}",
                        self.address,
                        started.elapsed()
                    );
                }
                Err(cause) if cause.kind() == io::ErrorKind::WouldBlock => {
                    if started.elapsed() >= window {
                        return;
                    }
                    sleep(POLL_INTERVAL).await;
                }
                Err(cause) => panic!("the silent peer accept failed: {cause}"),
            }
        }
    }
}

/// A blocking `accept` would hold the runtime open after a failed assertion.
fn accept_within_deadline(listener: &TcpListener, deadline: Duration) -> TcpStream {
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
                assert!(started.elapsed() < deadline, "the opening never connected");
                thread::sleep(POLL_INTERVAL);
            }
            Err(cause) => panic!("the silent peer accept failed: {cause}"),
        }
    }
}
