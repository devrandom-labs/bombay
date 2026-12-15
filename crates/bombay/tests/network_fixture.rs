#![cfg(feature = "remote")]

mod network_support;

use bombay::remote::{MeshStartupError, TransportStartupError};
use bombay::{ShutdownReport, StartupError};
use network_support::network::reserve_listener;
use network_support::startup::ExpectStarted;
use std::io::ErrorKind;
use std::net::TcpListener;
use std::panic::{AssertUnwindSafe, catch_unwind};

#[tokio::test(flavor = "current_thread")]
async fn listener_reservation_matches_the_configured_host() {
    let reservation = reserve_listener();
    let reserved = reservation.local_addr().expect("the socket is bound");
    let address = format!("localhost:{}", reserved.port());
    let selected = tokio::net::lookup_host(address.as_str())
        .await
        .expect("the configured local host resolves")
        .next()
        .expect("the TLS owner selects the first resolved address");
    let attempt = TcpListener::bind(selected);
    let refusal = match attempt {
        Err(cause) => cause,
        Ok(listener) => {
            let actual = listener.local_addr().expect("the second socket is bound");
            drop(listener);
            drop(reservation);
            panic!("the TLS address {actual} accepted a listener while {reserved} remained held");
        }
    };
    drop(reservation);

    assert_eq!(refusal.kind(), ErrorKind::AddrInUse);
    assert_eq!(reserved, selected);
}

fn transport_open_refusal() -> Result<(), StartupError> {
    Err(StartupError::Mesh {
        error: MeshStartupError::Transport(TransportStartupError::Open {
            cause: "address in use".into(),
        }),
        started: ShutdownReport::default(),
    })
}

#[test]
fn startup_panic_names_the_native_open_cause() {
    let refusal_debug = format!("{:?}", transport_open_refusal().unwrap_err());

    let payload = catch_unwind(AssertUnwindSafe(|| {
        transport_open_refusal().expect_started("gateway starts");
    }))
    .unwrap_err();
    let message = payload
        .downcast::<String>()
        .expect("the startup panic formats its message");

    assert_eq!(
        *message,
        format!(
            "gateway starts: the mesh did not start: the mesh session did not open: \
             native mesh transport startup failed: address in use\n{refusal_debug}"
        )
    );
}
