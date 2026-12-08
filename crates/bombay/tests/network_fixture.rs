#![cfg(feature = "remote")]

mod network_support;

use network_support::network::reserve_listener;
use std::io::ErrorKind;
use std::net::TcpListener;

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
