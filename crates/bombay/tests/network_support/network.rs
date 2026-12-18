//! Shared concrete TLS inputs for public remote application tests.
use super::certificates::{Holder, deployment_roots, endpoints};
use bombay::remote::{ConnectionEndpoints, CredentialSource, Network, NetworkLayout};
use std::net::TcpListener;
use std::num::{NonZeroU16, NonZeroU32, NonZeroUsize};

pub(crate) fn client_layout(connect: ConnectionEndpoints) -> NetworkLayout {
    Network::client(connect, CredentialSource::Base64(Box::from(""))).layout
}

pub(crate) fn network(layout: NetworkLayout) -> Network {
    Network {
        max_retained_queries: NonZeroUsize::new(2).expect("positive fixture limit"),
        max_sessions: NonZeroUsize::new(1_000).expect("positive fixture limit"),
        max_pending_links: NonZeroUsize::new(100).expect("positive fixture limit"),
        max_tls_connections: NonZeroUsize::new(16).expect("positive fixture limit"),
        batch_bytes: NonZeroU16::MAX,
        receive_buffer_bytes: NonZeroU32::new(1 << 20).expect("positive fixture limit"),
        reassembly_bytes: NonZeroUsize::new(1 << 30).expect("positive fixture limit"),
        ..Network::with_defaults(layout, deployment_roots())
    }
}

pub(crate) fn listening(holder: &Holder) -> Network {
    network(NetworkLayout::Peer {
        connect: None,
        listen: Some(endpoints(holder, vec!["localhost:0".to_owned()])),
    })
}

pub(crate) fn configuration(address: &str, role: &EndpointRole) -> Network {
    let addresses = vec![
        address
            .strip_prefix("tls/")
            .expect("the fixture uses TLS")
            .to_owned(),
    ];
    network(match role {
        EndpointRole::Receiver => NetworkLayout::Peer {
            connect: None,
            listen: Some(endpoints(&Holder::Recipient, addresses)),
        },
        EndpointRole::Router => NetworkLayout::Peer {
            connect: None,
            listen: Some(endpoints(&Holder::Router, addresses)),
        },
        EndpointRole::Caller => NetworkLayout::Peer {
            connect: Some(endpoints(&Holder::Caller, addresses)),
            listen: None,
        },
    })
}

pub(crate) enum EndpointRole {
    Caller,
    Receiver,
    Router,
}
pub(crate) fn reserve_listener() -> TcpListener {
    TcpListener::bind(("localhost", 0)).expect("the fixture reserves a local port")
}

/// Reserve `N` local ephemeral ports simultaneously and drop them together so
/// distinct listeners in one topology never collide on an immediately reused port.
pub(crate) fn reserve_localhost_addresses<const N: usize>() -> [String; N] {
    let listeners: Vec<TcpListener> = (0..N).map(|_| reserve_listener()).collect();
    let addresses: Vec<String> = listeners
        .iter()
        .map(|listener| {
            format!(
                "localhost:{}",
                listener.local_addr().expect("listener is bound").port()
            )
        })
        .collect();
    drop(listeners);
    addresses
        .try_into()
        .expect("exact reserved address count matches N")
}

pub(crate) fn listener_address(addresses: Vec<String>) -> String {
    let [address]: [String; 1] = addresses
        .try_into()
        .expect("the fixture Node owns exactly one TLS listener");
    format!("tls/{address}")
}
