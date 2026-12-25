//! Configuration mapping and finite native ingress controls; no full service-lifetime proof.

use super::super::startup::TransportStartupError;
use super::{
    ConnectStrategy, ConnectionEndpoints, CredentialSource, LinkKeepAlive, LinkKeepAliveError,
    Network, NetworkLayout, WireProfile,
};
use serde_json::{Value, json};
use std::error::Error;
#[cfg(unix)]
use std::ffi::OsString;
use std::num::{NonZeroU16, NonZeroU32, NonZeroUsize};
#[cfg(unix)]
use std::os::unix::ffi::OsStringExt;
use std::path::PathBuf;
use std::ptr;
use std::time::Duration;
use tokio::sync::Semaphore;
use zenoh_config::{EndPoint, EndPoints, ModeDependent, WhatAmI};
use zenoh_protocol::core::LocatorsStrategy;

#[path = "../network_support/mod.rs"]
#[allow(
    clippy::duplicate_mod,
    reason = "every compile root mounts the same shared TLS fixture"
)]
mod network_support;

fn connecting() -> ConnectionEndpoints {
    ConnectionEndpoints {
        addresses: vec!["router.example.test:7447".into(), "[::1]:7448".into()],
        certificate: CredentialSource::File("unopened-connect-certificate.pem".into()),
        private_key: CredentialSource::File("unopened-connect-key.pem".into()),
    }
}

fn listening() -> ConnectionEndpoints {
    ConnectionEndpoints {
        addresses: vec!["[::]:7449".into()],
        certificate: CredentialSource::File("unopened-listen-certificate.pem".into()),
        private_key: CredentialSource::File("unopened-listen-key.pem".into()),
    }
}

fn peer() -> Network {
    Network {
        layout: NetworkLayout::Peer {
            connect: Some(connecting()),
            listen: Some(listening()),
        },
        deployment_roots: CredentialSource::File("unopened-deployment-roots.pem".into()),
        link_keep_alive: LinkKeepAlive::standard(),
        open_timeout: Duration::from_secs(10),
        max_retained_queries: NonZeroUsize::new(7).unwrap(),
        max_sessions: NonZeroUsize::new(1_000).unwrap(),
        max_pending_links: NonZeroUsize::new(100).unwrap(),
        max_tls_connections: NonZeroUsize::new(16).unwrap(),
        batch_bytes: NonZeroU16::MAX,
        receive_buffer_bytes: NonZeroU32::new(1 << 20).unwrap(),
        reassembly_bytes: NonZeroUsize::new(1 << 30).unwrap(),
        tx_data_batches: NonZeroUsize::new(3).unwrap(),
        wait_before_drop: Duration::from_micros(1_500),
    }
}

#[test]
fn transport_limits_reach_their_native_owners() {
    let network = Network {
        max_sessions: NonZeroUsize::new(11).unwrap(),
        max_pending_links: NonZeroUsize::new(13).unwrap(),
        max_tls_connections: NonZeroUsize::new(17).unwrap(),
        batch_bytes: NonZeroU16::new(4_096).unwrap(),
        receive_buffer_bytes: NonZeroU32::new(196_608).unwrap(),
        reassembly_bytes: NonZeroUsize::new(32_768).unwrap(),
        ..peer()
    };
    let config = network.to_configuration().unwrap();
    let transport = config.transport();
    assert_eq!(
        (
            *transport.unicast().max_sessions(),
            *transport.unicast().accept_pending(),
            transport
                .link()
                .tls()
                .max_connections()
                .map(NonZeroUsize::get),
            *transport.link().tx().batch_size(),
            transport
                .link()
                .rx()
                .unicast_buffer_limit()
                .map(NonZeroU32::get),
            *transport.link().rx().max_message_size(),
        ),
        (11, 13, Some(17), 4_096, Some(196_608), 32_768)
    );
}

#[test]
fn startup_never_waits_for_scouting_under_any_layout() {
    for layout in [
        NetworkLayout::Client {
            connect: connecting(),
            strategy: ConnectStrategy::All,
        },
        NetworkLayout::Client {
            connect: connecting(),
            strategy: ConnectStrategy::PriorityFailover,
        },
        NetworkLayout::Peer {
            connect: Some(connecting()),
            listen: Some(listening()),
        },
        NetworkLayout::Router {
            listen: listening(),
            connect: Some(connecting()),
        },
    ] {
        let config = Network { layout, ..peer() }.to_configuration().unwrap();
        assert_eq!(config.scouting().delay(), &Some(0));
        assert_eq!(
            config.open().return_conditions().connect_scouted(),
            &Some(false)
        );
    }
}

#[test]
fn open_timeout_reaches_the_sdk_exactly_and_refuses_values_outside_its_bounds() {
    for (open_timeout, millis) in [
        (Duration::from_millis(100), 100),
        (Duration::from_millis(101), 101),
        (Duration::from_secs(10), 10_000),
        (Duration::from_millis(599_999), 599_999),
        (Duration::from_secs(600), 600_000),
    ] {
        let network = Network {
            open_timeout,
            ..peer()
        };
        let config = network.to_configuration().unwrap();
        assert_eq!(*config.transport().unicast().open_timeout(), millis);
    }
    for open_timeout in [
        Duration::ZERO,
        Duration::from_millis(99),
        Duration::from_nanos(100_000_001),
        Duration::from_millis(600_001),
        Duration::MAX,
    ] {
        let network = Network {
            open_timeout,
            ..peer()
        };
        assert!(
            matches!(
                network.to_configuration(),
                Err(TransportStartupError::Unsupported {
                    field: "transport/unicast/open_timeout"
                })
            ),
            "{open_timeout:?}"
        );
    }
}

#[test]
fn only_routers_and_peers_have_upstreams_to_wait_for() {
    let addresses = connecting().addresses;
    for (layout, expected) in [
        (
            NetworkLayout::Client {
                connect: connecting(),
                strategy: ConnectStrategy::All,
            },
            Vec::new(),
        ),
        (
            NetworkLayout::Client {
                connect: connecting(),
                strategy: ConnectStrategy::PriorityFailover,
            },
            Vec::new(),
        ),
        (
            NetworkLayout::Peer {
                connect: Some(connecting()),
                listen: None,
            },
            addresses.clone(),
        ),
        (
            NetworkLayout::Router {
                listen: listening(),
                connect: Some(connecting()),
            },
            addresses,
        ),
        (
            NetworkLayout::Router {
                listen: listening(),
                connect: None,
            },
            Vec::new(),
        ),
    ] {
        assert_eq!(
            Network { layout, ..peer() }.background_upstreams(),
            expected
        );
    }
}

#[test]
fn unsupported_transport_limits_refuse_before_opening() {
    let undersized = Network {
        batch_bytes: NonZeroU16::new(4_095).unwrap(),
        ..peer()
    };
    let excessive = Network {
        max_pending_links: NonZeroUsize::new(usize::MAX).unwrap(),
        ..peer()
    };
    let excessive_tls = Network {
        max_tls_connections: NonZeroUsize::new(Semaphore::MAX_PERMITS + 1).unwrap(),
        ..peer()
    };
    let undersized = undersized.to_configuration();
    let excessive = excessive.to_configuration();
    let excessive_tls = excessive_tls.to_configuration();
    assert!(matches!(
        undersized,
        Err(TransportStartupError::Unsupported {
            field: "transport/link/tx/batch_size"
        })
    ));
    assert!(matches!(
        excessive,
        Err(TransportStartupError::Unsupported {
            field: "transport/unicast/accept_pending"
        })
    ));
    assert!(matches!(
        excessive_tls,
        Err(TransportStartupError::Unsupported {
            field: "transport/link/tls/max_connections"
        })
    ));
}

// Observe every original address/path/secret allocation without copying contents.
fn originals(network: &Network) -> Vec<(*const u8, usize)> {
    let directions = match &network.layout {
        NetworkLayout::Client { connect, .. } => [Some(connect), None],
        NetworkLayout::Peer { connect, listen } => [connect.as_ref(), listen.as_ref()],
        NetworkLayout::Router { listen, connect } => [connect.as_ref(), Some(listen)],
    };
    let mut sources = vec![&network.deployment_roots];
    let mut originals = Vec::new();
    for direction in directions.into_iter().flatten() {
        originals.extend(
            direction
                .addresses
                .iter()
                .map(|address| (address.as_ptr(), address.len())),
        );
        sources.extend([&direction.certificate, &direction.private_key]);
    }
    originals.extend(sources.into_iter().map(|source| {
        let bytes = match source {
            CredentialSource::File(path) => path.as_os_str().as_encoded_bytes(),
            CredentialSource::Base64(secret) => secret.as_bytes(),
        };
        (bytes.as_ptr(), bytes.len())
    }));
    originals
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "compare every independent native getter with the explicitly supplied connection inputs"
)]
#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
fn layouts_preserve_addresses_credentials_and_the_fixed_profile() {
    for (layout, expected_mode, expected_connect, expected_listen) in [
        (
            NetworkLayout::Peer {
                connect: Some(connecting()),
                listen: None,
            },
            WhatAmI::Peer,
            vec!["router.example.test:7447", "[::1]:7448"],
            vec![],
        ),
        (
            NetworkLayout::Peer {
                connect: None,
                listen: Some(listening()),
            },
            WhatAmI::Peer,
            vec![],
            vec!["[::]:7449"],
        ),
        (
            NetworkLayout::Peer {
                connect: Some(connecting()),
                listen: Some(listening()),
            },
            WhatAmI::Peer,
            vec!["router.example.test:7447", "[::1]:7448"],
            vec!["[::]:7449"],
        ),
        (
            NetworkLayout::Client {
                connect: connecting(),
                strategy: ConnectStrategy::All,
            },
            WhatAmI::Client,
            vec!["router.example.test:7447", "[::1]:7448"],
            vec![],
        ),
        (
            NetworkLayout::Client {
                connect: connecting(),
                strategy: ConnectStrategy::PriorityFailover,
            },
            WhatAmI::Client,
            vec!["router.example.test:7447", "[::1]:7448"],
            vec![],
        ),
        (
            NetworkLayout::Router {
                listen: listening(),
                connect: None,
            },
            WhatAmI::Router,
            vec![],
            vec!["[::]:7449"],
        ),
        (
            NetworkLayout::Router {
                listen: listening(),
                connect: Some(connecting()),
            },
            WhatAmI::Router,
            vec!["router.example.test:7447", "[::1]:7448"],
            vec!["[::]:7449"],
        ),
    ] {
        let network = Network { layout, ..peer() };
        let before = originals(&network);
        let config = network.to_configuration().unwrap();
        let after = originals(&network);
        assert_eq!(before, after);
        assert_eq!(config.id(), &None);
        assert_eq!(config.mode(), &Some(expected_mode));
        assert_eq!(
            config.queries_max_retained(),
            &Some(network.max_retained_queries)
        );
        let connect = config.connect().endpoints().get(expected_mode).unwrap();
        let endpoints: Vec<&EndPoint> = match (&network.layout, connect.as_slice()) {
            (_, []) => Vec::new(),
            (
                NetworkLayout::Client {
                    strategy: ConnectStrategy::PriorityFailover,
                    ..
                },
                entries,
            ) => entries
                .iter()
                .map(|entry| match entry {
                    EndPoints::Single(endpoint) => endpoint,
                    EndPoints::Locators(other) => {
                        panic!(
                            "PriorityFailover must emit EndPoints::Single entries, got {other:?}"
                        )
                    }
                })
                .collect(),
            (_, [EndPoints::Locators(group)]) => {
                assert_eq!(group.strategy, LocatorsStrategy::AllOf);
                group.locators.iter().collect()
            }
            _ => panic!("outgoing addresses must form one native all-of group"),
        };
        let listen = config.listen().endpoints().get(expected_mode).unwrap();
        let actual_connect: Vec<_> = endpoints
            .iter()
            .map(|endpoint| endpoint.address().to_string())
            .collect();
        let actual_listen: Vec<_> = listen
            .iter()
            .map(|endpoint| endpoint.address().to_string())
            .collect();
        assert_eq!(actual_connect, expected_connect);
        assert_eq!(actual_listen, expected_listen);
        for endpoint in endpoints.into_iter().chain(listen) {
            assert_eq!(endpoint.protocol().as_ref(), "tls");
            assert!(endpoint.metadata().is_empty());
            assert!(endpoint.config().is_empty());
        }
        let tls = config.transport().link().tls();
        assert_eq!(
            tls.max_credential_file_bytes().map(NonZeroU32::get),
            Some(65_536)
        );
        assert_eq!(
            config.transport().link().protocols().as_deref(),
            Some(["tls".to_owned()].as_slice())
        );
        assert_eq!(tls.enable_mtls(), &Some(true));
        assert_eq!(tls.verify_name_on_connect(), &Some(true));
        assert_eq!(tls.use_public_pki(), &Some(false));
        assert_eq!(config.scouting().multicast().enabled(), &Some(false));
        assert_eq!(config.scouting().gossip().enabled(), &Some(false));
        assert!(!config.adminspace().enabled());
        let multicast_listen = config
            .scouting()
            .multicast()
            .listen()
            .as_ref()
            .and_then(|value| value.get(expected_mode));
        assert_eq!(multicast_listen, Some(&false));
        assert_eq!(
            tls.root_ca_certificate().as_deref(),
            Some("unopened-deployment-roots.pem")
        );
        let expected_connect_certificate =
            (!expected_connect.is_empty()).then_some("unopened-connect-certificate.pem");
        let expected_connect_key =
            (!expected_connect.is_empty()).then_some("unopened-connect-key.pem");
        let expected_listen_certificate =
            (!expected_listen.is_empty()).then_some("unopened-listen-certificate.pem");
        let expected_listen_key =
            (!expected_listen.is_empty()).then_some("unopened-listen-key.pem");
        assert_eq!(
            tls.connect_certificate().as_deref(),
            expected_connect_certificate
        );
        assert_eq!(tls.connect_private_key().as_deref(), expected_connect_key);
        assert_eq!(
            tls.listen_certificate().as_deref(),
            expected_listen_certificate
        );
        assert_eq!(tls.listen_private_key().as_deref(), expected_listen_key);
        for source in [
            tls.root_ca_certificate_base64(),
            tls.connect_certificate_base64(),
            tls.connect_private_key_base64(),
            tls.listen_certificate_base64(),
            tls.listen_private_key_base64(),
        ] {
            assert!(source.is_none());
        }
    }
}

#[test]
fn all_five_base64_sources_remain_distinct_in_the_native_getters() {
    let network = Network {
        deployment_roots: CredentialSource::Base64("cm9vdHM=".into()),
        layout: NetworkLayout::Peer {
            connect: Some(ConnectionEndpoints {
                certificate: CredentialSource::Base64("Y29ubmVjdC1jZXJ0".into()),
                private_key: CredentialSource::Base64("Y29ubmVjdC1rZXk=".into()),
                ..connecting()
            }),
            listen: Some(ConnectionEndpoints {
                certificate: CredentialSource::Base64("bGlzdGVuLWNlcnQ=".into()),
                private_key: CredentialSource::Base64("bGlzdGVuLWtleQ==".into()),
                ..listening()
            }),
        },
        ..peer()
    };
    let before = originals(&network);
    let config = network.to_configuration().unwrap();
    let after = originals(&network);
    let tls = config.transport().link().tls();
    assert_eq!(before, after);
    for (source, expected) in [
        (tls.root_ca_certificate_base64(), "cm9vdHM="),
        (tls.connect_certificate_base64(), "Y29ubmVjdC1jZXJ0"),
        (tls.connect_private_key_base64(), "Y29ubmVjdC1rZXk="),
        (tls.listen_certificate_base64(), "bGlzdGVuLWNlcnQ="),
        (tls.listen_private_key_base64(), "bGlzdGVuLWtleQ=="),
    ] {
        // Serialize only the actual typed secret getter; Config skips these fields.
        let actual = serde_json::to_value(source).unwrap();
        assert_eq!(actual, Value::String(expected.into()));
    }
    for source in [
        tls.root_ca_certificate(),
        tls.connect_certificate(),
        tls.connect_private_key(),
        tls.listen_certificate(),
        tls.listen_private_key(),
    ] {
        assert!(source.is_none());
    }
}

#[test]
fn mixed_credential_sources_preserve_each_selection_and_refused_original() {
    let mut network = Network {
        layout: NetworkLayout::Peer {
            connect: Some(ConnectionEndpoints {
                certificate: CredentialSource::Base64("Y29ubmVjdC1jZXJ0".into()),
                ..connecting()
            }),
            listen: Some(ConnectionEndpoints {
                private_key: CredentialSource::Base64("bGlzdGVuLWtleQ==".into()),
                ..listening()
            }),
        },
        ..peer()
    };
    let before = originals(&network);
    let config = network.to_configuration().unwrap();
    let after = originals(&network);
    let NetworkLayout::Peer {
        connect: Some(connect),
        ..
    } = &mut network.layout
    else {
        panic!("the mixed profile supplies the connecting direction");
    };
    connect.addresses[0] = String::new();
    let before_refusal = originals(&network);
    let refusal = network.to_configuration().unwrap_err();
    let after_refusal = originals(&network);
    let tls = config.transport().link().tls();
    assert_eq!(before, after);
    assert_eq!(before_refusal, after_refusal);
    assert!(matches!(
        refusal,
        TransportStartupError::Address {
            field: "connect/endpoints",
            ..
        }
    ));
    for (file, encoded, expected_file, expected_encoded) in [
        (
            tls.root_ca_certificate(),
            tls.root_ca_certificate_base64(),
            Some("unopened-deployment-roots.pem"),
            None,
        ),
        (
            tls.connect_certificate(),
            tls.connect_certificate_base64(),
            None,
            Some("Y29ubmVjdC1jZXJ0"),
        ),
        (
            tls.connect_private_key(),
            tls.connect_private_key_base64(),
            Some("unopened-connect-key.pem"),
            None,
        ),
        (
            tls.listen_certificate(),
            tls.listen_certificate_base64(),
            Some("unopened-listen-certificate.pem"),
            None,
        ),
        (
            tls.listen_private_key(),
            tls.listen_private_key_base64(),
            None,
            Some("bGlzdGVuLWtleQ=="),
        ),
    ] {
        let actual_encoded = serde_json::to_value(encoded).unwrap();
        let expected_encoded =
            expected_encoded.map_or(Value::Null, |encoded| Value::String(encoded.into()));
        assert_eq!(file.as_deref(), expected_file);
        assert_eq!(actual_encoded, expected_encoded);
    }
}

#[test]
fn empty_directions_and_absent_peer_connections_refuse_without_consuming_inputs() {
    let mut empty_connect = connecting();
    empty_connect.addresses.clear();
    let mut empty_listen = listening();
    empty_listen.addresses.clear();
    let mut empty_client = connecting();
    empty_client.addresses.clear();
    let mut empty_connect_beside_listen = connecting();
    empty_connect_beside_listen.addresses.clear();
    let mut empty_listen_beside_connect = listening();
    empty_listen_beside_connect.addresses.clear();
    let mut empty_router_listen = listening();
    empty_router_listen.addresses.clear();
    let mut empty_router_connect = connecting();
    empty_router_connect.addresses.clear();
    for (layout, expected_field) in [
        (
            NetworkLayout::Peer {
                connect: None,
                listen: None,
            },
            "connect/listen/endpoints",
        ),
        (
            NetworkLayout::Peer {
                connect: Some(empty_connect),
                listen: None,
            },
            "connect/endpoints",
        ),
        (
            NetworkLayout::Peer {
                connect: None,
                listen: Some(empty_listen),
            },
            "listen/endpoints",
        ),
        (
            NetworkLayout::Client {
                connect: empty_client,
                strategy: ConnectStrategy::All,
            },
            "connect/endpoints",
        ),
        (
            NetworkLayout::Peer {
                connect: Some(empty_connect_beside_listen),
                listen: Some(listening()),
            },
            "connect/endpoints",
        ),
        (
            NetworkLayout::Peer {
                connect: Some(connecting()),
                listen: Some(empty_listen_beside_connect),
            },
            "listen/endpoints",
        ),
        (
            NetworkLayout::Router {
                listen: empty_router_listen,
                connect: None,
            },
            "listen/endpoints",
        ),
        (
            NetworkLayout::Router {
                listen: listening(),
                connect: Some(empty_router_connect),
            },
            "connect/endpoints",
        ),
    ] {
        let network = Network { layout, ..peer() };
        let before = originals(&network);
        let refusal = network.to_configuration().unwrap_err();
        let after = originals(&network);
        assert_eq!(before, after);
        assert!(
            matches!(refusal, TransportStartupError::Unsupported { field } if field == expected_field)
        );
    }
}

#[test]
fn injected_endpoint_metadata_and_configuration_are_not_plain_addresses() {
    for address in [
        "localhost:7447?priority=1",
        "localhost:7447#server_name=other",
    ] {
        let mut connect = connecting();
        connect.addresses = vec![address.into()];
        let mut listen = listening();
        listen.addresses = vec![address.into()];
        let mut router_listen = listening();
        router_listen.addresses = vec![address.into()];
        let mut router_connect = connecting();
        router_connect.addresses = vec![address.into()];
        for (layout, expected_field) in [
            (
                NetworkLayout::Client {
                    connect,
                    strategy: ConnectStrategy::All,
                },
                "connect/endpoints",
            ),
            (
                NetworkLayout::Peer {
                    connect: None,
                    listen: Some(listen),
                },
                "listen/endpoints",
            ),
            (
                NetworkLayout::Router {
                    listen: router_listen,
                    connect: None,
                },
                "listen/endpoints",
            ),
            (
                NetworkLayout::Router {
                    listen: listening(),
                    connect: Some(router_connect),
                },
                "connect/endpoints",
            ),
        ] {
            let network = Network { layout, ..peer() };
            let before = originals(&network);
            let refusal = network.to_configuration().unwrap_err();
            let after = originals(&network);
            assert_eq!(before, after);
            assert!(
                matches!(refusal, TransportStartupError::Unsupported { field } if field == expected_field)
            );
        }
    }
}

#[test]
fn native_address_failures_preserve_the_actual_error_source_and_input() {
    for address in [String::new(), "a".repeat(256)] {
        let native_refusal = EndPoint::new("tls", &address, "", "").unwrap_err();
        let expected_native_display = native_refusal.to_string();
        let expected_native_debug = format!("{native_refusal:?}");
        let mut connect = connecting();
        connect.addresses = vec![address];
        let network = Network {
            layout: NetworkLayout::Client {
                connect,
                strategy: ConnectStrategy::All,
            },
            ..peer()
        };
        let before = originals(&network);
        let refusal = network.to_configuration().unwrap_err();
        let after = originals(&network);
        let source = refusal
            .source()
            .expect("the native endpoint failure remains available");
        let TransportStartupError::Address { field, cause } = &refusal else {
            panic!("native endpoint grammar owns this refusal");
        };
        let display = refusal.to_string();
        let debug = format!("{refusal:?}");
        let native_display = cause.to_string();
        let native_debug = format!("{cause:?}");
        assert_eq!(before, after);
        assert_eq!(*field, "connect/endpoints");
        assert!(ptr::addr_eq(source, cause.as_ref()));
        assert_eq!(native_display, expected_native_display);
        assert_eq!(native_debug, expected_native_debug);
        assert_eq!(
            display,
            "network address construction failed: connect/endpoints"
        );
        assert_eq!(
            debug,
            "TransportStartupError(network address construction failed: connect/endpoints)"
        );
        assert_ne!(display, native_display);
    }
}

#[test]
fn native_query_capacity_accepts_the_maximum_and_refuses_one_beyond() {
    let mut network = peer();
    network.max_retained_queries = NonZeroUsize::new(Semaphore::MAX_PERMITS).unwrap();
    let config = network.to_configuration().unwrap();
    network.max_retained_queries = NonZeroUsize::new(Semaphore::MAX_PERMITS + 1).unwrap();
    let before = originals(&network);
    let refusal = network.to_configuration().unwrap_err();
    let after = originals(&network);
    assert_eq!(
        config.queries_max_retained().unwrap().get(),
        Semaphore::MAX_PERMITS
    );
    assert_eq!(before, after);
    assert!(matches!(
        refusal,
        TransportStartupError::QueryLimitExcessive
    ));
}

#[cfg(unix)]
#[test]
fn non_utf8_credential_paths_preserve_all_five_original_allocations() {
    for expected_field in [
        "root_ca_certificate",
        "connect_certificate",
        "connect_private_key",
        "listen_certificate",
        "listen_private_key",
    ] {
        let mut network = peer();
        let NetworkLayout::Peer {
            connect: Some(connect),
            listen: Some(listen),
        } = &mut network.layout
        else {
            panic!("the explicit fixture supplies both directions");
        };
        let source = match expected_field {
            "root_ca_certificate" => &mut network.deployment_roots,
            "connect_certificate" => &mut connect.certificate,
            "connect_private_key" => &mut connect.private_key,
            "listen_certificate" => &mut listen.certificate,
            "listen_private_key" => &mut listen.private_key,
            _ => unreachable!("the finite fields are exhaustive"),
        };
        *source = CredentialSource::File(PathBuf::from(OsString::from_vec(vec![b'p', 255])));
        let before = originals(&network);
        let refusal = network.to_configuration().unwrap_err();
        let after = originals(&network);
        assert_eq!(before, after);
        assert!(
            matches!(refusal, TransportStartupError::CredentialPath { field } if field == expected_field)
        );
    }
}

fn query_layouts() -> [NetworkLayout; 6] {
    [
        NetworkLayout::Peer {
            connect: Some(connecting()),
            listen: None,
        },
        NetworkLayout::Peer {
            connect: None,
            listen: Some(listening()),
        },
        NetworkLayout::Peer {
            connect: Some(connecting()),
            listen: Some(listening()),
        },
        NetworkLayout::Client {
            connect: connecting(),
            strategy: ConnectStrategy::All,
        },
        NetworkLayout::Router {
            listen: listening(),
            connect: None,
        },
        NetworkLayout::Router {
            listen: listening(),
            connect: Some(connecting()),
        },
    ]
}

#[test]
fn role_constructors_select_each_layout_with_bounded_defaults() {
    let roots = || CredentialSource::File("unopened-deployment-roots.pem".into());
    let expected_connect = vec!["router.example.test:7447", "[::1]:7448"];
    let expected_listen = vec!["[::]:7449"];

    let cases = [
        (
            Network::client(connecting(), roots()),
            WhatAmI::Client,
            expected_connect.as_slice(),
            &[][..],
        ),
        (
            Network::peer(Some(listening()), Some(connecting()), roots()),
            WhatAmI::Peer,
            expected_connect.as_slice(),
            expected_listen.as_slice(),
        ),
        (
            Network::router(listening(), Some(connecting()), roots()),
            WhatAmI::Router,
            expected_connect.as_slice(),
            expected_listen.as_slice(),
        ),
    ];

    for (network, expected_mode, want_connect, want_listen) in cases {
        assert_eq!(network.max_retained_queries.get(), 64);
        assert_eq!(network.max_sessions.get(), 16);
        assert_eq!(network.max_pending_links.get(), 16);
        assert_eq!(network.max_tls_connections.get(), 16);
        assert_eq!(network.batch_bytes.get(), 8_192);
        assert_eq!(network.receive_buffer_bytes.get(), 1 << 20);
        assert_eq!(network.reassembly_bytes.get(), 1 << 16);

        let config = network.to_configuration().unwrap();
        assert_eq!(config.mode(), &Some(expected_mode));
        assert!(!config.adminspace().enabled());

        let connect_endpoints = match config
            .connect()
            .endpoints()
            .get(expected_mode)
            .unwrap()
            .as_slice()
        {
            [] => &[][..],
            [EndPoints::Locators(group)] => {
                assert_eq!(group.strategy, LocatorsStrategy::AllOf);
                group.locators.as_slice()
            }
            _ => panic!("outgoing addresses must form one native all-of group"),
        };
        let actual_connect: Vec<_> = connect_endpoints
            .iter()
            .map(|endpoint| endpoint.address().to_string())
            .collect();
        let actual_listen: Vec<_> = config
            .listen()
            .endpoints()
            .get(expected_mode)
            .unwrap()
            .iter()
            .map(|endpoint| endpoint.address().to_string())
            .collect();
        assert_eq!(actual_connect, want_connect);
        assert_eq!(actual_listen, want_listen);
    }
}

#[test]
fn query_publication_sets_data_batch_capacity_in_every_layout() {
    for layout in query_layouts() {
        let network = Network { layout, ..peer() };
        let config = network.to_configuration().unwrap();
        let size = config.transport().link().tx().queue().size();
        assert_eq!(*size.data(), 3);
        assert_eq!(
            [
                *size.control(),
                *size.real_time(),
                *size.interactive_high(),
                *size.interactive_low(),
                *size.data_high(),
                *size.data_low(),
                *size.background(),
            ],
            [2; 7],
        );
    }
}

#[test]
fn query_publication_bounds_drop_queue_refill_wait_in_microseconds_in_every_layout() {
    for layout in query_layouts() {
        let network = Network { layout, ..peer() };
        let config = network.to_configuration().unwrap();
        let wait = config
            .transport()
            .link()
            .tx()
            .queue()
            .congestion_control()
            .drop()
            .wait_before_drop();
        assert_eq!(*wait, 1_500);
    }
}

#[test]
fn query_publication_overwrites_all_incoming_queries_without_other_filters() {
    for layout in query_layouts() {
        let network = Network { layout, ..peer() };
        let config = network.to_configuration().unwrap();
        let actual = serde_json::to_value(config.qos().network()).unwrap();
        let expected = json!([{
            "id": null,
            "zids": null,
            "interfaces": null,
            "link_protocols": null,
            "messages": ["query"],
            "key_exprs": null,
            "overwrite": {
                "congestion_control": "drop",
                "priority": null,
                "express": null
            },
            "flows": ["ingress"],
            "qos": null,
            "payload_size": null
        }]);
        assert_eq!(actual, expected);
    }
}

#[test]
fn priority_failover_emits_ordered_single_endpoints_and_preserves_tls_validation() {
    let network = Network {
        layout: NetworkLayout::Client {
            connect: connecting(),
            strategy: ConnectStrategy::PriorityFailover,
        },
        ..peer()
    };
    let config = network.to_configuration().unwrap();
    assert_eq!(config.mode(), &Some(WhatAmI::Client));
    assert_eq!(config.connect().timeout_ms().get(WhatAmI::Client), None);

    let entries = config.connect().endpoints().get(WhatAmI::Client).unwrap();
    let actual_addresses: Vec<String> = entries
        .iter()
        .map(|entry| match entry {
            EndPoints::Single(endpoint) => {
                assert_eq!(endpoint.protocol().as_ref(), "tls");
                assert!(endpoint.metadata().is_empty());
                assert!(endpoint.config().is_empty());
                endpoint.address().to_string()
            }
            EndPoints::Locators(other) => {
                panic!("PriorityFailover must emit EndPoints::Single entries, got {other:?}")
            }
        })
        .collect();
    assert_eq!(
        actual_addresses,
        vec!["router.example.test:7447", "[::1]:7448"]
    );

    let mut empty = connecting();
    empty.addresses.clear();
    let empty_refusal = Network::client_with_strategy(
        empty,
        ConnectStrategy::PriorityFailover,
        CredentialSource::File("unopened-deployment-roots.pem".into()),
    )
    .to_configuration()
    .unwrap_err();
    assert!(matches!(
        empty_refusal,
        TransportStartupError::Unsupported {
            field: "connect/endpoints"
        }
    ));

    for injected in [
        "localhost:7447?priority=1",
        "localhost:7447#server_name=other",
    ] {
        let mut connect = connecting();
        connect.addresses = vec![injected.into()];
        let refusal = Network::client_with_strategy(
            connect,
            ConnectStrategy::PriorityFailover,
            CredentialSource::File("unopened-deployment-roots.pem".into()),
        )
        .to_configuration()
        .unwrap_err();
        assert!(matches!(
            refusal,
            TransportStartupError::Unsupported {
                field: "connect/endpoints"
            }
        ));
    }
}

#[test]
fn shared_memory_and_transport_optimization_are_unconditionally_disabled() {
    let failover_client = NetworkLayout::Client {
        connect: connecting(),
        strategy: ConnectStrategy::PriorityFailover,
    };
    for layout in query_layouts().into_iter().chain([failover_client]) {
        let network = Network { layout, ..peer() };
        let config = network.to_configuration().unwrap();
        let shm = config.transport().shared_memory();
        assert_eq!(shm.enabled(), &false);
        assert_eq!(shm.transport_optimization().enabled(), &false);
    }
}

#[test]
fn link_keep_alive_presets_and_boundaries_propagate_to_zenoh_config() {
    let valid_cases = [
        (LinkKeepAlive::standard(), 10_000_u64, 4_usize, 2_500_u64),
        (LinkKeepAlive::default(), 10_000, 4, 2_500),
        (LinkKeepAlive::cellular(), 60_000, 4, 15_000),
        (
            LinkKeepAlive::new(Duration::from_secs(1), 2).unwrap(),
            1_000,
            2,
            500,
        ),
        (
            LinkKeepAlive::new(Duration::from_secs(1), 10).unwrap(),
            1_000,
            10,
            100,
        ),
        (
            LinkKeepAlive::new(Duration::from_secs(600), 2).unwrap(),
            600_000,
            2,
            300_000,
        ),
        (
            LinkKeepAlive::new(Duration::from_secs(600), 6_000).unwrap(),
            600_000,
            6_000,
            100,
        ),
    ];

    for (keep_alive, expected_lease_ms, expected_probes, expected_interval_ms) in valid_cases {
        assert_eq!(keep_alive.lease(), Duration::from_millis(expected_lease_ms));
        assert_eq!(
            usize::from(keep_alive.keep_alives_per_lease()),
            expected_probes
        );
        assert_eq!(
            keep_alive.interval(),
            Duration::from_millis(expected_interval_ms)
        );
        let network = Network {
            link_keep_alive: keep_alive,
            ..peer()
        };
        let config = network.to_configuration().unwrap();
        let tx = config.transport().link().tx();
        assert_eq!(*tx.lease(), expected_lease_ms);
        assert_eq!(*tx.keep_alive(), expected_probes);
    }

    let non_divisible = LinkKeepAlive::new(Duration::from_secs(1), 3).unwrap();
    assert_eq!(non_divisible.interval(), Duration::from_secs(1) / 3);
}

#[test]
fn link_keep_alive_refuses_every_invalid_boundary() {
    let cases = [
        (Duration::ZERO, 4_u16, LinkKeepAliveError::LeaseTooShort),
        (
            Duration::from_millis(999),
            4,
            LinkKeepAliveError::LeaseTooShort,
        ),
        (
            Duration::from_millis(600_001),
            4,
            LinkKeepAliveError::LeaseTooLong,
        ),
        (Duration::MAX, 4, LinkKeepAliveError::LeaseTooLong),
        (
            Duration::from_millis(1_000) + Duration::from_nanos(1),
            4,
            LinkKeepAliveError::SubMillisecondLease,
        ),
        (
            Duration::from_millis(600_000) - Duration::from_nanos(1),
            4,
            LinkKeepAliveError::SubMillisecondLease,
        ),
        (
            Duration::from_secs(10),
            0,
            LinkKeepAliveError::TooFewKeepAlives,
        ),
        (
            Duration::from_secs(10),
            1,
            LinkKeepAliveError::TooFewKeepAlives,
        ),
        (
            Duration::from_millis(1_000),
            11,
            LinkKeepAliveError::KeepAliveIntervalTooShort,
        ),
        (
            Duration::from_secs(600),
            6_001,
            LinkKeepAliveError::KeepAliveIntervalTooShort,
        ),
        (
            Duration::from_secs(600),
            u16::MAX,
            LinkKeepAliveError::KeepAliveIntervalTooShort,
        ),
    ];

    for (lease, probes, expected) in cases {
        assert_eq!(
            LinkKeepAlive::new(lease, probes),
            Err(expected),
            "lease={lease:?}, probes={probes}"
        );
    }
}

fn assert_bounded_defaults(network: &Network) {
    assert_eq!(
        (
            network.max_retained_queries.get(),
            network.max_sessions.get(),
            network.max_pending_links.get(),
            network.max_tls_connections.get(),
            network.batch_bytes.get(),
            network.receive_buffer_bytes.get(),
            network.reassembly_bytes.get(),
        ),
        (64, 16, 16, 16, 8_192, 1 << 20, 1 << 16)
    );
    assert_eq!(network.tx_data_batches.get(), 8);
    assert_eq!(network.wait_before_drop, Duration::from_millis(5));
}

#[test]
fn wire_profiles_couple_every_buffer_and_restore_each_other() {
    assert_eq!(WireProfile::default(), WireProfile::Standard);
    let high = peer().with_wire_profile(WireProfile::HighAssurance);
    assert_eq!(
        (
            high.batch_bytes.get(),
            high.tx_data_batches.get(),
            high.reassembly_bytes.get(),
            high.receive_buffer_bytes.get(),
            high.wait_before_drop,
        ),
        (65_535, 32, 1 << 20, 2 << 20, Duration::from_millis(5))
    );
    let config = high.to_configuration().unwrap();
    let queue = config.transport().link().tx().queue();
    assert_eq!(*queue.size().data(), 32);
    assert_eq!(*queue.congestion_control().drop().wait_before_drop(), 5_000);

    let standard = high.with_wire_profile(WireProfile::Standard);
    assert_eq!(
        (
            standard.batch_bytes.get(),
            standard.tx_data_batches.get(),
            standard.reassembly_bytes.get(),
            standard.receive_buffer_bytes.get(),
            standard.wait_before_drop,
        ),
        (8_192, 8, 1 << 16, 1 << 20, Duration::from_millis(5))
    );
}

#[test]
fn deliverable_bytes_reserve_two_batches_and_stay_within_reassembly() {
    let sized = |batches: usize, reassembly: usize| {
        Network {
            batch_bytes: NonZeroU16::new(8_192).unwrap(),
            tx_data_batches: NonZeroUsize::new(batches).unwrap(),
            reassembly_bytes: NonZeroUsize::new(reassembly).unwrap(),
            ..peer()
        }
        .max_deliverable_message_bytes()
    };
    assert_eq!(sized(1, 1 << 16), 0);
    assert_eq!(sized(2, 1 << 16), 0);
    assert_eq!(sized(3, 1 << 16), 8_192);
    assert_eq!(sized(10, 1 << 16), 1 << 16);
    assert_eq!(sized(11, 1 << 16), 1 << 16);
    assert_eq!(sized(usize::MAX, usize::MAX), usize::MAX);

    let standard = peer().with_wire_profile(WireProfile::Standard);
    assert_eq!(standard.max_deliverable_message_bytes(), 49_152);
    let high = peer().with_wire_profile(WireProfile::HighAssurance);
    assert_eq!(high.max_deliverable_message_bytes(), 1 << 20);
}

#[test]
fn outbound_queue_settings_refuse_values_the_sdk_would_not_check() {
    let batches = |count: usize| Network {
        tx_data_batches: NonZeroUsize::new(count).unwrap(),
        ..peer()
    };
    for accepted in [1, 16, 17, 64] {
        let config = batches(accepted).to_configuration().unwrap();
        assert_eq!(
            *config.transport().link().tx().queue().size().data(),
            accepted
        );
    }
    for refused in [65, usize::MAX] {
        assert!(matches!(
            batches(refused).to_configuration(),
            Err(TransportStartupError::Unsupported {
                field: "transport/link/tx/queue/size/data"
            })
        ));
    }

    let waiting = |wait_before_drop: Duration| {
        Network {
            wait_before_drop,
            ..peer()
        }
        .to_configuration()
    };
    let longest = Duration::from_micros(i64::MAX.unsigned_abs());
    for (accepted, micros) in [(Duration::ZERO, 0), (longest, i64::MAX)] {
        let config = waiting(accepted).unwrap();
        let queue = config.transport().link().tx().queue();
        assert_eq!(
            *queue.congestion_control().drop().wait_before_drop(),
            micros
        );
    }
    for refused in [longest + Duration::from_micros(1), Duration::MAX] {
        assert!(matches!(
            waiting(refused),
            Err(TransportStartupError::Unsupported {
                field: "transport/link/tx/queue/congestion_control/drop/wait_before_drop"
            })
        ));
    }
}

#[test]
fn client_and_client_with_strategy_presets_set_expected_strategy_and_standard_keepalive() {
    let roots = || CredentialSource::File("unopened-deployment-roots.pem".into());

    let standard = Network::client(connecting(), roots());
    assert!(matches!(
        standard.layout,
        NetworkLayout::Client {
            strategy: ConnectStrategy::All,
            ..
        }
    ));
    assert_eq!(standard.link_keep_alive, LinkKeepAlive::standard());
    assert_bounded_defaults(&standard);

    let custom_failover =
        Network::client_with_strategy(connecting(), ConnectStrategy::PriorityFailover, roots());
    assert!(matches!(
        custom_failover.layout,
        NetworkLayout::Client {
            strategy: ConnectStrategy::PriorityFailover,
            ..
        }
    ));
    assert_eq!(custom_failover.link_keep_alive, LinkKeepAlive::standard());
    assert_bounded_defaults(&custom_failover);
}

#[test]
fn mobile_client_preset_configures_priority_failover_cellular_keepalive_and_bounded_defaults() {
    let mobile = Network::mobile_client(
        connecting(),
        CredentialSource::File("unopened-deployment-roots.pem".into()),
    );
    assert!(matches!(
        mobile.layout,
        NetworkLayout::Client {
            strategy: ConnectStrategy::PriorityFailover,
            ..
        }
    ));
    assert_eq!(mobile.link_keep_alive, LinkKeepAlive::cellular());
    assert_bounded_defaults(&mobile);

    let config = mobile.to_configuration().unwrap();
    let tx = config.transport().link().tx();
    let shm = config.transport().shared_memory();
    assert_eq!((*tx.lease(), *tx.keep_alive()), (60_000, 4));
    assert_eq!(
        (*shm.enabled(), *shm.transport_optimization().enabled()),
        (false, false)
    );
    let entries = config.connect().endpoints().get(WhatAmI::Client).unwrap();
    assert_eq!(entries.len(), 2);
    assert!(
        entries
            .iter()
            .all(|entry| matches!(entry, EndPoints::Single(_)))
    );
}

mod failover;
mod ingress;
