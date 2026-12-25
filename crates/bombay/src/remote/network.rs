//! Explicit application networking inputs and private native configuration.

use super::startup::TransportStartupError;
use serde::Deserialize;
use serde_json::Value;
use std::fmt;
use std::num::{NonZeroU16, NonZeroU32, NonZeroUsize};
use std::path::PathBuf;
use std::time::Duration;
use zenoh_config::qos::{CongestionControlConf, QosOverwriteMessage, QosOverwrites};
use zenoh_config::{
    Config, EndPoint, EndPoints, InterceptorFlow, LinkTxConf, ModeDependentValue,
    QosOverwriteItemConf, QueueSizeConf, SecretValue, ShmConf, TLSConf, WhatAmI,
};
use zenoh_protocol::core::{Locators, LocatorsStrategy};

const MIN_BATCH_BYTES: u16 = 4_096;
const MAX_CREDENTIAL_FILE_BYTES: NonZeroU32 = NonZeroU32::new(65_536).unwrap();
const DEFAULT_RETAINED_QUERIES: NonZeroUsize = NonZeroUsize::new(64).unwrap();
const DEFAULT_LINKS: NonZeroUsize = NonZeroUsize::new(16).unwrap();
const DEFAULT_BATCH_BYTES: NonZeroU16 = NonZeroU16::new(8_192).unwrap();
const DEFAULT_RECEIVE_BUFFER_BYTES: NonZeroU32 = NonZeroU32::new(1 << 20).unwrap();
const DEFAULT_REASSEMBLY_BYTES: NonZeroUsize = NonZeroUsize::new(1 << 16).unwrap();
const DEFAULT_TX_DATA_BATCHES: NonZeroUsize = NonZeroUsize::new(8).unwrap();
// Five times Zenoh's default, for bursts of fragments, but short enough that a stalled
// peer cannot hold a worker for long.
const DEFAULT_WAIT_BEFORE_DROP: Duration = Duration::from_millis(5);
const HIGH_ASSURANCE_RECEIVE_BUFFER_BYTES: NonZeroU32 = NonZeroU32::new(2 << 20).unwrap();
const HIGH_ASSURANCE_REASSEMBLY_BYTES: NonZeroUsize = NonZeroUsize::new(1 << 20).unwrap();
const HIGH_ASSURANCE_TX_DATA_BATCHES: NonZeroUsize = NonZeroUsize::new(32).unwrap();
// One batch held by the link writer and one for the query's final marker.
const RESERVED_TX_BATCHES: usize = 2;
const MIN_LINK_LEASE_MILLIS: u64 = 1_000;
const MAX_LINK_LEASE_MILLIS: u64 = 600_000;
const MIN_KEEP_ALIVES_PER_LEASE: u16 = 2;
const MIN_KEEP_ALIVE_INTERVAL: Duration = Duration::from_millis(100);
const STANDARD_LINK_LEASE_MILLIS: u64 = 10_000;
const CELLULAR_LINK_LEASE_MILLIS: u64 = 60_000;
const DEFAULT_KEEP_ALIVES_PER_LEASE: NonZeroU16 = NonZeroU16::new(4).unwrap();
const DEFAULT_OPEN_TIMEOUT: Duration = Duration::from_secs(10);
const MIN_OPEN_TIMEOUT: Duration = Duration::from_millis(100);
const MAX_OPEN_TIMEOUT: Duration = Duration::from_secs(600);

/// How an outbound-only client dials the addresses in its `ConnectionEndpoints`.
///
/// Endpoint connection failover here is distinct from placement ownership failover.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ConnectStrategy {
    /// Dial every outgoing address in one `LocatorsStrategy::AllOf` group (default).
    #[default]
    All,
    /// Dial outgoing addresses in listed priority order (for example
    /// `[lan_router, cloud_hub]`), stopping at the first endpoint that connects.
    ///
    /// Each address is emitted as an independent `EndPoints::Single` entry so Zenoh's
    /// single-link client connector skips lower-priority endpoints once a higher-priority
    /// endpoint connects.
    ///
    /// Startup latency: TCP connection refusals fail over immediately, while a silently
    /// blackholed primary IP or stalled TLS handshake waits up to
    /// [`Network::open_timeout`] (10 s default) before trying the next endpoint.
    ///
    /// Reconnection: if an established session later closes, Zenoh retries the configured
    /// endpoints in unspecified order with per-endpoint backoff (a blackholed endpoint can
    /// still cost up to [`Network::open_timeout`]) and stops on the first reconnection. There is no
    /// automatic fail-back to a higher-priority endpoint while connected to a
    /// lower-priority endpoint.
    PriorityFailover,
}

/// Why a `LinkKeepAlive` configuration was refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum LinkKeepAliveError {
    /// `lease` is shorter than `LinkKeepAlive::MIN_LEASE` (1 s).
    #[error("link lease is below the minimum supported duration (1s)")]
    LeaseTooShort,
    /// `lease` exceeds `LinkKeepAlive::MAX_LEASE` (600 s).
    #[error("link lease exceeds the maximum supported duration (600s)")]
    LeaseTooLong,
    /// `lease` contains sub-millisecond nanoseconds that Zenoh's millisecond
    /// config and wire representation would truncate.
    #[error("link lease must have whole-millisecond precision")]
    SubMillisecondLease,
    /// `keep_alives_per_lease` is below `LinkKeepAlive::MIN_KEEP_ALIVES_PER_LEASE` (2).
    #[error("keep-alives per lease must be at least 2")]
    TooFewKeepAlives,
    /// `lease / keep_alives_per_lease` is shorter than `LinkKeepAlive::MIN_INTERVAL` (100 ms).
    #[error("keep-alive interval (lease / keep_alives_per_lease) is below the minimum (100ms)")]
    KeepAliveIntervalTooShort,
}

/// Validated unicast transport link lease and keep-alive cadence.
///
/// This transport liveness lease is unrelated to Bombay's placement authority leases.
///
/// Zenoh link leases are unidirectional:
/// - `lease` is the duration **this node advertises** to its peer; the **remote peer**
///   expires the link if it receives no traffic from this node for `lease`.
/// - This node sends a `KeepAlive` frame whenever it has written no outbound traffic
///   for `lease / keep_alives_per_lease`.
/// - This node's own RX expiry of the peer follows the **remote peer's** advertised lease.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LinkKeepAlive {
    lease_millis: u64,                 // invariant: 1_000..=600_000
    keep_alives_per_lease: NonZeroU16, // invariant: 2..=6_000
}

impl LinkKeepAlive {
    /// Minimum allowed unicast link lease (1 second).
    pub const MIN_LEASE: Duration = Duration::from_millis(MIN_LINK_LEASE_MILLIS);
    /// Maximum allowed unicast link lease (10 minutes).
    pub const MAX_LEASE: Duration = Duration::from_millis(MAX_LINK_LEASE_MILLIS);
    /// Minimum keep-alive probes per lease (2, ensuring transmission strictly before expiry).
    pub const MIN_KEEP_ALIVES_PER_LEASE: u16 = MIN_KEEP_ALIVES_PER_LEASE;
    /// Minimum interval between keep-alive probes (100 ms).
    pub const MIN_INTERVAL: Duration = MIN_KEEP_ALIVE_INTERVAL;

    /// Standard Zenoh unicast lease and keep-alive cadence: 10 s lease, 4 probes
    /// per lease (2.5 s outbound probe interval).
    #[must_use]
    pub const fn standard() -> Self {
        Self {
            lease_millis: STANDARD_LINK_LEASE_MILLIS,
            keep_alives_per_lease: DEFAULT_KEEP_ALIVES_PER_LEASE,
        }
    }

    /// Cellular / CGNAT unicast lease and keep-alive cadence: 60 s lease, 4 probes
    /// per lease (15 s outbound probe interval).
    ///
    /// Reduces outbound radio wakeups from 2.5 s to 15 s while remaining inside typical
    /// 30–60 s carrier NAT idle timeouts. Because Zenoh leases are unidirectional,
    /// configure `LinkKeepAlive::cellular()` on **both** the mobile client and the
    /// serving router for bidirectional 60 s radio-handoff tolerance, and account for
    /// up to 60 s of router session-slot retention when a cellular client vanishes.
    #[must_use]
    pub const fn cellular() -> Self {
        Self {
            lease_millis: CELLULAR_LINK_LEASE_MILLIS,
            keep_alives_per_lease: DEFAULT_KEEP_ALIVES_PER_LEASE,
        }
    }

    /// Construct validated unicast link lease and keep-alive settings.
    ///
    /// # Errors
    /// Returns `LinkKeepAliveError` if `lease` is outside `[MIN_LEASE, MAX_LEASE]`,
    /// has sub-millisecond precision, `keep_alives_per_lease < 2`, or
    /// `lease / u32::from(keep_alives_per_lease) < MIN_INTERVAL`.
    pub fn new(lease: Duration, keep_alives_per_lease: u16) -> Result<Self, LinkKeepAliveError> {
        if lease < Self::MIN_LEASE {
            return Err(LinkKeepAliveError::LeaseTooShort);
        }
        if lease > Self::MAX_LEASE {
            return Err(LinkKeepAliveError::LeaseTooLong);
        }
        if !lease.subsec_nanos().is_multiple_of(1_000_000) {
            return Err(LinkKeepAliveError::SubMillisecondLease);
        }
        let Some(probes) = NonZeroU16::new(keep_alives_per_lease)
            .filter(|count| count.get() >= Self::MIN_KEEP_ALIVES_PER_LEASE)
        else {
            return Err(LinkKeepAliveError::TooFewKeepAlives);
        };
        if lease / u32::from(probes.get()) < Self::MIN_INTERVAL {
            return Err(LinkKeepAliveError::KeepAliveIntervalTooShort);
        }
        let lease_millis = lease
            .as_secs()
            .saturating_mul(1_000)
            .saturating_add(u64::from(lease.subsec_millis()));
        Ok(Self {
            lease_millis,
            keep_alives_per_lease: probes,
        })
    }

    /// Configured advertised link lease duration (exact whole milliseconds).
    #[must_use]
    pub const fn lease(self) -> Duration {
        Duration::from_millis(self.lease_millis)
    }

    /// Configured number of outbound keep-alive probes per lease duration (`>= 2`).
    #[must_use]
    pub const fn keep_alives_per_lease(self) -> u16 {
        self.keep_alives_per_lease.get()
    }

    /// Nominal outbound keep-alive transmission interval (`lease / keep_alives_per_lease`),
    /// using the exact `Duration / u32` arithmetic Zenoh uses at link startup.
    #[must_use]
    pub fn interval(self) -> Duration {
        self.lease() / u32::from(self.keep_alives_per_lease.get())
    }

    fn apply(self, tx: &mut LinkTxConf) -> Result<(), TransportStartupError> {
        tx.set_lease(self.lease_millis)
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "transport/link/tx/lease",
            })?;
        tx.set_keep_alive(usize::from(self.keep_alives_per_lease.get()))
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "transport/link/tx/keep_alive",
            })?;
        Ok(())
    }
}

impl Default for LinkKeepAlive {
    fn default() -> Self {
        Self::standard()
    }
}

/// Coupled link buffer sizes for one class of wire limits ([`Network::with_wire_profile`]).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum WireProfile {
    /// 8 KiB batches, 8 queued data batches, 64 KiB reassembly and a 1 MiB receive buffer,
    /// for [`DEFAULT_MESH_WIRE_LIMITS`](crate::remote::DEFAULT_MESH_WIRE_LIMITS).
    #[default]
    Standard,
    /// 64 KiB - 1 batches, 32 queued data batches, 1 MiB reassembly and a 2 MiB receive
    /// buffer, for [`MeshWireLimits::high_assurance`](crate::remote::MeshWireLimits::high_assurance).
    HighAssurance,
}

/// Explicit addresses, identities and native capacity for one Application.
#[derive(Debug)]
pub struct Network {
    pub layout: NetworkLayout,
    pub deployment_roots: CredentialSource,
    /// Unicast transport link lease and outbound keep-alive cadence ([`LinkKeepAlive`]).
    pub link_keep_alive: LinkKeepAlive,
    /// How long opening one unicast link may take before it fails, 10 s by default.
    /// Startup refuses values outside 100 ms to 600 s and sub-millisecond precision.
    /// Keep it above the slowest handshake expected on the path; a cellular link can
    /// need seconds.
    pub open_timeout: Duration,
    pub max_retained_queries: NonZeroUsize,
    /// Maximum registered unicast transports in this Node's native session.
    pub max_sessions: NonZeroUsize,
    /// Independent maxima for queued incoming links and incoming establishments.
    /// Startup refuses `usize::MAX`, following the SDK's pending-link range.
    pub max_pending_links: NonZeroUsize,
    /// Maximum TLS connections in setup, use, or closing for this native session.
    pub max_tls_connections: NonZeroUsize,
    /// The local batch size offer in bytes. Negotiation can select a smaller size.
    /// Startup refuses local offers smaller than 4,096 bytes.
    pub batch_bytes: NonZeroU16,
    /// Maximum established unicast receive buffer bytes for this native session.
    /// Includes reserved buffers and backing retained after link closure.
    pub receive_buffer_bytes: NonZeroU32,
    /// Maximum logical fragment bytes per receive reassembly buffer.
    pub reassembly_bytes: NonZeroUsize,
    /// Outbound data batches one link can queue, each up to [`Self::batch_bytes`].
    /// Startup refuses more than 64, the SDK's maximum.
    pub tx_data_batches: NonZeroUsize,
    /// How long a droppable message waits for a free outbound batch, in whole microseconds.
    /// The SDK adds at most 50 ms across the later fragments of one message. The sending
    /// thread blocks for this wait; zero drops at once, even between two fragments. A
    /// queue that is already congested drops later droppable messages without waiting.
    pub wait_before_drop: Duration,
}

/// Closed topology role classification for [`NetworkLayout`] (`B13`).
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NetworkLayoutKind {
    /// Outbound-only client (`NetworkLayout::Client`).
    Client,
    /// Peer-to-peer mesh node (`NetworkLayout::Peer`).
    Peer,
    /// Embedded mTLS Zenoh router (`NetworkLayout::Router`).
    Router,
}

impl fmt::Display for NetworkLayoutKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Client => "client",
            Self::Peer => "peer",
            Self::Router => "router",
        })
    }
}

/// The three first-class Zenoh mesh roles supported by [`Network`].
#[derive(Debug)]
pub enum NetworkLayout {
    /// Outbound-only client (phones, laptops, NAT'd edge nodes) connecting to routers or peers.
    Client {
        connect: ConnectionEndpoints,
        /// How the client dials `connect.addresses` ([`ConnectStrategy`]).
        strategy: ConnectStrategy,
    },
    /// Peer-to-peer mesh node listening, connecting, or both.
    Peer {
        connect: Option<ConnectionEndpoints>,
        listen: Option<ConnectionEndpoints>,
    },
    /// Embedded mTLS Zenoh router forwarding traffic between clients/peers and optionally hosting actors.
    Router {
        listen: ConnectionEndpoints,
        connect: Option<ConnectionEndpoints>,
    },
}

impl NetworkLayout {
    /// Return the closed role classification of this mesh layout.
    pub const fn kind(&self) -> NetworkLayoutKind {
        match self {
            Self::Client { .. } => NetworkLayoutKind::Client,
            Self::Peer { .. } => NetworkLayoutKind::Peer,
            Self::Router { .. } => NetworkLayoutKind::Router,
        }
    }
}

/// Explicit addresses and the identity used for one connection direction.
#[derive(Debug)]
pub struct ConnectionEndpoints {
    pub addresses: Vec<String>,
    pub certificate: CredentialSource,
    pub private_key: CredentialSource,
}

/// A credential file or its base64 contents, without implicit source fallback.
pub enum CredentialSource {
    /// The private TLS reader accepts at most 64 KiB per file, including PEM framing.
    File(PathBuf),
    Base64(Box<str>),
}

impl Network {
    /// An outbound-only client connecting to explicit TLS routers or peers
    /// with [`ConnectStrategy::All`], [`LinkKeepAlive::standard()`], and the bounded
    /// defaults of [`Self::with_defaults`].
    #[must_use]
    pub const fn client(connect: ConnectionEndpoints, deployment_roots: CredentialSource) -> Self {
        Self::client_with_strategy(connect, ConnectStrategy::All, deployment_roots)
    }

    /// An outbound-only client with an explicit [`ConnectStrategy`], [`LinkKeepAlive::standard()`],
    /// and the bounded defaults of [`Self::with_defaults`].
    #[must_use]
    pub const fn client_with_strategy(
        connect: ConnectionEndpoints,
        strategy: ConnectStrategy,
        deployment_roots: CredentialSource,
    ) -> Self {
        Self::with_defaults(
            NetworkLayout::Client { connect, strategy },
            deployment_roots,
        )
    }

    /// An outbound-only mobile / roaming client using [`ConnectStrategy::PriorityFailover`],
    /// [`LinkKeepAlive::cellular()`] (60 s lease, 4 probes = 15 s outbound interval), and
    /// the bounded defaults of [`Self::with_defaults`].
    ///
    /// Because Zenoh link leases are unidirectional, routers serving cellular clients
    /// should also configure [`Self::link_keep_alive`] to [`LinkKeepAlive::cellular()`] for
    /// bidirectional 60 s radio-handoff tolerance.
    #[must_use]
    pub const fn mobile_client(
        connect: ConnectionEndpoints,
        deployment_roots: CredentialSource,
    ) -> Self {
        Self::with_link_keep_alive(
            NetworkLayout::Client {
                connect,
                strategy: ConnectStrategy::PriorityFailover,
            },
            deployment_roots,
            LinkKeepAlive::cellular(),
        )
    }

    /// A peer that listens on and connects to explicit TLS endpoints, with
    /// the bounded defaults of [`Self::with_defaults`].
    ///
    /// Give at least one direction; startup refuses a peer with neither.
    ///
    /// Startup waits up to 500 ms for every `connect` address to be linked and to answer
    /// (probing with a 50 ms timeout that doubles after each unanswered probe), so that the
    /// first call finds its route. An address that does not link and answer within that
    /// 500 ms window, or leads to a node already linked through another address, costs the
    /// whole 500 ms; startup then succeeds and dialing goes on. Each probe takes one of
    /// [`Self::max_retained_queries`]; when none is free, startup tries again within the
    /// same 500 ms and does not fail.
    #[must_use]
    pub const fn peer(
        listen: Option<ConnectionEndpoints>,
        connect: Option<ConnectionEndpoints>,
        deployment_roots: CredentialSource,
    ) -> Self {
        Self::with_defaults(NetworkLayout::Peer { connect, listen }, deployment_roots)
    }

    /// An embedded mTLS Zenoh router that listens for clients or peers,
    /// optionally connects upstream to other routers, and can host exposed
    /// actors in the same application, with the bounded defaults of
    /// [`Self::with_defaults`].
    ///
    /// Startup waits up to 500 ms for every `connect` address to be linked and to answer
    /// (probing with a 50 ms timeout that doubles after each unanswered probe), so that the
    /// first call finds its route. An address that does not link and answer within that
    /// 500 ms window, or leads to a node already linked through another address, costs the
    /// whole 500 ms; startup then succeeds and dialing goes on. Each probe takes one of
    /// [`Self::max_retained_queries`]; when none is free, startup tries again within the
    /// same 500 ms and does not fail.
    #[must_use]
    pub const fn router(
        listen: ConnectionEndpoints,
        connect: Option<ConnectionEndpoints>,
        deployment_roots: CredentialSource,
    ) -> Self {
        Self::with_defaults(NetworkLayout::Router { listen, connect }, deployment_roots)
    }

    /// `layout` with [`LinkKeepAlive::standard()`] and bounded native capacity: 64
    /// retained queries, 16 sessions, pending links and TLS connections, an 8 KiB
    /// batch offer and the other buffers of [`WireProfile::Standard`]. Every field stays public.
    #[must_use]
    pub const fn with_defaults(layout: NetworkLayout, deployment_roots: CredentialSource) -> Self {
        Self::with_link_keep_alive(layout, deployment_roots, LinkKeepAlive::standard())
    }

    const fn with_link_keep_alive(
        layout: NetworkLayout,
        deployment_roots: CredentialSource,
        link_keep_alive: LinkKeepAlive,
    ) -> Self {
        Self {
            layout,
            deployment_roots,
            link_keep_alive,
            open_timeout: DEFAULT_OPEN_TIMEOUT,
            max_retained_queries: DEFAULT_RETAINED_QUERIES,
            max_sessions: DEFAULT_LINKS,
            max_pending_links: DEFAULT_LINKS,
            max_tls_connections: DEFAULT_LINKS,
            batch_bytes: DEFAULT_BATCH_BYTES,
            receive_buffer_bytes: DEFAULT_RECEIVE_BUFFER_BYTES,
            reassembly_bytes: DEFAULT_REASSEMBLY_BYTES,
            tx_data_batches: DEFAULT_TX_DATA_BATCHES,
            wait_before_drop: DEFAULT_WAIT_BEFORE_DROP,
        }
    }
}

impl Network {
    /// Size batching, the outbound queue, reassembly and the receive buffer together for
    /// `profile`, with a 5 ms [`Self::wait_before_drop`] (`B12`).
    #[must_use]
    pub const fn with_wire_profile(mut self, profile: WireProfile) -> Self {
        match profile {
            WireProfile::Standard => {
                self.batch_bytes = DEFAULT_BATCH_BYTES;
                self.tx_data_batches = DEFAULT_TX_DATA_BATCHES;
                self.reassembly_bytes = DEFAULT_REASSEMBLY_BYTES;
                self.receive_buffer_bytes = DEFAULT_RECEIVE_BUFFER_BYTES;
            }
            WireProfile::HighAssurance => {
                self.batch_bytes = NonZeroU16::MAX;
                self.tx_data_batches = HIGH_ASSURANCE_TX_DATA_BATCHES;
                self.reassembly_bytes = HIGH_ASSURANCE_REASSEMBLY_BYTES;
                self.receive_buffer_bytes = HIGH_ASSURANCE_RECEIVE_BUFFER_BYTES;
            }
        }
        self.wait_before_drop = DEFAULT_WAIT_BEFORE_DROP;
        self
    }

    /// Bytes of one message these buffers carry without waiting for the link to drain:
    /// the queued batches less one held by the writer and one for the query's final marker,
    /// capped by [`Self::reassembly_bytes`]. Route keys and framing also use these bytes.
    ///
    /// Startup refuses wire limits whose input and proof bytes together exceed this.
    #[must_use]
    pub const fn max_deliverable_message_bytes(&self) -> usize {
        let queued = self
            .tx_data_batches
            .get()
            .saturating_sub(RESERVED_TX_BATCHES)
            .saturating_mul(self.batch_bytes.get() as usize);
        let reassembled = self.reassembly_bytes.get();
        if queued < reassembled {
            queued
        } else {
            reassembled
        }
    }

    /// The upstream addresses a router or peer dials in the background while startup goes on.
    ///
    /// A client has none, under either [`ConnectStrategy`]: opening its session already
    /// returns only once one address is connected, so a failover never waits for the rest.
    pub(super) fn background_upstreams(&self) -> &[String] {
        match &self.layout {
            NetworkLayout::Client { .. } => &[],
            NetworkLayout::Peer { connect, .. } | NetworkLayout::Router { connect, .. } => connect
                .as_ref()
                .map_or(&[], |direction| direction.addresses.as_slice()),
        }
    }

    /// Whether other nodes can dial this one.
    pub(super) const fn accepts_connections(&self) -> bool {
        matches!(
            &self.layout,
            NetworkLayout::Router { .. }
                | NetworkLayout::Peer {
                    listen: Some(_),
                    ..
                }
        )
    }

    fn open_timeout_millis(&self) -> Result<u64, TransportStartupError> {
        let unsupported = TransportStartupError::Unsupported {
            field: "transport/unicast/open_timeout",
        };
        if !(MIN_OPEN_TIMEOUT..=MAX_OPEN_TIMEOUT).contains(&self.open_timeout)
            || !self.open_timeout.subsec_nanos().is_multiple_of(1_000_000)
        {
            return Err(unsupported);
        }
        u64::try_from(self.open_timeout.as_millis()).or(Err(unsupported))
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one coherent connection profile preserves every supplied direction and credential"
    )]
    pub(super) fn to_configuration(&self) -> Result<Config, TransportStartupError> {
        let (mode, connect, strategy, listen) = match &self.layout {
            NetworkLayout::Client { connect, strategy } => {
                (WhatAmI::Client, Some(connect), *strategy, None)
            }
            NetworkLayout::Peer { connect, listen } => (
                WhatAmI::Peer,
                connect.as_ref(),
                ConnectStrategy::All,
                listen.as_ref(),
            ),
            NetworkLayout::Router { listen, connect } => (
                WhatAmI::Router,
                connect.as_ref(),
                ConnectStrategy::All,
                Some(listen),
            ),
        };
        if connect.is_none() && listen.is_none() {
            return Err(TransportStartupError::Unsupported {
                field: "connect/listen/endpoints",
            });
        }
        if self.batch_bytes.get() < MIN_BATCH_BYTES {
            return Err(TransportStartupError::Unsupported {
                field: "transport/link/tx/batch_size",
            });
        }
        if self.max_pending_links.get() == usize::MAX {
            return Err(TransportStartupError::Unsupported {
                field: "transport/unicast/accept_pending",
            });
        }
        // The SDK's own `data` setter accepts any count and the link would panic on it.
        if self.tx_data_batches.get() > QueueSizeConf::MAX {
            return Err(TransportStartupError::Unsupported {
                field: "transport/link/tx/queue/size/data",
            });
        }
        // The SDK reads this setting as microseconds, and a negative one as unbounded.
        let Ok(wait_before_drop_micros) = i64::try_from(self.wait_before_drop.as_micros()) else {
            return Err(TransportStartupError::Unsupported {
                field: "transport/link/tx/queue/congestion_control/drop/wait_before_drop",
            });
        };
        let open_timeout_millis = self.open_timeout_millis()?;
        // Zenoh's setters return rejected setting values. Report the field
        // here so diagnostics never include credential contents.
        let mut config = Config::default();
        config
            .set_id(None)
            .map_err(|_rejected_setting| TransportStartupError::Unsupported { field: "id" })?;
        config
            .set_mode(Some(mode))
            .map_err(|_rejected_setting| TransportStartupError::Unsupported { field: "mode" })?;
        config
            .set_queries_max_retained(Some(self.max_retained_queries))
            .map_err(|_rejected_setting| TransportStartupError::QueryLimitExcessive)?;
        let transport = &mut config.transport;
        transport
            .unicast
            .set_max_sessions(self.max_sessions.get())
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "transport/unicast/max_sessions",
            })?;
        transport
            .unicast
            .set_accept_pending(self.max_pending_links.get())
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "transport/unicast/accept_pending",
            })?;
        transport
            .unicast
            .set_open_timeout(open_timeout_millis)
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "transport/unicast/open_timeout",
            })?;
        self.link_keep_alive.apply(&mut transport.link.tx)?;
        disable_shared_memory(&mut transport.shared_memory)?;
        transport
            .link
            .tx
            .set_batch_size(self.batch_bytes.get())
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "transport/link/tx/batch_size",
            })?;
        transport
            .link
            .tx
            .queue
            .size
            .set_data(self.tx_data_batches.get())
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "transport/link/tx/queue/size/data",
            })?;
        transport
            .link
            .rx
            .set_unicast_buffer_limit(Some(self.receive_buffer_bytes))
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "transport/link/rx/unicast_buffer_limit",
            })?;
        transport
            .link
            .rx
            .set_max_message_size(self.reassembly_bytes.get())
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "transport/link/rx/max_message_size",
            })?;
        config
            .transport
            .link
            .tx
            .queue
            .congestion_control
            .drop
            .set_wait_before_drop(wait_before_drop_micros)
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "transport/link/tx/queue/congestion_control/drop/wait_before_drop",
            })?;
        // Normal network replies inherit this query policy; local Get must set its own.
        config
            .qos
            .set_network(vec![QosOverwriteItemConf {
                id: None,
                zids: None,
                interfaces: None,
                link_protocols: None,
                messages: (QosOverwriteMessage::Query, Vec::new()).into(),
                key_exprs: None,
                overwrite: QosOverwrites {
                    congestion_control: Some(CongestionControlConf::Drop),
                    priority: None,
                    express: None,
                },
                flows: Some((InterceptorFlow::Ingress, Vec::new()).into()),
                qos: None,
                payload_size: None,
            }])
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "qos/network",
            })?;
        let outgoing = outgoing_endpoints(connect, strategy)?;
        let incoming = match listen {
            Some(direction) => direction.endpoints("listen/endpoints")?,
            None => Vec::new(),
        };
        config
            .connect
            .set_endpoints(ModeDependentValue::Unique(outgoing))
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "connect/endpoints",
            })?;
        config
            .listen
            .set_endpoints(ModeDependentValue::Unique(incoming))
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "listen/endpoints",
            })?;
        config
            .scouting
            .multicast
            .set_enabled(Some(false))
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "scouting",
            })?;
        config
            .scouting
            .multicast
            .set_listen(Some(ModeDependentValue::Unique(false)))
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "scouting",
            })?;
        config
            .scouting
            .gossip
            .set_enabled(Some(false))
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "scouting",
            })?;
        // Scouting is off, so the SDK's own wait only delays startup: a router sleeps for
        // the whole delay. `TransportSession::open` waits for real readiness.
        config
            .scouting
            .set_delay(Some(0))
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "scouting/delay",
            })?;
        config
            .open
            .return_conditions
            .set_connect_scouted(Some(false))
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "open/return_conditions/connect_scouted",
            })?;
        config
            .adminspace
            .set_enabled(false)
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "adminspace/enabled",
            })?;
        config
            .transport
            .link
            .set_protocols(Some(vec!["tls".into()]))
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "transport/link/protocols",
            })?;
        let tls = &mut config.transport.link.tls;
        tls.set_max_connections(Some(self.max_tls_connections))
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "transport/link/tls/max_connections",
            })?;
        tls.set_enable_mtls(Some(true))
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "enable_mtls",
            })?;
        tls.set_max_credential_file_bytes(Some(MAX_CREDENTIAL_FILE_BYTES))
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "transport/link/tls/max_credential_file_bytes",
            })?;
        tls.set_verify_name_on_connect(Some(true))
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "verify_name_on_connect",
            })?;
        tls.set_use_public_pki(Some(false))
            .map_err(|_rejected_setting| TransportStartupError::Unsupported {
                field: "use_public_pki",
            })?;
        self.deployment_roots.declare(
            tls,
            "root_ca_certificate",
            TLSConf::set_root_ca_certificate,
            TLSConf::set_root_ca_certificate_base64,
        )?;
        if let Some(direction) = connect {
            direction.certificate.declare(
                tls,
                "connect_certificate",
                TLSConf::set_connect_certificate,
                TLSConf::set_connect_certificate_base64,
            )?;
            direction.private_key.declare(
                tls,
                "connect_private_key",
                TLSConf::set_connect_private_key,
                TLSConf::set_connect_private_key_base64,
            )?;
        }
        if let Some(direction) = listen {
            direction.certificate.declare(
                tls,
                "listen_certificate",
                TLSConf::set_listen_certificate,
                TLSConf::set_listen_certificate_base64,
            )?;
            direction.private_key.declare(
                tls,
                "listen_private_key",
                TLSConf::set_listen_private_key,
                TLSConf::set_listen_private_key_base64,
            )?;
        }
        Ok(config)
    }
}

fn outgoing_endpoints(
    connect: Option<&ConnectionEndpoints>,
    strategy: ConnectStrategy,
) -> Result<Vec<EndPoints>, TransportStartupError> {
    let Some(direction) = connect else {
        return Ok(Vec::new());
    };
    let locators = direction.endpoints("connect/endpoints")?;
    Ok(match strategy {
        ConnectStrategy::All => vec![EndPoints::Locators(Locators {
            strategy: LocatorsStrategy::AllOf,
            locators,
        })],
        ConnectStrategy::PriorityFailover => locators.into_iter().map(EndPoints::Single).collect(),
    })
}

fn disable_shared_memory(shm: &mut ShmConf) -> Result<(), TransportStartupError> {
    shm.set_enabled(false)
        .map_err(|_rejected_setting| TransportStartupError::Unsupported {
            field: "transport/shared_memory/enabled",
        })?;
    shm.transport_optimization
        .set_enabled(false)
        .map_err(|_rejected_setting| TransportStartupError::Unsupported {
            field: "transport/shared_memory/transport_optimization/enabled",
        })?;
    Ok(())
}

/// Validated, non-empty list of mTLS connect endpoint addresses (`B11`).
///
/// Guarantees at construction time that at least one endpoint is present, that
/// every endpoint uses `tls/...` without plaintext scheme injection, and that
/// no Zenoh metadata (`?`) or config (`#`) overrides are smuggled in.
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectEndpoints {
    locators: Box<[String]>,
}

impl ConnectEndpoints {
    /// Parse and validate a non-empty collection of `host:port` mTLS connect addresses.
    ///
    /// # Errors
    /// Returns [`TransportStartupError`] if `addresses` is empty, malformed,
    /// contains an embedded transport scheme (`/`), or smuggles `?`/`#` parameters.
    pub fn try_new<I, S>(addresses: I) -> Result<Self, TransportStartupError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let owned: Vec<String> = addresses
            .into_iter()
            .map(|addr| addr.as_ref().to_owned())
            .collect();
        let locators = parse_tls_endpoints(&owned, "connect/endpoints")?
            .into_iter()
            .map(|ep| ep.to_string())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Ok(Self { locators })
    }

    pub(crate) fn into_locator_strings(self) -> Vec<String> {
        self.locators.into_vec()
    }
}

impl TryFrom<Vec<String>> for ConnectEndpoints {
    type Error = TransportStartupError;

    fn try_from(addresses: Vec<String>) -> Result<Self, Self::Error> {
        Self::try_new(addresses)
    }
}

fn parse_tls_endpoints(
    addresses: &[String],
    field: &'static str,
) -> Result<Vec<EndPoint>, TransportStartupError> {
    if addresses.is_empty() {
        return Err(TransportStartupError::Unsupported { field });
    }
    addresses
        .iter()
        .map(|address| {
            let endpoint = EndPoint::new("tls", address.as_str(), "", "")
                .map_err(|cause| TransportStartupError::Address { field, cause })?;
            if address.contains('/')
                || endpoint.address().as_ref() != address
                || !endpoint.metadata().is_empty()
                || !endpoint.config().is_empty()
            {
                return Err(TransportStartupError::Unsupported { field });
            }
            Ok(endpoint)
        })
        .collect()
}

impl ConnectionEndpoints {
    fn endpoints(&self, field: &'static str) -> Result<Vec<EndPoint>, TransportStartupError> {
        parse_tls_endpoints(&self.addresses, field)
    }
}

impl CredentialSource {
    fn declare(
        &self,
        tls: &mut TLSConf,
        field: &'static str,
        file: impl FnOnce(&mut TLSConf, Option<String>) -> Result<Option<String>, Option<String>>,
        base64: impl FnOnce(
            &mut TLSConf,
            Option<SecretValue>,
        ) -> Result<Option<SecretValue>, Option<SecretValue>>,
    ) -> Result<(), TransportStartupError> {
        match self {
            Self::File(path) => {
                let path = path
                    .to_str()
                    .ok_or(TransportStartupError::CredentialPath { field })?;
                file(tls, Some(path.to_owned()))
                    .map_err(|_rejected_setting| TransportStartupError::Unsupported { field })?;
            }
            Self::Base64(encoded) => {
                let secret = SecretValue::deserialize(Value::String(encoded.to_string()))
                    .map_err(|cause| TransportStartupError::CredentialValue { field, cause })?;
                base64(tls, Some(secret))
                    .map_err(|_rejected_setting| TransportStartupError::Unsupported { field })?;
            }
        }
        Ok(())
    }
}

impl fmt::Debug for CredentialSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::File(_) => "File(..)",
            Self::Base64(_) => "Base64(..)",
        })
    }
}

#[cfg(test)]
#[path = "../../tests/remote_network_whitebox/mod.rs"]
mod tests;
