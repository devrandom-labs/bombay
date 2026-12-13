//! Explicit application networking inputs and private native configuration.

use super::startup::TransportStartupError;
use serde::Deserialize;
use serde_json::Value;
use std::fmt;
use std::num::{NonZeroU16, NonZeroU32, NonZeroUsize};
use std::path::PathBuf;
use zenoh_config::qos::{CongestionControlConf, QosOverwriteMessage, QosOverwrites};
use zenoh_config::{
    Config, EndPoint, EndPoints, InterceptorFlow, ModeDependentValue, QosOverwriteItemConf,
    SecretValue, TLSConf, WhatAmI,
};
use zenoh_protocol::core::{Locators, LocatorsStrategy};

const MIN_BATCH_BYTES: u16 = 4_096;
// Allow three reply fragments and their final marker behind a batch held by the writer.
const DATA_BATCHES: usize = 5;
const MAX_CREDENTIAL_FILE_BYTES: NonZeroU32 = NonZeroU32::new(65_536).unwrap();
const DEFAULT_RETAINED_QUERIES: NonZeroUsize = NonZeroUsize::new(64).unwrap();
const DEFAULT_LINKS: NonZeroUsize = NonZeroUsize::new(16).unwrap();
const DEFAULT_BATCH_BYTES: NonZeroU16 = NonZeroU16::new(8_192).unwrap();
const DEFAULT_RECEIVE_BUFFER_BYTES: NonZeroU32 = NonZeroU32::new(1 << 20).unwrap();
const DEFAULT_REASSEMBLY_BYTES: NonZeroUsize = NonZeroUsize::new(1 << 16).unwrap();

/// Explicit addresses, identities and native capacity for one Application.
#[derive(Debug)]
pub struct Network {
    pub layout: NetworkLayout,
    pub deployment_roots: CredentialSource,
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
}

/// The three first-class Zenoh mesh roles supported by [`Network`].
#[derive(Debug)]
pub enum NetworkLayout {
    /// Outbound-only client (phones, laptops, NAT'd edge nodes) connecting to routers or peers.
    Client { connect: ConnectionEndpoints },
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
    /// An outbound-only client connecting to explicit TLS routers or peers,
    /// with the bounded defaults of [`Self::with_defaults`].
    #[must_use]
    pub const fn client(connect: ConnectionEndpoints, deployment_roots: CredentialSource) -> Self {
        Self::with_defaults(NetworkLayout::Client { connect }, deployment_roots)
    }

    /// A peer that listens on and connects to explicit TLS endpoints, with
    /// the bounded defaults of [`Self::with_defaults`].
    ///
    /// Give at least one direction; startup refuses a peer with neither.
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
    #[must_use]
    pub const fn router(
        listen: ConnectionEndpoints,
        connect: Option<ConnectionEndpoints>,
        deployment_roots: CredentialSource,
    ) -> Self {
        Self::with_defaults(NetworkLayout::Router { listen, connect }, deployment_roots)
    }

    /// `layout` with bounded native capacity: 64 retained queries, 16
    /// sessions, pending links and TLS connections, an 8 KiB batch offer,
    /// a 1 MiB receive buffer and 64 KiB reassembly. Every field stays public.
    #[must_use]
    pub const fn with_defaults(layout: NetworkLayout, deployment_roots: CredentialSource) -> Self {
        Self {
            layout,
            deployment_roots,
            max_retained_queries: DEFAULT_RETAINED_QUERIES,
            max_sessions: DEFAULT_LINKS,
            max_pending_links: DEFAULT_LINKS,
            max_tls_connections: DEFAULT_LINKS,
            batch_bytes: DEFAULT_BATCH_BYTES,
            receive_buffer_bytes: DEFAULT_RECEIVE_BUFFER_BYTES,
            reassembly_bytes: DEFAULT_REASSEMBLY_BYTES,
        }
    }
}

impl Network {
    #[expect(
        clippy::too_many_lines,
        reason = "one coherent connection profile preserves every supplied direction and credential"
    )]
    pub(super) fn to_configuration(&self) -> Result<Config, TransportStartupError> {
        let (mode, connect, listen) = match &self.layout {
            NetworkLayout::Client { connect } => (WhatAmI::Client, Some(connect), None),
            NetworkLayout::Peer { connect, listen } => {
                (WhatAmI::Peer, connect.as_ref(), listen.as_ref())
            }
            NetworkLayout::Router { listen, connect } => {
                (WhatAmI::Router, connect.as_ref(), Some(listen))
            }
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
            .set_data(DATA_BATCHES)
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
        // This removes native refill waiting, not SDK locks or serialization.
        config
            .transport
            .link
            .tx
            .queue
            .congestion_control
            .drop
            .set_wait_before_drop(0)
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
        let outgoing = match connect {
            Some(direction) => vec![EndPoints::Locators(Locators {
                strategy: LocatorsStrategy::AllOf,
                locators: direction.endpoints("connect/endpoints")?,
            })],
            None => Vec::new(),
        };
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

impl ConnectionEndpoints {
    fn endpoints(&self, field: &'static str) -> Result<Vec<EndPoint>, TransportStartupError> {
        if self.addresses.is_empty() {
            return Err(TransportStartupError::Unsupported { field });
        }
        self.addresses
            .iter()
            .map(|address| {
                let endpoint = EndPoint::new("tls", address.as_str(), "", "")
                    .map_err(|cause| TransportStartupError::Address { field, cause })?;
                if endpoint.address().as_ref() != address
                    || !endpoint.metadata().is_empty()
                    || !endpoint.config().is_empty()
                {
                    return Err(TransportStartupError::Unsupported { field });
                }
                Ok(endpoint)
            })
            .collect()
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
