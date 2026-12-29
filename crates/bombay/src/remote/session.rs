//! Own the native TLS 1.3 session of one mesh node.

use super::tls::LinkCredentials;
use super::{Network, TransportStartupError};
use crate::ports::identity::{IdentityNameError, RuntimeSessionId};
use core::time::Duration;
use futures_util::future::try_join_all;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::lookup_host;
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::TryAcquireError;
use tokio::time::{sleep, timeout};
use zenoh::key_expr::KeyExpr;
use zenoh::qos::CongestionControl;
use zenoh::sample::Locality;
use zenoh::{Session, Wait, config::ZenohId};
use zenoh_config::Config;

/// How long startup waits for upstream nodes that do not answer, which the SDK keeps
/// dialing in the background.
const UPSTREAM_READY_LIMIT: Duration = Duration::from_millis(500);
const UPSTREAM_READY_POLL: Duration = Duration::from_millis(5);
/// Initial limit for one readiness query, doubled after each unanswered attempt within `UPSTREAM_READY_LIMIT`.
const UPSTREAM_PROBE_TIMEOUT: Duration = Duration::from_millis(50);
const READY_PREFIX: &str = "bombay/v1-ready";

/// The one key on which a listening node answers readiness queries. It names the session
/// id that a directly connected node already knows; a query with a wildcard gets no reply,
/// so it cannot list the nodes of a mesh.
fn ready_key(node: ZenohId) -> String {
    format!("{READY_PREFIX}/{node}")
}

/// The local Zenoh runtime id as the transport reports it; never a route key or AID.
#[derive(Clone, Debug)]
pub(crate) struct RemoteRuntimeId(Box<str>);

impl RemoteRuntimeId {
    pub(crate) fn from_zid(zid: ZenohId) -> Self {
        Self(zid.to_string().into_boxed_str())
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

/// The id of one session, chosen before it opens because its TLS carrier names it.
pub(super) struct SessionName {
    pub(super) node: ZenohId,
    pub(super) runtime: RuntimeSessionId,
}

impl SessionName {
    pub(super) fn generate() -> Result<Self, IdentityNameError> {
        let node = ZenohId::default();
        let runtime = RuntimeSessionId::try_from(node.to_string().into_boxed_str())?;
        Ok(Self { node, runtime })
    }
}

pub(crate) struct TransportSession(Session);

impl TransportSession {
    pub(super) async fn open(
        network: &Network,
        credentials: LinkCredentials,
    ) -> Result<Self, TransportStartupError> {
        let session = Self::open_rendered(network.to_configuration()?, credentials).await?;
        if let Err(cause) = session.settle(network).await {
            let _closed = session.close().await;
            return Err(TransportStartupError::Open { cause });
        }
        Ok(session)
    }

    /// Open a session from an already rendered configuration; the campaign router child
    /// adds its `access_control` block here so `tests/` never call `zenoh::open` directly.
    #[cfg(test)]
    pub(super) async fn open_config(
        config: Config,
        credentials: LinkCredentials,
    ) -> Result<Self, TransportStartupError> {
        Self::open_rendered(config, credentials).await
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the remote adapter owns native session startup"
    )]
    async fn open_rendered(
        mut config: Config,
        credentials: LinkCredentials,
    ) -> Result<Self, TransportStartupError> {
        let host = Handle::try_current().map_err(|cause| TransportStartupError::Host { cause })?;
        let flavor = host.runtime_flavor();
        if flavor != RuntimeFlavor::MultiThread {
            return Err(TransportStartupError::HostFlavor { flavor });
        }
        config
            .set_id(Some(credentials.node))
            .map_err(|_rejected_setting| TransportStartupError::Unsupported { field: "id" })?;
        zenoh::open(config)
            .with_programmatic_tls(credentials.tls)
            .with_link_authorizer(credentials.authorizer)
            .start()
            .await
            .map(Self)
            .map_err(|cause| TransportStartupError::Open { cause })
    }

    /// Answer readiness queries when other nodes can dial this one, then wait for the
    /// upstreams that `network` names.
    async fn settle(&self, network: &Network) -> zenoh::Result<()> {
        if network.accepts_connections() {
            let key = KeyExpr::try_from(ready_key(self.0.zid()))?;
            self.0
                .declare_queryable(key.clone())
                .complete(true)
                .allowed_origin(Locality::Remote)
                .callback(move |query| {
                    if query.key_expr().as_str() == key.as_str() {
                        // An unanswered query is asked again until `UPSTREAM_READY_LIMIT`.
                        let _answered = query.reply(&key, "").wait();
                    }
                })
                .background()
                .await?;
        }
        timeout(
            UPSTREAM_READY_LIMIT,
            self.await_upstreams(network.background_upstreams()),
        )
        .await
        .unwrap_or(Ok(()))
    }

    /// Wait until the node behind each of `addresses` answers a readiness query.
    ///
    /// The SDK dials a router's or peer's upstreams in the background, and a router computes
    /// its routes up to 100 ms after connecting. A call made before then finds no peer.
    async fn await_upstreams(&self, addresses: &[String]) -> zenoh::Result<()> {
        try_join_all(addresses.iter().map(|address| self.await_upstream(address))).await?;
        Ok(())
    }

    /// Only a link that this node dialed leads to `address`. A link that another node
    /// opened to this one ends at that node's own ephemeral port.
    async fn await_upstream(&self, address: &str) -> zenoh::Result<()> {
        // The SDK reports links by socket address. A name that does not resolve matches
        // none, and the caller's limit ends the wait.
        let resolved: Vec<SocketAddr> = lookup_host(address)
            .await
            .map(Iterator::collect)
            .unwrap_or_default();
        let mut probe_timeout = UPSTREAM_PROBE_TIMEOUT;
        loop {
            for link in self.0.info().links().await {
                let leads_upstream = link
                    .dst()
                    .address()
                    .as_str()
                    .parse()
                    .is_ok_and(|peer| resolved.contains(&peer));
                if leads_upstream {
                    match self.answers_ready(*link.zid(), probe_timeout).await {
                        Ok(true) => return Ok(()),
                        Ok(false) => {
                            probe_timeout =
                                probe_timeout.saturating_mul(2).min(UPSTREAM_READY_LIMIT);
                        }
                        // Other queries hold all of `Network::max_retained_queries`: nothing was sent.
                        Err(cause)
                            if matches!(cause.downcast_ref(), Some(TryAcquireError::NoPermits)) => {
                        }
                        Err(cause) => return Err(cause),
                    }
                }
            }
            // An `interval` would not pause after a slow probe, and would spin while no slot is free.
            sleep(UPSTREAM_READY_POLL).await;
        }
    }

    /// Without a route to `node` this ends at once and sends nothing.
    async fn answers_ready(&self, node: ZenohId, limit: Duration) -> zenoh::Result<bool> {
        let replies = self
            .0
            .get(ready_key(node))
            .allowed_destination(Locality::Remote)
            .congestion_control(CongestionControl::Drop)
            .timeout(limit)
            .await?;
        Ok(replies
            .recv_async()
            .await
            .is_ok_and(|reply| reply.result().is_ok()))
    }

    /// The runtimes that `node` proved on its direct links to this session.
    pub(super) async fn proven_runtimes(&self, node: &str) -> Vec<Arc<str>> {
        self.0
            .info()
            .links()
            .await
            .filter_map(|link| {
                link.keri_identity()
                    .filter(|peer| *peer.node_aid == *node)
                    .map(|peer| Arc::clone(&peer.runtime_id))
            })
            .collect()
    }

    /// The addresses this session listens on, each with the port the system assigned.
    pub(super) fn bound_locators(&self) -> Vec<String> {
        self.0
            .bound_locators()
            .iter()
            .map(|locator| locator.address().as_str().to_owned())
            .collect()
    }

    pub(crate) const fn native(&self) -> &Session {
        &self.0
    }

    pub(crate) async fn close(&self) -> zenoh::Result<()> {
        self.0.close().await
    }
}

#[cfg(test)]
#[path = "../../tests/remote_session_whitebox/mod.rs"]
mod tests;
