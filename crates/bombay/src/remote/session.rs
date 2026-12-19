//! Own the native mTLS session of one mesh node.

use super::{Network, TransportStartupError};
use tokio::runtime::{Handle, RuntimeFlavor};
use zenoh::{Session, config::ZenohId};
use zenoh_config::Config;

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

pub(crate) struct TransportSession(Session);

impl TransportSession {
    pub(crate) async fn open(network: &Network) -> Result<Self, TransportStartupError> {
        Self::open_rendered(network.to_configuration()?).await
    }

    /// Open a session from an already rendered configuration; the campaign router child
    /// adds its `access_control` block here so `tests/` never call `zenoh::open` directly.
    #[cfg(test)]
    pub(crate) async fn open_config(config: Config) -> Result<Self, TransportStartupError> {
        Self::open_rendered(config).await
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the remote adapter owns native session startup"
    )]
    async fn open_rendered(config: Config) -> Result<Self, TransportStartupError> {
        let host = Handle::try_current().map_err(|cause| TransportStartupError::Host { cause })?;
        let flavor = host.runtime_flavor();
        if flavor != RuntimeFlavor::MultiThread {
            return Err(TransportStartupError::HostFlavor { flavor });
        }
        zenoh::open(config)
            .start()
            .await
            .map(Self)
            .map_err(|cause| TransportStartupError::Open { cause })
    }

    pub(crate) fn runtime(&self) -> RemoteRuntimeId {
        RemoteRuntimeId::from_zid(self.0.zid())
    }

    pub(crate) const fn native(&self) -> &Session {
        &self.0
    }

    pub(crate) async fn close(&self) -> zenoh::Result<()> {
        self.0.close().await
    }
}
