//! Own the native mTLS session of one mesh node.

use super::{Network, TransportStartupError};
use tokio::runtime::{Handle, RuntimeFlavor};
use zenoh::{Session, config::ZenohId};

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
    #[expect(
        clippy::disallowed_methods,
        reason = "the remote adapter owns native session startup"
    )]
    pub(crate) async fn open(network: &Network) -> Result<Self, TransportStartupError> {
        let config = network.to_configuration()?;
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
