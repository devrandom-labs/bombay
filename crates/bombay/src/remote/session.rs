//! Own the native session used by one Node.

use super::{Exports, Network, NodeCloseError, NodeStartupRefusal};
use crate::address::MailAddr;
use behavior::Protocol;
use core::future::IntoFuture;
use futures_util::FutureExt;
use std::panic::AssertUnwindSafe;
use tokio::runtime::{Handle, RuntimeFlavor};
use zenoh::{Session, config::ZenohId};

/// The local Zenoh runtime id as the transport reports it; never a route key or AID.
#[derive(Clone, Debug)]
pub(crate) struct RemoteRuntimeId(Box<str>);

impl RemoteRuntimeId {
    pub(crate) fn from_zid(zid: ZenohId) -> Self {
        Self(zid.to_string().into_boxed_str())
    }

    #[cfg(all(test, not(bombay_layer_check)))]
    pub(crate) fn for_test(text: &str) -> Self {
        Self(Box::from(text))
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

pub(crate) struct TransportSession(Session);

impl TransportSession {
    #[allow(
        clippy::disallowed_methods,
        reason = "the remote adapter owns native session startup"
    )]
    pub(crate) async fn open(network: &Network) -> Result<Self, NodeStartupRefusal> {
        let config = network.to_configuration()?;
        let host = Handle::try_current().map_err(|cause| NodeStartupRefusal::Host { cause })?;
        let flavor = host.runtime_flavor();
        if flavor != RuntimeFlavor::MultiThread {
            return Err(NodeStartupRefusal::HostFlavor { flavor });
        }
        zenoh::open(config)
            .start()
            .await
            .map(Self)
            .map_err(|cause| NodeStartupRefusal::Open { cause })
    }

    pub(crate) fn runtime(&self) -> RemoteRuntimeId {
        RemoteRuntimeId::from_zid(self.0.zid())
    }

    pub(crate) async fn listen_addresses(&self) -> Vec<String> {
        self.0
            .info()
            .locators()
            .await
            .into_iter()
            .map(|locator| locator.address().as_str().to_owned())
            .collect()
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.0.is_closed()
    }

    pub(crate) async fn declare<Root, Event, Families, Targets>(
        &self,
        exports: &mut impl Exports<Root, Event, Families, Targets>,
    ) -> Result<(), ()>
    where
        Root: Protocol<Addr = MailAddr>,
    {
        exports.declare(&self.0).await
    }

    pub(crate) async fn close(&self) -> Result<(), NodeCloseError> {
        match AssertUnwindSafe(self.0.close().into_future())
            .catch_unwind()
            .await
        {
            Ok(result) => result.map_err(|cause| NodeCloseError::Native { cause }),
            Err(original) => Err(NodeCloseError::PollPanic { original }),
        }
    }

    #[cfg(all(test, not(bombay_layer_check)))]
    pub(crate) fn raw_session(&self) -> &Session {
        &self.0
    }
}
