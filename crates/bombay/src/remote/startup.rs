//! Refusals from network construction and native session startup.
use core::fmt;
use serde_json::Error as JsonError;
use std::error::Error;
use tokio::runtime::{RuntimeFlavor, TryCurrentError};

/// Why the mesh transport session did not open.
pub enum TransportStartupError {
    /// A supplied direction or generated setting cannot use the selected profile.
    Unsupported { field: &'static str },
    /// A credential file path cannot be represented without changing its bytes.
    CredentialPath { field: &'static str },
    /// The native address constructor refused the supplied address.
    Address {
        field: &'static str,
        cause: Box<dyn Error + Send + Sync>,
    },
    /// Conversion into the private native credential representation failed.
    CredentialValue {
        field: &'static str,
        cause: JsonError,
    },
    /// Capacity exceeds the native semaphore representation.
    QueryLimitExcessive,
    /// The wire limits admit a message the network's buffers cannot carry.
    WireLimitsExceedTransport {
        /// Input plus proof bytes the wire limits admit.
        limit_bytes: usize,
        /// [`Network::max_deliverable_message_bytes`](crate::remote::Network::max_deliverable_message_bytes).
        deliverable_bytes: usize,
    },
    /// The native connection could not open; original inputs remain owned.
    Open { cause: Box<dyn Error + Send + Sync> },
    /// No entered Tokio host is available.
    Host { cause: TryCurrentError },
    /// Native opening requires an entered multithreaded Tokio host.
    HostFlavor { flavor: RuntimeFlavor },
}

impl fmt::Display for TransportStartupError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unsupported { field } => {
                write!(formatter, "unsupported mesh transport setting: {field}")
            }
            Self::CredentialPath { field } => {
                write!(formatter, "unsupported credential path encoding: {field}")
            }
            Self::Address { field, .. } => {
                write!(formatter, "network address construction failed: {field}")
            }
            Self::CredentialValue { field, .. } => {
                write!(formatter, "network credential construction failed: {field}")
            }
            Self::QueryLimitExcessive => {
                formatter.write_str("retained query capacity exceeds the native supported maximum")
            }
            Self::WireLimitsExceedTransport {
                limit_bytes,
                deliverable_bytes,
            } => write!(
                formatter,
                "the wire limits admit {limit_bytes} bytes but the network delivers at most {deliverable_bytes}"
            ),
            Self::Open { .. } => formatter.write_str("native mesh transport startup failed"),
            Self::Host { cause } => write!(
                formatter,
                "the mesh transport requires an entered Tokio runtime: {cause}"
            ),
            Self::HostFlavor { flavor } => write!(
                formatter,
                "the mesh transport requires a multithreaded Tokio runtime, received {flavor:?}"
            ),
        }
    }
}

impl fmt::Debug for TransportStartupError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("TransportStartupError")
            .field(&format_args!("{self}"))
            .finish()
    }
}

impl Error for TransportStartupError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Open { cause } | Self::Address { cause, .. } => Some(cause.as_ref()),
            Self::CredentialValue { cause, .. } => Some(cause),
            Self::Host { cause } => Some(cause),
            Self::Unsupported { .. }
            | Self::CredentialPath { .. }
            | Self::QueryLimitExcessive
            | Self::WireLimitsExceedTransport { .. }
            | Self::HostFlavor { .. } => None,
        }
    }
}
