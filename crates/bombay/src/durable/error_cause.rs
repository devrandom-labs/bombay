//! Shared causes and diagnostic positions that cross the erased aggregate family boundary.

use core::fmt;
use std::sync::Arc;

use mnesis_store::AppendError;

pub use crate::shared_error::SharedError;

impl SharedError {
    /// Share the cause of a failed append and keep a conflict's version evidence typed.
    pub(crate) fn append<E: core::error::Error + Send + Sync + 'static>(
        error: AppendError<E>,
    ) -> AppendError<Self> {
        match error {
            AppendError::Conflict {
                stream_id,
                expected,
                actual,
            } => AppendError::Conflict {
                stream_id,
                expected,
                actual,
            },
            AppendError::NotApplied(cause) => AppendError::NotApplied(Self::new(cause)),
            AppendError::Store(cause) => AppendError::Store(Self::new(cause)),
            unknown => AppendError::Store(Self::new(unknown)),
        }
    }
}

/// The formatted store position of a recorded command.
///
/// Diagnostic evidence only: it is built when a call stops with
/// [`Resolution::Retention`](super::Resolution::Retention),
/// [`Resolution::Unreadable`](super::Resolution::Unreadable) or
/// [`Resolution::Policy`](super::Resolution::Policy), never for a command that succeeds.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecordedPosition(Arc<str>);

impl RecordedPosition {
    pub(crate) fn new(position: &impl fmt::Debug) -> Self {
        Self(Arc::from(format!("{position:?}")))
    }

    /// The backend's `Debug` representation of the position.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RecordedPosition {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}
