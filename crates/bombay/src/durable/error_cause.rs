//! Shared causes and diagnostic positions that cross the erased aggregate family boundary.

use core::fmt;
use std::sync::Arc;

use mnesis_store::AppendError;

/// The original store, codec or authority error behind an erased aggregate family.
///
/// [`Entities<A>`](super::Entities) and [`EntityRef<A>`](super::EntityRef) name only the
/// aggregate, so their errors cannot name the backend's error type. This is the one place where
/// Bombay erases a typed cause: the concrete value is kept, never formatted or converted, and
/// `cause.downcast_ref::<StoreError>()` returns it. Clones share the same value.
#[derive(Clone, Debug)]
pub struct SharedError(Arc<dyn core::error::Error + Send + Sync + 'static>);

impl SharedError {
    /// Retain `error` as a shared cause.
    #[must_use]
    pub fn new<E: core::error::Error + Send + Sync + 'static>(error: E) -> Self {
        Self(Arc::new(error))
    }

    /// Whether the retained cause is an `E`.
    #[must_use]
    pub fn is<E: core::error::Error + 'static>(&self) -> bool {
        self.0.is::<E>()
    }

    /// Borrow the retained cause as an `E`.
    #[must_use]
    pub fn downcast_ref<E: core::error::Error + 'static>(&self) -> Option<&E> {
        self.0.downcast_ref::<E>()
    }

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

impl fmt::Display for SharedError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl core::error::Error for SharedError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        self.0.source()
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
