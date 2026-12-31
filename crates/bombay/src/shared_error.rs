//! The one place where Bombay erases a typed cause.

use core::fmt;
use std::sync::Arc;

/// The original provider, store, codec or authority error behind a handle that names only its actor.
///
/// `RemoteRef<A>` and `Entities<A>` name
/// only the actor or aggregate, so their errors cannot name the backend's error type. The concrete
/// value is kept, never formatted or converted, and `cause.downcast_ref::<StoreError>()` returns it.
/// Clones share the same value.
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
