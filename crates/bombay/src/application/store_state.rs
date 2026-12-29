//! The store state of an application: none, or with `durable` a configured one.

use core::future::{Future, ready};

#[cfg(feature = "durable")]
use super::App;
use super::registration::StartupError;
#[cfg(feature = "durable")]
use crate::durable::{ConfiguredStore, DurableStoreBackend, IntoEventStore, StoreOf};

/// The store of an [`App`](super::App) that hosts nothing durable.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoStore;

/// What an application opens before any registration.
pub(crate) trait AppStore: Sized + Send + 'static {
    /// Check that this store can serve the application.
    fn open(self) -> impl Future<Output = Result<Self, StartupError>> + Send {
        ready(Ok(self))
    }
}

/// The store state of an application as generic code names it: [`NoStore`], or with
/// `durable` the `HasStore` that `App::store` set.
///
/// Sealed: every store an application accepts implements it, and no other type can.
#[allow(
    private_bounds,
    reason = "the runtime alone opens an application's store"
)]
pub trait ApplicationStore: AppStore {}

impl<Store: AppStore> ApplicationStore for Store {}

impl AppStore for NoStore {}

/// The configured store of an [`App`], set by [`App::store`].
#[cfg(feature = "durable")]
pub struct HasStore<Store> {
    pub(super) configured: Store,
}

#[cfg(feature = "durable")]
impl<Backend, Codec, Authority, Mig> AppStore
    for HasStore<ConfiguredStore<Backend, Codec, Authority, Mig>>
where
    Backend: DurableStoreBackend,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: 'static,
{
}

#[cfg(feature = "durable")]
impl<IdentityState> App<NoStore, IdentityState> {
    /// Host this application's durable families on one Mnesis event store.
    ///
    /// Accepts a raw backend such as `InMemoryStore`, a `mnesis_store::Store`,
    /// or a [`StoreConfig`](crate::durable::StoreConfig) for a custom codec,
    /// capacity or shared [`Namespace`](crate::durable::Namespace). When more
    /// than one aggregate is registered on the same store, give each its own
    /// family name with [`Hosted::family`](crate::durable::Hosted::family) (or
    /// its own [`Hosted::namespace`](crate::durable::Hosted::namespace)).
    /// `Kind` is always inferred.
    pub fn store<S, Kind>(self, store: S) -> App<HasStore<StoreOf<S, Kind>>, IdentityState>
    where
        S: IntoEventStore<Kind>,
    {
        self.with_store(HasStore {
            configured: store.into_config().configure(),
        })
    }
}
