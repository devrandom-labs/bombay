//! Starting transactions on an open or running application.

use super::identity::ApplicationIdentity;
use super::store_state::{ApplicationStore, HasStore};
use super::{OpenApp, RunningApp};
use crate::durable::{TableTransaction, Transaction, Transactions};

#[allow(
    private_bounds,
    reason = "the runtime alone opens an application's store and identity"
)]
impl<Store, IdentityState> OpenApp<HasStore<Store>, IdentityState>
where
    HasStore<Store>: ApplicationStore,
    IdentityState: ApplicationIdentity,
{
    /// A cloneable [`Transactions`] handle that starts [`Transaction`]s and
    /// [`TableTransaction`]s on this application's runtime, to hand to actors and HTTP routes
    /// before [`Self::ready`].
    #[must_use]
    pub fn transactions(&self) -> Transactions {
        Transactions::new(self.executor.clone())
    }
}

impl RunningApp {
    /// A cloneable [`Transactions`] handle that starts [`Transaction`]s and
    /// [`TableTransaction`]s while `RunningApp::run_until_shutdown_signal` or
    /// `RunningApp::serve` owns this application.
    #[must_use]
    pub fn transactions(&self) -> Transactions {
        let executor = self.started.custody.entities().executor.clone();
        Transactions::new(executor)
    }

    /// Begin one atomic change of several [`DurableState`](crate::durable::DurableState)
    /// entities and job queues.
    pub fn transaction(&self) -> Transaction {
        self.transactions().transaction()
    }

    /// Begin one atomic change of several [`StateTable`](crate::durable::StateTable)s and job
    /// queues.
    pub const fn table_transaction(&self) -> TableTransaction {
        TableTransaction::new()
    }
}
