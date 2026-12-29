//! Starting transactions on a running application.

use super::RunningApp;
use crate::durable::transaction::TransactionScope;
use crate::durable::{TableTransaction, Transaction};

impl RunningApp {
    /// Begin one atomic change of several [`DurableState`](crate::durable::DurableState)
    /// entities and job queues.
    pub fn transaction(&self) -> Transaction {
        let executor = self.started.custody.entities().executor.clone();
        TransactionScope::new(executor).transaction()
    }

    /// Begin one atomic change of several [`StateTable`](crate::durable::StateTable)s and job
    /// queues.
    pub const fn table_transaction(&self) -> TableTransaction {
        TableTransaction::new()
    }
}
