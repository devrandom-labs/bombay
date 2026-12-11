use std::sync::{Arc, Mutex, PoisonError};

use bombay::prelude::*;

#[derive(Debug)]
pub(super) enum AccountCommand {
    Deposit(u64),
}

/// The last balance of every destroyed incarnation, in destruction order.
pub(super) type FinalBalances = Arc<Mutex<Vec<u64>>>;

pub(super) struct Account {
    pub(super) balance: u64,
    pub(super) destroyed: FinalBalances,
}

impl Drop for Account {
    fn drop(&mut self) {
        self.destroyed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(self.balance);
    }
}

#[bombay::actor]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the Behavior fold returns the typed action algebra"
)]
impl Account {
    fn receive(&mut self, command: AccountCommand) -> BehaviorActed<Self> {
        let AccountCommand::Deposit(amount) = command;
        self.balance = self
            .balance
            .checked_add(amount)
            .expect("the example account balance remains bounded");
        Ok(Actions::cont())
    }
}
