use bombay::behavior::InterpreterRequests;
use bombay::prelude::*;

#[derive(Debug)]
pub(super) enum AccountCommand {
    Deposit { amount: u64, reply: Reply<u64> },
    Balance(Reply<u64>),
}

pub(super) struct Account {
    pub(super) balance: u64,
}

#[bombay::actor(sends = pub(super) { replies: InterpreterRequests<ReplyToCaller<u64>> })]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the Behavior fold returns the typed action algebra"
)]
impl Account {
    fn receive(&mut self, command: AccountCommand) -> BehaviorActed<Self> {
        let answer = match command {
            AccountCommand::Deposit { amount, reply } => match self.balance.checked_add(amount) {
                Some(balance) => {
                    self.balance = balance;
                    reply.respond(balance)
                }
                None => reply.decline(),
            },
            AccountCommand::Balance(reply) => reply.respond(self.balance),
        };
        Ok(Actions::cont().send_replies(answer))
    }
}
