//! A rootless hosted application runs one native account family and reads
//! typed answers through correlated calls.

use bombay::CompletedApplicationWork;
use bombay::prelude::*;

mod account;
mod accounts;
use account::AccountCommand;
use accounts::Accounts;

const ACCOUNT_ID: u64 = 7;

#[derive(Clone, Copy)]
struct AccountsRole;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let outcome = Application::hosted()
        .entities(AccountsRole, Accounts)
        .run_with(|application| async move {
            let account = application.entities(AccountsRole).entity(ACCOUNT_ID);
            let balance = account
                .call(&application, |reply| AccountCommand::Deposit {
                    amount: 40,
                    reply,
                })
                .await
                .expect("the first incarnation answers");
            println!("balance after deposit: {balance}");
            let mode = application
                .retire_entity(AccountsRole, &ACCOUNT_ID)
                .await
                .expect("the first incarnation retired");
            println!("account retirement: {mode:?}");
            let balance = account
                .call(&application, AccountCommand::Balance)
                .await
                .expect("a fresh incarnation answers");
            println!("balance after replacement: {balance}");
            application.shutdown().expect("shutdown admitted");
        })
        .await
        .unwrap_or_else(|_| panic!("the application starts"));
    let CompletedApplicationWork {
        output: (),
        retirement,
    } = outcome
        .try_into_completed()
        .unwrap_or_else(|_| panic!("the work completes"));
    println!(
        "cleanup: {:?}; notifications: {:?}",
        retirement.cleanup(),
        retirement.notifications()
    );
    let family = retirement
        .family(AccountsRole)
        .expect("the original family result is acquired");
    println!(
        "accounts: {:?}; metrics: {:?}; disposal: {:?}",
        family.shutdown(),
        family.metrics(),
        family.disposal_failure()
    );
}
