//! One native account family: a stable identity over replaceable
//! incarnations, read through correlated calls.

use bombay::prelude::*;

mod account;
mod accounts;
use account::AccountCommand;
use accounts::Accounts;

const ACCOUNT_ID: u64 = 7;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn core::error::Error>> {
    let app = App::new().entities(Accounts).start().await?;
    let accounts = app.entities::<Accounts, _>();
    let account = accounts.entity(ACCOUNT_ID);

    let balance = account
        .call(&app, |reply| AccountCommand::Deposit { amount: 40, reply })
        .await?;
    println!("balance after deposit: {balance}");
    // Retirement ends the incarnation, not the identity: the next call
    // hydrates a fresh one.
    let mode = accounts.retire_entity(&ACCOUNT_ID).await?;
    println!("account retirement: {mode:?}");
    let balance = account.call(&app, AccountCommand::Balance).await?;
    println!("balance after replacement: {balance}");

    let report = app.shutdown_with_report().await?;
    for family in report.families() {
        println!(
            "{}: {:?}; metrics: {:?}",
            family.family(),
            family.retirement(),
            family.metrics()
        );
    }
    Ok(())
}
