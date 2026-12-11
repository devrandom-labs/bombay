//! A supervised actor: a method that panics restarts it from its first state.

use bombay::prelude::*;

/// Adds up deposits and refuses to hold a negative total.
#[derive(Clone, Debug, Default)]
struct Ledger {
    total: i64,
}

#[bombay::actor]
impl Ledger {
    /// Add `amount` to the total and return the new total.
    ///
    /// # Panics
    /// When the total would become negative.
    fn deposit(&mut self, amount: i64) -> i64 {
        self.total += amount;
        assert!(self.total >= 0, "the ledger total went negative");
        self.total
    }

    /// Read the total.
    const fn total(&self) -> i64 {
        self.total
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn core::error::Error>> {
    let app = App::new()
        .actor(Ledger::default().supervise())
        .start()
        .await?;
    let ledger: ActorRef<Ledger> = app.actor();

    assert_eq!(ledger.deposit(5).await?, 5);
    let failed = ledger.deposit(-10).await;
    println!("failed deposit: {failed:?}");
    assert!(matches!(failed, Err(LocalCallError::Unanswered)));

    // The supervisor restarts the ledger from its registered state. A call
    // that arrives before the replacement is ready is unanswered too, and an
    // unanswered call may or may not have run: retry only the read, which
    // is safe to repeat, until the replacement answers.
    let restarted = loop {
        if let Ok(total) = ledger.total().await {
            break total;
        }
        tokio::task::yield_now().await;
    };
    assert_eq!(restarted, 0);
    assert_eq!(ledger.deposit(1).await?, 1);
    println!("total after restart: {restarted}");

    // The report keeps the recovered failure visible.
    let report = app.shutdown_with_report().await?;
    println!("shutdown: {:?}", report.assessment());
    Ok(())
}
