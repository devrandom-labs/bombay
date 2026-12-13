//! A keyed worker pool: two supervised shards with bounded key-to-worker
//! affinity and automatic worker replacement after panics.

use core::num::NonZeroUsize;
use std::collections::BTreeMap;

use bombay::prelude::*;
use bombay::{ActorFailureAssessment, RetirementAssessment};

/// Tracks per-account balances on its shard and refuses negative totals.
#[derive(Clone, Debug, Default)]
struct ShardLedger {
    balances: BTreeMap<String, i64>,
}

#[bombay::actor]
impl ShardLedger {
    /// Add `amount` to `account` and return the new balance.
    ///
    /// # Panics
    /// When the resulting balance would be negative.
    fn post(&mut self, account: String, amount: i64) -> i64 {
        let balance = self.balances.entry(account).or_insert(0);
        *balance += amount;
        assert!(*balance >= 0, "the shard balance went negative");
        *balance
    }

    /// Read the current balance of `account` on this shard.
    #[allow(
        clippy::needless_pass_by_value,
        reason = "a call message owns its arguments, so the method receives the account by value"
    )]
    fn balance(&self, account: String) -> i64 {
        self.balances.get(&account).copied().unwrap_or(0)
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn core::error::Error>> {
    let app = App::new()
        .actor(
            ShardLedger::default()
                .keyed_workers::<String>(2)
                .bindings(NonZeroUsize::new(16).expect("non-zero"))
                .supervise(),
        )
        .start()
        .await?;
    let shards: KeyedPoolRef<ShardLedger, String> = app.keyed_pool();

    let alice = shards.for_key("alice");
    let bob = shards.for_key("bob");

    // Repeated calls for one key keep affinity to its bound shard.
    assert_eq!(alice.post(String::from("alice"), 10).await?, 10);
    assert_eq!(alice.post(String::from("alice"), 5).await?, 15);
    assert_eq!(
        shards
            .for_key("alice")
            .balance(String::from("alice"))
            .await?,
        15
    );
    assert_eq!(bob.post(String::from("bob"), 20).await?, 20);
    assert_eq!(bob.balance(String::from("bob")).await?, 20);
    println!("balances before panic: alice=15, bob=20");

    // A panicking call ends as `Unanswered` without silent replay, and the
    // supervised keyed pool replaces the failed shard from registered state.
    let failed = alice.post(String::from("alice"), -50).await;
    println!("failed alice post: {failed:?}");
    assert!(matches!(failed, Err(LocalCallError::Unanswered)));

    let recovered = alice.balance(String::from("alice")).await?;
    assert_eq!(recovered, 0);
    assert_eq!(alice.post(String::from("alice"), 7).await?, 7);
    assert_eq!(
        shards
            .for_key("alice")
            .balance(String::from("alice"))
            .await?,
        7
    );
    println!("alice after recovery: {recovered} -> 7");

    // The report keeps the recovered shard failure visible.
    let report = app.shutdown_with_report().await?;
    assert_eq!(report.actors().len(), 2);
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        report.assessment().failures(),
        ActorFailureAssessment::FailuresFound
    );
    println!("shutdown: {:?}", report.assessment());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::ShardLedger;

    #[test]
    fn the_shard_ledger_runs_without_a_runtime() {
        let mut ledger = ShardLedger::default();
        assert_eq!(ledger.post(String::from("alice"), 10), 10);
        assert_eq!(ledger.post(String::from("alice"), 5), 15);
        assert_eq!(ledger.balance(String::from("alice")), 15);
        assert_eq!(ledger.balance(String::from("bob")), 0);
    }

    #[test]
    #[should_panic(expected = "the shard balance went negative")]
    fn a_negative_balance_panics_the_shard_method() {
        let mut ledger = ShardLedger::default();
        let _ = ledger.post(String::from("alice"), -1);
    }
}
