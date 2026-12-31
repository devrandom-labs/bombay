//! A counter actor: ordinary methods, called through a typed reference.

use bombay::prelude::*;

/// A running total.
#[derive(Debug, Default)]
struct Counter {
    value: u64,
}

#[bombay::actor]
impl Counter {
    /// Add `by` to the total and return the new total.
    fn increment(&mut self, by: u64) -> u64 {
        self.value += by;
        self.value
    }

    /// Read the total.
    const fn value(&self) -> u64 {
        self.value
    }
}

#[bombay::main(current_thread)]
async fn main() -> Result<(), Box<dyn core::error::Error>> {
    let mut app = App::begin().open().await?;
    let counter = app.actor(Counter::default()).await?;
    let app = app.ready().await?;

    assert_eq!(counter.increment(2).await?, 2);
    assert_eq!(counter.increment(3).await?, 5);
    println!("counter value: {}", counter.value().await?);

    app.shutdown().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::Counter;

    #[test]
    fn the_counter_methods_run_without_a_runtime() {
        let mut counter = Counter::default();
        assert_eq!(counter.increment(2), 2);
        assert_eq!(counter.increment(3), 5);
        assert_eq!(counter.value(), 5);
    }
}
