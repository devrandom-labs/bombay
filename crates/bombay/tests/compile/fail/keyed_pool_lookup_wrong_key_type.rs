use bombay::MethodCalls;
use bombay::prelude::{App, KeyedPoolRef, StartupError};

#[derive(Clone, Default)]
struct Counter {
    value: u64,
}

#[bombay::actor]
impl Counter {
    const fn value(&self) -> u64 {
        self.value
    }
}

async fn wrong_key_type() -> Result<KeyedPoolRef<Counter, u64>, StartupError> {
    let mut app = App::begin().open().await?;
    app.actor(Counter::default().keyed_workers::<String>(2))
        .await
}

fn main() {}
