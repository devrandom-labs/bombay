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

#[derive(Clone, Default)]
struct Unregistered;

#[bombay::actor]
impl Unregistered {
    const fn value(&self) -> u64 {
        0
    }
}

async fn registered() -> Result<KeyedPoolRef<Counter, String>, StartupError> {
    let mut app = App::begin().open().await?;
    app.actor(Counter::default().keyed_workers::<String>(2))
        .await
}

async fn unregistered_keyed_pool() -> Result<KeyedPoolRef<Unregistered, String>, StartupError> {
    let mut app = App::begin().open().await?;
    app.actor(Counter::default().keyed_workers::<String>(2))
        .await
}

fn main() {}
