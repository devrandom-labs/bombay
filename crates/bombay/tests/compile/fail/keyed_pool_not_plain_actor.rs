use bombay::MethodCalls;
use bombay::prelude::{ActorRef, App, StartupError};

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

async fn keyed_pool_is_not_a_plain_actor() -> Result<ActorRef<Counter>, StartupError> {
    let mut app = App::begin().open().await?;
    app.actor(Counter::default().keyed_workers::<String>(2))
        .await
}

fn main() {}
