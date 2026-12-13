use bombay::KeyedPooled;
use bombay::prelude::RunningApp;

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

fn keyed_pool_is_not_a_plain_actor(app: &RunningApp<(KeyedPooled<Counter, String>, ())>) {
    let _wrong = app.actor::<Counter, _>();
}

fn main() {}
