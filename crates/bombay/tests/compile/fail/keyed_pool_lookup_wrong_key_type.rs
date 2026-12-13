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

fn wrong_key_type(app: &RunningApp<(KeyedPooled<Counter, String>, ())>) {
    let _missing = app.keyed_pool::<Counter, u64, _>();
}

fn main() {}
