use bombay::KeyedPooled;
use bombay::prelude::{KeyedPoolRef, RunningApp};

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

fn registered(app: &RunningApp<(KeyedPooled<Counter, String>, ())>) {
    let _pool: KeyedPoolRef<Counter, String> = app.keyed_pool::<Counter, String, _>();
}

fn unregistered_keyed_pool(app: &RunningApp<(KeyedPooled<Counter, String>, ())>) {
    let _missing = app.keyed_pool::<Unregistered, String, _>();
}

fn main() {}
