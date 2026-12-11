use bombay::prelude::{ActorRef, RunningApp};

#[derive(Default)]
struct Counter {
    value: u64,
}

#[bombay::actor]
impl Counter {
    const fn value(&self) -> u64 {
        self.value
    }
}

#[derive(Default)]
struct Unregistered;

#[bombay::actor]
impl Unregistered {
    const fn value(&self) -> u64 {
        0
    }
}

fn registered(app: &RunningApp<(Counter, ())>) {
    let _counter: ActorRef<Counter> = app.actor::<Counter, _>();
}

fn unregistered_actor(app: &RunningApp<(Counter, ())>) {
    let _missing = app.actor::<Unregistered, _>();
}

fn main() {}
