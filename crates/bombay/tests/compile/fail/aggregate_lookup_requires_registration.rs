use core::convert::Infallible;

use bombay::prelude::{Entities, EntityRef};
use mnesis::{AggregateState, DomainEvent};
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
enum Event {
    Bumped,
}

#[derive(Clone, Debug)]
struct Total(u32);

impl AggregateState for Total {
    type Event = Event;

    fn initial() -> Self {
        Self(0)
    }

    fn apply(self, _: &Event) -> Self {
        self
    }
}

#[mnesis::aggregate(state = Total, error = Infallible, id = String)]
struct Counter;

#[mnesis::aggregate(state = Total, error = Infallible, id = String)]
struct Unregistered;

fn registered(counters: &Entities<Counter>) {
    let _counter: EntityRef<Counter> = counters.get("counter");
}

fn unregistered(counters: &Entities<Counter>) {
    let _missing: EntityRef<Unregistered> = counters.get("missing");
}

fn main() {}
