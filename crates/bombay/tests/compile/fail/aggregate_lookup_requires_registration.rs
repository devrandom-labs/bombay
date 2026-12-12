use core::convert::Infallible;

use bombay::HostedAggregate;
use bombay::durable::ConfiguredStore;
use bombay::prelude::RunningApp;
use mnesis::{AggregateState, DomainEvent};
use mnesis_store::inbox::PolicyInbox;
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

type Running<Backend> =
    RunningApp<(HostedAggregate<Counter, Backend>, ()), ConfiguredStore<Backend>>;

fn registered<Backend: PolicyInbox + 'static>(app: &Running<Backend>) {
    let _counter = app.entity::<Counter, _>("counter");
}

fn unregistered<Backend: PolicyInbox + 'static>(app: &Running<Backend>) {
    let _missing = app.entity::<Unregistered, _>("missing");
}

fn main() {}
