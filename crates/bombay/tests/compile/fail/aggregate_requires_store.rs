use core::convert::Infallible;

use bombay::prelude::App;
use mnesis::{AggregateState, DomainEvent, Events, Handle};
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

struct Bump;

impl Handle<Bump> for Counter {
    fn handle(_: &Total, _: Bump) -> Result<Option<Events<Event>>, Infallible> {
        Ok(Some(Events::new(Event::Bumped)))
    }
}

fn main() {
    let _without_store = App::new().actor(Counter);
}
