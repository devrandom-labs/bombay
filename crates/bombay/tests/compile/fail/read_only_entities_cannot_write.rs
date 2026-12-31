use core::convert::Infallible;

use bombay::prelude::{EntityRef, ReadOnlyEntities, ReadOnlyEntityRef};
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

fn family_reads(counters: &ReadOnlyEntities<Counter>) {
    let _one: ReadOnlyEntityRef<Counter> = counters.clone().read_only().get("one");
}

fn family_writes(counters: &ReadOnlyEntities<Counter>) {
    counters.passivate(&"one".to_owned());
    counters.retire(&"one".to_owned());
}

fn entity_reads(counter: &ReadOnlyEntityRef<Counter>) {
    let _again: ReadOnlyEntityRef<Counter> = counter.clone().read_only();
    let _reads = (
        counter.state(),
        counter.version(),
        counter.read(),
        counter.hosting_epoch(),
    );
}

fn entity_writes(counter: &ReadOnlyEntityRef<Counter>) {
    EntityRef::handle(counter, Bump);
    counter.handle_with_id((), &[], Bump);
    counter.handle_job((), Bump);
    counter.recover((), &[]);
    counter.recover_job(());
    counter.activate();
    counter.issue_command_id();
    counter.advance_window((), None);
    counter.passivate();
    counter.retire();
}

fn main() {}
