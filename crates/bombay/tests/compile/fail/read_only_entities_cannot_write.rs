use core::convert::Infallible;

use bombay::prelude::{ReadOnlyEntities, ReadOnlyEntityRef};
use mnesis::{AggregateState, DomainEvent, Events, Handle};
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

struct Bump;

impl Handle<Bump> for Counter {
    fn handle(_: &Total, _: Bump) -> Result<Option<Events<Event>>, Infallible> {
        Ok(Some(Events::new(Event::Bumped)))
    }
}

fn family_reads<Backend: PolicyInbox + 'static>(counters: &ReadOnlyEntities<Counter, Backend>) {
    let _one: ReadOnlyEntityRef<Counter, Backend> = counters.clone().read_only().get("one");
}

fn family_writes<Backend: PolicyInbox + 'static>(counters: &ReadOnlyEntities<Counter, Backend>) {
    counters.passivate(&"one".to_owned());
    counters.retire(&"one".to_owned());
}

fn entity_reads<Backend: PolicyInbox + 'static>(counter: &ReadOnlyEntityRef<Counter, Backend>) {
    let _again: ReadOnlyEntityRef<Counter, Backend> = counter.clone().read_only();
    let _reads = (
        counter.state(),
        counter.version(),
        counter.read(),
        counter.hosting_epoch(),
    );
}

fn entity_writes<Backend: PolicyInbox + 'static>(counter: &ReadOnlyEntityRef<Counter, Backend>) {
    counter.handle(Bump);
    counter.handle_with_id((), &[], Bump);
    counter.handle_with_outbox(Bump, &[]);
    counter.handle_with_id_and_outbox((), &[], Bump, &[]);
    counter.handle_with_reminders(Bump, &[]);
    counter.handle_with_id_and_reminders((), &[], Bump, &[]);
    counter.recover((), &[]);
    counter.recover_with_outbox((), &[], &[]);
    counter.recover_with_reminders((), &[], &[]);
    counter.recover_outbox_delivery(());
    counter.recover_reminder_delivery((), &[]);
    counter.deliver_outbox((), Bump);
    counter.deliver_reminder((), Bump);
    counter.activate();
    counter.issue_command_id();
    counter.advance_window((), None);
    counter.passivate();
    counter.retire();
    counter.outbox_scope();
    counter.reminder_scope();
}

fn main() {}
