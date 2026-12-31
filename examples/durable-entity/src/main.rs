//! A `mnesis` aggregate hosted on `bombay::App` over embedded Fjall.
//!
//! `durable-entity <directory> [hold]` commits one `Bump`, prints the committed
//! total, then (with `hold`) waits to be killed. Restarting on the same
//! directory continues from the committed total.

use core::convert::Infallible;
use std::{env, future};

use bombay::prelude::*;
use mnesis::{AggregateState, DomainEvent, Events, Handle};
use mnesis_fjall::FjallStore;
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
        Self(self.0 + 1)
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

#[bombay::main(current_thread)]
async fn main() -> Result<(), Box<dyn core::error::Error>> {
    let mut args = env::args().skip(1);
    let directory = args
        .next()
        .ok_or("usage: durable-entity <directory> [hold]")?;
    let hold = args.next().is_some_and(|mode| mode == "hold");
    let store = FjallStore::builder(directory).open()?;
    let mut app = App::begin().store(store).open().await?;
    let counter = app.entity(Counter).await?.get("counter");
    let app = app.ready().await?;
    let Decision::Changed(Total(total)) = counter.handle(Bump).await? else {
        return Err("the bump did not commit".into());
    };
    println!("committed {total}");
    // A held process keeps the application and its Fjall store open for the kill.
    if hold {
        future::pending::<()>().await;
    }
    app.shutdown().await?;
    Ok(())
}
