//! For learning direct Level-1 actor authoring through one stateful counter:
//! messages, state, typed reply, domain error, and transition remain together.

use bombay::CompletedApplicationWork;
use bombay::prelude::*;

mod counter;
use crate::counter::{Counter, CounterMessage};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let outcome = Application::new(Counter::new().stop_on_shutdown())
        .run_with(|application| async move {
            application
                .sender()
                .expect("the counter customer is established")
                .send(CounterMessage::Increment)
                .await
                .expect("increment admitted");
            let value = application
                .call(CounterMessage::ReadLocal)
                .await
                .expect("the counter answers");
            application.shutdown().expect("shutdown admitted");
            value
        })
        .await
        .unwrap_or_else(|_| panic!("the counter application starts"));
    let CompletedApplicationWork {
        output: value,
        retirement,
    } = outcome
        .try_into_completed()
        .unwrap_or_else(|_| panic!("the counter work completes"));
    println!("counter: {value}");
    // Execution already performed cleanup; these reports are optional inspection.
    println!(
        "cleanup: {:?}; notifications: {:?}",
        retirement.cleanup(),
        retirement.notifications()
    );
    let RootRetirement {
        origin,
        retirement: root,
    } = retirement
        .retirement()
        .as_ref()
        .expect("the original counter retirement remains available");
    println!("actor {:?}: {:?}", origin.address(), root.completion());
}
