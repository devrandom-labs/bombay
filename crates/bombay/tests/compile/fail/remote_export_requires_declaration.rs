use bombay::actors::ActorExt;
use bombay::behavior::Never;
use bombay::prelude::StopOnShutdown;
use bombay::remote::Network;
use bombay::{App, RunningApp};
use serde::Serialize;

#[path = "../../../../../examples/remote-counter/src/counter.rs"]
#[expect(dead_code, reason = "reuse the actual local Counter protocol")]
mod counter;

async fn configured<Command: Serialize>(network: Network, command: Command) {
    let node = App::new()
        .actor(counter::Counter::new().stop_on_shutdown())
        .open_node(network)
        .await
        .unwrap_or_else(|_| panic!("the supplied network opens"));
    // Serialization alone does not declare an operation, provider or typed
    // remote interpreter for this actual local Counter.
    let mut node = node.exports::<StopOnShutdown<counter::Counter>, _, _, _, _>(command, async |application| {
        Ok::<_, Never>(application.root().established_recipient())
    });
    let outcome = node.run_with(async |_: &RunningApp<_, _>| ()).await;
    drop((outcome, node));
}

fn main() {
    let _construction = configured::<serde_json::Value>;
}
