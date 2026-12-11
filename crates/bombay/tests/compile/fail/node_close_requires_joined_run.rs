use bombay::actors::ActorExt;
use bombay::remote::Network;
use bombay::{App, RunningApp};

#[path = "../../../../../examples/remote-counter/src/counter.rs"]
mod counter;

use counter::Counter;

async fn close_running_node(network: Network) {
    let mut node = App::new()
        .actor(Counter::new().stop_on_shutdown())
        .open_node(network)
        .await
        .unwrap_or_else(|_| panic!("the node opens"));
    let run = node.run_with(async |_: &RunningApp<_, _>| {});
    let _closed = node.close().await;
    let _joined = run.await;
}

fn main() {}
