use bombay::actors::ActorExt;
use bombay::remote::Network;
use bombay::{App, RunningApp};
use zenoh::Session;

#[path = "../../../../../examples/remote-counter/src/counter.rs"]
mod counter;

use counter::Counter;

async fn receive_session(_application: &RunningApp, session: &Session) {
    assert!(!session.is_closed());
}

async fn actor_work(network: Network) {
    let mut node = App::new()
        .actor(Counter::new().stop_on_shutdown())
        .open_node(network)
        .await
        .unwrap_or_else(|_| panic!("the node opens"));
    let _run = node.run_with(receive_session).await;
}

fn main() {}
