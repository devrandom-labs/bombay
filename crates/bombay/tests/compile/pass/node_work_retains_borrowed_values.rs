use bombay::actors::ActorExt;
use bombay::remote::{Network, NodeRun, NodeWork};
use bombay::{App, RunningApp};
use std::cell::Cell;
use std::rc::Rc;

#[path = "../../../../../examples/remote-counter/src/counter.rs"]
mod counter;

use counter::Counter;

async fn joined_work(network: Network, borrowed: &Cell<usize>, original: Rc<Vec<u8>>) {
    let mut node = App::new()
        .actor(Counter::new().stop_on_shutdown())
        .open_node(network)
        .await
        .unwrap_or_else(|_| panic!("the node opens"));
    let run = node
        .run_with(async move |_: &RunningApp<_, _>| (borrowed, original))
        .await
        .unwrap_or_else(|_| panic!("actor work is admitted"));
    let NodeRun {
        work: NodeWork::Completed(_retained),
        shutdown: _shutdown,
    } = run
    else {
        panic!("original caller-local values and the joined shutdown return");
    };
    let _closed = node.close().await;
}

fn main() {}
