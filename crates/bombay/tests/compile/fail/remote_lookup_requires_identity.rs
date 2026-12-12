use bombay::ports::identity::NodeAid;
use bombay::prelude::*;

#[derive(Default)]
struct Counter {
    value: u64,
}

#[bombay::actor(remote)]
impl Counter {
    fn value(&self) -> u64 {
        self.value
    }
}

async fn call(app: RunningApp<(Counter, ())>, peer: NodeAid) {
    drop(app.remote::<Counter>(peer));
}

fn main() {
    drop(call);
}
