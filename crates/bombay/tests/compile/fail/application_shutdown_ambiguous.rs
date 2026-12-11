use bombay::behavior::Behavior;
use bombay::prelude::*;
use bombay::ApplicationLifecycle;

struct Counter;

#[bombay::actor]
impl Counter {
    fn receive(&mut self, _: u64) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

fn request(
    lifecycle: ApplicationLifecycle<
        Counter,
        <StopOnShutdown<StopOnShutdown<Counter>> as Behavior>::Event,
    >,
) {
    lifecycle.shutdown().expect("a shutdown lane must be selected");
}

fn main() {}
