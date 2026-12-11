use bombay::prelude::*;

struct Counter;

#[bombay::actor]
impl Counter {
    fn receive(&mut self, _: u64) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

async fn launch(application: &mut RunningApp) {
    let _counter = application.launch(Counter).await;
}

fn main() {}
