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

fn main() {
    drop(App::new().actor(Counter::default().expose()));
}
