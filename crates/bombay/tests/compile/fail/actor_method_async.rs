struct Counter {
    value: u64,
}

#[bombay::actor]
impl Counter {
    async fn increment(&mut self) -> u64 {
        self.value += 1;
        self.value
    }
}

fn main() {}
