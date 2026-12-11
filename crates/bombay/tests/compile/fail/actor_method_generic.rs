struct Counter {
    value: u64,
}

#[bombay::actor]
impl Counter {
    fn increment<Step: Into<u64>>(&mut self, by: Step) -> u64 {
        self.value += by.into();
        self.value
    }
}

fn main() {}
