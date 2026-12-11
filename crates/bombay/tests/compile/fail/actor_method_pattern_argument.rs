struct Counter {
    value: u64,
}

#[bombay::actor]
impl Counter {
    fn increment(&mut self, (by, times): (u64, u64)) -> u64 {
        self.value += by * times;
        self.value
    }
}

fn main() {}
