struct Source;

#[bombay::actor]
impl Source {
    fn numbers(&self) -> impl Iterator<Item = u64> {
        0..3
    }
}

fn main() {}
