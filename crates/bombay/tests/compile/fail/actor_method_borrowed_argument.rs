struct Greeter;

#[bombay::actor]
impl Greeter {
    fn greet(&self, name: &str) -> usize {
        name.len()
    }
}

fn main() {}
