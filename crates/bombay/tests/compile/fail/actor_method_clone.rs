struct Sheep;

#[bombay::actor]
impl Sheep {
    fn clone(&self) -> u64 {
        1
    }
}

fn main() {}
