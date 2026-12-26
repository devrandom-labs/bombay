#[derive(Default)]
struct Cache {
    value: u64,
}

#[bombay::actor(remote)]
impl Cache {
    #[bombay(read_only)]
    fn load(&self) -> bombay::ActorAnswer<Self> {
        bombay::Answer::then(async { 1 }, |cache: &mut Self, value| cache.value = value)
    }
}

fn main() {}
