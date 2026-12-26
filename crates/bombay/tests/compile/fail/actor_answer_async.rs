#[derive(Clone)]
struct Cache {
    value: u64,
}

#[bombay::actor]
impl Cache {
    async fn load(&self) -> bombay::ActorAnswer<Self> {
        bombay::Answer::then(async { 1 }, |cache: &mut Self, value| cache.value = value)
    }
}

fn main() {}
