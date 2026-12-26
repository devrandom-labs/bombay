#[derive(Default)]
struct Cache {
    value: u64,
}

#[bombay::actor(remote)]
impl Cache {
    #[bombay(read_only)]
    fn load(&self, reply: bombay::ReplyHandle<u64>) -> Option<bombay::ActorAnswer<Self>> {
        Some(
            bombay::Answer::then(async { 1 }, |cache: &mut Self, value| cache.value = value)
                .and(reply.stage(1)),
        )
    }
}

fn main() {}
