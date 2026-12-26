#[derive(Default)]
struct Cache {
    value: u64,
}

type Hidden = bombay::ActorAnswer<Cache>;

#[bombay::actor(remote)]
impl Cache {
    fn load(&self, reply: bombay::ReplyHandle<u64>) -> Hidden {
        bombay::Answer::then(async { 1 }, |cache: &mut Self, value| cache.value = value)
            .and(reply.stage(1))
    }
}

fn main() {}
