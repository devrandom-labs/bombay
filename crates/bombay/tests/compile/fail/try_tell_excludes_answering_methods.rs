use bombay::prelude::*;

struct Counter {
    value: u64,
}

#[bombay::actor]
impl Counter {
    fn reset(&mut self) {
        self.value = 0;
    }

    const fn current_total(&self) -> u64 {
        self.value
    }

    fn reset_later(&mut self, reply: ReplyHandle<()>) -> Answer {
        reply.stage(())
    }
}

fn attempts(counter: &ActorRef<Counter>) {
    let _admitted: Result<(), LocalTrySendError<()>> = ActorRef::try_tell(counter).reset();
    let _answer = ActorRef::try_tell(counter).current_total();
    let _deferred = ActorRef::try_tell(counter).reset_later();
}

fn main() {}
