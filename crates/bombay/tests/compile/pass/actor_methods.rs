use bombay::prelude::*;

#[derive(Clone, Default)]
struct Counter {
    value: u64,
}

#[bombay::actor]
impl Counter {
    const fn starting_at(value: u64) -> Self {
        Self { value }
    }

    /// Add `by` and answer the new value.
    fn increment(&mut self, by: u64) -> u64 {
        self.value += by;
        self.value
    }

    const fn value(&self) -> u64 {
        self.value
    }

    fn reset(&mut self) {
        self.value = 0;
    }
}

/// Arguments may reuse any name the generated code uses internally.
#[derive(Clone, Default)]
struct Mailroom {
    last: u64,
}

#[bombay::actor]
impl Mailroom {
    fn post(&mut self, reply: u64, bombay_reply: u64, __bombay_reply: u64) -> u64 {
        self.last = reply + bombay_reply + __bombay_reply;
        self.last
    }

    fn copy(&self, original: Self) -> Self {
        Self {
            last: original.last + self.last,
        }
    }

    fn pair(&self) -> Option<Vec<Self>> {
        Some(vec![self.clone()])
    }

    #[cfg(any())]
    fn excluded(&self, missing: MissingType) -> MissingType {
        missing
    }
}

async fn mail(mailroom: ActorRef<Mailroom>) -> Result<u64, LocalCallError> {
    let copied = mailroom.copy(Mailroom { last: 1 }).await?;
    let paired = mailroom.pair().await?;
    Ok(mailroom.post(1, 2, 3).await? + copied.last + paired.map_or(0, |pair| pair.len() as u64))
}

async fn calls(counter: ActorRef<Counter>) -> Result<u64, LocalCallError> {
    counter.reset().await?;
    counter.increment(2).await?;
    counter.value().await
}

async fn register(counter: Counter) -> Result<(), StartupError> {
    let mut single = App::begin().open().await?;
    let _single: ActorRef<Counter> = single.actor(counter.clone()).await?;
    let _mailroom: ActorRef<Mailroom> = single.actor(Mailroom::default()).await?;
    let mut pooled = App::begin().open().await?;
    let _pooled: ActorRef<Counter> = pooled.actor(counter.clone().workers(2)).await?;
    let mut supervised = App::begin().open().await?;
    let _supervised: ActorRef<Counter> = supervised.actor(counter.supervise()).await?;
    Ok(())
}

fn main() {
    let mut counter = Counter::starting_at(40);
    assert_eq!(counter.increment(2), 42);
    assert_eq!(counter.value(), 42);
    let _ = register;
    let _ = calls;
    let _ = mail;
}
