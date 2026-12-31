use bombay::prelude::{ActorRef, App, StartupError, SupervisorGroup};

#[derive(Clone, Default)]
struct Counter {
    value: u64,
}

#[bombay::actor]
impl Counter {
    const fn value(&self) -> u64 {
        self.value
    }
}

#[derive(Default)]
struct Unregistered;

#[bombay::actor]
impl Unregistered {
    const fn value(&self) -> u64 {
        0
    }
}

async fn lookups() -> Result<(), StartupError> {
    let mut app = App::begin().open().await?;
    let group = app
        .supervisor(SupervisorGroup::one_for_one().actor(Counter::default()))
        .await?;
    let _counter: ActorRef<Counter> = group.actor::<Counter, _>();
    let _missing = group.actor::<Unregistered, _>();
    Ok(())
}

fn main() {}
