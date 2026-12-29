use bombay::prelude::*;

#[derive(Default)]
struct Counter {
    value: u64,
}

#[bombay::actor(remote)]
impl Counter {
    fn value(&self) -> u64 {
        self.value
    }
}

async fn expose() -> Result<(), StartupError> {
    let mut app = App::begin().open().await?;
    let _counter = app.actor(Counter::default().expose()).await?;
    Ok(())
}

fn main() {
    drop(expose);
}
