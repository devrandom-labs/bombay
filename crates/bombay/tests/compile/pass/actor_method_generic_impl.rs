use bombay::prelude::*;

#[derive(Clone)]
struct Counter<Step, const SCALE: u64 = 1> {
    value: Step,
}

#[bombay::actor]
impl<Step, const SCALE: u64> Counter<Step, SCALE>
where
    Step: Copy + Into<u64> + Send + Sync + 'static,
{
    fn value(&self) -> u64 {
        self.value.into() * SCALE
    }

    fn replace(&mut self, value: Step) -> Step {
        core::mem::replace(&mut self.value, value)
    }

    async fn scaled(&self, factor: u64) -> u64 {
        self.value.into() * SCALE * factor
    }
}

async fn calls(counter: ActorRef<Counter<u8, 2>>) -> Result<u64, LocalCallError> {
    let previous: u8 = counter.replace(3).await?;
    Ok(u64::from(previous) + counter.value().await? + counter.scaled(5).await?)
}

fn main() {
    let _unused = calls;
}
