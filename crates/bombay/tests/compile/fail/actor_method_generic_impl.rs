struct Counter<Step> {
    value: Step,
}

#[bombay::actor]
impl<Step: Copy + Send + 'static> Counter<Step> {
    fn value(&self) -> Step {
        self.value
    }
}

fn main() {}
