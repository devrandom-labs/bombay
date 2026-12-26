struct Borrowing<'a> {
    name: &'a str,
}

#[bombay::actor]
impl<'a> Borrowing<'a> {
    fn name(&self) -> usize {
        self.name.len()
    }
}

fn main() {}
