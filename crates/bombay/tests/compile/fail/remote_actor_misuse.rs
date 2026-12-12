#[derive(Default)]
struct Timed;

#[bombay::actor(remote)]
impl Timed {
    fn with_timeout(&self) {}
}

#[derive(Default)]
struct Bad;

#[bombay::actor(remote = "bad/name")]
impl Bad {
    fn value(&self) {}
}

#[derive(Default)]
struct Mixed;

#[bombay::actor(remote)]
impl Mixed {
    pub fn value(&self) {}

    fn helper(&self) {}
}

#[derive(Default)]
struct Traversal;

#[bombay::actor(remote = "..")]
impl Traversal {
    fn value(&self) {}
}

fn main() {}
