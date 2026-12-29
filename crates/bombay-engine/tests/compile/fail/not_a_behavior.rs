use bombay_engine::Driver;

// For a concrete type the compiler quotes the only implementation of `Behavior` from the
// source of its crate, at a path that depends on where that crate comes from.
fn drive<NotABehavior>(value: NotABehavior) {
    let _ = Driver::new(value, ());
}

fn main() {
    drive(7_u8);
}
