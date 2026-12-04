#![deny(warnings)]
#![deny(clippy::unnecessary_wraps, clippy::unused_self)]

use bombay::behavior::{Actions, BehaviorActed, Never};

struct Quiet;

#[bombay::actor(message = Never)]
impl Quiet {
    fn init(&mut self) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

#[test]
fn unannotated_trivial_init_compiles_under_denied_lints() {
    let _ = Quiet;
}
