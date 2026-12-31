//! Holds a booting application's routes back until everything behind them runs.

use tokio::sync::watch;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BootPhase {
    Booting,
    Released,
}

/// Whether peers may reach what this node declares.
///
/// The application closes it while it starts its actors. Until it is released, a route that
/// would answer peers at once is refused.
#[derive(Debug)]
pub(crate) struct BootBarrier(watch::Sender<BootPhase>);

impl BootBarrier {
    pub(super) fn released() -> Self {
        Self(watch::Sender::new(BootPhase::Released))
    }

    pub(crate) fn close(&self) {
        self.0.send_replace(BootPhase::Booting);
    }

    pub(crate) fn release(&self) {
        self.0.send_replace(BootPhase::Released);
    }

    pub(crate) fn is_released(&self) -> bool {
        *self.0.borrow() == BootPhase::Released
    }
}
