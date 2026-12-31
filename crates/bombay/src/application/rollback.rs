//! Retirements that outlive a dropped owner, joined before their runtime ends.

use core::cell::RefCell;
use core::convert::Infallible;
use core::future::Future;
use core::mem;
use core::pin::pin;

use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tokio::time::{Instant, timeout_at};

use crate::local::execution::retire_detached;

thread_local! {
    /// The rollbacks of the host runtime this thread polls for.
    static CURRENT: RefCell<Rollbacks> = const { RefCell::new(Rollbacks::UNJOINED) };
}

/// Marks the retirements a host runtime waits for. Nothing is ever sent.
type Unfinished = mpsc::Sender<Infallible>;

/// Where an application hands over the retirement it cannot wait for.
#[derive(Clone, Default)]
pub(super) struct Rollbacks(Option<mpsc::WeakSender<Infallible>>);

impl Rollbacks {
    /// On a runtime Bombay did not build, nobody joins the retirement: that runtime cancels
    /// it when it ends first.
    const UNJOINED: Self = Self(None);

    /// Where the host runtime of this thread joins retirements.
    pub(super) fn of_this_thread() -> Self {
        CURRENT.with_borrow(Self::clone)
    }

    /// Let applications opened on this thread hand their retirements over here.
    pub(super) fn enter_thread(&self) {
        CURRENT.set(self.clone());
    }

    /// [`Self::enter_thread`], until the returned guard is dropped.
    pub(super) fn enter(&self) -> EnteredRollbacks {
        EnteredRollbacks {
            outer: CURRENT.replace(self.clone()),
        }
    }

    /// Run `retirement` on `runtime`, whose end waits for it until `ends_by`.
    pub(super) fn retire(
        &self,
        runtime: &Handle,
        ends_by: Instant,
        retirement: impl Future<Output = ()> + Send + 'static,
    ) {
        // A runtime past its last join cancels the retirement, as any other does.
        let unfinished: Option<Unfinished> = self.0.as_ref().and_then(mpsc::WeakSender::upgrade);
        drop(retire_detached(runtime, async move {
            let mut retirement = pin!(retirement);
            let on_time = timeout_at(ends_by, retirement.as_mut()).await;
            drop(unfinished);
            if on_time.is_err() {
                retirement.await;
            }
        }));
    }
}

/// Puts back what the thread used before.
#[must_use = "dropping the guard leaves the runtime's rollbacks"]
pub(super) struct EnteredRollbacks {
    outer: Rollbacks,
}

impl Drop for EnteredRollbacks {
    fn drop(&mut self) {
        CURRENT.set(mem::take(&mut self.outer));
    }
}

/// Every retirement handed over to one host runtime.
pub(super) struct PendingRollbacks {
    accepting: Unfinished,
    finished: mpsc::Receiver<Infallible>,
}

impl PendingRollbacks {
    pub(super) fn new() -> (Rollbacks, Self) {
        let (accepting, finished) = mpsc::channel(1);
        (
            Rollbacks(Some(accepting.downgrade())),
            Self {
                accepting,
                finished,
            },
        )
    }

    /// Wait until each retirement has finished or its time is up.
    pub(super) async fn join(self) {
        let Self {
            accepting,
            mut finished,
        } = self;
        drop(accepting);
        match finished.recv().await {
            None => {}
            Some(never) => match never {},
        }
    }
}
