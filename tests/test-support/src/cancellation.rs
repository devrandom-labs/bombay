//! Drops one future at each of its await points.

use core::future::Future;
use core::pin::pin;
use core::task::{Context, Poll, Waker};

/// Cancel a fresh `make_fut()` after one pending poll, after two, and so on,
/// until one completes, and return its output.
///
/// The future is polled without a waker, so `on_yield_progress(step)` must make
/// the progress that pending poll number `step` waits for. After each run,
/// cancelled or complete, `check_clean_after_drop(pending_polls)` asserts that
/// the dropped future kept no permit, lease or reply.
///
/// # Panics
/// Panics when no run completes within `max_polls` polls.
pub fn assert_cancellation_safe<MakeFuture, Run>(
    max_polls: usize,
    mut make_fut: MakeFuture,
    mut on_yield_progress: impl FnMut(usize),
    mut check_clean_after_drop: impl FnMut(usize),
) -> Run::Output
where
    MakeFuture: FnMut() -> Run,
    Run: Future,
{
    for cancel_at in 0..max_polls {
        let completed = run_until(cancel_at, make_fut(), &mut on_yield_progress);
        check_clean_after_drop(cancel_at);
        if let Some(output) = completed {
            return output;
        }
    }
    panic!("the future did not complete within {max_polls} polls");
}

/// Poll `future` up to `last_step` and drop it, complete or not.
fn run_until<Run: Future>(
    last_step: usize,
    future: Run,
    on_yield_progress: &mut impl FnMut(usize),
) -> Option<Run::Output> {
    let mut future = pin!(future);
    let mut context = Context::from_waker(Waker::noop());
    (0..=last_step).find_map(|step| match future.as_mut().poll(&mut context) {
        Poll::Ready(output) => Some(output),
        Poll::Pending => {
            on_yield_progress(step);
            None
        }
    })
}

#[cfg(test)]
mod tests {
    use core::cell::Cell;
    use core::future::{pending, poll_fn};
    use core::task::Poll;

    use super::assert_cancellation_safe;

    /// Gives its permit back when dropped.
    struct Permit<'pool>(&'pool Cell<usize>);

    impl<'pool> Permit<'pool> {
        fn take(free: &'pool Cell<usize>) -> Self {
            free.set(free.get() - 1);
            Self(free)
        }
    }

    impl Drop for Permit<'_> {
        fn drop(&mut self) {
            self.0.set(self.0.get() + 1);
        }
    }

    /// Pending until `progress` reaches `step`.
    async fn reached(progress: &Cell<usize>, step: usize) {
        poll_fn(|_| {
            if progress.get() >= step {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }

    #[test]
    fn a_future_is_dropped_at_every_await_point_until_it_completes() {
        let free = Cell::new(1);
        let progress = Cell::new(0);
        let mut dropped = Vec::new();
        let output = assert_cancellation_safe(
            8,
            || {
                progress.set(0);
                async {
                    let _permit = Permit::take(&free);
                    reached(&progress, 1).await;
                    reached(&progress, 2).await;
                    progress.get()
                }
            },
            |step| progress.set(step + 1),
            |cancelled_at| {
                assert_eq!(free.get(), 1, "a run kept its permit");
                dropped.push(cancelled_at);
            },
        );
        assert_eq!(output, 2);
        assert_eq!(dropped, [0, 1, 2]);
    }

    #[test]
    #[should_panic(expected = "a run kept its permit")]
    fn a_permit_that_a_cancelled_run_keeps_is_found() {
        let free = Cell::new(1);
        let progress = Cell::new(0);
        assert_cancellation_safe(
            4,
            || async {
                free.set(free.get() - 1);
                reached(&progress, 1).await;
                free.set(free.get() + 1);
            },
            |step| progress.set(step + 1),
            |_| assert_eq!(free.get(), 1, "a run kept its permit"),
        );
    }

    #[test]
    #[should_panic(expected = "the future did not complete within 3 polls")]
    fn a_future_that_never_completes_is_refused() {
        assert_cancellation_safe(3, pending::<()>, |_| {}, |_| {});
    }
}
