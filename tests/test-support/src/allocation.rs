//! Counts what a program allocates between two points.

use core::alloc::{GlobalAlloc, Layout};
use core::sync::atomic::{AtomicUsize, Ordering};
use std::alloc::System;

/// A `#[global_allocator]` that measures the heap over one window.
///
/// The counters cover every thread of the process, so a test binary that
/// asserts on them runs one test.
pub struct BoundedAllocTracker<Inner = System> {
    inner: Inner,
    live_bytes: AtomicUsize,
    peak_bytes: AtomicUsize,
    allocations: AtomicUsize,
}

impl<Inner> BoundedAllocTracker<Inner> {
    /// Count what `inner` allocates.
    pub const fn new(inner: Inner) -> Self {
        Self {
            inner,
            live_bytes: AtomicUsize::new(0),
            peak_bytes: AtomicUsize::new(0),
            allocations: AtomicUsize::new(0),
        }
    }

    /// Start a window and return the bytes live at its start.
    pub fn reset_window(&self) -> usize {
        let base_live = self.live_bytes.load(Ordering::SeqCst);
        self.peak_bytes.store(base_live, Ordering::SeqCst);
        self.allocations.store(0, Ordering::SeqCst);
        base_live
    }

    /// Allocations and reallocations since the window started.
    pub fn allocations(&self) -> usize {
        self.allocations.load(Ordering::SeqCst)
    }

    /// Assert that the window never held more than `input_len * factor + slack`
    /// bytes above `base_live`.
    ///
    /// # Panics
    /// Panics when an input of `input_len` bytes made the program allocate more,
    /// or when that ceiling does not fit in `usize`.
    pub fn assert_linear_budget(
        &self,
        base_live: usize,
        input_len: usize,
        factor: usize,
        slack: usize,
    ) {
        let peak = self.peak_bytes.load(Ordering::SeqCst);
        // The peak starts at `base_live` and only grows within its window.
        let held = peak
            .checked_sub(base_live)
            .expect("`base_live` belongs to this window");
        let ceiling = input_len
            .checked_mul(factor)
            .and_then(|bytes| bytes.checked_add(slack))
            .expect("the heap ceiling fits in usize");
        assert!(
            held <= ceiling,
            "an input of {input_len} bytes held {held} heap bytes, over its ceiling of {ceiling}"
        );
    }

    /// Assert that everything allocated in the window was freed.
    ///
    /// # Panics
    /// Panics when more bytes are live than at the start of the window.
    pub fn assert_zero_retained(&self, base_live: usize) {
        let live = self.live_bytes.load(Ordering::SeqCst);
        assert!(
            live <= base_live,
            "the window retained heap: {live} bytes are live, {base_live} were at its start"
        );
    }

    fn acquired(&self, bytes: usize) {
        self.allocations.fetch_add(1, Ordering::SeqCst);
        // Wrapping needs more live bytes than the address space holds.
        let live = self
            .live_bytes
            .fetch_add(bytes, Ordering::SeqCst)
            .wrapping_add(bytes);
        self.peak_bytes.fetch_max(live, Ordering::SeqCst);
    }

    fn released(&self, bytes: usize) {
        self.live_bytes.fetch_sub(bytes, Ordering::SeqCst);
    }
}

// SAFETY: every method passes its arguments to `Inner`, itself a `GlobalAlloc`,
// and returns what `Inner` returned. The counters are atomics that allocate
// nothing, never unwind and never touch the returned memory.
unsafe impl<Inner: GlobalAlloc> GlobalAlloc for BoundedAllocTracker<Inner> {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller guarantees a layout of non-zero size.
        let block = unsafe { self.inner.alloc(layout) };
        if !block.is_null() {
            self.acquired(layout.size());
        }
        block
    }

    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        // SAFETY: the caller guarantees that this allocator returned `block` for
        // `layout`, and `Inner` returned every block of this allocator.
        unsafe { self.inner.dealloc(block, layout) };
        self.released(layout.size());
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller guarantees a layout of non-zero size.
        let block = unsafe { self.inner.alloc_zeroed(layout) };
        if !block.is_null() {
            self.acquired(layout.size());
        }
        block
    }

    unsafe fn realloc(&self, block: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: the caller guarantees that this allocator returned `block` for
        // `layout` and that `new_size` is valid; `Inner` returned that block.
        let moved = unsafe { self.inner.realloc(block, layout, new_size) };
        if !moved.is_null() {
            // `Inner` may hold both blocks while it copies, so the peak counts
            // both. A refused reallocation leaves the old block alive.
            self.acquired(new_size);
            self.released(layout.size());
        }
        moved
    }
}

#[cfg(test)]
mod tests {
    use core::alloc::{GlobalAlloc, Layout};
    use std::alloc::System;

    use super::BoundedAllocTracker;

    /// Hold one block of `bytes` from `tracker`, grown to `grown`, while
    /// `inspect` runs.
    fn holding(
        tracker: &BoundedAllocTracker<System>,
        bytes: usize,
        grown: usize,
        inspect: impl FnOnce(),
    ) {
        let layout = Layout::array::<u8>(bytes).expect("a valid layout");
        let regrown = Layout::array::<u8>(grown).expect("a valid layout");
        // SAFETY: every caller passes sizes above zero.
        let block = unsafe { tracker.alloc(layout) };
        assert!(!block.is_null(), "the system allocator has room");
        // SAFETY: `block` came from `tracker` with `layout`, and `grown` is not
        // zero and valid for the alignment of `layout`.
        let block = unsafe { tracker.realloc(block, layout, grown) };
        assert!(!block.is_null(), "the system allocator has room");
        inspect();
        // SAFETY: `block` came from `tracker` with the size and alignment of
        // `regrown`, and is not used again.
        unsafe { tracker.dealloc(block, regrown) };
    }

    #[test]
    fn a_window_counts_its_peak_its_allocations_and_what_it_retains() {
        let tracker = BoundedAllocTracker::new(System);
        holding(&tracker, 8, 16, || {
            let base = tracker.reset_window();
            assert_eq!(base, 16);
            assert_eq!(tracker.allocations(), 0);
            holding(&tracker, 32, 64, || {
                assert_eq!(tracker.reset_window(), 16 + 64);
            });
            holding(&tracker, 32, 64, || {});
            assert_eq!(tracker.allocations(), 2);
            tracker.assert_linear_budget(80, 8, 4, 0);
            tracker.assert_zero_retained(base);
        });
        assert_eq!(tracker.reset_window(), 0);
    }

    #[test]
    #[should_panic(expected = "an input of 4 bytes held 96 heap bytes, over its ceiling of 95")]
    fn a_peak_over_the_linear_budget_is_refused() {
        let tracker = BoundedAllocTracker::new(System);
        let base = tracker.reset_window();
        holding(&tracker, 32, 64, || {});
        tracker.assert_linear_budget(base, 4, 23, 3);
    }

    #[test]
    fn a_peak_at_the_linear_budget_is_accepted_after_the_block_is_freed() {
        let tracker = BoundedAllocTracker::new(System);
        let base = tracker.reset_window();
        holding(&tracker, 32, 64, || {});
        tracker.assert_linear_budget(base, 4, 23, 4);
    }

    #[test]
    #[should_panic(expected = "the window retained heap: 64 bytes are live, 0 were at its start")]
    fn a_block_that_outlives_its_window_is_refused() {
        let tracker = BoundedAllocTracker::new(System);
        let base = tracker.reset_window();
        holding(&tracker, 32, 64, || tracker.assert_zero_retained(base));
    }
}
