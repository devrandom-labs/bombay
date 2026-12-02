//! Shared probes: outcome types that count their drops and wakers that
//! record every wake, so tests can assert exact destruction and
//! notification counts.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{RawWaker, RawWakerVTable, Waker};

/// An outcome whose destruction is observable. `Clone` clones share the
/// same drop counter; every clone's drop increments it exactly once.
#[derive(Debug)]
pub struct DropProbe {
    counter: Arc<AtomicUsize>,
    /// Distinct payload so tests can tell values apart.
    pub tag: u64,
}

impl DropProbe {
    #[must_use]
    pub fn new(tag: u64) -> (Self, Arc<AtomicUsize>) {
        let counter = Arc::new(AtomicUsize::new(0));
        (
            Self {
                counter: Arc::clone(&counter),
                tag,
            },
            counter,
        )
    }

    /// Like [`Self::new`] but shares an existing counter across many probes, so a
    /// whole campaign's values can be checked for exactly-once destruction
    /// against one total.
    pub fn with_counter(tag: u64, counter: &Arc<AtomicUsize>) -> Self {
        Self {
            counter: Arc::clone(counter),
            tag,
        }
    }
}

impl Clone for DropProbe {
    fn clone(&self) -> Self {
        Self {
            counter: Arc::clone(&self.counter),
            tag: self.tag,
        }
    }
}

impl Drop for DropProbe {
    fn drop(&mut self) {
        self.counter.fetch_add(1, Ordering::SeqCst);
    }
}

/// A waker that counts every `wake`/`wake_by_ref`, for asserting exact
/// notification counts across cancellation and completion.
///
/// Hand-rolled `RawWaker` with a single static vtable: the std
/// `Wake`-derived vtable is a const-promoted temporary whose address
/// differs between code sites under Miri, which makes `will_wake`
/// spuriously false there (the production suite documents the same
/// workaround). One static vtable keeps `will_wake` reliable under Miri
/// and identical in behavior to the std derive everywhere else.
#[derive(Debug, Default)]
pub struct CountWake {
    wakes: AtomicUsize,
}

static COUNT_WAKE_VTABLE: RawWakerVTable = RawWakerVTable::new(
    count_wake_clone,
    count_wake_wake,
    count_wake_wake_by_ref,
    count_wake_drop,
);

unsafe fn count_wake_clone(data: *const ()) -> RawWaker {
    // SAFETY: `data` is a live `Arc<CountWake>` pointer owned by the waker
    // being cloned; forgetting the reconstructed Arc after cloning leaves
    // exactly one new reference for the returned RawWaker.
    let probe = unsafe { Arc::<CountWake>::from_raw(data.cast::<CountWake>()) };
    let cloned = Arc::clone(&probe);
    std::mem::forget(probe);
    RawWaker::new(Arc::into_raw(cloned).cast::<()>(), &COUNT_WAKE_VTABLE)
}

unsafe fn count_wake_wake(data: *const ()) {
    // SAFETY: `data` is an owned `Arc<CountWake>` pointer; reconstruct and
    // drop it after use.
    let probe = unsafe { Arc::<CountWake>::from_raw(data.cast::<CountWake>()) };
    probe.wakes.fetch_add(1, Ordering::SeqCst);
}

unsafe fn count_wake_wake_by_ref(data: *const ()) {
    // SAFETY: `data` is a borrowed `Arc<CountWake>` pointer; the
    // reconstructed Arc is forgotten after use, so the refcount is unchanged.
    let probe = unsafe { Arc::<CountWake>::from_raw(data.cast::<CountWake>()) };
    probe.wakes.fetch_add(1, Ordering::SeqCst);
    std::mem::forget(probe);
}

unsafe fn count_wake_drop(data: *const ()) {
    // SAFETY: `data` is an owned `Arc<CountWake>` pointer being released.
    drop(unsafe { Arc::<CountWake>::from_raw(data.cast::<CountWake>()) });
}

impl CountWake {
    #[must_use]
    pub fn waker() -> (Waker, Arc<Self>) {
        let probe = Arc::new(Self::default());
        let raw = RawWaker::new(
            Arc::into_raw(Arc::clone(&probe)).cast::<()>(),
            &COUNT_WAKE_VTABLE,
        );
        // SAFETY: the vtable functions implement the Arc refcount protocol
        // exactly (clone increments, wake consumes, wake_by_ref borrows,
        // drop releases) and the data pointer is a live `Arc<CountWake>`.
        let waker = unsafe { Waker::from_raw(raw) };
        (waker, probe)
    }

    pub fn count(&self) -> usize {
        self.wakes.load(Ordering::SeqCst)
    }

    /// Every handle has a distinct pointer, including successive clones.
    #[must_use]
    pub fn distinct_clones() -> (Waker, Arc<Self>) {
        Self::wrapped_waker(&DISTINCT_CLONE_VTABLE)
    }

    /// Clones compare equal to each other and have a distinct original.
    #[must_use]
    pub fn shared_clones() -> (Waker, Arc<Self>) {
        Self::wrapped_waker(&SHARED_CLONE_VTABLE)
    }

    fn wrapped_waker(vtable: &'static RawWakerVTable) -> (Waker, Arc<Self>) {
        let probe = Arc::new(Self::default());
        let raw = RawWaker::new(
            Box::into_raw(Box::new(WakeClone(Arc::clone(&probe)))).cast(),
            vtable,
        );
        // SAFETY: both vtables below accept an owned WakeClone and keep its
        // thread-safe counter alive in every clone.
        let waker = unsafe { Waker::from_raw(raw) };
        (waker, probe)
    }
}

struct WakeClone(Arc<CountWake>);

static DISTINCT_CLONE_VTABLE: RawWakerVTable = RawWakerVTable::new(
    distinct_clone,
    wrapped_wake,
    wrapped_wake_by_ref,
    wrapped_drop,
);

static SHARED_CLONE_VTABLE: RawWakerVTable = RawWakerVTable::new(
    shared_clone,
    wrapped_wake,
    wrapped_wake_by_ref,
    wrapped_drop,
);

unsafe fn distinct_clone(pointer: *const ()) -> RawWaker {
    // SAFETY: the original waker keeps this WakeClone alive.
    let original = unsafe { &*pointer.cast::<WakeClone>() };
    let clone = Box::new(WakeClone(Arc::clone(&original.0)));
    RawWaker::new(Box::into_raw(clone).cast(), &DISTINCT_CLONE_VTABLE)
}

unsafe fn shared_clone(pointer: *const ()) -> RawWaker {
    // SAFETY: the original waker keeps this WakeClone alive.
    let original = unsafe { &*pointer.cast::<WakeClone>() };
    RawWaker::new(
        Arc::into_raw(Arc::clone(&original.0)).cast(),
        &COUNT_WAKE_VTABLE,
    )
}

unsafe fn wrapped_wake(pointer: *const ()) {
    // SAFETY: wake consumes this waker's owned WakeClone.
    let clone = unsafe { Box::from_raw(pointer.cast_mut().cast::<WakeClone>()) };
    clone.0.wakes.fetch_add(1, Ordering::SeqCst);
}

unsafe fn wrapped_wake_by_ref(pointer: *const ()) {
    // SAFETY: the borrowed waker keeps this WakeClone alive.
    let clone = unsafe { &*pointer.cast::<WakeClone>() };
    clone.0.wakes.fetch_add(1, Ordering::SeqCst);
}

unsafe fn wrapped_drop(pointer: *const ()) {
    // SAFETY: drop consumes this waker's owned WakeClone.
    drop(unsafe { Box::from_raw(pointer.cast_mut().cast::<WakeClone>()) });
}

/// A waker that unparks a captured thread on `wake`. Lets a test park a
/// thread on a raw `register_waker` registration and observe exactly when
/// the completion drain fired it: a lost wake then shows up as a hung
/// park, which a watchdog can fail the test on.
///
/// Same hand-rolled single-static-vtable pattern as [`CountWake`], so
/// `will_wake` stays reliable under Miri.
#[derive(Debug)]
pub struct ThreadWake {
    thread: std::thread::Thread,
}

static THREAD_WAKE_VTABLE: RawWakerVTable = RawWakerVTable::new(
    thread_wake_clone,
    thread_wake_wake,
    thread_wake_wake_by_ref,
    thread_wake_drop,
);

unsafe fn thread_wake_clone(data: *const ()) -> RawWaker {
    // SAFETY: `data` is a live `Arc<ThreadWake>` pointer owned by the
    // waker being cloned; forgetting the reconstructed Arc after cloning
    // leaves exactly one new reference for the returned RawWaker.
    let probe = unsafe { Arc::<ThreadWake>::from_raw(data.cast::<ThreadWake>()) };
    let cloned = Arc::clone(&probe);
    std::mem::forget(probe);
    RawWaker::new(Arc::into_raw(cloned).cast::<()>(), &THREAD_WAKE_VTABLE)
}

unsafe fn thread_wake_wake(data: *const ()) {
    // SAFETY: `data` is an owned `Arc<ThreadWake>` pointer; reconstruct
    // and drop it after use.
    let probe = unsafe { Arc::<ThreadWake>::from_raw(data.cast::<ThreadWake>()) };
    probe.thread.unpark();
}

unsafe fn thread_wake_wake_by_ref(data: *const ()) {
    // SAFETY: `data` is a borrowed `Arc<ThreadWake>` pointer; the
    // reconstructed Arc is forgotten after use, so the refcount is unchanged.
    let probe = unsafe { Arc::<ThreadWake>::from_raw(data.cast::<ThreadWake>()) };
    probe.thread.unpark();
    std::mem::forget(probe);
}

unsafe fn thread_wake_drop(data: *const ()) {
    // SAFETY: `data` is an owned `Arc<ThreadWake>` pointer being released.
    drop(unsafe { Arc::<ThreadWake>::from_raw(data.cast::<ThreadWake>()) });
}

impl ThreadWake {
    #[must_use]
    pub fn waker() -> (Waker, Arc<Self>) {
        let probe = Arc::new(Self {
            thread: std::thread::current(),
        });
        let raw = RawWaker::new(
            Arc::into_raw(Arc::clone(&probe)).cast::<()>(),
            &THREAD_WAKE_VTABLE,
        );
        // SAFETY: the vtable functions implement the Arc refcount protocol
        // exactly (clone increments, wake consumes, wake_by_ref borrows,
        // drop releases) and the data pointer is a live `Arc<ThreadWake>`.
        let waker = unsafe { Waker::from_raw(raw) };
        (waker, probe)
    }
}

/// Poll a future once with the given waker.
pub fn poll_once<F: Future>(
    future: std::pin::Pin<&mut F>,
    waker: &std::task::Waker,
) -> std::task::Poll<F::Output> {
    let mut cx = std::task::Context::from_waker(waker);
    future.poll(&mut cx)
}
