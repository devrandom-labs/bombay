//! Allocation profile for the representative hot dispatch path.

#![allow(
    clippy::unwrap_used,
    reason = "test fixtures assert successful setup and acquired results"
)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::Arc;
use std::sync::Mutex;

use bombay::entity::{
    ActivationId, DirectoryConfig, DispatchId, EffectInterpreter, EntityId, LocalDirectory,
    Refusal, RetirementMode,
};

/// Counts what the calling thread allocates while [`measure`] runs on it.
struct CountingAllocator;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Allocated {
    blocks: usize,
    bytes: usize,
}

thread_local! {
    static ALLOCATED: Cell<Option<Allocated>> = const { Cell::new(None) };
}

fn record(size: usize) {
    ALLOCATED.set(ALLOCATED.get().map(|allocated| Allocated {
        blocks: allocated.blocks + 1,
        bytes: allocated.bytes + size,
    }));
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) };
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        record(size);
        unsafe { System.realloc(pointer, layout, size) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

/// Every allocation `operation` makes on this thread. The global allocator is
/// this binary's own, so no other test target links a second one.
fn measure(operation: impl FnOnce()) -> Allocated {
    ALLOCATED.set(Some(Allocated::default()));
    operation();
    ALLOCATED.take().unwrap()
}

type Directory = LocalDirectory<usize, usize, usize, usize>;

#[derive(Default)]
struct Bootstrap(Mutex<Option<ActivationId>>);

impl EffectInterpreter<usize, usize, usize, usize> for Bootstrap {
    fn start_activation(&self, _: EntityId<usize>, activation_id: ActivationId) {
        *self.0.lock().unwrap() = Some(activation_id);
    }

    fn deliver(&self, _: EntityId<usize>, _: ActivationId, _: DispatchId, _: usize, _: usize) {}
    fn reject(&self, _: DispatchId, _: usize, _: Refusal) {}
    fn enqueue_fence(&self, _: EntityId<usize>, _: ActivationId, _: usize) {}
    fn retire(&self, _: EntityId<usize>, _: ActivationId, _: usize, _: RetirementMode) {}
}

struct Resolving {
    directory: Arc<Directory>,
}

impl EffectInterpreter<usize, usize, usize, usize> for Resolving {
    fn start_activation(&self, _: EntityId<usize>, _: ActivationId) {
        panic!("active entity started another activation");
    }

    fn deliver(
        &self,
        entity_id: EntityId<usize>,
        activation_id: ActivationId,
        _: DispatchId,
        _: usize,
        _: usize,
    ) {
        let output = self
            .directory
            .delivery_resolved(&entity_id, activation_id, None);
        self.directory.interpret(output, self);
    }

    fn reject(&self, _: DispatchId, _: usize, reason: Refusal) {
        panic!("active delivery rejected: {reason:?}");
    }

    fn enqueue_fence(&self, _: EntityId<usize>, _: ActivationId, _: usize) {}
    fn retire(&self, _: EntityId<usize>, _: ActivationId, _: usize, _: RetirementMode) {}
}

#[test]
fn active_dispatch_stays_under_allocation_ceiling() {
    const ITERATIONS: usize = 10_000;

    let directory = Arc::new(Directory::new(DirectoryConfig::default()));
    let entity_id = EntityId::new(1);
    let bootstrap = Bootstrap::default();
    directory.interpret(
        directory.dispatch(entity_id, 0).unwrap().decision,
        &bootstrap,
    );
    let activation_id = bootstrap.0.lock().unwrap().unwrap();
    directory.interpret(
        directory.activation_succeeded(&entity_id, activation_id, 1, 1),
        &bootstrap,
    );
    directory.interpret(
        directory.delivery_resolved(&entity_id, activation_id, None),
        &bootstrap,
    );
    let interpreter = Resolving {
        directory: Arc::clone(&directory),
    };

    // Exclude platform-dependent lazy initialization from the steady-state
    // measurement with an equal-sized exercise of the exact same active path.
    for command in 0..ITERATIONS {
        let output = directory.dispatch(entity_id, command).unwrap().decision;
        directory.interpret(output, &interpreter);
    }

    // Only this thread's allocations count: libtest's main thread runs beside
    // the test and allocates on its own schedule.
    let allocations = measure(|| {
        for command in 0..ITERATIONS {
            let output = directory.dispatch(entity_id, command).unwrap().decision;
            directory.interpret(output, &interpreter);
        }
    });

    // Measured 2026-08-11: the representative active dispatch path is
    // allocation-free; any introduced allocation fails this test.
    assert_eq!(
        allocations,
        Allocated::default(),
        "allocations over {ITERATIONS} dispatches"
    );
}

#[test]
fn the_counting_allocator_sees_each_block_and_its_size() {
    let mut held = Vec::new();
    let allocated = measure(|| held = Vec::<u64>::with_capacity(4));

    assert_eq!(held.capacity(), 4);
    assert_eq!(
        allocated,
        Allocated {
            blocks: 1,
            bytes: 32
        }
    );
}
