//! Generation-safe completion publication and observation.

use core::hash::{BuildHasherDefault, Hash, Hasher};
use core::num::{NonZeroU64, NonZeroUsize};
#[cfg(loom)]
use loom::sync::atomic::AtomicUsize;
use std::collections::HashMap;
use std::future::{Future, IntoFuture};
use std::mem::{self, MaybeUninit};
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
#[cfg(loom)]
use std::sync::PoisonError;
#[cfg(not(loom))]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll, Waker};
use std::time::Duration;
#[cfg(not(loom))]
use std::time::Instant;

/// Fixed 64-bit multiply-xor-rotate hasher for retained observation keys.
/// It is deterministic and fast for small keys but not collision-hardened, so
/// it is restricted to the internal table whose keys come from the embedding
/// application rather than an adversary. The optimized contention matrix
/// rejects a general-purpose replacement that regresses high-thread throughput.
#[derive(Default)]
struct RetainedKeyHasher {
    hash: u64,
}

const RETAINED_KEY_HASH_MULTIPLIER: u64 = 0x51_7c_c1_b7_27_22_0a_95;

impl RetainedKeyHasher {
    fn add(&mut self, word: u64) {
        self.hash = (self.hash.rotate_left(5) ^ word).wrapping_mul(RETAINED_KEY_HASH_MULTIPLIER);
    }
}

impl Hasher for RetainedKeyHasher {
    fn write(&mut self, bytes: &[u8]) {
        let (chunks, tail) = bytes.as_chunks::<8>();
        for chunk in chunks {
            self.add(u64::from_le_bytes(*chunk));
        }
        if !tail.is_empty() {
            let mut padded = [0_u8; 8];
            padded[..tail.len()].copy_from_slice(tail);
            self.add(u64::from_le_bytes(padded));
        }
    }

    fn write_u64(&mut self, value: u64) {
        self.add(value);
    }

    fn write_usize(&mut self, value: usize) {
        self.add(value as u64);
    }

    fn finish(&self) -> u64 {
        self.hash
    }
}

type BuildRetainedKeyHasher = BuildHasherDefault<RetainedKeyHasher>;

#[cfg(loom)]
use loom::cell::UnsafeCell;
#[cfg(loom)]
use loom::sync::Arc;
#[cfg(loom)]
use loom::sync::Mutex;
#[cfg(loom)]
use loom::sync::RwLock;
#[cfg(loom)]
use loom::thread::{Thread, ThreadId, current, park};
#[cfg(not(loom))]
use parking_lot::Mutex;
#[cfg(not(loom))]
use parking_lot::RwLock;
#[cfg(not(loom))]
use std::cell::UnsafeCell;
#[cfg(not(loom))]
use std::thread::{Thread, ThreadId, current, park, park_timeout};
#[cfg(not(loom))]
use triomphe::Arc;

/// Acquire a mutex, unwrapping poisoning. std's `Mutex` poisons (and, on
/// macOS, lazily heap-allocates its pthread mutex on first lock);
/// `parking_lot`'s is inline and does not poison. The loom build models the
/// same lock protocol with loom's scheduler.
#[cfg(loom)]
fn lock<T>(mutex: &loom::sync::Mutex<T>) -> loom::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(recover)
}

#[cfg(loom)]
fn read_lock<T>(lock: &loom::sync::RwLock<T>) -> loom::sync::RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(recover)
}

#[cfg(loom)]
fn write_lock<T>(lock: &loom::sync::RwLock<T>) -> loom::sync::RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(recover)
}

#[cfg(not(loom))]
fn lock<T>(mutex: &parking_lot::Mutex<T>) -> parking_lot::MutexGuard<'_, T> {
    mutex.lock()
}

/// Acquire the entries lock for reading (observe).
#[cfg(not(loom))]
fn read_lock<T>(lock: &parking_lot::RwLock<T>) -> parking_lot::RwLockReadGuard<'_, T> {
    lock.read()
}

/// Acquire the entries lock for writing (subject/retire).
#[cfg(not(loom))]
fn write_lock<T>(lock: &parking_lot::RwLock<T>) -> parking_lot::RwLockWriteGuard<'_, T> {
    lock.write()
}

#[cfg(loom)]
fn recover<T>(error: PoisonError<T>) -> T {
    error.into_inner()
}

/// Completion-state bits for [`Slot`].
const COMPLETED: usize = 1 << 0;
const HAS_WAITER: usize = 1 << 1;
/// Set while the published outcome awaits disposal or transfer. Rides the
/// state word (set by `complete`'s RMW, cleared before `reset`'s disposal or
/// an ownership-transferring take) so the outcome cell needs no separate tag:
/// the validity gate is `COMPLETED` for readers, `OUTCOME_VALID` for droppers.
const OUTCOME_VALID: usize = 1 << 2;

#[derive(Clone, Copy, PartialEq, Eq)]
struct RegistrationId(NonZeroU64);

/// A registered waiter: either a blocked thread (sync [`Observation::wait`])
/// or an async waker ([`Observation::register_waker`]).
enum Waiter {
    Thread(Thread),
    Waker {
        id: RegistrationId,
        waker: Waker,
        ownership: WakerOwnership,
    },
}

enum WakerOwnership {
    Futures(NonZeroUsize),
    Persistent { future_owners: usize },
}

impl WakerOwnership {
    fn make_persistent(&mut self) {
        if let Self::Futures(future_owners) = self {
            *self = Self::Persistent {
                future_owners: future_owners.get(),
            };
        }
    }
}

/// Inline-first waiter storage.
///
/// The overwhelmingly common async shape has one task waiting for one
/// publication. Keeping that first waiter inside the slot means polling an
/// affine observation performs no allocation beyond the slot's existing
/// `Arc`; shared fan-out promotes to a `Vec` only when a second distinct
/// waiter is installed.
#[derive(Default)]
enum Waiters {
    #[default]
    Empty,
    One(Waiter),
    Many(Vec<Waiter>),
}

impl Waiters {
    fn push(&mut self, waiter: Waiter) {
        match mem::take(self) {
            Self::Empty => *self = Self::One(waiter),
            Self::One(first) => *self = Self::Many(vec![first, waiter]),
            Self::Many(mut waiters) => {
                waiters.push(waiter);
                *self = Self::Many(waiters);
            }
        }
    }

    fn retain(&mut self, mut keep: impl FnMut(&Waiter) -> bool) {
        match mem::take(self) {
            Self::Empty => {}
            Self::One(waiter) => {
                if keep(&waiter) {
                    *self = Self::One(waiter);
                }
            }
            Self::Many(mut waiters) => {
                waiters.retain(&mut keep);
                *self = match waiters.len() {
                    0 => Self::Empty,
                    1 => Self::One(waiters.pop().expect("one waiter remains")),
                    _ => Self::Many(waiters),
                };
            }
        }
    }

    fn remove_thread(&mut self, thread_id: ThreadId) {
        self.retain(|waiter| !matches!(waiter, Waiter::Thread(thread) if thread.id() == thread_id));
    }

    fn retain_mut(&mut self, mut keep: impl FnMut(&mut Waiter) -> bool) {
        match mem::take(self) {
            Self::Empty => {}
            Self::One(mut waiter) => {
                if keep(&mut waiter) {
                    *self = Self::One(waiter);
                }
            }
            Self::Many(mut waiters) => {
                waiters.retain_mut(&mut keep);
                *self = match waiters.len() {
                    0 => Self::Empty,
                    1 => Self::One(waiters.pop().expect("one waiter remains")),
                    _ => Self::Many(waiters),
                };
            }
        }
    }

    fn for_each(self, mut visit: impl FnMut(Waiter)) {
        match self {
            Self::Empty => {}
            Self::One(waiter) => visit(waiter),
            Self::Many(waiters) => waiters.into_iter().for_each(visit),
        }
    }
}

impl Deref for Waiters {
    type Target = [Waiter];

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Empty => &[],
            Self::One(waiter) => std::slice::from_ref(waiter),
            Self::Many(waiters) => waiters,
        }
    }
}

impl DerefMut for Waiters {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match self {
            Self::Empty => &mut [],
            Self::One(waiter) => std::slice::from_mut(waiter),
            Self::Many(waiters) => waiters,
        }
    }
}

#[derive(Default)]
struct Registry {
    last_id: u64,
    entries: Waiters,
}

impl Registry {
    fn next_id(&mut self) -> RegistrationId {
        let id = self
            .last_id
            .checked_add(1)
            .and_then(NonZeroU64::new)
            .expect("waker registration IDs exhausted");
        self.last_id = id.get();
        RegistrationId(id)
    }

    fn matching_waker(
        &mut self,
        shares_wake: impl Fn(&Waker) -> bool,
    ) -> Option<(RegistrationId, &mut WakerOwnership)> {
        self.entries.iter_mut().find_map(|waiter| match waiter {
            Waiter::Waker {
                id,
                waker,
                ownership,
            } if shares_wake(waker) => Some((*id, ownership)),
            Waiter::Thread(_) | Waiter::Waker { .. } => None,
        })
    }

    fn join(
        &mut self,
        current: Option<RegistrationId>,
        incoming: &Waker,
        cloned: Option<&Waker>,
    ) -> Option<RegistrationId> {
        let shares_wake = |waker: &Waker| {
            waker.will_wake(incoming) || cloned.is_some_and(|cloned| waker.will_wake(cloned))
        };
        if let Some(current) = current
            && self.entries.iter().any(|waiter| {
                matches!(waiter, Waiter::Waker { id, waker, .. } if *id == current && shares_wake(waker))
            })
        {
            return Some(current);
        }
        let (id, ownership) = self.matching_waker(shares_wake)?;
        match ownership {
            WakerOwnership::Futures(future_owners) => {
                *future_owners = future_owners
                    .checked_add(1)
                    .expect("waker registration count overflowed");
            }
            WakerOwnership::Persistent { future_owners } => {
                *future_owners = future_owners
                    .checked_add(1)
                    .expect("waker registration count overflowed");
            }
        }
        Some(id)
    }

    fn transfer(
        &mut self,
        current: &mut Option<RegistrationId>,
        id: RegistrationId,
    ) -> Option<Waker> {
        if *current == Some(id) {
            return None;
        }
        current
            .replace(id)
            .and_then(|previous| self.release(previous))
    }

    fn release(&mut self, target: RegistrationId) -> Option<Waker> {
        let mut retired = None;
        self.entries.retain_mut(|waiter| {
            let Waiter::Waker {
                id,
                waker,
                ownership,
            } = waiter
            else {
                return true;
            };
            if *id != target {
                return true;
            }
            match ownership {
                WakerOwnership::Futures(future_owners) => {
                    if let Some(remaining) = NonZeroUsize::new(future_owners.get() - 1) {
                        *future_owners = remaining;
                        true
                    } else {
                        // The caller drops the retired waker after unlocking.
                        retired = Some(mem::replace(waker, Waker::noop().clone()));
                        false
                    }
                }
                WakerOwnership::Persistent { future_owners } => {
                    *future_owners = future_owners
                        .checked_sub(1)
                        .expect("future waker ownership was not registered");
                    true
                }
            }
        });
        retired
    }
}

/// Per-subject completion cell: a lock-free outcome publication point plus a
/// mutex-protected waiter registry.
///
/// Summary of the safety invariants:
/// - The outcome cell is written exactly once, by `complete`, and the write
///   happens-before the `COMPLETED|OUTCOME_VALID` bits are set by the Release
///   `fetch_or`.
/// - The outcome cell is read only after observing COMPLETED via an
///   Acquire load of `state`. Reading the releasing RMW or a later RMW
///   in its release sequence synchronizes with the outcome publication.
/// - The outcome cell is dropped exactly once: by `reset` (a pooled slot has
///   no observers), by the slot's final drop, or transferred by a unique take
///   (which clears `OUTCOME_VALID`, so the slot's final drop skips it).
/// - `HAS_WAITER` and `COMPLETED` share one atomic modification order.
///   If publication comes first, the registration RMW preserves `COMPLETED`
///   and its later Acquire recheck sees it by atomic coherence. If the
///   waiter RMW comes first, publication sees `HAS_WAITER` and takes the
///   waiters mutex. If the waiter has the lock first, its registration
///   happens before the publisher drains it. If the publisher has the lock
///   first, releasing it makes publication happen before the waiter's
///   recheck. See Mara Bos, [Rust Atomics and Locks, ch. 3].
/// - Reclamation is entirely `Arc`-based; no raw pointer outlives the slot.
///
/// [Rust Atomics and Locks, ch. 3]: https://mara.nl/atomics/memory-ordering.html
struct Slot<O> {
    state: AtomicUsize,
    // O-sized (no Option tag): OUTCOME_VALID tracks unclaimed outcome
    // ownership, and COMPLETED gates shared reads.
    outcome: UnsafeCell<MaybeUninit<O>>,
    // One waiter is retained inline in the slot allocation. Fan-out promotes
    // to a Vec only for a second distinct waiter.
    waiters: Mutex<Registry>,
}

// SAFETY: the outcome cell is written exactly once, before the COMPLETED bit
// is published by the Release RMW, and read only after COMPLETED is observed
// (Acquire or stronger); while shared it is immutable. `O: Send + Sync`
// bounds the shared access to the stored value and its clones.
unsafe impl<O: Send + Sync> Sync for Slot<O> {}

impl<O> Slot<O> {
    /// Construct one fresh pending completion slot.
    fn new() -> Self {
        Self {
            state: AtomicUsize::new(0),
            outcome: UnsafeCell::new(MaybeUninit::uninit()),
            waiters: Mutex::new(Registry::default()),
        }
    }

    /// Clone the shared outcome while the cell read is tracked under Loom.
    ///
    /// # Safety
    /// The caller must have observed the COMPLETED bit (Acquire or stronger);
    /// the single write happens-before that bit is set (Release RMW), so the
    /// cell holds a valid outcome while the shared observation is live.
    /// The waiter lock must be released because `O::clone` can reenter Observe.
    unsafe fn clone_outcome(&self) -> O
    where
        O: Clone,
    {
        #[cfg(not(loom))]
        {
            // SAFETY: gated by the caller via the COMPLETED bit (invariant 2).
            unsafe { (*self.outcome.get()).assume_init_ref() }.clone()
        }
        #[cfg(loom)]
        {
            self.outcome.with(|ptr| {
                // SAFETY: same contract as the non-loom branch.
                unsafe { (*ptr).assume_init_ref() }.clone()
            })
        }
    }

    /// Write the outcome cell.
    ///
    /// # Safety
    /// Called exactly once, before the COMPLETED bit is set.
    #[cfg(not(loom))]
    unsafe fn set_outcome(&self, outcome: O) {
        // SAFETY: single writer (invariant 1); the write happens-before the
        // COMPLETED|OUTCOME_VALID Release RMW.
        unsafe { (*self.outcome.get()).write(outcome) };
    }

    /// Write the outcome cell (loom-checked access).
    ///
    /// # Safety
    /// Called exactly once, before the COMPLETED bit is set.
    #[cfg(loom)]
    unsafe fn set_outcome(&self, outcome: O) {
        self.outcome.with_mut(|ptr| {
            // SAFETY: single writer (invariant 1).
            unsafe { (*ptr).write(outcome) };
        });
    }

    /// Drop the exclusively owned outcome.
    ///
    /// # Safety
    /// No reader can observe the cell, and the caller owns its live outcome.
    /// A pooled caller must clear `OUTCOME_VALID` before invoking destruction
    /// so unwinding cannot retry it; final slot destruction owns the cell alone.
    #[cfg(not(loom))]
    unsafe fn drop_outcome(&self) {
        // SAFETY: the caller owns exclusive disposal authority.
        unsafe { (*self.outcome.get()).assume_init_drop() };
    }

    /// Drop the published outcome (loom-checked access).
    ///
    /// # Safety
    /// Same as the non-loom branch.
    #[cfg(loom)]
    unsafe fn drop_outcome(&self) {
        self.outcome.with_mut(|ptr| {
            // SAFETY: same as the non-loom branch.
            unsafe { (*ptr).assume_init_drop() };
        });
    }

    /// Move the published outcome out of this slot.
    ///
    /// Returns `None` while publication is pending. Once publication is
    /// visible, `OUTCOME_VALID` is cleared before the value is moved so the
    /// slot destructor cannot drop it again.
    ///
    /// # Safety
    /// The caller must own the only authority that can read or take the
    /// outcome. This is true after `Arc::try_unwrap`, and for an affine pair's
    /// sole observation. Calling this while a shared observation can read the
    /// outcome would invalidate its reference.
    unsafe fn try_take_outcome(&self) -> Option<O> {
        let state = self.state.load(Ordering::Acquire);
        if state & COMPLETED == 0 {
            return None;
        }
        let previous = self.state.fetch_and(!OUTCOME_VALID, Ordering::Relaxed);
        assert_ne!(
            previous & OUTCOME_VALID,
            0,
            "completed observation polled after yielding its outcome"
        );
        #[cfg(not(loom))]
        {
            // SAFETY: the caller guarantees unique outcome access, COMPLETED
            // was observed with Acquire, and this RMW claimed OUTCOME_VALID.
            Some(unsafe { self.outcome.get().read().assume_init() })
        }
        #[cfg(loom)]
        {
            Some(self.outcome.with(|ptr| {
                // SAFETY: same contract as the non-loom branch; loom checks
                // the cell access against modeled interleavings.
                unsafe { (*ptr).assume_init_read() }
            }))
        }
    }

    fn waiters(&self) -> &Mutex<Registry> {
        &self.waiters
    }

    /// Install or migrate one future's logical waker registration.
    fn update_future_waker(&self, current: &mut Option<RegistrationId>, waker: &Waker) {
        let previous = self.state.fetch_or(HAS_WAITER, Ordering::AcqRel);
        if previous & COMPLETED != 0 {
            return;
        }
        if previous & HAS_WAITER != 0 {
            let mut registry = lock(self.waiters());
            if self.state.load(Ordering::Acquire) & COMPLETED != 0 {
                return;
            }
            if let Some(id) = registry.join(*current, waker, None) {
                let retired = registry.transfer(current, id);
                drop(registry);
                drop(retired);
                return;
            }
        }

        // Clone before changing ownership: user code can run or panic here.
        let cloned = waker.clone();
        let mut registry = lock(self.waiters());
        if self.state.load(Ordering::Acquire) & COMPLETED != 0 {
            return;
        }
        // A waker's clones can match each other even when the original does not.
        let retired = if let Some(id) = registry.join(*current, waker, Some(&cloned)) {
            registry.transfer(current, id)
        } else {
            let id = registry.next_id();
            // Releasing the sole previous entry first keeps migration inline.
            let retired = registry.transfer(current, id);
            registry.entries.push(Waiter::Waker {
                id,
                waker: cloned,
                ownership: WakerOwnership::Futures(NonZeroUsize::MIN),
            });
            retired
        };
        drop(registry);
        drop(retired);
    }

    fn deregister_future_waker(&self, id: RegistrationId) {
        let retired = lock(self.waiters()).release(id);
        drop(retired);
    }

    /// Publish the terminal outcome and notify every registered waiter.
    ///
    /// The caller owns the slot's unique publication authority and therefore
    /// invokes this operation at most once.
    fn complete(&self, outcome: O) {
        assert_eq!(
            self.state.load(Ordering::Acquire) & COMPLETED,
            0,
            "slot completed twice"
        );
        // SAFETY: the caller owns the unique publication authority; the
        // Release RMW below publishes the write to readers that observe
        // COMPLETED.
        unsafe { self.set_outcome(outcome) };
        let previous = self
            .state
            .fetch_or(COMPLETED | OUTCOME_VALID, Ordering::Release);
        if previous & HAS_WAITER != 0 {
            let waiters = {
                let mut waiters = lock(self.waiters());
                mem::take(&mut waiters.entries)
            };
            let mut first_panic = None;
            waiters.for_each(|waiter| {
                match waiter {
                    Waiter::Thread(thread) => thread.unpark(),
                    Waiter::Waker { waker, .. } => {
                        // A user-provided Wake implementation may panic. Keep
                        // draining so one faulty waiter cannot strand the
                        // rest, then propagate the first panic after every
                        // notification has had its chance to run.
                        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            waker.wake();
                        }));
                        if first_panic.is_none()
                            && let Err(panic) = result
                        {
                            first_panic = Some(panic);
                        }
                    }
                }
            });
            if let Some(panic) = first_panic {
                std::panic::resume_unwind(panic);
            }
        }
    }

    /// Return a pooled slot to the pristine pending state for reuse by a new
    /// generation.
    fn reset(&self) {
        let state = self.state.load(Ordering::Relaxed);
        if state & OUTCOME_VALID != 0 {
            self.state.store(state & !OUTCOME_VALID, Ordering::Relaxed);
            // SAFETY: `Subject::drop` proved uniqueness with `Arc::get_mut`.
            // Its Acquire synchronizes with prior Observation drops, ordering
            // their reads before reuse through the entries lock. Claim the
            // outcome before user Drop can unwind so final slot destruction
            // cannot repeat it. The final Release store publishes the reset.
            unsafe { self.drop_outcome() };
        }
        if state & HAS_WAITER != 0 {
            // A stale registration can survive (a waker whose caller dropped
            // its observation before completion). Drain it so no dead waiter
            // is retained in the pool or fired across generations. No waiter
            // can be in flight: a live waiter holds an observation Arc, and
            // pooled slots have none.
            let registry = mem::take(&mut *lock(self.waiters()));
            drop(registry);
        }
        self.state.store(0, Ordering::Release);
    }
}

impl<O> Drop for Slot<O> {
    fn drop(&mut self) {
        // SAFETY: the last Arc reference is being dropped (reclamation is
        // entirely Arc-based), so no other thread can access the slot.
        // OUTCOME_VALID marks an outcome still awaiting disposal or transfer:
        // set by complete, claimed before reset's drop or a unique take,
        // so final destruction disposes only an unclaimed outcome.
        if self.state.load(Ordering::Relaxed) & OUTCOME_VALID != 0 {
            // SAFETY: see above.
            unsafe { self.drop_outcome() };
        }
    }
}

struct SlotEntry<O> {
    generation: usize,
    slot: Arc<Slot<O>>,
}

struct InlineSlot<K, O> {
    key: K,
    entry: SlotEntry<O>,
}

/// Upper bound on recycled slots retained per space.
const SLOT_POOL_CAP: usize = 128;

/// Number of inline key entries before promoting to a hash map.
const INLINE_CAP: usize = 4;

/// Key-table storage: an inline vector of slots for the common transient case
/// (few live generations at once), promoting to a hash map at [`INLINE_CAP`]
/// entries so retention-scale workloads stay O(1). The inline path avoids
/// hashing and probing entirely.
enum SmallMap<K, O> {
    Inline(Vec<InlineSlot<K, O>>),
    Hash(HashMap<K, SlotEntry<O>, BuildRetainedKeyHasher>),
}

impl<K, O> Default for SmallMap<K, O> {
    fn default() -> Self {
        Self::Inline(Vec::new())
    }
}

impl<K: Eq + Hash, O> SmallMap<K, O> {
    fn get(&self, key: &K) -> Option<&SlotEntry<O>> {
        match self {
            Self::Inline(entries) => entries
                .iter()
                .find(|slot| &slot.key == key)
                .map(|slot| &slot.entry),
            Self::Hash(map) => map.get(key),
        }
    }

    /// Whether `key` has no entry.
    fn is_vacant(&self, key: &K) -> bool {
        match self {
            Self::Inline(entries) => !entries.iter().any(|slot| &slot.key == key),
            Self::Hash(map) => !map.contains_key(key),
        }
    }

    /// Insert at `key`; the caller guarantees the key is vacant.
    fn insert_vacant(&mut self, key: K, entry: SlotEntry<O>) {
        match self {
            Self::Inline(entries) => {
                if entries.len() >= INLINE_CAP {
                    // At most INLINE_CAP entries are promoted, so the hash
                    // table never needs more than INLINE_CAP * 2 capacity.
                    let mut map = HashMap::with_capacity_and_hasher(
                        INLINE_CAP * 2,
                        BuildRetainedKeyHasher::default(),
                    );
                    map.extend(
                        entries
                            .drain(..)
                            .map(|InlineSlot { key, entry }| (key, entry)),
                    );
                    map.insert(key, entry);
                    *self = Self::Hash(map);
                } else {
                    entries.push(InlineSlot { key, entry });
                }
            }
            Self::Hash(map) => {
                map.insert(key, entry);
            }
        }
    }

    /// Remove the entry at `key` iff it is exactly `generation`.
    fn remove_if(&mut self, key: &K, generation: usize) -> bool {
        match self {
            Self::Inline(entries) => {
                if let Some(index) = entries.iter().position(|slot| &slot.key == key)
                    && entries[index].entry.generation == generation
                {
                    entries.swap_remove(index);
                    return true;
                }
                false
            }
            Self::Hash(map) => {
                if map
                    .get(key)
                    .is_some_and(|entry| entry.generation == generation)
                {
                    map.remove(key);
                    true
                } else {
                    false
                }
            }
        }
    }
}

/// The key table plus the recycled-slot pool, guarded by one mutex so the
/// pool needs no lock of its own (a single `&mut` through the guard).
struct RetainedSubjects<K, O> {
    map: SmallMap<K, O>,
    // Recycled slots without live observers, with bounded pool retention.
    // A retiring subject's Arc can remain until its fields finish dropping;
    // it no longer has publication or observation authority.
    pool: Vec<Arc<Slot<O>>>,
}

struct Inner<K, O> {
    // Monotonic generation source. `fetch_add` is a read-modify-write, so
    // every call observes a distinct value regardless of ordering; the value
    // is only compared under the `entries` mutex, whose acquire/release
    // orders the entry's publication. Relaxed is therefore sufficient.
    next_generation: AtomicUsize,
    entries: RwLock<RetainedSubjects<K, O>>,
}

/// Shared completion namespace.
///
/// # Security Note
///
/// Subject keys are indexed with the deterministic, non-cryptographic `RetainedKeyHasher`
/// rather than a randomized DoS-resistant hasher; pass only trusted runtime-owned identifiers,
/// never raw adversary-controlled wire inputs.
pub struct ObservationSpace<K, O> {
    inner: Arc<Inner<K, O>>,
}

impl<K, O> Clone for ObservationSpace<K, O> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<K, O> Default for ObservationSpace<K, O> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K, O> ObservationSpace<K, O> {
    /// Construct an empty observation namespace.
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Inner {
                next_generation: AtomicUsize::new(1),
                entries: RwLock::new(RetainedSubjects {
                    map: SmallMap::default(),
                    pool: Vec::new(),
                }),
            }),
        }
    }
}

/// A live subject already exists at this key.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("a subject already exists for key {0:?}")]
pub struct SubjectExists<K>(pub K);

/// No retained subject exists at this key.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("no subject retained for key {0:?}")]
pub struct UnknownSubject<K>(pub K);

impl<K, O> ObservationSpace<K, O>
where
    K: Eq + Hash + Clone,
{
    /// Register one new subject generation.
    ///
    /// # Errors
    /// Returns [`SubjectExists`] while the current generation remains retained.
    ///
    /// # Panics
    /// Panics if the process exhausts all generations.
    /// Propagates a retained outcome's or waiter's destructor panic during reuse.
    pub fn subject(&self, key: K) -> Result<Subject<K, O>, SubjectExists<K>> {
        let mut entries = write_lock(&self.inner.entries);
        if !entries.map.is_vacant(&key) {
            return Err(SubjectExists(key));
        }
        let slot = if let Some(slot) = entries.pool.pop() {
            drop(entries);
            slot.reset();
            entries = write_lock(&self.inner.entries);
            // A contender can register the key while user destructors run.
            if !entries.map.is_vacant(&key) {
                drop(entries);
                return Err(SubjectExists(key));
            }
            slot
        } else {
            Arc::new(Slot::new())
        };
        let generation = self.inner.next_generation.fetch_add(1, Ordering::Relaxed);
        assert_ne!(generation, usize::MAX, "observation generation exhausted");
        entries.map.insert_vacant(
            key.clone(),
            SlotEntry {
                generation,
                slot: slot.clone(),
            },
        );
        Ok(Subject {
            inner: self.inner.clone(),
            key,
            generation,
            slot,
        })
    }

    /// Observe the current generation, including an already completed one.
    ///
    /// # Errors
    /// Returns [`UnknownSubject`] when no generation is currently retained.
    pub fn observe(&self, key: &K) -> Result<Observation<O>, UnknownSubject<K>> {
        let entries = read_lock(&self.inner.entries);
        let slot = entries
            .map
            .get(key)
            .map(|entry| entry.slot.clone())
            .ok_or_else(|| UnknownSubject(key.clone()))?;
        Ok(Observation { slot })
    }
}

/// Publisher and retention owner for one exact generation.
pub struct Subject<K, O>
where
    K: Eq + Hash,
{
    inner: Arc<Inner<K, O>>,
    key: K,
    generation: usize,
    slot: Arc<Slot<O>>,
}

impl<K, O> Subject<K, O>
where
    K: Eq + Hash,
{
    /// Publish the terminal outcome exactly once.
    ///
    /// # Panics
    /// Panics when the same subject publishes completion more than once.
    pub fn complete(&mut self, outcome: O) {
        self.slot.complete(outcome);
    }
}

/// The unique publication authority for one unkeyed observation pair.
///
/// A publisher is created by [`pair`], is deliberately not cloneable, and is
/// consumed by [`Publisher::complete`]. Dropping it before completion does not
/// synthesize an outcome; captured observations remain pending until dropped.
///
/// The isolated Observe compile fixtures prove that publication authority
/// cannot be cloned or used after consuming completion.
#[must_use = "dropping an incomplete publisher leaves its observations pending"]
pub struct Publisher<O> {
    slot: Arc<Slot<O>>,
}

// SAFETY: a publisher is unique, exposes only a consuming `complete`, and
// never reads the outcome. Moving publication authority and `O` to another
// thread therefore requires `O: Send`, but not `O: Sync`; cloneable
// observations retain their stricter auto-trait bounds through `Slot<O>`.
unsafe impl<O: Send> Send for Publisher<O> {}

impl<O> Publisher<O> {
    /// Publish the terminal outcome exactly once.
    ///
    /// This consumes the pair's only publication authority. Every observation
    /// captured from the pair can retrieve the retained outcome.
    pub fn complete(self, outcome: O) {
        self.slot.complete(outcome);
    }
}

/// Construct one unkeyed, one-publication observation pair.
///
/// The publisher is the pair's unique completion authority. The observation
/// is cloneable and every clone remains attached to this exact pair.
pub fn pair<O>() -> (Publisher<O>, Observation<O>) {
    let slot = Arc::new(Slot::new());
    (Publisher { slot: slot.clone() }, Observation { slot })
}

/// Construct an unkeyed pair whose sole observation moves out the outcome.
///
/// The publisher is the pair's unique completion authority and remains
/// consuming. The affine observation is deliberately not cloneable and can
/// be awaited without requiring `O: Clone`; awaiting it yields the one
/// published `O` by value.
///
/// Dropping the publisher before completion does not synthesize an outcome.
/// The observation remains pending until it is cancelled, matching [`pair`]'s
/// incomplete-publication semantics.
///
/// The isolated Observe integration test executes a move-only outcome through
/// this future, and its compile fixture rejects an attempted clone.
pub fn affine_pair<O>() -> (Publisher<O>, AffineObservation<O>) {
    let slot = Arc::new(Slot::new());
    (
        Publisher { slot: slot.clone() },
        AffineObservation {
            registration: FutureRegistration::new(slot),
        },
    )
}

impl<K, O> Drop for Subject<K, O>
where
    K: Eq + Hash,
{
    fn drop(&mut self) {
        let mut entries = write_lock(&self.inner.entries);
        if entries.map.remove_if(&self.key, self.generation) {
            // Removing the entry prevents new observers from attaching.
            // `Arc::get_mut` proves no observers remain and acquires their
            // Release drops, ordering their outcome reads before reuse.
            if entries.pool.len() < SLOT_POOL_CAP && Arc::get_mut(&mut self.slot).is_some() {
                entries.pool.push(self.slot.clone());
            }
        }
    }
}

/// A cancellable observation of one captured subject generation.
pub struct Observation<O> {
    slot: Arc<Slot<O>>,
}

impl<O> Clone for Observation<O> {
    fn clone(&self) -> Self {
        Self {
            slot: self.slot.clone(),
        }
    }
}

impl<O: Clone> Observation<O> {
    /// Return the outcome without blocking when already complete.
    ///
    /// # Panics
    /// Panics only if the completed-bit protocol is violated (a programmer
    /// bug); a slot that reports completion always holds an outcome.
    #[must_use]
    pub fn try_get(&self) -> Option<O> {
        if self.slot.state.load(Ordering::Acquire) & COMPLETED != 0 {
            // SAFETY: COMPLETED observed with Acquire (invariant 2).
            Some(unsafe { self.slot.clone_outcome() })
        } else {
            None
        }
    }

    /// Block the current thread until completion.
    ///
    /// The waiter registers under the waiters mutex, re-checks completion,
    /// and only then parks. A completion that raced the registration either
    /// publishes before the post-push recheck (seen without parking) or sees
    /// the `HAS_WAITER` bit and drains the registration, so the park consumes
    /// the unpark token and returns immediately. Nothing that could itself
    /// park runs between registration and [`park`], so the token cannot be
    /// consumed elsewhere.
    ///
    /// # Panics
    /// Panics only if the completed-bit protocol is violated (a programmer
    /// bug); a slot that reports completion always holds an outcome.
    #[must_use]
    pub fn wait(&self) -> O {
        loop {
            if let Some(outcome) = self.register_thread_or_get() {
                return outcome;
            }
            park();
        }
    }

    fn register_thread_or_get(&self) -> Option<O> {
        if let Some(outcome) = self.try_get() {
            return Some(outcome);
        }
        self.slot.state.fetch_or(HAS_WAITER, Ordering::AcqRel);
        let mut registry = lock(self.slot.waiters());
        let waiters = &mut registry.entries;
        let thread = current();
        let thread_id = thread.id();
        if !matches!(waiters.last(), Some(Waiter::Thread(last)) if last.id() == thread_id) {
            waiters.push(Waiter::Thread(thread));
        }
        if self.slot.state.load(Ordering::Acquire) & COMPLETED == 0 {
            return None;
        }
        waiters.remove_thread(thread_id);
        // Cloning may re-enter the waiter registry.
        drop(registry);
        // SAFETY: COMPLETED observed with Acquire (invariant 2).
        Some(unsafe { self.slot.clone_outcome() })
    }

    /// Block the current thread until completion or `timeout` elapses.
    ///
    /// Returns `None` when the timeout elapses before the outcome is
    /// published. A completion that races the deadline is still observed:
    /// the loop re-checks after every wake and during deadline deregistration.
    /// A timed-out waiter is deregistered before returning, so a later
    /// completion cannot wake it.
    ///
    /// # Panics
    /// Panics if the completed-bit protocol is violated (a programmer bug; a
    /// slot that reports completion always holds an outcome), or if `timeout`
    /// overflows the [`Instant`] deadline.
    #[must_use]
    pub fn wait_timeout(&self, timeout: Duration) -> Option<O> {
        #[cfg(not(loom))]
        {
            let deadline = Instant::now()
                .checked_add(timeout)
                .expect("wait timeout overflows Instant");
            self.wait_until(|| deadline.checked_duration_since(Instant::now()))
        }
        #[cfg(loom)]
        self.wait_until(|| Some(timeout))
    }

    fn wait_until(&self, mut time_left: impl FnMut() -> Option<Duration>) -> Option<O> {
        loop {
            if let Some(outcome) = self.register_thread_or_get() {
                return Some(outcome);
            }
            let Some(remaining) = time_left().filter(|remaining| !remaining.is_zero()) else {
                let mut registry = lock(self.slot.waiters());
                registry.entries.remove_thread(current().id());
                drop(registry);
                return self.try_get();
            };
            #[cfg(not(loom))]
            park_timeout(remaining);
            #[cfg(loom)]
            {
                let _ = remaining;
                park();
            }
        }
    }
}

impl<O> Observation<O> {
    /// Consume this observation and return the outcome by value, if the
    /// outcome is published and this handle is the last reference to the
    /// slot (no other observation, waiter, or the subject still holds it).
    ///
    /// Unlike [`Observation::try_get`], this supports outcomes that are not
    /// `Clone`: the value moves out of the slot. It returns `None` while the
    /// slot is still shared or the outcome is not yet published.
    #[must_use]
    pub fn into_outcome(self) -> Option<O> {
        let slot = Arc::try_unwrap(self.slot).ok()?;
        // Exclusive ownership via the move; no access can race it.
        // SAFETY: `Arc::try_unwrap` proved this handle owns the slot and its
        // outcome exclusively.
        unsafe { slot.try_take_outcome() }
    }

    /// Register a waker to be woken when the outcome is published, for async
    /// adapters. Returns [`Poll::Pending`] when the outcome is pending and
    /// this call establishes the wake obligation, or [`Poll::Ready`] when the
    /// outcome is already published and the caller can read it directly.
    ///
    /// The waker may be woken spuriously and more than once; callers must
    /// re-read the outcome (via [`Observation::try_get`] or
    /// [`Observation::into_outcome`]) after a wake.
    pub fn register_waker(&self, waker: &Waker) -> Poll<()> {
        let slot = &self.slot;
        if slot.state.load(Ordering::Acquire) & COMPLETED != 0 {
            return Poll::Ready(());
        }
        let previous = slot.state.fetch_or(HAS_WAITER, Ordering::AcqRel);
        if previous & COMPLETED != 0 {
            return Poll::Ready(());
        }
        if previous & HAS_WAITER != 0 {
            let mut registry = lock(slot.waiters());
            if slot.state.load(Ordering::Acquire) & COMPLETED != 0 {
                return Poll::Ready(());
            }
            if let Some((_, ownership)) =
                registry.matching_waker(|existing| existing.will_wake(waker))
            {
                ownership.make_persistent();
                return Poll::Pending;
            }
        }

        // A caller's clone can re-enter the registry.
        let cloned = waker.clone();
        let mut registry = lock(slot.waiters());
        if slot.state.load(Ordering::Acquire) & COMPLETED != 0 {
            return Poll::Ready(());
        }
        if let Some((_, ownership)) = registry
            .matching_waker(|existing| existing.will_wake(waker) || existing.will_wake(&cloned))
        {
            ownership.make_persistent();
        } else {
            let id = registry.next_id();
            registry.entries.push(Waiter::Waker {
                id,
                waker: cloned,
                ownership: WakerOwnership::Persistent { future_owners: 0 },
            });
        }
        Poll::Pending
    }
}

/// One future's current registration in a completion slot.
///
/// Both observation flavors use this lifecycle: repeated polls are
/// idempotent, migration replaces the previous waker under the waiter lock,
/// and drop removes the one current logical owner.
struct FutureRegistration<O> {
    slot: Arc<Slot<O>>,
    id: Option<RegistrationId>,
}

impl<O> FutureRegistration<O> {
    fn new(slot: Arc<Slot<O>>) -> Self {
        Self { slot, id: None }
    }

    fn update(&mut self, cx: &Context<'_>) {
        self.slot.update_future_waker(&mut self.id, cx.waker());
    }
}

impl<O> Drop for FutureRegistration<O> {
    fn drop(&mut self) {
        if let Some(id) = self.id {
            self.slot.deregister_future_waker(id);
        }
    }
}

/// A future that resolves to a clone of a shared outcome.
///
/// Created via [`Observation`]'s [`IntoFuture`] impl. A task has exactly one
/// current waker registration: polling after migration replaces the old
/// registration, and cancellation removes the replacement.
pub struct ObservationFuture<O> {
    registration: FutureRegistration<O>,
}

// The outcome remains in the heap-stable `Slot`. The handle holds an `Arc`
// and an optional registration ID, so polling never creates a self-reference.
impl<O> Unpin for ObservationFuture<O> {}

impl<O: Clone> Future for ObservationFuture<O> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<O> {
        let this = self.get_mut();
        if this.registration.slot.state.load(Ordering::Acquire) & COMPLETED != 0 {
            // SAFETY: COMPLETED observed with Acquire.
            let outcome = unsafe { this.registration.slot.clone_outcome() };
            return Poll::Ready(outcome);
        }
        this.registration.update(cx);
        if this.registration.slot.state.load(Ordering::Acquire) & COMPLETED != 0 {
            // SAFETY: COMPLETED observed with Acquire.
            let outcome = unsafe { this.registration.slot.clone_outcome() };
            return Poll::Ready(outcome);
        }
        Poll::Pending
    }
}

impl<O: Clone> IntoFuture for Observation<O> {
    type Output = O;
    type IntoFuture = ObservationFuture<O>;

    fn into_future(self) -> Self::IntoFuture {
        ObservationFuture {
            registration: FutureRegistration::new(self.slot),
        }
    }
}

/// A unique, cancellable future that moves out one published outcome.
///
/// Created by [`affine_pair`]. This type is deliberately not cloneable.
/// Awaiting it requires no `O: Clone` bound and transfers the exact value
/// stored in the observation slot. Its first and only waker is stored inline
/// in that slot; task migration replaces the old registration rather than
/// accumulating stale wakers.
///
/// The isolated Observe compile fixture rejects cloning this unique future.
#[must_use = "dropping an affine observation cancels its wait"]
pub struct AffineObservation<O> {
    registration: FutureRegistration<O>,
}

// As with `ObservationFuture`, the possibly `!Unpin` outcome never leaves its
// heap-stable slot while this handle is pending. Moving the unique handle does
// not move the outcome or invalidate its waker registration.
impl<O> Unpin for AffineObservation<O> {}

// SAFETY: an affine observation is the only handle allowed to read or move
// its outcome. Moving it between threads transfers that unique authority, so
// `O: Send` is sufficient even though cloneable observations require `Sync`.
unsafe impl<O: Send> Send for AffineObservation<O> {}

impl<O> Future for AffineObservation<O> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<O> {
        let this = self.get_mut();
        // SAFETY: `AffineObservation` is the pair's sole outcome-reading
        // authority and cannot be cloned.
        if let Some(outcome) = unsafe { this.registration.slot.try_take_outcome() } {
            return Poll::Ready(outcome);
        }
        this.registration.update(cx);
        // SAFETY: same unique affine authority. The second check closes the
        // publication-versus-registration race.
        if let Some(outcome) = unsafe { this.registration.slot.try_take_outcome() } {
            return Poll::Ready(outcome);
        }
        Poll::Pending
    }
}

#[cfg(test)]
#[path = "../../../../tests/observe-tests/src/external_tests/mod.rs"]
#[allow(
    clippy::cast_possible_truncation,
    clippy::doc_markdown,
    clippy::duration_suboptimal_units,
    clippy::items_after_statements,
    clippy::manual_assert,
    clippy::manual_let_else,
    clippy::match_wild_err_arm,
    clippy::option_option,
    clippy::similar_names,
    clippy::too_many_lines,
    clippy::used_underscore_binding,
    reason = "preserve the exact imported adversarial Observe corpus while its source repository catches up with the pinned Clippy"
)]
mod external_tests;
#[cfg(all(test, loom))]
#[path = "../../../../tests/observe-tests/src/loom_tests.rs"]
mod loom_tests;
#[cfg(all(test, not(loom)))]
#[path = "../../../../tests/observe-tests/src/test_support/mod.rs"]
mod test_support;
#[cfg(all(test, not(loom)))]
#[path = "../../../../tests/observe-tests/src/tests.rs"]
mod tests;
