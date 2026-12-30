//! Key-indexed retained completion namespaces (`ObservationSpace` and `Subject`).

use core::hash::{BuildHasherDefault, Hash, Hasher};
use std::collections::HashMap;

use super::{Arc, Observation, RwLock, Slot, read_lock, write_lock};

/// Fixed 64-bit multiply-xor-rotate hasher for retained observation keys.
/// It is deterministic and fast for small keys but not collision-hardened, so
/// it is restricted to the internal table whose keys come from the embedding
/// application rather than an adversary. The optimized contention matrix
/// rejects a general-purpose replacement that regresses high-thread throughput.
#[derive(Default)]
pub(super) struct RetainedKeyHasher {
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

pub(super) struct SlotEntry<O> {
    pub(super) generation: u64,
    pub(super) slot: Arc<Slot<O>>,
}

pub(super) struct InlineSlot<K, O> {
    pub(super) key: K,
    pub(super) entry: SlotEntry<O>,
}

/// Upper bound on recycled slots retained per space.
pub(super) const SLOT_POOL_CAP: usize = 128;

/// Number of inline key entries before promoting to a hash map.
pub(super) const INLINE_CAP: usize = 4;

/// Key-table storage: an inline vector of slots for the common transient case
/// (few live generations at once), promoting to a hash map at [`INLINE_CAP`]
/// entries so retention-scale workloads stay O(1). The inline path avoids
/// hashing and probing entirely.
pub(super) enum SmallMap<K, O> {
    Inline(Vec<InlineSlot<K, O>>),
    Hash(HashMap<K, SlotEntry<O>, BuildRetainedKeyHasher>),
}

impl<K, O> Default for SmallMap<K, O> {
    fn default() -> Self {
        Self::Inline(Vec::new())
    }
}

impl<K: Eq + Hash, O> SmallMap<K, O> {
    pub(super) fn get(&self, key: &K) -> Option<&SlotEntry<O>> {
        match self {
            Self::Inline(entries) => entries
                .iter()
                .find(|slot| &slot.key == key)
                .map(|slot| &slot.entry),
            Self::Hash(map) => map.get(key),
        }
    }

    /// Whether `key` has no entry.
    pub(super) fn is_vacant(&self, key: &K) -> bool {
        match self {
            Self::Inline(entries) => !entries.iter().any(|slot| &slot.key == key),
            Self::Hash(map) => !map.contains_key(key),
        }
    }

    /// Insert at `key`; the caller guarantees the key is vacant.
    pub(super) fn insert_vacant(&mut self, key: K, entry: SlotEntry<O>) {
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
    pub(super) fn remove_if(&mut self, key: &K, generation: u64) -> bool {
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
pub(super) struct RetainedSubjects<K, O> {
    // The last generation issued. It only grows, so an entry's generation
    // names one registration for the lifetime of the space.
    pub(super) last_generation: u64,
    pub(super) map: SmallMap<K, O>,
    // Recycled slots without live observers, with bounded pool retention.
    // A retiring subject's Arc can remain until its fields finish dropping;
    // it no longer has publication or observation authority.
    pub(super) pool: Vec<Arc<Slot<O>>>,
}

pub(super) struct Inner<K, O> {
    pub(super) entries: RwLock<RetainedSubjects<K, O>>,
}

/// Shared completion namespace.
///
/// # Security Note
///
/// Subject keys are indexed with the deterministic, non-cryptographic `RetainedKeyHasher`
/// rather than a randomized DoS-resistant hasher; pass only trusted runtime-owned identifiers,
/// never raw adversary-controlled wire inputs.
pub struct ObservationSpace<K, O> {
    pub(super) inner: Arc<Inner<K, O>>,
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
        Self::issued_through(0)
    }

    fn issued_through(last_generation: u64) -> Self {
        Self {
            inner: Arc::new(Inner {
                entries: RwLock::new(RetainedSubjects {
                    last_generation,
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

/// Why [`ObservationSpace::subject`] registered nothing.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SubjectError<K> {
    /// A subject is still retained at this key.
    #[error(transparent)]
    Exists(#[from] SubjectExists<K>),
    /// Every generation of this space has been issued. No key can register again.
    #[error("the observation space has issued every generation")]
    GenerationsExhausted,
}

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
    /// Returns [`SubjectError::Exists`] while the current generation remains
    /// retained, and [`SubjectError::GenerationsExhausted`] once the space has
    /// issued `u64::MAX` generations.
    ///
    /// # Panics
    /// Propagates a retained outcome's or waiter's destructor panic during reuse.
    pub fn subject(&self, key: K) -> Result<Subject<K, O>, SubjectError<K>> {
        let mut entries = write_lock(&self.inner.entries);
        if !entries.map.is_vacant(&key) {
            return Err(SubjectExists(key).into());
        }
        let slot = if let Some(slot) = entries.pool.pop() {
            drop(entries);
            slot.reset();
            entries = write_lock(&self.inner.entries);
            // A contender can register the key while user destructors run.
            if !entries.map.is_vacant(&key) {
                drop(entries);
                return Err(SubjectExists(key).into());
            }
            slot
        } else {
            Arc::new(Slot::new())
        };
        let generation = entries
            .last_generation
            .checked_add(1)
            .ok_or(SubjectError::GenerationsExhausted)?;
        entries.last_generation = generation;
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
    pub(super) inner: Arc<Inner<K, O>>,
    pub(super) key: K,
    pub(super) generation: u64,
    pub(super) slot: Arc<Slot<O>>,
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

#[cfg(all(test, not(loom)))]
mod tests {
    use super::{ObservationSpace, SubjectError};

    #[test]
    fn exhausted_generations_are_refused_and_never_reissued() {
        let space = ObservationSpace::<u8, ()>::issued_through(u64::MAX - 1);
        let last = space
            .subject(1)
            .expect("the final generation is still issued");
        assert_eq!(last.generation, u64::MAX);

        for _attempt in 0..2 {
            let refused = space.subject(2).map(|subject| subject.generation);
            assert_eq!(refused, Err(SubjectError::GenerationsExhausted));
        }
        drop(last);
        let refused = space.subject(1).map(|subject| subject.generation);
        assert_eq!(refused, Err(SubjectError::GenerationsExhausted));
    }
}
