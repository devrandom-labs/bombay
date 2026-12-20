//! Key-binding admission, in-flight reply tracking, and idle-LRU eviction
//! state for [`KeyedPooled`](super::KeyedPooled).

use core::hash::Hash;
use core::mem;
use core::num::NonZeroUsize;
use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use core::time::Duration;
use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use behavior::User;
use behavior_actors::pool::JobId;
use behavior_actors::pool::router::{BindingGeneration, KeyedOutcome};
use parking_lot::Mutex as ParkingMutex;

use super::actor::LocalCallError;
use super::pool::PoolJob;
use crate::address::MailAddr;

/// Key-binding retention and eviction policy for [`KeyedPooled`](super::KeyedPooled) (`B4`).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum KeyRetentionPolicy {
    /// Retain all distinct keys permanently up to [`KeyedPooled::bindings`](super::KeyedPooled::bindings),
    /// rejecting additional distinct keys with `BindingCapacityExhausted`.
    #[default]
    RejectWhenFull,
    /// When the binding table reaches capacity, reclaim the least-recently-idle
    /// key that currently has **zero queued, active, or deferred in-flight calls**
    /// and has been idle for at least `min_idle_duration`.
    EvictIdleLru {
        /// Minimum idle age required before a quiescent key can be reclaimed.
        min_idle_duration: Duration,
    },
}

pub(super) type KeyedPoolOutcome<Key, Call> = KeyedOutcome<Key, usize, PoolJob<Call>, ()>;

/// Tracks live [`CallReply`](super::actor::CallReply) / [`ReplyHandle`](super::actor::ReplyHandle)
/// tokens associated with one bound key so deferred replies prevent premature LRU eviction.
pub(crate) struct KeyReplyTracker {
    in_flight: AtomicUsize,
    last_release_nanos: AtomicU64,
    epoch: Instant,
}

impl KeyReplyTracker {
    pub(super) fn new(epoch: Instant) -> Arc<Self> {
        Arc::new(Self {
            in_flight: AtomicUsize::new(0),
            last_release_nanos: AtomicU64::new(0),
            epoch,
        })
    }

    pub(super) fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::Acquire)
    }

    pub(super) fn last_release_nanos(&self) -> u64 {
        self.last_release_nanos.load(Ordering::Acquire)
    }
}

/// RAII lease held inside a [`KeyReplySlot`] until the call's reply token settles or drops.
pub(crate) struct KeyReplyGuard {
    tracker: Arc<KeyReplyTracker>,
}

impl KeyReplyGuard {
    fn acquire(tracker: &Arc<KeyReplyTracker>) -> Self {
        tracker.in_flight.fetch_add(1, Ordering::AcqRel);
        Self {
            tracker: Arc::clone(tracker),
        }
    }
}

impl Drop for KeyReplyGuard {
    fn drop(&mut self) {
        let elapsed = elapsed_nanos_since(self.tracker.epoch, Instant::now());
        self.tracker
            .last_release_nanos
            .fetch_max(elapsed, Ordering::AcqRel);
        self.tracker.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}

/// One-shot attachment slot carried by [`CallReply`](super::actor::CallReply)
/// when targeting a [`KeyedPooled`](super::KeyedPooled) shard.
pub(crate) struct KeyReplySlot {
    guard: OnceLock<KeyReplyGuard>,
}

impl KeyReplySlot {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            guard: OnceLock::new(),
        })
    }

    pub(super) fn bind(&self, tracker: &Arc<KeyReplyTracker>) {
        let _already_bound = self.guard.set(KeyReplyGuard::acquire(tracker));
    }
}

pub(super) fn elapsed_nanos_since(epoch: Instant, now: Instant) -> u64 {
    u64::try_from(now.saturating_duration_since(epoch).as_nanos()).unwrap_or(u64::MAX)
}

struct PendingKeyedJob<Key, Call> {
    key: Key,
    job: PoolJob<Call>,
}

struct KeyOccupancy {
    active_calls: usize,
    generation: Option<BindingGeneration>,
    turn_idle_nanos: u64,
    lru_order: u64,
    replies: Arc<KeyReplyTracker>,
}

impl KeyOccupancy {
    fn is_quiescent(&self) -> bool {
        self.active_calls == 0 && self.replies.in_flight() == 0
    }

    fn idle_since_nanos(&self) -> u64 {
        self.turn_idle_nanos.max(self.replies.last_release_nanos())
    }
}

pub(super) struct EvictionVictim<Key> {
    pub(super) key: Key,
    pub(super) generation: BindingGeneration,
}

pub(super) struct KeyedAdmissionState<Key, Call> {
    pending: HashMap<u64, PendingKeyedJob<Key, Call>>,
    accepted_jobs: HashMap<JobId, Key>,
    keys: HashMap<Key, KeyOccupancy>,
    lru_clock: u64,
    epoch: Instant,
    capacity: NonZeroUsize,
    retention: KeyRetentionPolicy,
}

impl<Key: Eq + Hash + Clone, Call> KeyedAdmissionState<Key, Call> {
    pub(super) fn new(capacity: NonZeroUsize, retention: KeyRetentionPolicy) -> Self {
        Self {
            pending: HashMap::new(),
            accepted_jobs: HashMap::new(),
            keys: HashMap::new(),
            lru_clock: 0,
            epoch: Instant::now(),
            capacity,
            retention,
        }
    }

    fn next_lru(&mut self) -> u64 {
        self.lru_clock = self.lru_clock.saturating_add(1);
        self.lru_clock
    }

    fn reserve_submission(
        &mut self,
        id: u64,
        key: &Key,
        job: PoolJob<Call>,
        reply_slot: Option<&KeyReplySlot>,
    ) -> Option<EvictionVictim<Key>> {
        let now = Instant::now();
        let now_nanos = elapsed_nanos_since(self.epoch, now);
        let mut victim = None;
        if let Some(occ) = self.keys.get_mut(key) {
            occ.active_calls = occ.active_calls.saturating_add(1);
            if let Some(slot) = reply_slot {
                slot.bind(&occ.replies);
            }
        } else {
            if let KeyRetentionPolicy::EvictIdleLru { min_idle_duration } = self.retention
                && self.keys.len() >= self.capacity.get()
            {
                let min_idle_nanos =
                    u64::try_from(min_idle_duration.as_nanos()).unwrap_or(u64::MAX);
                let candidate = self
                    .keys
                    .iter()
                    .filter_map(|(candidate_key, occ)| {
                        if occ.is_quiescent()
                            && let Some(generation) = &occ.generation
                            && now_nanos.saturating_sub(occ.idle_since_nanos()) >= min_idle_nanos
                        {
                            Some((occ.lru_order, candidate_key.clone(), generation.clone()))
                        } else {
                            None
                        }
                    })
                    .min_by_key(|entry| entry.0);
                if let Some((_order, victim_key, generation)) = candidate {
                    self.keys.remove(&victim_key);
                    victim = Some(EvictionVictim {
                        key: victim_key,
                        generation,
                    });
                }
            }
            if self.keys.len() < self.capacity.get() {
                let order = self.next_lru();
                let replies = KeyReplyTracker::new(self.epoch);
                if let Some(slot) = reply_slot {
                    slot.bind(&replies);
                }
                self.keys.insert(
                    key.clone(),
                    KeyOccupancy {
                        active_calls: 1,
                        generation: None,
                        turn_idle_nanos: now_nanos,
                        lru_order: order,
                        replies,
                    },
                );
            }
        }
        self.pending.insert(
            id,
            PendingKeyedJob {
                key: key.clone(),
                job,
            },
        );
        victim
    }

    fn rollback_unsubmitted(&mut self, id: u64) {
        if let Some(removed) = self.pending.remove(&id) {
            self.release_key(&removed.key);
            drop(removed.job);
        }
    }

    fn release_key(&mut self, key: &Key) {
        let order = self.next_lru();
        let now_nanos = elapsed_nanos_since(self.epoch, Instant::now());
        let mut remove_unconfirmed = false;
        if let Some(occ) = self.keys.get_mut(key) {
            occ.active_calls = occ.active_calls.saturating_sub(1);
            if occ.active_calls == 0 {
                if occ.generation.is_none() {
                    remove_unconfirmed = true;
                } else {
                    occ.turn_idle_nanos = now_nanos;
                    occ.lru_order = order;
                }
            }
        }
        if remove_unconfirmed {
            self.keys.remove(key);
        }
    }
}

pub(super) type PendingAdmissions<Key, Call> = Arc<ParkingMutex<KeyedAdmissionState<Key, Call>>>;

/// Removes an uncommitted submission from `pending_admission` if mailbox send
/// fails or the future is cancelled before admission completes.
pub(super) struct PendingSubmissionGuard<Key: Eq + Hash + Clone, Call> {
    pending: PendingAdmissions<Key, Call>,
    id: Option<u64>,
}

pub(super) struct ReservedSubmission<Key: Eq + Hash + Clone, Call> {
    pub(super) guard: PendingSubmissionGuard<Key, Call>,
    pub(super) victim: Option<EvictionVictim<Key>>,
}

impl<Key: Eq + Hash + Clone, Call> PendingSubmissionGuard<Key, Call> {
    pub(super) fn reserve(
        pending: PendingAdmissions<Key, Call>,
        id: u64,
        key: &Key,
        job: PoolJob<Call>,
        reply_slot: Option<&KeyReplySlot>,
    ) -> ReservedSubmission<Key, Call> {
        let victim = {
            let mut state = pending.lock();
            state.reserve_submission(id, key, job, reply_slot)
        };
        ReservedSubmission {
            guard: Self {
                pending,
                id: Some(id),
            },
            victim,
        }
    }

    pub(super) fn disarm(&mut self) {
        self.id = None;
    }
}

impl<Key: Eq + Hash + Clone, Call> Drop for PendingSubmissionGuard<Key, Call> {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            let mut state = self.pending.lock();
            state.rollback_unsubmitted(id);
        }
    }
}

/// Publish the refusal or unread release one keyed outcome names, and remove
/// admitted/rejected submissions from `pending_admission`.
pub(super) fn settle_keyed_outcome<
    Key: Eq + Hash + Clone + Send + 'static,
    Call: Send + 'static,
>(
    outcome: KeyedPoolOutcome<Key, Call>,
    pending_admission: &ParkingMutex<KeyedAdmissionState<Key, Call>>,
) {
    match outcome {
        KeyedOutcome::Accepted {
            submission,
            job,
            binding,
        } => {
            let mut state = pending_admission.lock();
            if let Some(accepted) = state.pending.remove(&submission.get()) {
                if let Some(occ) = state.keys.get_mut(&accepted.key) {
                    occ.generation = Some(binding.generation().clone());
                }
                state.accepted_jobs.insert(job, accepted.key);
                drop(accepted.job);
            }
        }
        KeyedOutcome::Completed { job, .. } => {
            let mut state = pending_admission.lock();
            if let Some(key) = state.accepted_jobs.remove(&job) {
                state.release_key(&key);
            }
        }
        KeyedOutcome::Rejected {
            submission,
            key,
            payload,
            reason,
        } => {
            {
                let mut state = pending_admission.lock();
                let removed = state.pending.remove(&submission.get());
                state.release_key(&key);
                drop(removed);
            }
            payload.refuse(LocalCallError::KeyedRefused(reason));
        }
        KeyedOutcome::ReturnedQueued {
            job,
            payload,
            reason,
            ..
        } => {
            {
                let mut state = pending_admission.lock();
                if let Some(key) = state.accepted_jobs.remove(&job) {
                    state.release_key(&key);
                }
            }
            payload.refuse(LocalCallError::KeyedReturned(reason));
        }
        KeyedOutcome::ReturnedAssigned { job, payload, .. } => {
            {
                let mut state = pending_admission.lock();
                if let Some(key) = state.accepted_jobs.remove(&job) {
                    state.release_key(&key);
                }
            }
            payload.settle_returned_assignment();
        }
    }
}

/// Settle every unread keyed outcome and every still-unadmitted submission
/// once the outcomes actor retires after `KeyedPool`.
pub(super) fn settle_unread_keyed_outcomes<
    Key: Eq + Hash + Clone + Send + 'static,
    Call: Send + 'static,
>(
    pending_admission: &ParkingMutex<KeyedAdmissionState<Key, Call>>,
    unread: &mut Vec<User<MailAddr, KeyedPoolOutcome<Key, Call>>>,
) {
    let mut first_panic = None;
    for outcome in unread.drain(..) {
        if let Err(panic) = catch_unwind(AssertUnwindSafe(|| {
            settle_keyed_outcome(outcome.message, pending_admission);
        })) && first_panic.is_none()
        {
            first_panic = Some(panic);
        }
    }
    let remaining = {
        let mut state = pending_admission.lock();
        state.accepted_jobs.clear();
        state.keys.clear();
        mem::take(&mut state.pending)
    };
    for (_id, entry) in remaining {
        if let Err(panic) =
            catch_unwind(AssertUnwindSafe(|| entry.job.settle_returned_assignment()))
            && first_panic.is_none()
        {
            first_panic = Some(panic);
        }
    }
    if let Some(panic) = first_panic {
        resume_unwind(panic);
    }
}
