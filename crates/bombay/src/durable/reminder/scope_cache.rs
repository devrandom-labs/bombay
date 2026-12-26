//! The bounded per-family reminder cache: committed slot progress and the effective progress a
//! recorded delivery command implies, one entry per stream scope.

use std::collections::BTreeMap;
use std::sync::Arc;

use mnesis::Version;
use parking_lot::Mutex;

use crate::ports::reminder::{
    OwnedReminderClaim, OwnedReminderHead, OwnedReminderKey, OwnedReminderProgress,
    OwnedStreamScope, ReminderCursor, ReminderGeneration, ReminderSchedule,
};

pub(super) const DEFAULT_MAX_CACHED_SCOPES: usize = 1_024;

#[derive(Clone)]
pub(super) enum CachedPayload {
    Live(Arc<[u8]>),
    Dropped,
}

#[derive(Clone)]
pub(super) enum SyncedSlotProgress {
    Raw(OwnedReminderProgress),
    CommandRecorded {
        raw_claim: OwnedReminderClaim,
        effective_cursor: ReminderCursor,
    },
}

#[derive(Clone)]
pub(super) struct CachedRow {
    pub(super) event_version: Version,
    pub(super) generation: ReminderGeneration,
    pub(super) schedule: ReminderSchedule,
    pub(super) payload: CachedPayload,
    pub(super) raw_slot_index: u64,
    pub(super) slot_progress: SyncedSlotProgress,
}

impl CachedRow {
    pub(super) fn scheduled(
        event_version: Version,
        generation: ReminderGeneration,
        schedule: ReminderSchedule,
        payload: Arc<[u8]>,
    ) -> Self {
        Self {
            event_version,
            generation,
            schedule,
            payload: CachedPayload::Live(payload),
            raw_slot_index: 0,
            slot_progress: SyncedSlotProgress::Raw(OwnedReminderProgress::Cursor(
                ReminderCursor::Waiting { next: 0 },
            )),
        }
    }

    pub(super) fn effective_progress(&self) -> OwnedReminderProgress {
        match &self.slot_progress {
            SyncedSlotProgress::Raw(progress) => progress.clone(),
            SyncedSlotProgress::CommandRecorded {
                effective_cursor, ..
            } => OwnedReminderProgress::Cursor(*effective_cursor),
        }
    }

    pub(super) fn raw_progress(&self) -> OwnedReminderProgress {
        match &self.slot_progress {
            SyncedSlotProgress::Raw(progress) => progress.clone(),
            SyncedSlotProgress::CommandRecorded { raw_claim, .. } => {
                OwnedReminderProgress::Claimed(raw_claim.clone())
            }
        }
    }

    pub(super) fn is_complete_effective(&self) -> bool {
        matches!(
            &self.slot_progress,
            SyncedSlotProgress::Raw(OwnedReminderProgress::Cursor(
                ReminderCursor::Complete { .. }
            )) | SyncedSlotProgress::CommandRecorded {
                effective_cursor: ReminderCursor::Complete { .. },
                ..
            }
        )
    }

    pub(super) fn effective_head(
        &self,
        key: OwnedReminderKey,
    ) -> Result<OwnedReminderHead, String> {
        OwnedReminderHead::restore(
            key,
            self.generation,
            self.schedule,
            self.effective_progress(),
        )
        .map_err(|cause| format!("cached effective reminder head violated invariants: {cause}"))
    }

    pub(super) fn raw_head(&self, key: OwnedReminderKey) -> Result<OwnedReminderHead, String> {
        OwnedReminderHead::restore(key, self.generation, self.schedule, self.raw_progress())
            .map_err(|cause| format!("cached raw reminder head violated invariants: {cause}"))
    }

    pub(super) fn apply_raw_slot(&mut self, slot_index: u64, progress: OwnedReminderProgress) {
        if slot_index > self.raw_slot_index {
            if matches!(
                progress,
                OwnedReminderProgress::Cursor(ReminderCursor::Complete { .. })
            ) {
                self.payload = CachedPayload::Dropped;
            }
            self.raw_slot_index = slot_index;
            self.slot_progress = SyncedSlotProgress::Raw(progress);
        }
    }

    pub(super) fn mark_command_recorded(
        &mut self,
        expected_slot_index: u64,
        raw_claim: OwnedReminderClaim,
        effective_cursor: ReminderCursor,
    ) {
        if self.raw_slot_index == expected_slot_index
            && matches!(
                self.slot_progress,
                SyncedSlotProgress::Raw(OwnedReminderProgress::Claimed(_))
            )
        {
            if matches!(effective_cursor, ReminderCursor::Complete { .. }) {
                self.payload = CachedPayload::Dropped;
            }
            self.slot_progress = SyncedSlotProgress::CommandRecorded {
                raw_claim,
                effective_cursor,
            };
        }
    }
}

pub(super) struct ScopeCache {
    pub(super) next_scan_version: Option<Version>,
    pub(super) next_generation: Option<ReminderGeneration>,
    pub(super) rows: BTreeMap<OwnedReminderKey, CachedRow>,
    last_access: u64,
}

impl ScopeCache {
    fn new(access_tick: u64) -> Self {
        Self {
            next_scan_version: Some(Version::INITIAL),
            next_generation: Some(ReminderGeneration::FIRST),
            rows: BTreeMap::new(),
            last_access: access_tick,
        }
    }

    fn has_active_rows(&self) -> bool {
        self.rows.values().any(|row| !row.is_complete_effective())
    }
}

pub(super) struct ScopeCacheState {
    pub(super) scopes: BTreeMap<OwnedStreamScope, ScopeCache>,
    access_clock: u64,
    max_scopes: usize,
}

impl ScopeCacheState {
    fn new(max_scopes: usize) -> Self {
        Self {
            scopes: BTreeMap::new(),
            access_clock: 0,
            max_scopes,
        }
    }

    fn next_tick(&mut self) -> u64 {
        self.access_clock = self.access_clock.wrapping_add(1);
        self.access_clock
    }

    pub(super) fn touch_existing(&mut self, scope: &OwnedStreamScope) -> Option<&mut ScopeCache> {
        let tick = self.next_tick();
        let entry = self.scopes.get_mut(scope)?;
        entry.last_access = tick;
        Some(entry)
    }

    pub(super) fn ensure_scope(&mut self, scope: &OwnedStreamScope) -> &mut ScopeCache {
        let tick = self.next_tick();
        if !self.scopes.contains_key(scope) && self.scopes.len() >= self.max_scopes {
            self.evict_one();
        }
        let entry = self
            .scopes
            .entry(scope.clone())
            .or_insert_with(|| ScopeCache::new(tick));
        entry.last_access = tick;
        entry
    }

    fn evict_one(&mut self) {
        let idle_victim = self
            .scopes
            .iter()
            .filter(|(_, cache)| !cache.has_active_rows())
            .min_by_key(|(_, cache)| cache.last_access)
            .map(|(scope, _)| scope.clone());
        let victim = idle_victim.or_else(|| {
            self.scopes
                .iter()
                .min_by_key(|(_, cache)| cache.last_access)
                .map(|(scope, _)| scope.clone())
        });
        if let Some(scope) = victim {
            self.scopes.remove(&scope);
        }
    }
}

/// The bounded scope cache shared by one aggregate family and every [`MnesisReminders`] of it.
#[derive(Clone)]
pub(crate) struct SharedScopeCache(pub(super) Arc<Mutex<ScopeCacheState>>);

impl SharedScopeCache {
    pub(super) fn with_capacity(max_scopes: usize) -> Self {
        Self(Arc::new(Mutex::new(ScopeCacheState::new(max_scopes))))
    }
}

impl Default for SharedScopeCache {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_MAX_CACHED_SCOPES)
    }
}
