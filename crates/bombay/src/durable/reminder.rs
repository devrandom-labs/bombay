//! Native `mnesis-store` reminder persistence, canonical framing, bounded scope cache,
//! `ReminderPort` implementation, and `EntityRef::deliver_reminder` active-claim verification
//! (`REM-02`, `REM-03`, `REM-05`, `REM-06`).

mod codec;
mod delivery;

use core::fmt;
use core::num::NonZeroUsize;
use core::pin::pin;
use std::collections::BTreeMap;
use std::sync::Arc;

use futures_util::TryStreamExt;
use mnesis::{ErrorId, Version};
use mnesis_store::inbox::{
    CommandCommit, CommandLookup, GuardedCommit, GuardedWrite, PolicyInbox, PolicyRead,
    PolicyRevision,
};
use mnesis_store::{AppendError, PersistedEnvelope, Store, StreamKey};
use parking_lot::Mutex;

use crate::ports::reminder::{
    ActionableReminders, DeduplicationWindow, HostingEpoch, OwnedReminderClaim,
    OwnedReminderClaimWrite, OwnedReminderHead, OwnedReminderHorizon, OwnedReminderKey,
    OwnedReminderProgress, OwnedReminderToken, OwnedStreamScope, PersistentTimestamp,
    ReminderAuthority, ReminderClaimProposal, ReminderClaimWrite, ReminderCommit,
    ReminderConsumptionProposal, ReminderCursor, ReminderDecision, ReminderGeneration,
    ReminderPending, ReminderPort, ReminderRecord, ReminderRefusal, ReminderSchedule,
    ReminderScheduleMachine, ReminderSnapshot, canonical_reminder_command_bytes,
};

use super::command::record;
use super::ledger::Window;
use super::outbox::OutboxStreamAddressing;
#[cfg(all(feature = "conformance", not(bombay_layer_check)))]
pub(crate) use codec::REMINDER_MUTATIONS_EVENT_TYPE;
pub use codec::ReminderMetadataError;
use codec::{
    DecodedReminderMutation, decode_reminder_mutations_metadata, decode_reminder_slot,
    encode_reminder_slot, reminder_slot_key,
};
pub(crate) use codec::{
    REMINDER_DELIVERY_RECORD_TAG, canonical_command_with_reminders_bytes,
    encode_reminder_mutations_metadata, reminder_delivery_command_id,
    reminder_delivery_command_key,
};

const MAX_CONTENTION_RETRIES: usize = 8;
const DEFAULT_MAX_CACHED_SCOPES: usize = 1_024;

/// How a hosted aggregate maps its entity IDs onto `OwnedStreamScope` and native `StreamKey`s.
///
/// Single-sourced with [`OutboxStreamAddressing`] so `entity.reminder_scope()` resolves to the
/// exact byte-for-byte native [`StreamKey`] in every hosting mode.
pub type ReminderStreamAddressing = OutboxStreamAddressing;

/// Failure observed by [`MnesisReminders`] while reading, decoding, or committing reminder state.
#[derive(Debug, thiserror::Error)]
pub enum MnesisRemindersError<StoreError> {
    /// Reading the native store failed.
    #[error("store read failed")]
    Read(#[source] StoreError),
    /// Committing a reminder transition slot failed with an uncertain I/O outcome (Law 2).
    #[error("store reminder slot commit failed with uncertain outcome")]
    Commit(#[source] AppendError<StoreError>),
    /// Queried stream scope does not match this [`MnesisReminders`]'s addressing mode.
    #[error(
        "reminder scope ({deployment}/{family}) does not match this MnesisReminders addressing"
    )]
    WrongScope {
        /// Deployment of the mismatched scope.
        deployment: Arc<str>,
        /// Family of the mismatched scope.
        family: Arc<str>,
    },
    /// Stored reminder metadata, transition slot, or delivery receipt is corrupt or inconsistent.
    #[error("reminder metadata or slot frame is malformed: {0}")]
    Malformed(String),
    /// The stream head regressed behind an earlier verified version.
    #[error("stream head regressed from {expected:?} to {actual:?}")]
    HeadRegressed {
        /// Previously observed stream head.
        expected: Option<Version>,
        /// Regressed stream head reported by the store.
        actual: Option<Version>,
    },
}

// =============================================================================
// Bounded Scope Cache & Raw/Effective Slot Separation
// =============================================================================

#[derive(Clone)]
enum CachedPayload {
    Live(Arc<[u8]>),
    Dropped,
}

#[derive(Clone)]
enum SyncedSlotProgress {
    Raw(OwnedReminderProgress),
    CommandRecorded {
        raw_claim: OwnedReminderClaim,
        effective_cursor: ReminderCursor,
    },
}

#[derive(Clone)]
struct CachedRow {
    event_version: Version,
    generation: ReminderGeneration,
    schedule: ReminderSchedule,
    payload: CachedPayload,
    raw_slot_index: u64,
    slot_progress: SyncedSlotProgress,
}

impl CachedRow {
    fn scheduled(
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

    fn effective_progress(&self) -> OwnedReminderProgress {
        match &self.slot_progress {
            SyncedSlotProgress::Raw(progress) => progress.clone(),
            SyncedSlotProgress::CommandRecorded {
                effective_cursor, ..
            } => OwnedReminderProgress::Cursor(*effective_cursor),
        }
    }

    fn raw_progress(&self) -> OwnedReminderProgress {
        match &self.slot_progress {
            SyncedSlotProgress::Raw(progress) => progress.clone(),
            SyncedSlotProgress::CommandRecorded { raw_claim, .. } => {
                OwnedReminderProgress::Claimed(raw_claim.clone())
            }
        }
    }

    fn is_complete_effective(&self) -> bool {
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

    fn effective_head(&self, key: OwnedReminderKey) -> Result<OwnedReminderHead, String> {
        OwnedReminderHead::restore(
            key,
            self.generation,
            self.schedule,
            self.effective_progress(),
        )
        .map_err(|cause| format!("cached effective reminder head violated invariants: {cause}"))
    }

    fn raw_head(&self, key: OwnedReminderKey) -> Result<OwnedReminderHead, String> {
        OwnedReminderHead::restore(key, self.generation, self.schedule, self.raw_progress())
            .map_err(|cause| format!("cached raw reminder head violated invariants: {cause}"))
    }

    fn apply_raw_slot(&mut self, slot_index: u64, progress: OwnedReminderProgress) {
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

    fn mark_command_recorded(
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

struct ScopeCache {
    next_scan_version: Option<Version>,
    next_generation: Option<ReminderGeneration>,
    rows: BTreeMap<OwnedReminderKey, CachedRow>,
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
    scopes: BTreeMap<OwnedStreamScope, ScopeCache>,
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

    fn touch_existing(&mut self, scope: &OwnedStreamScope) -> Option<&mut ScopeCache> {
        let tick = self.next_tick();
        let entry = self.scopes.get_mut(scope)?;
        entry.last_access = tick;
        Some(entry)
    }

    fn ensure_scope(&mut self, scope: &OwnedStreamScope) -> &mut ScopeCache {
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

pub(super) fn new_shared_cache() -> Arc<Mutex<ScopeCacheState>> {
    Arc::new(Mutex::new(ScopeCacheState::new(DEFAULT_MAX_CACHED_SCOPES)))
}

fn should_scan(next_scan_version: Option<Version>, stream_head: Option<Version>) -> bool {
    match (next_scan_version, stream_head) {
        (Some(next), Some(head)) => next <= head,
        _ => false,
    }
}

struct ScannedMutationEvent {
    version: Version,
    mutations: Vec<DecodedReminderMutation>,
}

struct ScannedReminderBatches {
    next_scan_version: Option<Version>,
    events: Vec<ScannedMutationEvent>,
}

struct CandidateRow {
    key: OwnedReminderKey,
    row: CachedRow,
}

struct DecodedPolicyState {
    authority_epoch: Option<HostingEpoch>,
    horizon: Option<OwnedReminderHorizon>,
    policy_revision: Option<PolicyRevision>,
    head: Option<Version>,
}

enum ReminderTransition<'a> {
    Claim(&'a ReminderClaimProposal),
    Consumption(&'a ReminderConsumptionProposal),
}

impl<'a> ReminderTransition<'a> {
    const fn key(&self) -> &'a OwnedReminderKey {
        match self {
            Self::Claim(proposal) => proposal.key(),
            Self::Consumption(proposal) => proposal.key(),
        }
    }

    const fn scope(&self) -> &'a OwnedStreamScope {
        self.key().scope()
    }

    const fn generation(&self) -> ReminderGeneration {
        match self {
            Self::Claim(proposal) => proposal.generation(),
            Self::Consumption(proposal) => proposal.generation(),
        }
    }

    const fn epoch(&self) -> HostingEpoch {
        match self {
            Self::Claim(proposal) => proposal.epoch(),
            Self::Consumption(proposal) => proposal.epoch(),
        }
    }

    fn next_progress(&self) -> OwnedReminderProgress {
        match self {
            Self::Claim(proposal) => match proposal.next() {
                OwnedReminderClaimWrite::First {
                    pending, original, ..
                } => OwnedReminderProgress::Claimed(OwnedReminderClaim::new(
                    *pending,
                    Arc::clone(original),
                )),
                OwnedReminderClaimWrite::Adopt(claim) => {
                    OwnedReminderProgress::Claimed(claim.clone())
                }
            },
            Self::Consumption(proposal) => OwnedReminderProgress::Cursor(proposal.next()),
        }
    }
}

struct PreparedSlotWrite {
    policy_revision: PolicyRevision,
    expected_head: Option<Version>,
    slot_index: u64,
    next_progress: OwnedReminderProgress,
}

enum SlotStep<Position, StoreError> {
    Done(Result<ReminderCommit, MnesisRemindersError<StoreError>>),
    RetryWithRead(PolicyRead<Position>),
    RetryFresh,
}

/// Native `mnesis-store` implementation of [`ReminderPort`] over any [`PolicyInbox`] backend
/// (`InMemoryStore`, `FjallStore`, or SQL adapters).
///
/// Cheap `Clone` shares the bounded `ScopeCache` across `Mnesis`, `RunningApp::reminders_for`,
/// and `ReminderDispatcher`.
pub struct MnesisReminders<Backend> {
    store: Store<Backend>,
    addressing: ReminderStreamAddressing,
    cache: Arc<Mutex<ScopeCacheState>>,
}

impl<Backend> Clone for MnesisReminders<Backend> {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            addressing: self.addressing.clone(),
            cache: Arc::clone(&self.cache),
        }
    }
}

impl<Backend> fmt::Debug for MnesisReminders<Backend> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let cached_scopes = {
            let guard = self.cache.lock();
            guard.scopes.len()
        };
        formatter
            .debug_struct("MnesisReminders")
            .field("addressing", &self.addressing)
            .field("cached_scopes", &cached_scopes)
            .finish_non_exhaustive()
    }
}

impl<Backend> MnesisReminders<Backend> {
    /// Construct a standalone [`MnesisReminders`] bound to `store` and `addressing`
    /// (for example after reopening a `FjallStore` from disk).
    #[must_use]
    pub fn new(store: Store<Backend>, addressing: ReminderStreamAddressing) -> Self {
        Self::with_cache_capacity(store, addressing, DEFAULT_MAX_CACHED_SCOPES)
    }

    /// Construct a [`MnesisReminders`] with an explicit bounded scope cache capacity.
    #[must_use]
    pub fn with_cache_capacity(
        store: Store<Backend>,
        addressing: ReminderStreamAddressing,
        max_cached_scopes: usize,
    ) -> Self {
        Self {
            store,
            addressing,
            cache: Arc::new(Mutex::new(ScopeCacheState::new(max_cached_scopes.max(1)))),
        }
    }

    pub(super) fn with_shared_cache(
        store: Store<Backend>,
        addressing: ReminderStreamAddressing,
        cache: Arc<Mutex<ScopeCacheState>>,
    ) -> Self {
        Self {
            store,
            addressing,
            cache,
        }
    }

    /// Borrow the stream addressing policy owned by this reminder store.
    #[must_use]
    pub const fn addressing(&self) -> &ReminderStreamAddressing {
        &self.addressing
    }
}

impl<Backend: PolicyInbox + 'static> MnesisReminders<Backend> {
    fn resolve_stream(
        &self,
        scope: &OwnedStreamScope,
    ) -> Result<StreamKey, MnesisRemindersError<Backend::Error>> {
        self.addressing
            .stream_key(scope)
            .ok_or_else(|| MnesisRemindersError::WrongScope {
                deployment: Arc::from(scope.deployment()),
                family: Arc::from(scope.family()),
            })
    }

    fn decode_policy_state(
        scope: &OwnedStreamScope,
        stream: &StreamKey,
        read: PolicyRead<Backend::AllPosition>,
    ) -> Result<DecodedPolicyState, MnesisRemindersError<Backend::Error>> {
        let authority_epoch = read.epoch.map(HostingEpoch::new);
        let head = read.head;
        let is_pristine = read.policy.is_none() && authority_epoch.is_none() && head.is_none();
        if is_pristine {
            return Ok(DecodedPolicyState {
                authority_epoch: None,
                horizon: None,
                policy_revision: None,
                head: None,
            });
        }
        let window = Window::read(stream.as_bytes(), read.policy).map_err(|cause| {
            MnesisRemindersError::Malformed(format!(
                "invalid or missing command policy on non-pristine stream: {cause:?}"
            ))
        })?;
        let horizon = OwnedReminderHorizon::new(
            scope.clone(),
            window.current.issued_through(),
            window.current.expired_through(),
        )
        .map_err(|cause| {
            MnesisRemindersError::Malformed(format!("invalid command horizon: {cause:?}"))
        })?;
        Ok(DecodedPolicyState {
            authority_epoch,
            horizon: Some(horizon),
            policy_revision: Some(window.revision),
            head,
        })
    }

    fn apply_scanned_batches(
        scope: &OwnedStreamScope,
        scope_cache: &mut ScopeCache,
        scanned: ScannedReminderBatches,
    ) -> Result<(), MnesisRemindersError<Backend::Error>> {
        // Verify generation capacity before mutating cache state so an exhaustion error
        // never leaves the scope partially updated.
        let mut simulated_next = scope_cache.next_generation;
        for event in &scanned.events {
            for mutation in &event.mutations {
                if matches!(mutation, DecodedReminderMutation::Upsert { .. }) {
                    let Some(current) = simulated_next else {
                        return Err(MnesisRemindersError::Malformed(
                            "reminder stream generation namespace exhausted".to_owned(),
                        ));
                    };
                    simulated_next = current.checked_next();
                }
            }
        }

        for event in scanned.events {
            for mutation in event.mutations {
                match mutation {
                    DecodedReminderMutation::Upsert {
                        id,
                        schedule,
                        payload,
                    } => {
                        let generation = scope_cache
                            .next_generation
                            .expect("generation capacity pre-checked above");
                        scope_cache.next_generation = generation.checked_next();
                        let key = OwnedReminderKey::new(scope.clone(), id);
                        scope_cache.rows.insert(
                            key,
                            CachedRow::scheduled(event.version, generation, schedule, payload),
                        );
                    }
                    DecodedReminderMutation::Cancel { id } => {
                        let key = OwnedReminderKey::new(scope.clone(), id);
                        scope_cache.rows.remove(&key);
                    }
                }
            }
        }
        scope_cache.next_scan_version = scanned.next_scan_version;
        Ok(())
    }

    async fn scan_and_read_scope<Output, Reader>(
        &self,
        scope: &OwnedStreamScope,
        stream: &StreamKey,
        stream_head: Option<Version>,
        mut reader: Reader,
    ) -> Result<Output, MnesisRemindersError<Backend::Error>>
    where
        Reader: FnMut(&ScopeCache) -> Output,
    {
        loop {
            let from_version = {
                let mut state = self.cache.lock();
                if let Some(entry) = state.touch_existing(scope) {
                    if !should_scan(entry.next_scan_version, stream_head) {
                        return Ok(reader(entry));
                    }
                    entry.next_scan_version
                } else if stream_head.is_none() {
                    let entry = state.ensure_scope(scope);
                    return Ok(reader(entry));
                } else {
                    Some(Version::INITIAL)
                }
            };
            let Some(from_version) = from_version else {
                continue;
            };
            let scanned = self.scan_stream_from(scope, stream, from_version).await?;
            let mut state = self.cache.lock();
            let entry = state.ensure_scope(scope);
            if entry.next_scan_version != Some(from_version) {
                if !should_scan(entry.next_scan_version, stream_head) {
                    return Ok(reader(entry));
                }
                continue;
            }
            Self::apply_scanned_batches(scope, entry, scanned)?;
            if !should_scan(entry.next_scan_version, stream_head) {
                return Ok(reader(entry));
            }
            return Err(MnesisRemindersError::Malformed(format!(
                "stream scan from version {} ended at {:?} before observed head {:?}",
                from_version.as_u64(),
                entry.next_scan_version.map(Version::as_u64),
                stream_head.map(Version::as_u64),
            )));
        }
    }

    async fn scan_stream_from(
        &self,
        scope: &OwnedStreamScope,
        stream: &StreamKey,
        from_version: Version,
    ) -> Result<ScannedReminderBatches, MnesisRemindersError<Backend::Error>> {
        let event_stream = self
            .store
            .raw()
            .read_stream(stream, from_version)
            .await
            .map_err(MnesisRemindersError::Read)?;
        let mut event_stream = pin!(event_stream);
        let mut next_scan_version = Some(from_version);
        let mut last_seen: Option<Version> = None;
        let mut events = Vec::new();
        while let Some(envelope) = event_stream
            .try_next()
            .await
            .map_err(MnesisRemindersError::Read)?
        {
            let version = envelope.version();
            if version < from_version || last_seen.is_some_and(|prev| version <= prev) {
                return Err(MnesisRemindersError::Malformed(format!(
                    "non-monotonic stream envelope version {} after {:?} (from {})",
                    version.as_u64(),
                    last_seen.map(Version::as_u64),
                    from_version.as_u64()
                )));
            }
            last_seen = Some(version);
            next_scan_version = version.next();
            Self::extract_envelope_mutations(scope, &envelope, &mut events)?;
        }
        Ok(ScannedReminderBatches {
            next_scan_version,
            events,
        })
    }

    fn extract_envelope_mutations(
        scope: &OwnedStreamScope,
        envelope: &PersistedEnvelope,
        out: &mut Vec<ScannedMutationEvent>,
    ) -> Result<(), MnesisRemindersError<Backend::Error>> {
        let Some(meta) = envelope.metadata() else {
            return Ok(());
        };
        let Some(mutations) = decode_reminder_mutations_metadata(meta, scope)
            .map_err(MnesisRemindersError::Malformed)?
        else {
            return Ok(());
        };
        out.push(ScannedMutationEvent {
            version: envelope.version(),
            mutations,
        });
        Ok(())
    }

    async fn lookup_slot(
        &self,
        stream: &StreamKey,
        key: &OwnedReminderKey,
        generation: ReminderGeneration,
        schedule: ReminderSchedule,
        slot_index: u64,
    ) -> Result<Option<OwnedReminderProgress>, MnesisRemindersError<Backend::Error>> {
        let slot_key = reminder_slot_key(stream, key, generation, slot_index);
        let lookup = self
            .store
            .raw()
            .lookup_command(stream, slot_key)
            .await
            .map_err(MnesisRemindersError::Read)?;
        match lookup {
            CommandLookup::Missing => Ok(None),
            CommandLookup::FingerprintMismatch => Err(MnesisRemindersError::Malformed(format!(
                "reminder transition slot fingerprint mismatch at index {slot_index}"
            ))),
            CommandLookup::Recorded(recorded) => {
                let decoded =
                    decode_reminder_slot(&recorded.outcome, slot_index, generation, key, schedule)
                        .map_err(MnesisRemindersError::Malformed)?;
                Ok(Some(decoded))
            }
        }
    }

    async fn advance_dense_slots(
        &self,
        scope: &OwnedStreamScope,
        stream: &StreamKey,
        key: &OwnedReminderKey,
        row: &mut CachedRow,
    ) -> Result<(), MnesisRemindersError<Backend::Error>> {
        let Some(first_probe) = row.raw_slot_index.checked_add(1) else {
            return Ok(());
        };
        let Some(mut best_progress) = self
            .lookup_slot(stream, key, row.generation, row.schedule, first_probe)
            .await?
        else {
            return Ok(());
        };
        let mut low = first_probe;
        let mut step = 1u64;
        while low < u64::MAX {
            let next_probe = low.saturating_add(step);
            if next_probe == low {
                break;
            }
            if let Some(found) = self
                .lookup_slot(stream, key, row.generation, row.schedule, next_probe)
                .await?
            {
                low = next_probe;
                best_progress = found;
                step = step.saturating_mul(2);
            } else {
                let mut high = next_probe;
                while low + 1 < high {
                    let mid = low + (high - low) / 2;
                    if let Some(found) = self
                        .lookup_slot(stream, key, row.generation, row.schedule, mid)
                        .await?
                    {
                        low = mid;
                        best_progress = found;
                    } else {
                        high = mid;
                    }
                }
                break;
            }
        }
        row.apply_raw_slot(low, best_progress.clone());
        let mut state = self.cache.lock();
        if let Some(scope_cache) = state.scopes.get_mut(scope)
            && let Some(cached) = scope_cache.rows.get_mut(key)
            && cached.generation == row.generation
        {
            cached.apply_raw_slot(low, best_progress);
        }
        Ok(())
    }

    async fn reconcile_recorded_claim(
        &self,
        scope: &OwnedStreamScope,
        stream: &StreamKey,
        key: &OwnedReminderKey,
        row: &mut CachedRow,
    ) -> Result<(), MnesisRemindersError<Backend::Error>> {
        let SyncedSlotProgress::Raw(OwnedReminderProgress::Claimed(claim)) = &row.slot_progress
        else {
            return Ok(());
        };
        let claim = claim.clone();
        let token = OwnedReminderToken::new(
            key.clone(),
            row.generation,
            claim.pending().sequence(),
            claim.pending().command_generation(),
        );
        let cmd_key = reminder_delivery_command_key(stream, &token, claim.original());
        let lookup = self
            .store
            .raw()
            .lookup_command(stream, cmd_key)
            .await
            .map_err(MnesisRemindersError::Read)?;
        match lookup {
            CommandLookup::Missing => Ok(()),
            CommandLookup::FingerprintMismatch => Err(MnesisRemindersError::Malformed(
                "reminder delivery command receipt fingerprint mismatch".to_owned(),
            )),
            CommandLookup::Recorded(recorded) => {
                let Some(inner) = record::inspect_tagged(
                    &recorded.outcome,
                    claim.original(),
                    REMINDER_DELIVERY_RECORD_TAG,
                )
                .map_err(|cause| {
                    MnesisRemindersError::Malformed(format!(
                        "corrupt reminder delivery command receipt: {cause}"
                    ))
                })?
                else {
                    return Err(MnesisRemindersError::Malformed(
                        "reminder delivery command receipt original bytes mismatch".to_owned(),
                    ));
                };
                record::verify_decision(&inner).map_err(|cause| {
                    MnesisRemindersError::Malformed(format!(
                        "corrupt reminder delivery command decision: {cause}"
                    ))
                })?;
                let raw_head = row
                    .raw_head(key.clone())
                    .map_err(MnesisRemindersError::Malformed)?;
                let effective_cursor = raw_head.cursor_after_recorded_claim().ok_or_else(|| {
                    MnesisRemindersError::Malformed(
                        "claimed reminder head produced no successor cursor".to_owned(),
                    )
                })?;
                let slot_index = row.raw_slot_index;
                row.mark_command_recorded(slot_index, claim.clone(), effective_cursor);
                let mut state = self.cache.lock();
                if let Some(scope_cache) = state.scopes.get_mut(scope)
                    && let Some(cached) = scope_cache.rows.get_mut(key)
                    && cached.generation == row.generation
                {
                    cached.mark_command_recorded(slot_index, claim, effective_cursor);
                }
                Ok(())
            }
        }
    }

    /// Synchronize one cached reminder row through its latest dense transition slot (`O(log R)`
    /// exponential doubling + binary search) and perform zero-window command-receipt reconciliation
    /// when the latest raw slot is `Claimed` (`REM-05`).
    async fn sync_row_slots(
        &self,
        scope: &OwnedStreamScope,
        stream: &StreamKey,
        key: &OwnedReminderKey,
        row: &mut CachedRow,
    ) -> Result<(), MnesisRemindersError<Backend::Error>> {
        self.advance_dense_slots(scope, stream, key, row).await?;
        self.reconcile_recorded_claim(scope, stream, key, row).await
    }

    async fn reload_payload(
        &self,
        scope: &OwnedStreamScope,
        stream: &StreamKey,
        key: &OwnedReminderKey,
        event_version: Version,
    ) -> Result<Arc<[u8]>, MnesisRemindersError<Backend::Error>> {
        let event_stream = self
            .store
            .raw()
            .read_stream(stream, event_version)
            .await
            .map_err(MnesisRemindersError::Read)?;
        let mut event_stream = pin!(event_stream);
        let Some(envelope) = event_stream
            .try_next()
            .await
            .map_err(MnesisRemindersError::Read)?
        else {
            return Err(MnesisRemindersError::Malformed(format!(
                "missing event at version {} for cached reminder",
                event_version.as_u64()
            )));
        };
        if envelope.version() != event_version {
            return Err(MnesisRemindersError::Malformed(format!(
                "expected event version {}, got {}",
                event_version.as_u64(),
                envelope.version().as_u64()
            )));
        }
        let meta = envelope.metadata().ok_or_else(|| {
            MnesisRemindersError::Malformed(format!(
                "event version {} missing reminder metadata",
                event_version.as_u64()
            ))
        })?;
        let mutations = decode_reminder_mutations_metadata(meta, scope)
            .map_err(MnesisRemindersError::Malformed)?
            .ok_or_else(|| {
                MnesisRemindersError::Malformed(format!(
                    "event version {} does not carry reminder-mutations metadata",
                    event_version.as_u64()
                ))
            })?;
        let last_for_key = mutations.into_iter().rev().find(|mutation| match mutation {
            DecodedReminderMutation::Upsert { id, .. } | DecodedReminderMutation::Cancel { id } => {
                id.as_ref() == key.id()
            }
        });
        match last_for_key {
            Some(DecodedReminderMutation::Upsert { payload, .. }) => Ok(payload),
            Some(DecodedReminderMutation::Cancel { .. }) => {
                Err(MnesisRemindersError::Malformed(format!(
                    "event version {} ended with Cancel for surviving reminder row",
                    event_version.as_u64()
                )))
            }
            None => Err(MnesisRemindersError::Malformed(format!(
                "event version {} did not contain expected reminder id",
                event_version.as_u64()
            ))),
        }
    }

    async fn resolve_payload(
        &self,
        scope: &OwnedStreamScope,
        stream: &StreamKey,
        key: &OwnedReminderKey,
        row: &CachedRow,
    ) -> Result<Arc<[u8]>, MnesisRemindersError<Backend::Error>> {
        match &row.payload {
            CachedPayload::Live(bytes) => Ok(Arc::clone(bytes)),
            CachedPayload::Dropped => {
                self.reload_payload(scope, stream, key, row.event_version)
                    .await
            }
        }
    }

    async fn materialize_record(
        &self,
        scope: &OwnedStreamScope,
        stream: &StreamKey,
        key: OwnedReminderKey,
        row: &CachedRow,
    ) -> Result<ReminderRecord, MnesisRemindersError<Backend::Error>> {
        let payload = self.resolve_payload(scope, stream, &key, row).await?;
        let head = row
            .effective_head(key)
            .map_err(MnesisRemindersError::Malformed)?;
        Ok(ReminderRecord::new(head, payload))
    }

    /// Validate a `First` claim proposal's `(sequence, through, due)` against `row.schedule`
    /// using Layer 2a `ReminderScheduleMachine::poll` (zero duplicated schedule math).
    fn validate_first_claim_against_schedule(
        key: &OwnedReminderKey,
        effective_head: &OwnedReminderHead,
        pending: ReminderPending,
        due: PersistentTimestamp,
    ) -> Result<PersistentTimestamp, ReminderRefusal> {
        let scope = key.scope().as_scope();
        let authority = ReminderAuthority::new(scope, Some(pending.epoch()));
        let Ok(window) = DeduplicationWindow::new(scope, pending.command_generation(), None) else {
            return Err(ReminderRefusal::SupersededWrite);
        };
        let machine = ReminderScheduleMachine::new(key.as_key(), pending.epoch());
        // Derive `deadline(pending.through())` strictly through Layer 2a `poll` on a validated
        // synthetic single-tick claim at `through`.
        let through_claim = OwnedReminderClaim::new(
            ReminderPending::new(
                pending.through(),
                pending.through(),
                pending.command_generation(),
                pending.epoch(),
            ),
            &[][..],
        );
        let Ok(through_probe) = OwnedReminderHead::restore(
            key.clone(),
            effective_head.generation(),
            effective_head.schedule(),
            OwnedReminderProgress::Claimed(through_claim),
        ) else {
            return Err(ReminderRefusal::SupersededWrite);
        };
        let Ok(ReminderDecision::Dispatch { delivery, .. }) = machine.poll(
            authority,
            &through_probe.as_head(),
            PersistentTimestamp::from_unix_millis(0),
            &window,
        ) else {
            return Err(ReminderRefusal::SupersededWrite);
        };
        let through_due = delivery.due();
        let Ok(ReminderDecision::Write(update)) =
            machine.poll(authority, &effective_head.as_head(), through_due, &window)
        else {
            return Err(ReminderRefusal::SupersededWrite);
        };
        match update.next() {
            ReminderClaimWrite::First {
                pending: expected_pending,
                due: expected_due,
            } if expected_pending == pending && expected_due == due => Ok(expected_due),
            _ => Err(ReminderRefusal::SupersededWrite),
        }
    }

    async fn validate_claim_proposal(
        &self,
        stream: &StreamKey,
        proposal: &ReminderClaimProposal,
        state: &DecodedPolicyState,
        synced_row: Option<&CachedRow>,
    ) -> Result<Result<(), ReminderRefusal>, MnesisRemindersError<Backend::Error>> {
        let key = proposal.key();
        let scope = key.scope();
        let horizon = state
            .horizon
            .as_ref()
            .expect("validate_transition ensures non-pristine horizon");
        let effective_head = synced_row
            .map(|row| row.effective_head(key.clone()))
            .transpose()
            .map_err(MnesisRemindersError::Malformed)?;
        if let Err(refusal) = proposal.check(
            scope,
            state.authority_epoch,
            effective_head.as_ref(),
            horizon,
        ) {
            return Ok(Err(refusal));
        }
        let row = synced_row.expect("ReminderClaimProposal::check rejects Absent rows");
        let effective_head =
            effective_head.expect("ReminderClaimProposal::check rejects Absent rows");
        let next_progress = ReminderTransition::Claim(proposal).next_progress();
        if OwnedReminderHead::restore(
            key.clone(),
            proposal.generation(),
            row.schedule,
            next_progress,
        )
        .is_err()
        {
            return Ok(Err(ReminderRefusal::SupersededWrite));
        }
        if let OwnedReminderClaimWrite::First {
            pending,
            due,
            original,
        } = proposal.next()
        {
            let expected_due = match Self::validate_first_claim_against_schedule(
                key,
                &effective_head,
                *pending,
                *due,
            ) {
                Ok(expected_due) => expected_due,
                Err(refusal) => return Ok(Err(refusal)),
            };
            let stored_payload = self.resolve_payload(scope, stream, key, row).await?;
            let expected_original = canonical_reminder_command_bytes(
                key,
                proposal.generation(),
                pending.sequence(),
                expected_due,
                &stored_payload,
            );
            if original.as_ref() != expected_original.as_slice() {
                return Ok(Err(ReminderRefusal::ConflictingCommandBytes));
            }
        }
        Ok(Ok(()))
    }

    async fn validate_transition(
        &self,
        stream: &StreamKey,
        transition: &ReminderTransition<'_>,
        read: PolicyRead<Backend::AllPosition>,
    ) -> Result<Result<PreparedSlotWrite, ReminderRefusal>, MnesisRemindersError<Backend::Error>>
    {
        let scope = transition.scope();
        let key = transition.key();
        let state = Self::decode_policy_state(scope, stream, read)?;
        let Some(policy_revision) = state.policy_revision else {
            let mismatch = transition
                .epoch()
                .check(None)
                .expect_err("non-zero HostingEpoch never matches pristine None");
            return Ok(Err(ReminderRefusal::EpochFenced(mismatch)));
        };

        let cached_row = self
            .scan_and_read_scope(scope, stream, state.head, |scope_cache| {
                scope_cache.rows.get(key).cloned()
            })
            .await?;
        let synced_row = match cached_row {
            Some(mut row) => {
                self.sync_row_slots(scope, stream, key, &mut row).await?;
                Some(row)
            }
            None => None,
        };

        match transition {
            ReminderTransition::Claim(proposal) => {
                if let Err(refusal) = self
                    .validate_claim_proposal(stream, proposal, &state, synced_row.as_ref())
                    .await?
                {
                    return Ok(Err(refusal));
                }
            }
            ReminderTransition::Consumption(proposal) => {
                let raw_head = synced_row
                    .as_ref()
                    .map(|row| row.raw_head(key.clone()))
                    .transpose()
                    .map_err(MnesisRemindersError::Malformed)?;
                if let Err(refusal) =
                    proposal.check(scope, state.authority_epoch, raw_head.as_ref())
                {
                    return Ok(Err(refusal));
                }
                let raw_head =
                    raw_head.expect("ReminderConsumptionProposal::check rejects Absent rows");
                if raw_head.cursor_after_recorded_claim() != Some(proposal.next()) {
                    return Ok(Err(ReminderRefusal::SupersededWrite));
                }
            }
        }

        let row = synced_row.expect("validated transition requires an existing row");
        let slot_index = row.raw_slot_index.checked_add(1).ok_or_else(|| {
            MnesisRemindersError::Malformed("reminder transition slot index overflow".to_owned())
        })?;
        Ok(Ok(PreparedSlotWrite {
            policy_revision,
            expected_head: state.head,
            slot_index,
            next_progress: transition.next_progress(),
        }))
    }

    fn classify_slot_conflict(
        stream: &StreamKey,
        submitted: Option<Version>,
        stream_id: ErrorId,
        expected: Option<Version>,
        actual: Option<Version>,
    ) -> SlotStep<Backend::AllPosition, Backend::Error> {
        if expected != submitted
            || stream_id != ErrorId::from_display(stream)
            || (actual == submitted && actual.is_some())
        {
            return SlotStep::Done(Err(MnesisRemindersError::Malformed(format!(
                "contradictory Conflict reply for stream {stream_id}: submitted {submitted:?}, expected {expected:?}, actual {actual:?}"
            ))));
        }
        if actual.is_some() && actual < submitted {
            return SlotStep::Done(Err(MnesisRemindersError::HeadRegressed {
                expected: submitted,
                actual,
            }));
        }
        SlotStep::RetryFresh
    }

    fn classify_stale_policy(
        prepared: &PreparedSlotWrite,
        stale_read: PolicyRead<Backend::AllPosition>,
    ) -> SlotStep<Backend::AllPosition, Backend::Error> {
        let current_policy = stale_read.policy.as_ref().map(|policy| policy.revision);
        let advanced =
            current_policy.is_some_and(|current| current.get() > prepared.policy_revision.get());
        if !advanced {
            return SlotStep::Done(Err(MnesisRemindersError::Malformed(format!(
                "store reported StalePolicy without advancing revision (expected {:?}, current {:?})",
                prepared.policy_revision, current_policy
            ))));
        }
        if stale_read.head < prepared.expected_head {
            return SlotStep::Done(Err(MnesisRemindersError::HeadRegressed {
                expected: prepared.expected_head,
                actual: stale_read.head,
            }));
        }
        SlotStep::RetryWithRead(stale_read)
    }

    async fn execute_slot_write(
        &self,
        stream: &StreamKey,
        transition: &ReminderTransition<'_>,
        prepared: PreparedSlotWrite,
    ) -> SlotStep<Backend::AllPosition, Backend::Error> {
        let slot_key = reminder_slot_key(
            stream,
            transition.key(),
            transition.generation(),
            prepared.slot_index,
        );
        let outcome = match encode_reminder_slot(
            prepared.slot_index,
            transition.generation(),
            &prepared.next_progress,
        ) {
            Ok(outcome) => outcome,
            Err(cause) => return SlotStep::Done(Err(MnesisRemindersError::Malformed(cause))),
        };
        let write = GuardedWrite {
            key: slot_key,
            epoch: transition.epoch().get(),
            expected: prepared.expected_head,
            events: None,
            record: Some(outcome),
        };
        match self
            .store
            .raw()
            .commit_guarded(stream, Some(prepared.policy_revision), write)
            .await
        {
            Ok(GuardedCommit::Checked(CommandCommit::Committed(_))) => {
                let mut state = self.cache.lock();
                if let Some(scope_cache) = state.scopes.get_mut(transition.scope())
                    && let Some(cached) = scope_cache.rows.get_mut(transition.key())
                    && cached.generation == transition.generation()
                {
                    cached.apply_raw_slot(prepared.slot_index, prepared.next_progress);
                }
                SlotStep::Done(Ok(ReminderCommit::Applied))
            }
            Ok(GuardedCommit::Checked(CommandCommit::StaleAuthority { current })) => {
                let observed = current.map(HostingEpoch::new);
                match transition.epoch().check(observed) {
                    Err(mismatch) => SlotStep::Done(Ok(ReminderCommit::Refused(
                        ReminderRefusal::EpochFenced(mismatch),
                    ))),
                    Ok(()) => SlotStep::Done(Err(MnesisRemindersError::Malformed(
                        "store reported StaleAuthority with the offered hosting epoch".to_owned(),
                    ))),
                }
            }
            Ok(GuardedCommit::Checked(CommandCommit::Replayed(_))) => SlotStep::Done(Ok(
                ReminderCommit::Refused(ReminderRefusal::SupersededWrite),
            )),
            Ok(GuardedCommit::Checked(CommandCommit::FingerprintMismatch)) => {
                SlotStep::Done(Err(MnesisRemindersError::Malformed(
                    "reminder slot fingerprint mismatch on commit".to_owned(),
                )))
            }
            Ok(GuardedCommit::HeadRegressed { actual }) => {
                if actual < prepared.expected_head {
                    SlotStep::Done(Err(MnesisRemindersError::HeadRegressed {
                        expected: prepared.expected_head,
                        actual,
                    }))
                } else {
                    SlotStep::Done(Err(MnesisRemindersError::Malformed(format!(
                        "store reported contradictory HeadRegressed (expected {:?}, actual {:?})",
                        prepared.expected_head, actual
                    ))))
                }
            }
            Ok(GuardedCommit::StalePolicy(stale_read)) => {
                Self::classify_stale_policy(&prepared, stale_read)
            }
            Err(AppendError::Conflict {
                stream_id,
                expected,
                actual,
            }) => Self::classify_slot_conflict(
                stream,
                prepared.expected_head,
                stream_id,
                expected,
                actual,
            ),
            Err(other) => SlotStep::Done(Err(MnesisRemindersError::Commit(other))),
        }
    }

    async fn commit_transition(
        &self,
        transition: ReminderTransition<'_>,
    ) -> Result<ReminderCommit, MnesisRemindersError<Backend::Error>> {
        let Some(stream) = self.addressing.stream_key(transition.scope()) else {
            return Ok(ReminderCommit::Refused(
                ReminderRefusal::WrongAuthorityScope,
            ));
        };
        let mut previous_head: Option<Version> = None;
        let mut previous_policy_revision: Option<PolicyRevision> = None;
        let mut pending_read: Option<PolicyRead<Backend::AllPosition>> = None;

        for _ in 0..MAX_CONTENTION_RETRIES {
            let read = match pending_read.take() {
                Some(stale_read) => stale_read,
                None => self
                    .store
                    .raw()
                    .read_policy(&stream, None)
                    .await
                    .map_err(MnesisRemindersError::Read)?,
            };
            if read.head < previous_head {
                return Err(MnesisRemindersError::HeadRegressed {
                    expected: previous_head,
                    actual: read.head,
                });
            }
            let current_policy_revision = read.policy.as_ref().map(|policy| policy.revision);
            if let (Some(prev), Some(curr)) = (previous_policy_revision, current_policy_revision)
                && curr.get() < prev.get()
            {
                return Err(MnesisRemindersError::Malformed(format!(
                    "command policy revision regressed from {prev:?} to {curr:?}"
                )));
            }
            if previous_policy_revision.is_some() && current_policy_revision.is_none() {
                return Err(MnesisRemindersError::Malformed(format!(
                    "command policy disappeared after revision {previous_policy_revision:?}"
                )));
            }
            previous_head = read.head;
            previous_policy_revision = current_policy_revision;

            let prepared = match self.validate_transition(&stream, &transition, read).await? {
                Ok(prepared) => prepared,
                Err(refusal) => return Ok(ReminderCommit::Refused(refusal)),
            };
            match self
                .execute_slot_write(&stream, &transition, prepared)
                .await
            {
                SlotStep::Done(outcome) => return outcome,
                SlotStep::RetryWithRead(stale_read) => pending_read = Some(stale_read),
                SlotStep::RetryFresh => {}
            }
        }
        Ok(ReminderCommit::Contended)
    }
}

impl<Backend: PolicyInbox + 'static> ReminderPort for MnesisReminders<Backend> {
    type Error = MnesisRemindersError<Backend::Error>;

    async fn load_actionable(
        &self,
        scope: &OwnedStreamScope,
        now: PersistentTimestamp,
        after: Option<&OwnedReminderKey>,
        limit: NonZeroUsize,
    ) -> Result<ActionableReminders, Self::Error> {
        let stream = self.resolve_stream(scope)?;
        let read = self
            .store
            .raw()
            .read_policy(&stream, None)
            .await
            .map_err(MnesisRemindersError::Read)?;
        let state = Self::decode_policy_state(scope, &stream, read)?;
        let candidates: Vec<CandidateRow> = self
            .scan_and_read_scope(scope, &stream, state.head, |scope_cache| {
                scope_cache
                    .rows
                    .iter()
                    .filter(|(_, row)| !row.is_complete_effective())
                    .map(|(key, row)| CandidateRow {
                        key: key.clone(),
                        row: row.clone(),
                    })
                    .collect()
            })
            .await?;

        let mut records = Vec::with_capacity(limit.get().min(candidates.len()));
        let mut next_due: Option<PersistentTimestamp> = None;
        let mut has_more = false;
        for CandidateRow { key, mut row } in candidates {
            self.sync_row_slots(scope, &stream, &key, &mut row).await?;
            let head = row
                .effective_head(key.clone())
                .map_err(MnesisRemindersError::Malformed)?;
            if let Some(due) = head.next_due_after(now) {
                next_due = Some(next_due.map_or(due, |current| current.min(due)));
                continue;
            }
            if matches!(
                head.progress(),
                OwnedReminderProgress::Cursor(ReminderCursor::Complete { .. })
            ) {
                continue;
            }
            if after.is_some_and(|cursor| &key <= cursor) {
                continue;
            }
            if records.len() >= limit.get() {
                has_more = true;
                continue;
            }
            let payload = self.resolve_payload(scope, &stream, &key, &row).await?;
            records.push(ReminderRecord::new(head, payload));
        }

        let next_cursor = if has_more {
            records.last().map(|record| record.head().key().clone())
        } else {
            None
        };
        Ok(ActionableReminders::new(
            state.authority_epoch,
            state.horizon,
            records,
            next_due,
            next_cursor,
        ))
    }

    async fn load_record(&self, key: &OwnedReminderKey) -> Result<ReminderSnapshot, Self::Error> {
        let scope = key.scope();
        let stream = self.resolve_stream(scope)?;
        let read = self
            .store
            .raw()
            .read_policy(&stream, None)
            .await
            .map_err(MnesisRemindersError::Read)?;
        let state = Self::decode_policy_state(scope, &stream, read)?;
        let cached_row = self
            .scan_and_read_scope(scope, &stream, state.head, |scope_cache| {
                scope_cache.rows.get(key).cloned()
            })
            .await?;
        let Some(mut row) = cached_row else {
            return Ok(ReminderSnapshot::new(
                state.authority_epoch,
                state.horizon,
                None,
            ));
        };
        self.sync_row_slots(scope, &stream, key, &mut row).await?;
        let record = self
            .materialize_record(scope, &stream, key.clone(), &row)
            .await?;
        Ok(ReminderSnapshot::new(
            state.authority_epoch,
            state.horizon,
            Some(record),
        ))
    }

    async fn commit_claim(
        &self,
        proposal: &ReminderClaimProposal,
    ) -> Result<ReminderCommit, Self::Error> {
        self.commit_transition(ReminderTransition::Claim(proposal))
            .await
    }

    async fn commit_consumption(
        &self,
        proposal: &ReminderConsumptionProposal,
    ) -> Result<ReminderCommit, Self::Error> {
        self.commit_transition(ReminderTransition::Consumption(proposal))
            .await
    }
}
