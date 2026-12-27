//! Native `mnesis-store` outbox persistence, canonical framing, and `OutboxPort` implementation
//! (`OUT-01`, `OUT-04`, `OUT-06`, `OUT-07`).

mod codec;

use core::fmt;
use core::num::NonZeroUsize;
use core::ops::Bound;
use core::pin::pin;
use std::collections::BTreeMap;
use std::sync::Arc;

use futures_util::TryStreamExt;
use mnesis::{ErrorId, Version};
use mnesis_store::inbox::{
    CommandCommit, CommandKey, CommandLookup, CommandOutcome, GuardedCommit, GuardedWrite,
    PolicyInbox, PolicyRead, PolicyRevision,
};
use mnesis_store::{AppendError, PersistedEnvelope, Store, StreamKey};
use parking_lot::Mutex;

use crate::ports::identity::{DeploymentId, ProtocolName};
use crate::ports::outbox::{
    ActionableOutbox, HostingEpoch, OutboxClaimWrite, OutboxCommit, OutboxPort, OutboxProgress,
    OutboxProgressWrite, OutboxRecord, OutboxRefusal, OutboxSnapshot, OutboxTime,
    OwnedDeliveryToken, OwnedOutboxHead, OwnedOutboxIntent, OwnedOutboxRoute, OwnedOutboxStamp,
    OwnedStreamScope,
};

use super::namespace::Namespace;
pub use codec::OutboxMetadataError;
use codec::{
    DecodedHead, decode_outbox_head, decode_outbox_intents_metadata, encode_outbox_head,
    outbox_head_key, validate_checkpoint_head,
};
#[cfg(all(feature = "conformance", not(bombay_layer_check)))]
pub(crate) use codec::{
    OUTBOX_DELIVERY_NAMESPACE_TAG, OUTBOX_HEAD_NAMESPACE_TAG, OUTBOX_INTENTS_EVENT_TYPE,
};
pub(crate) use codec::{
    canonical_command_with_outbox_bytes, canonical_outbox_delivery_bytes,
    encode_outbox_intents_metadata, outbox_delivery_command_id, outbox_delivery_command_key,
};

pub(super) const FAMILY_STREAM_PREFIX: &[u8] = b"bombay/durable/family/v1\0";
const LOCAL_DEPLOYMENT: &str = "local";
const MAX_CONTENTION_RETRIES: usize = 8;
const DEFAULT_MAX_CACHED_ORIGINS: usize = 1_024;

/// How a hosted aggregate maps its entity IDs onto `OwnedStreamScope` and native `StreamKey`s.
///
/// Shared by both `Mnesis` and [`MnesisOutbox`] so `entity.outbox_scope()` resolves to the
/// exact byte-for-byte native [`StreamKey`] in every hosting mode.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutboxStreamAddressing {
    /// Default single-aggregate dedicated store: scope = `("local", "", id)`, `StreamKey = id`.
    Dedicated,
    /// Dedicated store with `Hosted::family(family)`: scope = `("local", family, id)`,
    /// `StreamKey = b"bombay/durable/family/v1\0" || len_be8(family) || family || id`.
    DedicatedFamily(ProtocolName),
    /// Shared store with `Namespace` (including per-aggregate `Hosted::namespace` override):
    /// scope = `(ns.deployment, ns.family, id)`, `StreamKey = ns.stream(id)`.
    Namespaced(Namespace),
    /// Assigned store with `AssignedKeys::Existing`: scope = `(ns.deployment, ns.family, id)`,
    /// `StreamKey = id`.
    AssignedExisting {
        /// Deployment identifier of the assigned store.
        deployment: DeploymentId,
        /// Aggregate family name of the assigned store.
        family: ProtocolName,
    },
}

impl OutboxStreamAddressing {
    /// Build the canonical [`OwnedStreamScope`] for `entity_id` under this addressing mode.
    pub fn scope_for_entity_id(&self, entity_id: &[u8]) -> OwnedStreamScope {
        let (deployment, family) = self.scope_prefix();
        OwnedStreamScope::new(deployment, family, entity_id)
    }

    /// Derive the exact native [`StreamKey`] for `entity_id` under this addressing mode.
    #[must_use]
    pub fn stream_key_for_entity_id(&self, entity_id: &[u8]) -> StreamKey {
        match self {
            Self::Dedicated | Self::AssignedExisting { .. } => StreamKey::from_slice(entity_id),
            Self::DedicatedFamily(name) => {
                let family_bytes = name.as_str().as_bytes();
                let mut key = Vec::with_capacity(
                    FAMILY_STREAM_PREFIX.len()
                        + core::mem::size_of::<u64>()
                        + family_bytes.len()
                        + entity_id.len(),
                );
                key.extend_from_slice(FAMILY_STREAM_PREFIX);
                key.extend_from_slice(&(family_bytes.len() as u64).to_be_bytes());
                key.extend_from_slice(family_bytes);
                key.extend_from_slice(entity_id);
                StreamKey::from_bytes(key)
            }
            Self::Namespaced(namespace) => namespace.stream_bytes(entity_id),
        }
    }

    /// Resolve `scope` to its native [`StreamKey`] if its `(deployment, family)` matches this
    /// addressing mode, or `None` if `scope` belongs to another deployment or family.
    #[must_use]
    pub fn stream_key(&self, scope: &OwnedStreamScope) -> Option<StreamKey> {
        let (expected_deployment, expected_family) = self.scope_prefix();
        if scope.deployment() != expected_deployment || scope.family() != expected_family {
            return None;
        }
        Some(self.stream_key_for_entity_id(scope.entity_id()))
    }

    fn scope_prefix(&self) -> (&str, &str) {
        match self {
            Self::Dedicated => (LOCAL_DEPLOYMENT, ""),
            Self::DedicatedFamily(family) => (LOCAL_DEPLOYMENT, family.as_str()),
            Self::Namespaced(namespace) => {
                (namespace.deployment().as_str(), namespace.family().as_str())
            }
            Self::AssignedExisting { deployment, family } => (deployment.as_str(), family.as_str()),
        }
    }

    fn resolve_stream<StoreError>(
        &self,
        scope: &OwnedStreamScope,
    ) -> Result<StreamKey, MnesisOutboxError<StoreError>> {
        self.stream_key(scope)
            .ok_or_else(|| MnesisOutboxError::WrongScope {
                deployment: Arc::from(scope.deployment()),
                family: Arc::from(scope.family()),
            })
    }
}

/// Failure observed by [`MnesisOutbox`] while reading, decoding, or committing outbox state.
#[derive(Debug, thiserror::Error)]
pub enum MnesisOutboxError<StoreError> {
    /// Reading the native store failed.
    #[error("store read failed")]
    Read(#[source] StoreError),
    /// Committing a checkpoint failed with an uncertain I/O outcome (Law 2).
    #[error("store checkpoint commit failed with uncertain outcome")]
    Commit(#[source] AppendError<StoreError>),
    /// Queried origin scope does not match this [`MnesisOutbox`]'s addressing mode.
    #[error("outbox scope ({deployment}/{family}) does not match this MnesisOutbox addressing")]
    WrongScope {
        /// Deployment of the mismatched scope.
        deployment: Arc<str>,
        /// Family of the mismatched scope.
        family: Arc<str>,
    },
    /// Stored outbox intent metadata or checkpoint frame is corrupt or inconsistent.
    #[error("outbox metadata or checkpoint frame is malformed: {0}")]
    Malformed(String),
    /// The origin stream head regressed behind an earlier verified version.
    #[error("origin stream head regressed from {expected:?} to {actual:?}")]
    HeadRegressed {
        /// Previously observed stream head.
        expected: Option<Version>,
        /// Regressed stream head reported by the store.
        actual: Option<Version>,
    },
}

// =============================================================================
// Bounded Origin Cache
// =============================================================================

const fn is_terminal_progress(progress: OutboxProgress) -> bool {
    matches!(
        progress,
        OutboxProgress::Published(_)
            | OutboxProgress::Quarantined(_)
            | OutboxProgress::DeadLettered
    )
}

const fn is_actionable_progress(progress: OutboxProgress, now: OutboxTime) -> bool {
    match progress {
        OutboxProgress::Ready | OutboxProgress::Publishing(_) | OutboxProgress::Reconciling => true,
        OutboxProgress::RetryAt { due, .. } => due.unix_millis() <= now.unix_millis(),
        OutboxProgress::Published(_)
        | OutboxProgress::Quarantined(_)
        | OutboxProgress::DeadLettered => false,
    }
}

#[derive(Clone)]
enum CachedPayload {
    Live(Arc<[u8]>),
    Dropped,
}

#[derive(Clone)]
struct CachedEntry {
    event_version: Version,
    initial_epoch: HostingEpoch,
    route: OwnedOutboxRoute,
    payload: CachedPayload,
    head: OwnedOutboxHead,
    attempts: u32,
}

impl CachedEntry {
    fn from_intent(
        event_version: Version,
        initial_epoch: HostingEpoch,
        intent: &OwnedOutboxIntent,
    ) -> Self {
        let token = intent.token().clone();
        let route = intent.route().clone();
        let payload = CachedPayload::Live(Arc::from(intent.payload()));
        let head = OwnedOutboxHead::ready(token, initial_epoch);
        Self {
            event_version,
            initial_epoch,
            route,
            payload,
            head,
            attempts: 0,
        }
    }

    fn apply_head(&mut self, head: OwnedOutboxHead, attempts: u32) {
        if head.stamp().revision() > self.head.stamp().revision() {
            if is_terminal_progress(head.progress()) {
                self.payload = CachedPayload::Dropped;
            }
            self.head = head;
            self.attempts = attempts;
        }
    }

    fn build_record_from_live(
        &self,
        token: &OwnedDeliveryToken,
    ) -> Result<Option<OutboxRecord>, String> {
        let CachedPayload::Live(payload) = &self.payload else {
            return Ok(None);
        };
        let intent = OwnedOutboxIntent::new(token.clone(), self.route.clone(), Arc::clone(payload));
        OutboxRecord::new(intent, self.head.clone(), self.attempts)
            .map(Some)
            .map_err(|refusal| format!("stored outbox record violated invariants: {refusal:?}"))
    }
}

struct OriginCache {
    next_scan_version: Option<Version>,
    entries: BTreeMap<OwnedDeliveryToken, CachedEntry>,
    last_access: u64,
}

impl OriginCache {
    fn new(access_tick: u64) -> Self {
        Self {
            next_scan_version: Some(Version::INITIAL),
            entries: BTreeMap::new(),
            last_access: access_tick,
        }
    }

    fn has_active_entries(&self) -> bool {
        self.entries
            .values()
            .any(|entry| !is_terminal_progress(entry.head.progress()))
    }
}

struct OriginCacheState {
    origins: BTreeMap<OwnedStreamScope, OriginCache>,
    access_clock: u64,
    max_origins: usize,
}

impl OriginCacheState {
    fn new(max_origins: usize) -> Self {
        Self {
            origins: BTreeMap::new(),
            access_clock: 0,
            max_origins,
        }
    }

    fn next_tick(&mut self) -> u64 {
        self.access_clock = self.access_clock.wrapping_add(1);
        self.access_clock
    }

    fn touch_existing(&mut self, origin: &OwnedStreamScope) -> Option<&mut OriginCache> {
        let tick = self.next_tick();
        let entry = self.origins.get_mut(origin)?;
        entry.last_access = tick;
        Some(entry)
    }

    fn ensure_origin(&mut self, origin: &OwnedStreamScope) -> &mut OriginCache {
        let tick = self.next_tick();
        if !self.origins.contains_key(origin) && self.origins.len() >= self.max_origins {
            self.evict_one();
        }
        let entry = self
            .origins
            .entry(origin.clone())
            .or_insert_with(|| OriginCache::new(tick));
        entry.last_access = tick;
        entry
    }

    fn evict_one(&mut self) {
        let idle_victim = self
            .origins
            .iter()
            .filter(|(_, cache)| !cache.has_active_entries())
            .min_by_key(|(_, cache)| cache.last_access)
            .map(|(scope, _)| scope.clone());
        let victim = idle_victim.or_else(|| {
            self.origins
                .iter()
                .min_by_key(|(_, cache)| cache.last_access)
                .map(|(scope, _)| scope.clone())
        });
        if let Some(scope) = victim {
            self.origins.remove(&scope);
        }
    }
}

fn should_scan(next_scan_version: Option<Version>, stream_head: Option<Version>) -> bool {
    match (next_scan_version, stream_head) {
        (Some(next), Some(head)) => next <= head,
        _ => false,
    }
}

fn merge_next_scan_version(
    existing: Option<Version>,
    observed: Option<Version>,
) -> Option<Version> {
    match (existing, observed) {
        (None, _) | (_, None) => None,
        (Some(left), Some(right)) => Some(left.max(right)),
    }
}

struct OriginIntentMeta {
    initial_epoch: HostingEpoch,
    route: OwnedOutboxRoute,
}

struct ScannedEntry {
    token: OwnedDeliveryToken,
    entry: CachedEntry,
}

struct ScannedBatch {
    next_scan_version: Option<Version>,
    entries: Vec<ScannedEntry>,
}

struct CandidateEntry {
    token: OwnedDeliveryToken,
    entry: CachedEntry,
}

struct CheckpointProposal<'a> {
    token: &'a OwnedDeliveryToken,
    expected_epoch: HostingEpoch,
    expected_revision: u64,
    next_epoch: HostingEpoch,
    next_revision: u64,
    next_progress: OutboxProgress,
    next_attempts: u32,
}

enum RetryValidation<StoreError> {
    Continue {
        expected_policy: Option<PolicyRevision>,
        head: Option<Version>,
    },
    Refused(OutboxRefusal),
    Error(MnesisOutboxError<StoreError>),
}

enum GuardedStep<StoreError> {
    Done(Result<OutboxCommit, MnesisOutboxError<StoreError>>),
    Retry {
        expected_policy: Option<PolicyRevision>,
        head: Option<Version>,
    },
}

struct GuardedAttempt<'a> {
    stream: &'a StreamKey,
    slot_key: CommandKey,
    encoded_head: &'a CommandOutcome,
    expected_policy: Option<PolicyRevision>,
    head: Option<Version>,
}

/// Native `mnesis-store` implementation of [`OutboxPort`] over any [`PolicyInbox`] backend
/// (`InMemoryStore`, `FjallStore`, or SQL adapters).
pub struct MnesisOutbox<Backend: PolicyInbox + 'static> {
    store: Store<Backend>,
    addressing: OutboxStreamAddressing,
    cache: Mutex<OriginCacheState>,
}

impl<Backend: PolicyInbox + 'static> fmt::Debug for MnesisOutbox<Backend> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let cached_origins = {
            let guard = self.cache.lock();
            guard.origins.len()
        };
        formatter
            .debug_struct("MnesisOutbox")
            .field("addressing", &self.addressing)
            .field("cached_origins", &cached_origins)
            .finish_non_exhaustive()
    }
}

impl<Backend: PolicyInbox + 'static> MnesisOutbox<Backend> {
    /// Construct a standalone [`MnesisOutbox`] bound to `store` and `addressing`
    /// (for example after reopening a `FjallStore` from disk).
    #[must_use]
    pub fn new(store: Store<Backend>, addressing: OutboxStreamAddressing) -> Self {
        Self::with_cache_capacity(store, addressing, DEFAULT_MAX_CACHED_ORIGINS)
    }

    /// Construct a [`MnesisOutbox`] with an explicit bounded origin cache capacity.
    #[must_use]
    pub fn with_cache_capacity(
        store: Store<Backend>,
        addressing: OutboxStreamAddressing,
        max_cached_origins: usize,
    ) -> Self {
        Self {
            store,
            addressing,
            cache: Mutex::new(OriginCacheState::new(max_cached_origins.max(1))),
        }
    }

    /// Borrow the stream addressing policy owned by this outbox store.
    #[must_use]
    pub const fn addressing(&self) -> &OutboxStreamAddressing {
        &self.addressing
    }

    fn validate_scanned_entries(
        existing: &BTreeMap<OwnedDeliveryToken, CachedEntry>,
        batch: &[ScannedEntry],
    ) -> Result<(), MnesisOutboxError<Backend::Error>> {
        let mut seen = BTreeMap::new();
        for item in batch {
            if let Some(previous_version) = seen.insert(&item.token, item.entry.event_version) {
                return Err(MnesisOutboxError::Malformed(format!(
                    "duplicate outbox delivery token in scanned batch at versions {previous_version:?} and {:?}",
                    item.entry.event_version
                )));
            }
            if let Some(cached) = existing.get(&item.token)
                && cached.event_version != item.entry.event_version
            {
                return Err(MnesisOutboxError::Malformed(format!(
                    "duplicate outbox delivery token on stream at versions {:?} and {:?}",
                    cached.event_version, item.entry.event_version
                )));
            }
        }
        Ok(())
    }

    fn merge_scanned_entries(origin_cache: &mut OriginCache, scanned: ScannedBatch) {
        for ScannedEntry {
            token,
            entry: cached,
        } in scanned.entries
        {
            match origin_cache.entries.get_mut(&token) {
                Some(existing) => existing.apply_head(cached.head, cached.attempts),
                None => {
                    origin_cache.entries.insert(token, cached);
                }
            }
        }
        origin_cache.next_scan_version =
            merge_next_scan_version(origin_cache.next_scan_version, scanned.next_scan_version);
    }

    async fn scan_and_read_origin<R, F>(
        &self,
        origin: &OwnedStreamScope,
        stream: &StreamKey,
        stream_head: Option<Version>,
        mut read_fn: F,
    ) -> Result<R, MnesisOutboxError<Backend::Error>>
    where
        F: FnMut(&OriginCache) -> R,
    {
        loop {
            let from_version = {
                let mut state = self.cache.lock();
                if let Some(entry) = state.touch_existing(origin) {
                    if !should_scan(entry.next_scan_version, stream_head) {
                        return Ok(read_fn(entry));
                    }
                    entry.next_scan_version
                } else if stream_head.is_none() {
                    let entry = state.ensure_origin(origin);
                    return Ok(read_fn(entry));
                } else {
                    Some(Version::INITIAL)
                }
            };
            let Some(from_version) = from_version else {
                continue;
            };
            let scanned = self.scan_stream_from(origin, stream, from_version).await?;
            let mut state = self.cache.lock();
            let entry = state.ensure_origin(origin);
            if entry
                .next_scan_version
                .is_some_and(|existing_next| existing_next < from_version)
            {
                continue;
            }
            Self::validate_scanned_entries(&entry.entries, &scanned.entries)?;
            Self::merge_scanned_entries(entry, scanned);
            if !should_scan(entry.next_scan_version, stream_head) {
                return Ok(read_fn(entry));
            }
            return Err(MnesisOutboxError::Malformed(format!(
                "stream scan from version {} ended at {:?} before observed head {:?}",
                from_version.as_u64(),
                entry.next_scan_version.map(Version::as_u64),
                stream_head.map(Version::as_u64),
            )));
        }
    }

    async fn scan_stream_from(
        &self,
        origin: &OwnedStreamScope,
        stream: &StreamKey,
        from_version: Version,
    ) -> Result<ScannedBatch, MnesisOutboxError<Backend::Error>> {
        let event_stream = self
            .store
            .raw()
            .read_stream(stream, from_version)
            .await
            .map_err(MnesisOutboxError::Read)?;
        let mut event_stream = pin!(event_stream);
        let mut next_scan_version = Some(from_version);
        let mut entries = Vec::new();
        while let Some(envelope) = event_stream
            .try_next()
            .await
            .map_err(MnesisOutboxError::Read)?
        {
            let version = envelope.version();
            next_scan_version = version.next();
            Self::extract_envelope_intents(origin, &envelope, &mut entries)?;
        }
        Ok(ScannedBatch {
            next_scan_version,
            entries,
        })
    }

    fn extract_envelope_intents(
        origin: &OwnedStreamScope,
        envelope: &PersistedEnvelope,
        out: &mut Vec<ScannedEntry>,
    ) -> Result<(), MnesisOutboxError<Backend::Error>> {
        let Some(meta) = envelope.metadata() else {
            return Ok(());
        };
        let Some(decoded) =
            decode_outbox_intents_metadata(meta, origin).map_err(MnesisOutboxError::Malformed)?
        else {
            return Ok(());
        };
        let version = envelope.version();
        for intent in decoded.intents {
            let token = intent.token().clone();
            let cached = CachedEntry::from_intent(version, decoded.epoch, &intent);
            out.push(ScannedEntry {
                token,
                entry: cached,
            });
        }
        Ok(())
    }

    async fn lookup_head_slot(
        &self,
        stream: &StreamKey,
        token: &OwnedDeliveryToken,
        route: &OwnedOutboxRoute,
        revision: u64,
    ) -> Result<Option<DecodedHead>, MnesisOutboxError<Backend::Error>> {
        let key = outbox_head_key(stream, token, revision);
        let lookup = self
            .store
            .raw()
            .lookup_command(stream, key)
            .await
            .map_err(MnesisOutboxError::Read)?;
        match lookup {
            CommandLookup::Missing => Ok(None),
            CommandLookup::FingerprintMismatch => Err(MnesisOutboxError::Malformed(format!(
                "outbox checkpoint slot fingerprint mismatch at revision {revision}"
            ))),
            CommandLookup::Recorded(recorded) => {
                let decoded = decode_outbox_head(&recorded.outcome, revision)
                    .map_err(MnesisOutboxError::Malformed)?;
                if !route.supports(decoded.progress) {
                    return Err(MnesisOutboxError::Malformed(format!(
                        "outbox checkpoint progress {:?} at revision {revision} is incompatible with route",
                        decoded.progress
                    )));
                }
                Ok(Some(decoded))
            }
        }
    }

    /// Advance a cached intent's head monotonically using overflow-safe exponential doubling +
    /// binary search (`O(log R)` cold start, 1 lookup in steady state).
    async fn sync_entry_head(
        &self,
        origin: &OwnedStreamScope,
        stream: &StreamKey,
        token: &OwnedDeliveryToken,
        route: &OwnedOutboxRoute,
        base_revision: u64,
    ) -> Result<Option<DecodedHead>, MnesisOutboxError<Backend::Error>> {
        let Some(first_probe) = base_revision.checked_add(1) else {
            return Ok(None);
        };
        let Some(mut best) = self
            .lookup_head_slot(stream, token, route, first_probe)
            .await?
        else {
            return Ok(None);
        };
        let mut low = first_probe;
        let mut step = 1u64;
        while low < u64::MAX {
            let next_probe = low.saturating_add(step);
            if next_probe == low {
                break;
            }
            if let Some(found) = self
                .lookup_head_slot(stream, token, route, next_probe)
                .await?
            {
                low = next_probe;
                best = found;
                step = step.saturating_mul(2);
            } else {
                let mut high = next_probe;
                while low + 1 < high {
                    let mid = low + (high - low) / 2;
                    if let Some(found) = self.lookup_head_slot(stream, token, route, mid).await? {
                        low = mid;
                        best = found;
                    } else {
                        high = mid;
                    }
                }
                break;
            }
        }
        let next_head = best.to_owned_head(token.clone());
        {
            let mut state = self.cache.lock();
            if let Some(origin_cache) = state.origins.get_mut(origin)
                && let Some(entry) = origin_cache.entries.get_mut(token)
            {
                entry.apply_head(next_head, best.attempts);
            }
        }
        Ok(Some(best))
    }

    async fn reload_terminal_intent(
        &self,
        origin: &OwnedStreamScope,
        stream: &StreamKey,
        token: &OwnedDeliveryToken,
        event_version: Version,
    ) -> Result<OwnedOutboxIntent, MnesisOutboxError<Backend::Error>> {
        let event_stream = self
            .store
            .raw()
            .read_stream(stream, event_version)
            .await
            .map_err(MnesisOutboxError::Read)?;
        let mut event_stream = pin!(event_stream);
        let Some(envelope) = event_stream
            .try_next()
            .await
            .map_err(MnesisOutboxError::Read)?
        else {
            return Err(MnesisOutboxError::Malformed(format!(
                "missing event at version {} for cached outbox intent",
                event_version.as_u64()
            )));
        };
        if envelope.version() != event_version {
            return Err(MnesisOutboxError::Malformed(format!(
                "expected event version {}, got {}",
                event_version.as_u64(),
                envelope.version().as_u64()
            )));
        }
        let meta = envelope.metadata().ok_or_else(|| {
            MnesisOutboxError::Malformed(format!(
                "event version {} missing outbox metadata",
                event_version.as_u64()
            ))
        })?;
        let batch = decode_outbox_intents_metadata(meta, origin)
            .map_err(MnesisOutboxError::Malformed)?
            .ok_or_else(|| {
                MnesisOutboxError::Malformed(format!(
                    "event version {} does not carry outbox-intents metadata",
                    event_version.as_u64()
                ))
            })?;
        batch
            .intents
            .into_iter()
            .find(|intent| intent.token() == token)
            .ok_or_else(|| {
                MnesisOutboxError::Malformed(format!(
                    "event version {} did not contain expected outbox token",
                    event_version.as_u64()
                ))
            })
    }

    fn validate_retry_read(
        next_epoch: HostingEpoch,
        previous_head: Option<Version>,
        read: PolicyRead<Backend::AllPosition>,
    ) -> RetryValidation<Backend::Error> {
        let observed_epoch = read.epoch.map(HostingEpoch::new);
        if let Err(mismatch) = next_epoch.check(observed_epoch) {
            return RetryValidation::Refused(OutboxRefusal::EpochFenced(mismatch));
        }
        if read.head < previous_head {
            return RetryValidation::Error(MnesisOutboxError::HeadRegressed {
                expected: previous_head,
                actual: read.head,
            });
        }
        match read.command {
            Some(CommandLookup::Missing) => RetryValidation::Continue {
                expected_policy: read.policy.map(|policy| policy.revision),
                head: read.head,
            },
            Some(CommandLookup::Recorded(_)) => {
                RetryValidation::Refused(OutboxRefusal::SupersededWrite)
            }
            Some(CommandLookup::FingerprintMismatch) => RetryValidation::Error(
                MnesisOutboxError::Malformed("outbox checkpoint slot fingerprint mismatch".into()),
            ),
            None => RetryValidation::Error(MnesisOutboxError::Malformed(
                "store omitted requested outbox checkpoint lookup".into(),
            )),
        }
    }

    async fn verify_predecessor(
        &self,
        origin: &OwnedStreamScope,
        stream: &StreamKey,
        stream_head: Option<Version>,
        proposal: &CheckpointProposal<'_>,
    ) -> Result<Result<(), OutboxRefusal>, MnesisOutboxError<Backend::Error>> {
        let Some(meta) = self
            .scan_and_read_origin(origin, stream, stream_head, |cache| {
                cache
                    .entries
                    .get(proposal.token)
                    .map(|entry| OriginIntentMeta {
                        initial_epoch: entry.initial_epoch,
                        route: entry.route.clone(),
                    })
            })
            .await?
        else {
            return Ok(Err(OutboxRefusal::WrongIntent));
        };
        if !meta.route.supports(proposal.next_progress) {
            return Ok(Err(OutboxRefusal::InvalidProgress {
                progress: proposal.next_progress,
            }));
        }
        if proposal.expected_revision == 0 {
            if meta.initial_epoch != proposal.expected_epoch {
                return Ok(Err(OutboxRefusal::SupersededWrite));
            }
            return Ok(Ok(()));
        }
        let Some(prev) = self
            .lookup_head_slot(
                stream,
                proposal.token,
                &meta.route,
                proposal.expected_revision,
            )
            .await?
        else {
            return Ok(Err(OutboxRefusal::SupersededWrite));
        };
        if prev.epoch != proposal.expected_epoch
            || prev.revision != proposal.expected_revision
            || is_terminal_progress(prev.progress)
        {
            return Ok(Err(OutboxRefusal::SupersededWrite));
        }
        if proposal.next_attempts < prev.attempts {
            return Ok(Err(OutboxRefusal::InvalidProgress {
                progress: proposal.next_progress,
            }));
        }
        Ok(Ok(()))
    }

    async fn materialize_record(
        &self,
        origin: &OwnedStreamScope,
        stream: &StreamKey,
        token: &OwnedDeliveryToken,
        entry: CachedEntry,
    ) -> Result<OutboxRecord, MnesisOutboxError<Backend::Error>> {
        if let Some(record) = entry
            .build_record_from_live(token)
            .map_err(MnesisOutboxError::Malformed)?
        {
            return Ok(record);
        }
        let intent = self
            .reload_terminal_intent(origin, stream, token, entry.event_version)
            .await?;
        OutboxRecord::new(intent, entry.head, entry.attempts).map_err(|refusal| {
            MnesisOutboxError::Malformed(format!(
                "stored outbox record violated invariants: {refusal:?}"
            ))
        })
    }

    fn record_applied_in_cache(&self, proposal: &CheckpointProposal<'_>) {
        let origin = proposal.token.origin_scope();
        let applied_head = OwnedOutboxHead::new(
            OwnedOutboxStamp::new(
                proposal.token.clone(),
                proposal.next_epoch,
                proposal.next_revision,
            ),
            proposal.next_progress,
        );
        let mut state = self.cache.lock();
        if let Some(origin_cache) = state.origins.get_mut(origin)
            && let Some(entry) = origin_cache.entries.get_mut(proposal.token)
        {
            entry.apply_head(applied_head, proposal.next_attempts);
        }
    }

    async fn execute_guarded_step(
        &self,
        proposal: &CheckpointProposal<'_>,
        attempt: GuardedAttempt<'_>,
    ) -> GuardedStep<Backend::Error> {
        let write = GuardedWrite {
            key: attempt.slot_key,
            epoch: proposal.next_epoch.get(),
            expected: attempt.head,
            events: None,
            record: Some(attempt.encoded_head.clone()),
        };
        match self
            .store
            .raw()
            .commit_guarded(attempt.stream, attempt.expected_policy, write)
            .await
        {
            Ok(GuardedCommit::Checked(CommandCommit::Committed(_))) => {
                self.record_applied_in_cache(proposal);
                GuardedStep::Done(Ok(OutboxCommit::Applied))
            }
            Ok(GuardedCommit::Checked(CommandCommit::StaleAuthority { current })) => {
                let observed = current.map(HostingEpoch::new);
                match proposal.next_epoch.check(observed) {
                    Err(mismatch) => GuardedStep::Done(Ok(OutboxCommit::Refused(
                        OutboxRefusal::EpochFenced(mismatch),
                    ))),
                    Ok(()) => GuardedStep::Done(Err(MnesisOutboxError::Malformed(
                        "store reported StaleAuthority with the offered hosting epoch".to_owned(),
                    ))),
                }
            }
            Ok(GuardedCommit::Checked(CommandCommit::Replayed(_))) => {
                GuardedStep::Done(Ok(OutboxCommit::Refused(OutboxRefusal::SupersededWrite)))
            }
            Ok(GuardedCommit::Checked(CommandCommit::FingerprintMismatch)) => {
                GuardedStep::Done(Err(MnesisOutboxError::Malformed(
                    "outbox checkpoint slot fingerprint mismatch on commit".to_owned(),
                )))
            }
            Ok(GuardedCommit::HeadRegressed { actual }) => {
                if actual < attempt.head {
                    GuardedStep::Done(Err(MnesisOutboxError::HeadRegressed {
                        expected: attempt.head,
                        actual,
                    }))
                } else {
                    GuardedStep::Done(Err(MnesisOutboxError::Malformed(format!(
                        "store reported contradictory HeadRegressed (expected {:?}, actual {:?})",
                        attempt.head, actual
                    ))))
                }
            }
            Ok(GuardedCommit::StalePolicy(stale_read)) => {
                let current_policy = stale_read.policy.as_ref().map(|policy| policy.revision);
                let unchanged_or_regressed = match (attempt.expected_policy, current_policy) {
                    (Some(expected), Some(current)) => current.get() <= expected.get(),
                    (None, None) => true,
                    _ => false,
                };
                if unchanged_or_regressed {
                    return GuardedStep::Done(Err(MnesisOutboxError::Malformed(format!(
                        "store reported StalePolicy without advancing revision (expected {:?}, current {:?})",
                        attempt.expected_policy, current_policy
                    ))));
                }
                Self::retry_from_read(proposal.next_epoch, attempt.head, stale_read)
            }
            Err(AppendError::Conflict {
                stream_id,
                expected,
                actual,
            }) => {
                self.handle_conflict_step(proposal.next_epoch, attempt, stream_id, expected, actual)
                    .await
            }
            Err(other) => GuardedStep::Done(Err(MnesisOutboxError::Commit(other))),
        }
    }

    fn retry_from_read(
        next_epoch: HostingEpoch,
        previous_head: Option<Version>,
        read: PolicyRead<Backend::AllPosition>,
    ) -> GuardedStep<Backend::Error> {
        match Self::validate_retry_read(next_epoch, previous_head, read) {
            RetryValidation::Continue {
                expected_policy,
                head,
            } => GuardedStep::Retry {
                expected_policy,
                head,
            },
            RetryValidation::Refused(refusal) => {
                GuardedStep::Done(Ok(OutboxCommit::Refused(refusal)))
            }
            RetryValidation::Error(cause) => GuardedStep::Done(Err(cause)),
        }
    }

    async fn handle_conflict_step(
        &self,
        next_epoch: HostingEpoch,
        attempt: GuardedAttempt<'_>,
        stream_id: ErrorId,
        expected: Option<Version>,
        actual: Option<Version>,
    ) -> GuardedStep<Backend::Error> {
        if expected != attempt.head
            || stream_id != ErrorId::from_display(attempt.stream)
            || (actual == attempt.head && actual.is_some())
        {
            return GuardedStep::Done(Err(MnesisOutboxError::Malformed(format!(
                "contradictory Conflict reply for stream {stream_id}: submitted {:?}, expected {:?}, actual {:?}",
                attempt.head, expected, actual
            ))));
        }
        if actual.is_some() && actual < attempt.head {
            return GuardedStep::Done(Err(MnesisOutboxError::HeadRegressed {
                expected: attempt.head,
                actual,
            }));
        }
        if let Some(actual_head) = actual {
            return GuardedStep::Retry {
                expected_policy: attempt.expected_policy,
                head: Some(actual_head),
            };
        }
        match self
            .store
            .raw()
            .read_policy(attempt.stream, Some(attempt.slot_key))
            .await
        {
            Ok(reread) => Self::retry_from_read(next_epoch, attempt.head, reread),
            Err(cause) => GuardedStep::Done(Err(MnesisOutboxError::Read(cause))),
        }
    }

    async fn commit_checkpoint(
        &self,
        proposal: CheckpointProposal<'_>,
    ) -> Result<OutboxCommit, MnesisOutboxError<Backend::Error>> {
        let origin = proposal.token.origin_scope();
        let Some(stream) = self.addressing.stream_key(origin) else {
            return Ok(OutboxCommit::Refused(OutboxRefusal::WrongAuthorityScope));
        };
        if proposal.expected_revision.checked_add(1) != Some(proposal.next_revision) {
            return Ok(OutboxCommit::Refused(OutboxRefusal::SupersededWrite));
        }
        if validate_checkpoint_head(
            proposal.next_revision,
            proposal.next_progress,
            proposal.next_attempts,
        )
        .is_err()
        {
            return Ok(OutboxCommit::Refused(OutboxRefusal::InvalidProgress {
                progress: proposal.next_progress,
            }));
        }
        let slot_key = outbox_head_key(&stream, proposal.token, proposal.next_revision);
        let encoded_head = encode_outbox_head(
            proposal.next_epoch,
            proposal.next_revision,
            proposal.next_progress,
            proposal.next_attempts,
        )
        .map_err(MnesisOutboxError::Malformed)?;

        let initial_read = self
            .store
            .raw()
            .read_policy(&stream, Some(slot_key))
            .await
            .map_err(MnesisOutboxError::Read)?;
        let (mut expected_policy, mut head) =
            match Self::validate_retry_read(proposal.next_epoch, None, initial_read) {
                RetryValidation::Continue {
                    expected_policy,
                    head,
                } => (expected_policy, head),
                RetryValidation::Refused(refusal) => return Ok(OutboxCommit::Refused(refusal)),
                RetryValidation::Error(cause) => return Err(cause),
            };

        if let Err(refusal) = self
            .verify_predecessor(origin, &stream, head, &proposal)
            .await?
        {
            return Ok(OutboxCommit::Refused(refusal));
        }

        for _ in 0..MAX_CONTENTION_RETRIES {
            let attempt = GuardedAttempt {
                stream: &stream,
                slot_key,
                encoded_head: &encoded_head,
                expected_policy,
                head,
            };
            match self.execute_guarded_step(&proposal, attempt).await {
                GuardedStep::Done(outcome) => return outcome,
                GuardedStep::Retry {
                    expected_policy: next_policy,
                    head: next_head,
                } => {
                    expected_policy = next_policy;
                    head = next_head;
                }
            }
        }
        Ok(OutboxCommit::Contended)
    }
}

impl<Backend: PolicyInbox + 'static> OutboxPort for MnesisOutbox<Backend> {
    type Error = MnesisOutboxError<Backend::Error>;

    async fn load_actionable(
        &self,
        origin: &OwnedStreamScope,
        now: OutboxTime,
        after: Option<&OwnedDeliveryToken>,
        limit: NonZeroUsize,
    ) -> Result<ActionableOutbox, Self::Error> {
        let stream = self.addressing.resolve_stream(origin)?;
        let read = self
            .store
            .raw()
            .read_policy(&stream, None)
            .await
            .map_err(MnesisOutboxError::Read)?;
        let authority_epoch = read.epoch.map(HostingEpoch::new);
        let candidates: Vec<CandidateEntry> = self
            .scan_and_read_origin(origin, &stream, read.head, |origin_cache| {
                let start = after.map_or(Bound::Unbounded, Bound::Excluded);
                origin_cache
                    .entries
                    .range::<OwnedDeliveryToken, _>((start, Bound::Unbounded))
                    .filter(|(_, entry)| !is_terminal_progress(entry.head.progress()))
                    .map(|(token, entry)| CandidateEntry {
                        token: token.clone(),
                        entry: entry.clone(),
                    })
                    .collect()
            })
            .await?;

        let mut records = Vec::with_capacity(limit.get().min(candidates.len()));
        let mut has_more = false;
        for CandidateEntry { token, mut entry } in candidates {
            let cached_rev = entry.head.stamp().revision();
            if let Some(synced) = self
                .sync_entry_head(origin, &stream, &token, &entry.route, cached_rev)
                .await?
            {
                entry.apply_head(synced.to_owned_head(token.clone()), synced.attempts);
            }
            if !is_actionable_progress(entry.head.progress(), now) {
                continue;
            }
            if records.len() >= limit.get() {
                has_more = true;
                break;
            }
            let record = self
                .materialize_record(origin, &stream, &token, entry)
                .await?;
            records.push(record);
        }
        let next_cursor = if has_more {
            records.last().map(|record| record.intent().token().clone())
        } else {
            None
        };
        Ok(ActionableOutbox::new(authority_epoch, records, next_cursor))
    }

    async fn load_record(&self, token: &OwnedDeliveryToken) -> Result<OutboxSnapshot, Self::Error> {
        let origin = token.origin_scope();
        let stream = self.addressing.resolve_stream(origin)?;
        let read = self
            .store
            .raw()
            .read_policy(&stream, None)
            .await
            .map_err(MnesisOutboxError::Read)?;
        let authority_epoch = read.epoch.map(HostingEpoch::new);
        let cached_entry = self
            .scan_and_read_origin(origin, &stream, read.head, |origin_cache| {
                origin_cache.entries.get(token).cloned()
            })
            .await?;
        let Some(mut entry) = cached_entry else {
            return Ok(OutboxSnapshot::new(authority_epoch, None));
        };
        if !is_terminal_progress(entry.head.progress())
            && let Some(synced) = self
                .sync_entry_head(
                    origin,
                    &stream,
                    token,
                    &entry.route,
                    entry.head.stamp().revision(),
                )
                .await?
        {
            entry.apply_head(synced.to_owned_head(token.clone()), synced.attempts);
        }
        let record = self
            .materialize_record(origin, &stream, token, entry)
            .await?;
        Ok(OutboxSnapshot::new(authority_epoch, Some(record)))
    }

    async fn commit_claim(&self, write: &OutboxClaimWrite) -> Result<OutboxCommit, Self::Error> {
        self.commit_checkpoint(CheckpointProposal {
            token: write.token(),
            expected_epoch: write.expected_epoch(),
            expected_revision: write.expected_revision(),
            next_epoch: write.next_epoch(),
            next_revision: write.next_revision(),
            next_progress: write.next_progress(),
            next_attempts: write.next_attempts(),
        })
        .await
    }

    async fn commit_progress(
        &self,
        write: &OutboxProgressWrite,
    ) -> Result<OutboxCommit, Self::Error> {
        self.commit_checkpoint(CheckpointProposal {
            token: write.token(),
            expected_epoch: write.expected_epoch(),
            expected_revision: write.expected_revision(),
            next_epoch: write.next_epoch(),
            next_revision: write.next_revision(),
            next_progress: write.next_progress(),
            next_attempts: write.attempts(),
        })
        .await
    }
}
