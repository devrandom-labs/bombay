//! Generic, stream-agnostic fault-injected `PolicyInbox` negative store wrappers
//! proving every durable conformance law catches its guarded storage defect.

use core::fmt;
use core::num::NonZeroU64;
use core::pin::{Pin, pin};
use core::task::{Context, Poll};
use std::borrow::Cow;
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use futures_util::{Stream, TryStreamExt};
use mnesis::Version;
use mnesis_store::envelope::{EnvelopeError, ForDecodeError};
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandOutcome,
    CommandReceipt, CommandWrite, GuardedCommit, GuardedWrite, PolicyChange, PolicyInbox,
    PolicyRead, PolicyRevision, PolicyValue, Recording,
};
use mnesis_store::wire;
use mnesis_store::{
    AppendError, PendingBatch, PendingEnvelope, PersistedEnvelope, RawEventStore, SchemaVersion,
    StreamKey, pending_envelope,
};
use parking_lot::Mutex;

use crate::durable::outbox::{
    OUTBOX_DELIVERY_NAMESPACE_TAG, OUTBOX_HEAD_NAMESPACE_TAG, OUTBOX_INTENTS_EVENT_TYPE,
};
use crate::durable::reminder::REMINDER_MUTATIONS_EVENT_TYPE;

use super::{DurableFixture, DurableInstance, DurableLaw};

/// Single-defect storage fault injected by [`FaultyDurableFixture`] to prove
/// every durable conformance law catches its guarded violation.
#[must_use]
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum FaultMode {
    /// Sets `write.events = None` in `commit_guarded`, recording the receipt without events (`DUR-05`).
    SplitReceiptDropEvents,
    /// Commits only the first event of a multi-event batch while reporting the full batch version (`DUR-05`).
    PartialBatchDropTailEvent,
    /// Strips `write.record = None` in `commit_guarded`, appending events without a receipt (`DUR-05`).
    SplitEventsDropReceipt,
    /// Zeroes `CommandKey::fingerprint` on `lookup_command`, `read_policy`, `commit_command`, and `commit_guarded` (`DUR-07`).
    IgnoreFingerprintMismatch,
    /// Intercepts `commit_guarded` to re-key previously committed `0x00` ordinary command IDs
    /// (preserving tag `0x00` and `id[31] & 1 == 0`) so write-path retries double-apply instead
    /// of replaying (`DUR-05`, `DUR-07`).
    DuplicateWriteOnRetry,
    /// Allocates and retains a brand-new empty `Fixture::Instance` on the 2nd+ `open()` (`DUR-09`).
    VolatileReopen,
    /// Rewrites `schema_version > 1` envelopes back to `SchemaVersion::INITIAL` on `read_stream` via
    /// `PersistedEnvelope::for_transformed_decode`, masking future schemas (`DUR-10`).
    MaskFutureSchema,
    /// Clones `write`'s fields before `commit_guarded` and retries `StaleAuthority` under the store's
    /// current epoch instead of fencing (`DUR-13`, `PLACE-07`).
    AcceptStaleEpoch,
    /// Drops the tail event on `read_stream` when a stream with `>= 2` events is rehydrated (`DUR-17`).
    DropLatestEventOnRehydrate,
    /// Once a stream reaches committed `version >= 2`, returns a lagged head/stream missing the newest event (`DUR-18`).
    LaggingReadAfterCommit,
    /// Omits the most recently appended event from `read_all`, violating the `$all` RYW barrier (`DUR-18`).
    OmitLatestFromReadAll,
    /// Rebuilds `PendingEnvelope`s stripping `"bombay.durable.outbox-intents"` metadata via `wire::decode_frame` (`OUT-01`).
    StripOutboxMetadata,
    /// Silently drops `0x02` (`events: None`) outbox checkpoint slot writes while returning `Committed` (`OUT-04`).
    DropOutboxCheckpoint,
    /// Intercepts both `read_policy` (returning `Missing` for seen `0x03` keys) and `commit_guarded`
    /// (re-keying `write.key.id` preserving `id[0] == 0x03`) so duplicate recipient deliveries re-apply (`OUT-05`).
    SkipRecipientOutboxDedup,
    /// Rebuilds `PendingEnvelope`s stripping `"bombay.durable.reminder-mutations"` metadata via `wire::decode_frame` (`REM-02`).
    StripReminderMetadata,
}

impl FaultMode {
    /// Every supported single-defect fault mode.
    pub const ALL: [Self; 15] = [
        Self::SplitReceiptDropEvents,
        Self::PartialBatchDropTailEvent,
        Self::SplitEventsDropReceipt,
        Self::IgnoreFingerprintMismatch,
        Self::DuplicateWriteOnRetry,
        Self::VolatileReopen,
        Self::MaskFutureSchema,
        Self::AcceptStaleEpoch,
        Self::DropLatestEventOnRehydrate,
        Self::LaggingReadAfterCommit,
        Self::OmitLatestFromReadAll,
        Self::StripOutboxMetadata,
        Self::DropOutboxCheckpoint,
        Self::SkipRecipientOutboxDedup,
        Self::StripReminderMetadata,
    ];

    /// The exact conformance law(s) guaranteed to reject a store exhibiting this fault.
    #[must_use]
    pub const fn targeted_laws(self) -> &'static [DurableLaw] {
        match self {
            Self::SplitReceiptDropEvents
            | Self::PartialBatchDropTailEvent
            | Self::SplitEventsDropReceipt => &[DurableLaw::Dur05AtomicBatch],
            Self::IgnoreFingerprintMismatch => &[DurableLaw::Dur07ConflictAndUncertainty],
            Self::DuplicateWriteOnRetry => &[
                DurableLaw::Dur05AtomicBatch,
                DurableLaw::Dur07ConflictAndUncertainty,
            ],
            Self::VolatileReopen => &[DurableLaw::Dur09CrashReopenRecovery],
            Self::MaskFutureSchema => &[DurableLaw::Dur10SchemaUpcastAndQuarantine],
            Self::AcceptStaleEpoch => &[
                DurableLaw::Dur13StaleEpochFencing,
                DurableLaw::Place07AssignedEpochFencing,
            ],
            Self::DropLatestEventOnRehydrate => &[DurableLaw::Dur17SnapshotAndWakeSurvival],
            Self::LaggingReadAfterCommit | Self::OmitLatestFromReadAll => {
                &[DurableLaw::Dur18PostCommitReadYourWrites]
            }
            Self::StripOutboxMetadata => &[DurableLaw::Out01AtomicOutboxIntents],
            Self::DropOutboxCheckpoint => &[DurableLaw::Out04CrashSafeOutboxCheckpoints],
            Self::SkipRecipientOutboxDedup => &[DurableLaw::Out05RecipientOutboxDeduplication],
            Self::StripReminderMetadata => &[DurableLaw::Rem02AtomicReminderMutations],
        }
    }
}

/// Preserved typed error returned by [`FaultyPolicyInbox`].
///
/// Boxing `Inner` keeps `Result<_, FaultyStoreError<StoreError>>` compact on the stack
/// even when the wrapped backend error is large (such as `FjallError`).
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum FaultyStoreError<StoreError> {
    /// Underlying backend store operation failed (cause preserved without erasure).
    #[error("inner store failed: {0}")]
    Inner(#[source] Box<StoreError>),
    /// Fault wrapper failed to rebuild a pending event envelope.
    #[error("fault wrapper failed to rebuild event envelope")]
    Envelope(#[source] EnvelopeError),
    /// Fault wrapper failed to transform a persisted envelope.
    #[error("fault wrapper failed to transform persisted envelope")]
    Transform(#[source] ForDecodeError),
    /// Inner store returned an unrecognized `AppendError` variant (preserved without erasure).
    #[error("unexpected append error from inner store: {0}")]
    OtherAppend(#[source] Box<AppendError<StoreError>>),
}

/// Concrete `Send + Sync + Unpin + 'static` stream returned by [`FaultyPolicyInbox::read_stream`].
pub struct FaultyEventStream<StoreError> {
    items: VecDeque<Result<PersistedEnvelope, FaultyStoreError<StoreError>>>,
}

impl<StoreError> Unpin for FaultyEventStream<StoreError> {}

impl<StoreError> fmt::Debug for FaultyEventStream<StoreError> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FaultyEventStream")
            .field("remaining", &self.items.len())
            .finish()
    }
}

impl<StoreError> Stream for FaultyEventStream<StoreError> {
    type Item = Result<PersistedEnvelope, FaultyStoreError<StoreError>>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.items.pop_front())
    }
}

/// Named internal item avoiding tuple fields inside [`FaultyAllStream`].
struct FaultyAllItem<Position> {
    position: Position,
    stream: StreamKey,
    envelope: PersistedEnvelope,
}

/// Concrete `Send + Sync + Unpin + 'static` stream returned by [`FaultyPolicyInbox::read_all`].
pub struct FaultyAllStream<Position, StoreError> {
    items: VecDeque<Result<FaultyAllItem<Position>, FaultyStoreError<StoreError>>>,
}

impl<Position, StoreError> Unpin for FaultyAllStream<Position, StoreError> {}

impl<Position, StoreError> fmt::Debug for FaultyAllStream<Position, StoreError> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FaultyAllStream")
            .field("remaining", &self.items.len())
            .finish()
    }
}

impl<Position, StoreError> Stream for FaultyAllStream<Position, StoreError> {
    type Item = Result<(Position, StreamKey, PersistedEnvelope), FaultyStoreError<StoreError>>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(
            self.items
                .pop_front()
                .map(|entry| entry.map(|item| (item.position, item.stream, item.envelope))),
        )
    }
}

#[derive(Clone, Eq, PartialEq, Hash)]
struct SeenCommandKey {
    stream: StreamKey,
    id: [u8; 32],
    fingerprint: [u8; 32],
}

struct FaultLedgerState {
    seen: HashSet<SeenCommandKey>,
    rekey_nonce: u64,
}

struct FaultLedger {
    state: Mutex<FaultLedgerState>,
}

impl FaultLedger {
    fn new() -> Self {
        Self {
            state: Mutex::new(FaultLedgerState {
                seen: HashSet::new(),
                rekey_nonce: 0,
            }),
        }
    }

    fn contains(&self, stream: &StreamKey, command_key: CommandKey) -> bool {
        let key = SeenCommandKey {
            stream: stream.clone(),
            id: command_key.id,
            fingerprint: command_key.fingerprint,
        };
        let state = self.state.lock();
        state.seen.contains(&key)
    }

    fn record_committed(&self, stream: &StreamKey, command_key: CommandKey) {
        let key = SeenCommandKey {
            stream: stream.clone(),
            id: command_key.id,
            fingerprint: command_key.fingerprint,
        };
        let mut state = self.state.lock();
        state.seen.insert(key);
    }

    /// Re-key a previously committed command ID by masking bytes `1..8` with a monotonic
    /// nonzero 56-bit counter, preserving both `id[0]` (namespace tag) and `id[31] & 1`.
    fn rekey_if_seen(&self, stream: &StreamKey, command_key: CommandKey) -> [u8; 32] {
        let mut id = command_key.id;
        let key = SeenCommandKey {
            stream: stream.clone(),
            id,
            fingerprint: command_key.fingerprint,
        };
        let mut state = self.state.lock();
        if !state.seen.contains(&key) {
            return id;
        }
        let next_nonce = state.rekey_nonce.wrapping_add(1);
        let nonce = if next_nonce.trailing_zeros() >= 56 {
            1
        } else {
            next_nonce
        };
        state.rekey_nonce = nonce;
        let nonce_bytes = nonce.to_be_bytes();
        for offset in 1..8 {
            id[offset] ^= nonce_bytes[offset];
        }
        id
    }
}

/// Generic `PolicyInbox` decorator injecting one deterministic [`FaultMode`] over
/// any underlying backend without hard-coding entity IDs or duplicating store logic.
pub struct FaultyPolicyInbox<Backend> {
    inner: Backend,
    fault: FaultMode,
    ledger: Arc<FaultLedger>,
}

impl<Backend: Clone> Clone for FaultyPolicyInbox<Backend> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            fault: self.fault,
            ledger: Arc::clone(&self.ledger),
        }
    }
}

impl<Backend> fmt::Debug for FaultyPolicyInbox<Backend> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FaultyPolicyInbox")
            .field("fault", &self.fault)
            .finish_non_exhaustive()
    }
}

impl<Backend> FaultyPolicyInbox<Backend> {
    /// Wrap a backend with a standalone [`FaultMode`] decorator.
    #[must_use]
    pub fn new(inner: Backend, fault: FaultMode) -> Self {
        Self {
            inner,
            fault,
            ledger: Arc::new(FaultLedger::new()),
        }
    }

    fn with_ledger(inner: Backend, fault: FaultMode, ledger: Arc<FaultLedger>) -> Self {
        Self {
            inner,
            fault,
            ledger,
        }
    }

    /// Configured fault injected by this wrapper.
    pub const fn fault(&self) -> FaultMode {
        self.fault
    }

    /// Borrow the underlying backend.
    #[must_use]
    pub const fn inner(&self) -> &Backend {
        &self.inner
    }
}

const fn zero_fingerprint(mut key: CommandKey) -> CommandKey {
    key.fingerprint = [0; 32];
    key
}

const fn is_ordinary_command_id(id: &[u8; 32]) -> bool {
    id[0] == 0x00 && (id[31] & 1) == 0
}

const fn is_recipient_outbox_delivery_id(id: &[u8; 32]) -> bool {
    id[0] == OUTBOX_DELIVERY_NAMESPACE_TAG
}

const fn matches_dedup_fault(fault: FaultMode, id: &[u8; 32]) -> bool {
    match fault {
        FaultMode::DuplicateWriteOnRetry => is_ordinary_command_id(id),
        FaultMode::SkipRecipientOutboxDedup => is_recipient_outbox_delivery_id(id),
        _ => false,
    }
}

const fn metadata_tag_to_strip(fault: FaultMode) -> Option<&'static str> {
    match fault {
        FaultMode::StripOutboxMetadata => Some(OUTBOX_INTENTS_EVENT_TYPE),
        FaultMode::StripReminderMetadata => Some(REMINDER_MUTATIONS_EVENT_TYPE),
        _ => None,
    }
}

fn map_append_error<StoreError>(
    err: AppendError<StoreError>,
) -> AppendError<FaultyStoreError<StoreError>> {
    match err {
        AppendError::Conflict {
            stream_id,
            expected,
            actual,
        } => AppendError::Conflict {
            stream_id,
            expected,
            actual,
        },
        AppendError::Store(cause) => AppendError::Store(FaultyStoreError::Inner(Box::new(cause))),
        other => AppendError::Store(FaultyStoreError::OtherAppend(Box::new(other))),
    }
}

fn should_strip_metadata_frame(meta: &[u8], target_tag: &'static str) -> bool {
    let Ok(frame) = wire::decode_frame(meta) else {
        return false;
    };
    let Ok(start) = usize::try_from(frame.offsets.event_type.start) else {
        return false;
    };
    let Ok(end) = usize::try_from(frame.offsets.event_type.end) else {
        return false;
    };
    meta.get(start..end)
        .is_some_and(|tag| tag == target_tag.as_bytes())
}

struct RebuiltBatch {
    first: PendingEnvelope,
    rest: Vec<PendingEnvelope>,
}

impl RebuiltBatch {
    fn as_batch(&self) -> PendingBatch<'_> {
        PendingBatch::from_parts(&self.first, &self.rest)
    }
}

fn rebuild_envelope_without_tag(
    envelope: &PendingEnvelope,
    target_tag: &'static str,
) -> Result<PendingEnvelope, EnvelopeError> {
    let strip = envelope
        .metadata()
        .is_some_and(|meta| should_strip_metadata_frame(meta, target_tag));
    let builder = pending_envelope(envelope.version())
        .event_type_bytes(envelope.event_type_value().into_bytes())?
        .payload(envelope.payload_bytes())
        .schema_version(envelope.schema_version_value());
    if strip {
        builder.build()
    } else if let Some(metadata) = envelope.metadata_bytes() {
        builder.metadata(metadata).build()
    } else {
        builder.build()
    }
}

fn rebuild_batch_without_tag(
    batch: PendingBatch<'_>,
    target_tag: &'static str,
) -> Result<RebuiltBatch, EnvelopeError> {
    let first = rebuild_envelope_without_tag(batch.first(), target_tag)?;
    let mut rest = Vec::with_capacity(batch.len().get().saturating_sub(1));
    for envelope in batch.iter().skip(1) {
        rest.push(rebuild_envelope_without_tag(envelope, target_tag)?);
    }
    Ok(RebuiltBatch { first, rest })
}

impl<Backend: RawEventStore + 'static> RawEventStore for FaultyPolicyInbox<Backend> {
    type Error = FaultyStoreError<Backend::Error>;
    type Stream = FaultyEventStream<Backend::Error>;
    type AllPosition = Backend::AllPosition;
    type AllStream = FaultyAllStream<Backend::AllPosition, Backend::Error>;

    async fn append(
        &self,
        id: &StreamKey,
        expected_version: Option<Version>,
        batch: PendingBatch<'_>,
    ) -> Result<Self::AllPosition, AppendError<Self::Error>> {
        if let Some(target_tag) = metadata_tag_to_strip(self.fault) {
            let rebuilt = rebuild_batch_without_tag(batch, target_tag)
                .map_err(|err| AppendError::Store(FaultyStoreError::Envelope(err)))?;
            return self
                .inner
                .append(id, expected_version, rebuilt.as_batch())
                .await
                .map_err(map_append_error);
        }
        self.inner
            .append(id, expected_version, batch)
            .await
            .map_err(map_append_error)
    }

    async fn read_stream(
        &self,
        id: &StreamKey,
        from: Version,
    ) -> Result<Self::Stream, Self::Error> {
        let stream = self
            .inner
            .read_stream(id, from)
            .await
            .map_err(|err| FaultyStoreError::Inner(Box::new(err)))?;
        let mut stream = pin!(stream);
        let mut items = Vec::new();
        loop {
            match stream.try_next().await {
                Ok(Some(envelope)) => {
                    if self.fault == FaultMode::MaskFutureSchema
                        && envelope.schema_version() > SchemaVersion::INITIAL.get()
                    {
                        let masked = PersistedEnvelope::for_transformed_decode(
                            &envelope,
                            envelope.event_type(),
                            SchemaVersion::INITIAL,
                            envelope.payload(),
                        )
                        .map(Cow::into_owned)
                        .map_err(FaultyStoreError::Transform);
                        let is_err = masked.is_err();
                        items.push(masked);
                        if is_err {
                            break;
                        }
                    } else {
                        items.push(Ok(envelope));
                    }
                }
                Ok(None) => break,
                Err(err) => {
                    items.push(Err(FaultyStoreError::Inner(Box::new(err))));
                    break;
                }
            }
        }
        match self.fault {
            FaultMode::DropLatestEventOnRehydrate => {
                if items.len() >= 2 && matches!(items.last(), Some(Ok(_))) {
                    let _ = items.pop();
                }
            }
            FaultMode::LaggingReadAfterCommit => {
                if let Some(Ok(last)) = items.last()
                    && last.version().as_u64() >= 2
                {
                    let _ = items.pop();
                }
            }
            _ => {}
        }
        Ok(FaultyEventStream {
            items: VecDeque::from(items),
        })
    }

    async fn read_all(
        &self,
        from: Option<Self::AllPosition>,
    ) -> Result<Self::AllStream, Self::Error> {
        let stream = self
            .inner
            .read_all(from)
            .await
            .map_err(|err| FaultyStoreError::Inner(Box::new(err)))?;
        let mut stream = pin!(stream);
        let mut items = Vec::new();
        loop {
            match stream.try_next().await {
                Ok(Some((position, stream_key, envelope))) => items.push(Ok(FaultyAllItem {
                    position,
                    stream: stream_key,
                    envelope,
                })),
                Ok(None) => break,
                Err(err) => {
                    items.push(Err(FaultyStoreError::Inner(Box::new(err))));
                    break;
                }
            }
        }
        if self.fault == FaultMode::OmitLatestFromReadAll && matches!(items.last(), Some(Ok(_))) {
            let _ = items.pop();
        }
        Ok(FaultyAllStream {
            items: VecDeque::from(items),
        })
    }
}

impl<Backend: CommandInbox + 'static> CommandInbox for FaultyPolicyInbox<Backend> {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, Self::Error> {
        self.inner
            .transfer_authority(stream, expected)
            .await
            .map_err(|err| FaultyStoreError::Inner(Box::new(err)))
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<Self::AllPosition>, Self::Error> {
        let lookup_key = if self.fault == FaultMode::IgnoreFingerprintMismatch {
            zero_fingerprint(key)
        } else {
            key
        };
        self.inner
            .lookup_command(stream, lookup_key)
            .await
            .map_err(|err| FaultyStoreError::Inner(Box::new(err)))
    }

    async fn commit_command(
        &self,
        stream: &StreamKey,
        mut write: CommandWrite<'_>,
    ) -> Result<CommandCommit<Self::AllPosition>, AppendError<Self::Error>> {
        if self.fault == FaultMode::IgnoreFingerprintMismatch
            && let Recording::Record { key, .. } = &mut write.recording
        {
            *key = zero_fingerprint(*key);
        }

        let rebuilt_storage = match (metadata_tag_to_strip(self.fault), write.events) {
            (Some(target_tag), Some(batch)) => Some(
                rebuild_batch_without_tag(batch, target_tag)
                    .map_err(|err| AppendError::Store(FaultyStoreError::Envelope(err)))?,
            ),
            _ => None,
        };
        if let Some(rebuilt) = &rebuilt_storage {
            write.events = Some(rebuilt.as_batch());
        }

        let retry_backup = if self.fault == FaultMode::AcceptStaleEpoch {
            Some(StaleCommandRetryDraft {
                expected: write.expected,
                events: write.events,
                recording: write.recording.clone(),
            })
        } else {
            None
        };

        let result = self
            .inner
            .commit_command(stream, write)
            .await
            .map_err(map_append_error)?;
        if let CommandCommit::StaleAuthority {
            current: Some(current),
        } = &result
            && let Some(draft) = retry_backup
        {
            return self
                .inner
                .commit_command(
                    stream,
                    CommandWrite {
                        epoch: *current,
                        expected: draft.expected,
                        events: draft.events,
                        recording: draft.recording,
                    },
                )
                .await
                .map_err(map_append_error);
        }
        Ok(result)
    }
}

impl<Backend: PolicyInbox + 'static> FaultyPolicyInbox<Backend> {
    fn apply_guarded_write_faults(
        &self,
        stream: &StreamKey,
        write: &mut GuardedWrite<'_>,
    ) -> GuardedFaultPlan {
        let original_key = write.key;
        let has_record = write.record.is_some();
        let track_dedup = matches_dedup_fault(self.fault, &original_key.id);
        if track_dedup {
            write.key.id = self.ledger.rekey_if_seen(stream, original_key);
        }
        if self.fault == FaultMode::IgnoreFingerprintMismatch {
            write.key = zero_fingerprint(write.key);
        }
        if self.fault == FaultMode::SplitReceiptDropEvents {
            write.events = None;
        }
        if self.fault == FaultMode::SplitEventsDropReceipt {
            write.record = None;
        }
        let claimed_partial_version = match (self.fault, write.events) {
            (FaultMode::PartialBatchDropTailEvent, Some(batch)) if batch.len().get() > 1 => {
                let claimed = batch.last().version();
                write.events = Some(PendingBatch::of(batch.first()));
                Some(claimed)
            }
            _ => None,
        };
        GuardedFaultPlan {
            record_dedup_key: (track_dedup && has_record).then_some(original_key),
            claimed_partial_version,
        }
    }

    async fn retry_stale_guarded_commit(
        &self,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
        current_epoch: NonZeroU64,
        draft: StaleRetryDraft<'_>,
    ) -> Result<GuardedCommit<Backend::AllPosition>, AppendError<FaultyStoreError<Backend::Error>>>
    {
        self.inner
            .commit_guarded(
                stream,
                expected_policy,
                GuardedWrite {
                    key: draft.key,
                    epoch: current_epoch,
                    expected: draft.expected,
                    events: draft.events,
                    record: draft.record,
                },
            )
            .await
            .map_err(map_append_error)
    }
}

impl<Backend: PolicyInbox + 'static> PolicyInbox for FaultyPolicyInbox<Backend> {
    async fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<Self::AllPosition>, Self::Error> {
        let forwarded_key = if self.fault == FaultMode::IgnoreFingerprintMismatch {
            key.map(zero_fingerprint)
        } else {
            key
        };
        let mut read = self
            .inner
            .read_policy(stream, forwarded_key)
            .await
            .map_err(|err| FaultyStoreError::Inner(Box::new(err)))?;

        if let Some(requested) = key
            && self.fault == FaultMode::SkipRecipientOutboxDedup
            && is_recipient_outbox_delivery_id(&requested.id)
            && matches!(read.command, Some(CommandLookup::Recorded(_)))
            && self.ledger.contains(stream, requested)
        {
            read.command = Some(CommandLookup::Missing);
        }

        if self.fault == FaultMode::LaggingReadAfterCommit
            && let Some(head) = read.head
            && head.as_u64() >= 2
        {
            read.head = Version::new(head.as_u64().saturating_sub(1));
        }

        Ok(read)
    }

    async fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> Result<PolicyChange, Self::Error> {
        self.inner
            .compare_policy(stream, expected, value)
            .await
            .map_err(|err| FaultyStoreError::Inner(Box::new(err)))
    }

    async fn commit_guarded(
        &self,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
        mut write: GuardedWrite<'_>,
    ) -> Result<GuardedCommit<Self::AllPosition>, AppendError<Self::Error>> {
        if self.fault == FaultMode::DropOutboxCheckpoint
            && write.key.id[0] == OUTBOX_HEAD_NAMESPACE_TAG
            && write.events.is_none()
        {
            return Ok(GuardedCommit::Checked(CommandCommit::Committed(
                CommandReceipt {
                    version: write.expected,
                    position: None,
                },
            )));
        }

        let plan = self.apply_guarded_write_faults(stream, &mut write);
        let rebuilt_storage = match (metadata_tag_to_strip(self.fault), write.events) {
            (Some(target_tag), Some(batch)) => Some(
                rebuild_batch_without_tag(batch, target_tag)
                    .map_err(|err| AppendError::Store(FaultyStoreError::Envelope(err)))?,
            ),
            _ => None,
        };
        if let Some(rebuilt) = &rebuilt_storage {
            write.events = Some(rebuilt.as_batch());
        }

        let stale_retry = (self.fault == FaultMode::AcceptStaleEpoch).then(|| StaleRetryDraft {
            key: write.key,
            expected: write.expected,
            events: write.events,
            record: write.record.clone(),
        });

        let mut result = self
            .inner
            .commit_guarded(stream, expected_policy, write)
            .await
            .map_err(map_append_error)?;

        if let GuardedCommit::Checked(CommandCommit::StaleAuthority {
            current: Some(current),
        }) = &result
            && let Some(draft) = stale_retry
        {
            result = self
                .retry_stale_guarded_commit(stream, expected_policy, *current, draft)
                .await?;
        }

        if let GuardedCommit::Checked(CommandCommit::Committed(receipt)) = &mut result {
            if let Some(claimed) = plan.claimed_partial_version {
                receipt.version = Some(claimed);
            }
            if let Some(key) = plan.record_dedup_key {
                self.ledger.record_committed(stream, key);
            }
        }

        Ok(result)
    }
}

struct GuardedFaultPlan {
    record_dedup_key: Option<CommandKey>,
    claimed_partial_version: Option<Version>,
}

struct StaleCommandRetryDraft<'events> {
    expected: Option<Version>,
    events: Option<PendingBatch<'events>>,
    recording: Recording,
}

struct StaleRetryDraft<'events> {
    key: CommandKey,
    expected: Option<Version>,
    events: Option<PendingBatch<'events>>,
    record: Option<CommandOutcome>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum PrimaryLifecycle {
    Closed,
    Open,
}

struct ReopenTracker<Instance> {
    opens: usize,
    primary_state: PrimaryLifecycle,
    extras: Vec<Instance>,
}

struct ClosePlan<Instance> {
    extras: Vec<Instance>,
    primary_state: PrimaryLifecycle,
}

/// Fault-injecting [`DurableInstance`] wrapper produced by [`FaultyDurableFixture`].
pub struct FaultyDurableInstance<Fixture: DurableFixture> {
    fixture: Arc<Fixture>,
    primary: Fixture::Instance,
    reopens: Mutex<ReopenTracker<Fixture::Instance>>,
    fault: FaultMode,
    ledger: Arc<FaultLedger>,
}

impl<Fixture: DurableFixture> fmt::Debug for FaultyDurableInstance<Fixture> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FaultyDurableInstance")
            .field("fault", &self.fault)
            .finish_non_exhaustive()
    }
}

impl<Fixture: DurableFixture> DurableInstance for FaultyDurableInstance<Fixture> {
    type Backend = FaultyPolicyInbox<<Fixture::Instance as DurableInstance>::Backend>;
    type Error = Fixture::Error;

    async fn open(&self) -> Result<Self::Backend, Self::Error> {
        let is_volatile_reopen = if self.fault == FaultMode::VolatileReopen {
            let tracker = self.reopens.lock();
            tracker.opens > 0
        } else {
            false
        };

        let backend = if is_volatile_reopen {
            let fresh = self.fixture.instance().await?;
            let opened = fresh.open().await?;
            let mut tracker = self.reopens.lock();
            tracker.opens = tracker.opens.saturating_add(1);
            tracker.extras.push(fresh);
            opened
        } else {
            let opened = self.primary.open().await?;
            let mut tracker = self.reopens.lock();
            tracker.opens = tracker.opens.saturating_add(1);
            tracker.primary_state = PrimaryLifecycle::Open;
            opened
        };

        Ok(FaultyPolicyInbox::with_ledger(
            backend,
            self.fault,
            Arc::clone(&self.ledger),
        ))
    }

    async fn close(&self) -> Result<(), Self::Error> {
        let plan = {
            let mut tracker = self.reopens.lock();
            let primary_state = tracker.primary_state;
            tracker.primary_state = PrimaryLifecycle::Closed;
            ClosePlan {
                extras: core::mem::take(&mut tracker.extras),
                primary_state,
            }
        };
        let mut first_err: Option<Self::Error> = None;
        for extra in plan.extras {
            if let Err(err) = extra.close().await
                && first_err.is_none()
            {
                first_err = Some(err);
            }
        }
        if plan.primary_state == PrimaryLifecycle::Open
            && let Err(err) = self.primary.close().await
            && first_err.is_none()
        {
            first_err = Some(err);
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

/// Fault-injecting [`DurableFixture`] wrapper applying one [`FaultMode`] across any
/// underlying positive [`DurableFixture`] (such as `InMemoryStore` or `FjallStore`).
pub struct FaultyDurableFixture<Fixture> {
    inner: Arc<Fixture>,
    fault: FaultMode,
}

impl<Fixture> Clone for FaultyDurableFixture<Fixture> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            fault: self.fault,
        }
    }
}

impl<Fixture> fmt::Debug for FaultyDurableFixture<Fixture> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FaultyDurableFixture")
            .field("fault", &self.fault)
            .finish_non_exhaustive()
    }
}

impl<Fixture: DurableFixture> FaultyDurableFixture<Fixture> {
    /// Wrap a positive fixture with the given single-defect [`FaultMode`].
    #[must_use]
    pub const fn new(inner: Arc<Fixture>, fault: FaultMode) -> Self {
        Self { inner, fault }
    }

    /// Configured fault mode injected by this fixture.
    pub const fn fault(&self) -> FaultMode {
        self.fault
    }
}

impl<Fixture: DurableFixture> DurableFixture for FaultyDurableFixture<Fixture> {
    type Instance = FaultyDurableInstance<Fixture>;
    type Error = Fixture::Error;

    async fn instance(&self) -> Result<Self::Instance, Self::Error> {
        let primary = self.inner.instance().await?;
        Ok(FaultyDurableInstance {
            fixture: Arc::clone(&self.inner),
            primary,
            reopens: Mutex::new(ReopenTracker {
                opens: 0,
                primary_state: PrimaryLifecycle::Closed,
                extras: Vec::new(),
            }),
            fault: self.fault,
            ledger: Arc::new(FaultLedger::new()),
        })
    }
}
