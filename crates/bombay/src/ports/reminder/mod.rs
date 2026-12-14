//! Narrow Layer 2b durable reminder persistence, clock, delivery, and bounded dispatcher ports (`ADR 0001`).
//!
//! `ReminderPort`, `PersistentClockPort`, and `ReminderDeliveryPort` own `Send + Sync + Unpin + 'static`
//! boundary carriers around the pure Layer 2a `domain::durable::reminder` state machine without leaking
//! `mnesis*`, `zenoh*`, `axum*`, or `serde*` types.

mod codec;
mod config;
mod dispatcher;
mod proposal;

use std::cmp::Ordering;
use std::error::Error;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::domain::durable::DeduplicationLookup;
pub use crate::domain::durable::{
    CatchUpPolicy, CommandGeneration, CommandId, DeduplicationWindow, EpochMismatch, HorizonError,
    HostingEpoch, IneligibleCommandGeneration, InvalidReminder, InvalidReminderGeneration,
    PersistentTimestamp, ReminderAuthority, ReminderClaim, ReminderClaimWrite, ReminderConsumption,
    ReminderConsumptionToken, ReminderCursor, ReminderDecision, ReminderDelivery,
    ReminderGeneration, ReminderHead, ReminderKey, ReminderLookup, ReminderMutation,
    ReminderPending, ReminderProgress, ReminderReceipt, ReminderRefusal, ReminderSchedule,
    ReminderScheduleMachine, ReminderStop, ReminderUpdate, ReplayLimitOutOfRange, StreamScope,
};
pub use crate::ports::outbox::OwnedStreamScope;
pub use codec::{
    DecodedReminderCommand, ReminderCommandDecodeError, canonical_reminder_command_bytes,
    decode_reminder_command_bytes,
};
pub use config::{
    PaginationStatus, ReminderConfigError, ReminderCycleReport, ReminderDispatcherConfig,
    ReminderDispatcherError, ReminderDispatcherHandle, ReminderItemFailure, ReminderShutdownReason,
    ReminderShutdownReport,
};
pub use dispatcher::ReminderDispatcher;
pub use proposal::{
    OwnedReminderClaimWrite, ReminderClaimProposal, ReminderConsumptionProposal, ReminderDispatch,
};

/// Owned reminder identity `(scope, id)` with `O(1)` `Arc` cloning and deterministic total order.
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OwnedReminderKey {
    scope: OwnedStreamScope,
    id: Arc<[u8]>,
}

impl OwnedReminderKey {
    /// Construct an owned reminder key for `(scope, id)`.
    pub fn new(scope: OwnedStreamScope, id: impl Into<Arc<[u8]>>) -> Self {
        Self {
            scope,
            id: id.into(),
        }
    }

    /// Borrow as a Layer 2a [`ReminderKey`].
    #[must_use]
    pub fn as_key(&self) -> ReminderKey<'_> {
        ReminderKey::new(self.scope.as_scope(), &self.id)
    }

    /// Borrow the owning entity stream scope.
    #[must_use]
    pub const fn scope(&self) -> &OwnedStreamScope {
        &self.scope
    }

    /// Borrow the opaque reminder identifier bytes.
    #[must_use]
    pub fn id(&self) -> &[u8] {
        &self.id
    }
}

impl From<ReminderKey<'_>> for OwnedReminderKey {
    fn from(key: ReminderKey<'_>) -> Self {
        Self::new(OwnedStreamScope::from(*key.scope()), key.id())
    }
}

/// Owned exact reminder occurrence token `(key, generation, sequence, command_generation)`.
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedReminderToken {
    key: OwnedReminderKey,
    generation: ReminderGeneration,
    sequence: u64,
    command_generation: CommandGeneration,
}

impl Ord for OwnedReminderToken {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key
            .cmp(&other.key)
            .then_with(|| self.generation.cmp(&other.generation))
            .then_with(|| self.sequence.cmp(&other.sequence))
            .then_with(|| self.command_generation.cmp(&other.command_generation))
    }
}

impl PartialOrd for OwnedReminderToken {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Hash for OwnedReminderToken {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.key.hash(state);
        self.generation.get().hash(state);
        self.sequence.hash(state);
        self.command_generation.get().hash(state);
    }
}

impl OwnedReminderToken {
    /// Construct an owned reminder occurrence token.
    pub const fn new(
        key: OwnedReminderKey,
        generation: ReminderGeneration,
        sequence: u64,
        command_generation: CommandGeneration,
    ) -> Self {
        Self {
            key,
            generation,
            sequence,
            command_generation,
        }
    }

    /// Borrow as a Layer 2a [`ReminderConsumptionToken`].
    #[must_use]
    pub fn as_token(&self) -> ReminderConsumptionToken<'_> {
        ReminderConsumptionToken::new(
            self.key.as_key(),
            self.generation,
            self.sequence,
            self.command_generation,
        )
    }

    /// Borrow the reminder key.
    #[must_use]
    pub const fn key(&self) -> &OwnedReminderKey {
        &self.key
    }

    /// Return the stream-wide schedule generation.
    #[must_use]
    pub const fn generation(&self) -> ReminderGeneration {
        self.generation
    }

    /// Return the zero-based occurrence sequence number on the schedule grid.
    #[must_use]
    pub const fn sequence(&self) -> u64 {
        self.sequence
    }

    /// Return the command retention generation bound to this occurrence.
    pub const fn command_generation(&self) -> CommandGeneration {
        self.command_generation
    }

    /// Compute the deterministic Layer 2a [`CommandId`] (disjoint from ordinary command IDs).
    pub fn command_id(&self) -> CommandId {
        self.as_token().command_id()
    }
}

impl From<ReminderConsumptionToken<'_>> for OwnedReminderToken {
    fn from(token: ReminderConsumptionToken<'_>) -> Self {
        Self::new(
            OwnedReminderKey::from(*token.key()),
            token.generation(),
            token.sequence(),
            token.command_generation(),
        )
    }
}

/// Owned committed claim `(pending, original)` mirroring [`ReminderClaim`].
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedReminderClaim {
    pending: ReminderPending,
    original: Arc<[u8]>,
}

impl OwnedReminderClaim {
    /// Construct an owned committed claim.
    pub fn new(pending: ReminderPending, original: impl Into<Arc<[u8]>>) -> Self {
        Self {
            pending,
            original: original.into(),
        }
    }

    /// Borrow as a Layer 2a [`ReminderClaim`].
    #[must_use]
    pub fn as_claim(&self) -> ReminderClaim<'_> {
        ReminderClaim::new(self.pending, &self.original)
    }

    /// Return the claimed occurrence and frontier metadata.
    #[must_use]
    pub const fn pending(&self) -> ReminderPending {
        self.pending
    }

    /// Borrow the immutable canonical command bytes bound to this claim.
    #[must_use]
    pub fn original(&self) -> &[u8] {
        &self.original
    }

    pub(super) fn original_arc(&self) -> Arc<[u8]> {
        Arc::clone(&self.original)
    }
}

impl From<ReminderClaim<'_>> for OwnedReminderClaim {
    fn from(claim: ReminderClaim<'_>) -> Self {
        Self::new(claim.pending(), claim.original())
    }
}

/// Owned reminder progress mirroring [`ReminderProgress`].
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OwnedReminderProgress {
    /// No occurrence is currently claimed; the cursor tracks waiting, replay, or completion.
    Cursor(ReminderCursor),
    /// An occurrence is durably claimed and awaits delivery and cursor advancement.
    Claimed(OwnedReminderClaim),
}

impl OwnedReminderProgress {
    /// Borrow as a Layer 2a [`ReminderProgress`].
    #[must_use]
    pub fn as_progress(&self) -> ReminderProgress<'_> {
        match self {
            Self::Cursor(cursor) => ReminderProgress::Cursor(*cursor),
            Self::Claimed(claim) => ReminderProgress::Claimed(claim.as_claim()),
        }
    }
}

impl From<ReminderProgress<'_>> for OwnedReminderProgress {
    fn from(progress: ReminderProgress<'_>) -> Self {
        match progress {
            ReminderProgress::Cursor(cursor) => Self::Cursor(cursor),
            ReminderProgress::Claimed(claim) => Self::Claimed(OwnedReminderClaim::from(claim)),
        }
    }
}

/// Owned error returned by [`OwnedReminderHead::restore`] (borrows no view lifetime).
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum OwnedInvalidReminder {
    /// The periodic schedule's replay limit exceeds the 32-bit storage bound.
    #[error("reminder replay limit {0:?} exceeds storage bounds")]
    ReplayLimit(ReplayLimitOutOfRange),
    /// The stored progress cursor or claim does not fit the schedule grid or catch-up policy.
    #[error("reminder progress is invalid for schedule")]
    Progress {
        /// The rejected owned progress value.
        progress: OwnedReminderProgress,
    },
}

impl From<InvalidReminder<'_>> for OwnedInvalidReminder {
    fn from(error: InvalidReminder<'_>) -> Self {
        match error {
            InvalidReminder::ReplayLimit(limit) => Self::ReplayLimit(limit),
            InvalidReminder::Progress { progress } => Self::Progress {
                progress: OwnedReminderProgress::from(progress),
            },
        }
    }
}

/// Owned validated reminder row head mirroring [`ReminderHead`].
///
/// Constructed only through Layer 2a [`ReminderHead::scheduled`] or [`ReminderHead::restore`]
/// validation (`Parse, Don't Validate`).
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedReminderHead {
    key: OwnedReminderKey,
    generation: ReminderGeneration,
    schedule: ReminderSchedule,
    progress: OwnedReminderProgress,
}

impl OwnedReminderHead {
    /// Validate `schedule` and construct a newly scheduled head at `Cursor(Waiting { next: 0 })`.
    ///
    /// # Errors
    ///
    /// Returns [`ReplayLimitOutOfRange`] when `schedule` has a replay limit exceeding `u32::MAX`.
    pub fn scheduled(
        key: OwnedReminderKey,
        generation: ReminderGeneration,
        schedule: ReminderSchedule,
    ) -> Result<Self, ReplayLimitOutOfRange> {
        let _validated = ReminderHead::scheduled(key.as_key(), generation, schedule)?;
        Ok(Self {
            key,
            generation,
            schedule,
            progress: OwnedReminderProgress::Cursor(ReminderCursor::Waiting { next: 0 }),
        })
    }

    /// Validate a restored schedule and progress pair through Layer 2a [`ReminderHead::restore`].
    ///
    /// # Errors
    ///
    /// Returns [`OwnedInvalidReminder`] when the replay limit or progress violates the schedule.
    pub fn restore(
        key: OwnedReminderKey,
        generation: ReminderGeneration,
        schedule: ReminderSchedule,
        progress: OwnedReminderProgress,
    ) -> Result<Self, OwnedInvalidReminder> {
        let _validated =
            ReminderHead::restore(key.as_key(), generation, schedule, progress.as_progress())
                .map_err(OwnedInvalidReminder::from)?;
        Ok(Self {
            key,
            generation,
            schedule,
            progress,
        })
    }

    /// Borrow as a Layer 2a [`ReminderHead`].
    #[must_use]
    pub fn as_head(&self) -> ReminderHead<'_> {
        let head = ReminderHead::restore(
            self.key.as_key(),
            self.generation,
            self.schedule,
            self.progress.as_progress(),
        );
        match head {
            Ok(valid) => valid,
            Err(_) => {
                unreachable!("OwnedReminderHead invariants are validated at construction")
            }
        }
    }

    /// Borrow the reminder key.
    #[must_use]
    pub const fn key(&self) -> &OwnedReminderKey {
        &self.key
    }

    /// Return the stream-wide schedule generation.
    #[must_use]
    pub const fn generation(&self) -> ReminderGeneration {
        self.generation
    }

    /// Return the immutable deadline grid for this generation.
    #[must_use]
    pub const fn schedule(&self) -> ReminderSchedule {
        self.schedule
    }

    /// Borrow the validated progress state.
    #[must_use]
    pub const fn progress(&self) -> &OwnedReminderProgress {
        &self.progress
    }

    /// Return the claimed occurrence token if this head is currently `Claimed`.
    #[must_use]
    pub fn pending_token(&self) -> Option<OwnedReminderToken> {
        match &self.progress {
            OwnedReminderProgress::Cursor(_) => None,
            OwnedReminderProgress::Claimed(claim) => Some(OwnedReminderToken::new(
                self.key.clone(),
                self.generation,
                claim.pending().sequence(),
                claim.pending().command_generation(),
            )),
        }
    }

    /// Query the next future deadline strictly after `now` for a `Cursor(Waiting { .. })` row
    /// by delegating to Layer 2a [`ReminderScheduleMachine::poll`] (zero duplicated schedule math).
    ///
    /// Returns `Some(due)` if and only if `poll` returns [`ReminderDecision::WaitUntil`].
    #[must_use]
    pub fn next_due_after(&self, now: PersistentTimestamp) -> Option<PersistentTimestamp> {
        if !matches!(
            self.progress,
            OwnedReminderProgress::Cursor(ReminderCursor::Waiting { .. })
        ) {
            return None;
        }
        let scope = self.key.scope().as_scope();
        let key = self.key.as_key();
        let head = self.as_head();
        let epoch = HostingEpoch::new(NonZeroU64::MIN);
        let authority = ReminderAuthority::new(scope, Some(epoch));
        let Ok(window) =
            DeduplicationWindow::new(scope, CommandGeneration::new(NonZeroU64::MIN), None)
        else {
            return None;
        };
        let machine = ReminderScheduleMachine::new(key, epoch);
        match machine.poll(authority, &head, now, &window) {
            Ok(ReminderDecision::WaitUntil(due)) => Some(due),
            _ => None,
        }
    }

    /// Compute the exact Layer 2a successor [`ReminderCursor`] after a verified persisted command
    /// receipt proves the current `Claimed(claim)` row already committed (`REM-05` zero-window
    /// recovery).
    ///
    /// Delegates 100% of schedule deadline and successor-cursor calculation to Layer 2a using a
    /// scoped projection (`ReminderAuthority(scope, Some(claim.epoch))`,
    /// `DeduplicationWindow(scope, claim.command_generation, None)`) so it succeeds even after
    /// restart epoch advances and post-commit retention-window expiry.
    ///
    /// Returns `None` when `self.progress` is not [`OwnedReminderProgress::Claimed`].
    #[must_use]
    pub fn cursor_after_recorded_claim(&self) -> Option<ReminderCursor> {
        let OwnedReminderProgress::Claimed(claim) = &self.progress else {
            return None;
        };
        let scope = self.key.scope().as_scope();
        let key = self.key.as_key();
        let head = self.as_head();
        let claim_epoch = claim.pending().epoch();
        let authority = ReminderAuthority::new(scope, Some(claim_epoch));
        let Ok(window) =
            DeduplicationWindow::new(scope, claim.pending().command_generation(), None)
        else {
            return None;
        };
        let machine = ReminderScheduleMachine::new(key, claim_epoch);
        let Ok(ReminderDecision::Dispatch { delivery, original }) = machine.poll(
            authority,
            &head,
            PersistentTimestamp::from_unix_millis(0),
            &window,
        ) else {
            return None;
        };
        let dedup_key = delivery.token().deduplication_key();
        let Ok(fence) = window.classify_scoped::<()>(
            &dedup_key,
            original,
            DeduplicationLookup::Missing(dedup_key),
        ) else {
            return None;
        };
        let Ok(consumption) =
            machine.consume(authority, ReminderLookup::Loaded(head), &delivery, &fence)
        else {
            return None;
        };
        Some(consumption.next())
    }
}

impl From<ReminderHead<'_>> for OwnedReminderHead {
    fn from(head: ReminderHead<'_>) -> Self {
        Self {
            key: OwnedReminderKey::from(*head.key()),
            generation: head.generation(),
            schedule: head.schedule(),
            progress: OwnedReminderProgress::from(head.progress()),
        }
    }
}

/// Owned delivery descriptor `(token, epoch, due)` mirroring [`ReminderDelivery`].
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedReminderDelivery {
    token: OwnedReminderToken,
    epoch: HostingEpoch,
    due: PersistentTimestamp,
}

impl OwnedReminderDelivery {
    /// Construct an owned delivery descriptor.
    pub const fn new(
        token: OwnedReminderToken,
        epoch: HostingEpoch,
        due: PersistentTimestamp,
    ) -> Self {
        Self { token, epoch, due }
    }

    /// Borrow as a Layer 2a [`ReminderDelivery`].
    #[must_use]
    pub fn as_delivery(&self) -> ReminderDelivery<'_> {
        ReminderDelivery::new(self.token.as_token(), self.epoch, self.due)
    }

    /// Borrow the exact occurrence consumption token.
    #[must_use]
    pub const fn token(&self) -> &OwnedReminderToken {
        &self.token
    }

    /// Return the hosting epoch authorizing this delivery.
    pub const fn epoch(&self) -> HostingEpoch {
        self.epoch
    }

    /// Return the scheduled deadline timestamp of this occurrence.
    #[must_use]
    pub const fn due(&self) -> PersistentTimestamp {
        self.due
    }
}

impl From<ReminderDelivery<'_>> for OwnedReminderDelivery {
    fn from(delivery: ReminderDelivery<'_>) -> Self {
        Self::new(
            OwnedReminderToken::from(*delivery.token()),
            delivery.epoch(),
            delivery.due(),
        )
    }
}

/// Owned validated command retention horizon for one stream mirroring [`DeduplicationWindow`].
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedReminderHorizon {
    scope: OwnedStreamScope,
    issued_through: CommandGeneration,
    expired_through: Option<CommandGeneration>,
}

impl OwnedReminderHorizon {
    /// Validate and construct an owned command retention horizon.
    ///
    /// # Errors
    ///
    /// Returns [`HorizonError::ExpirationBeyondIssuance`] when `expired_through > Some(issued_through)`.
    pub fn new(
        scope: OwnedStreamScope,
        issued_through: CommandGeneration,
        expired_through: Option<CommandGeneration>,
    ) -> Result<Self, HorizonError> {
        let _validated =
            DeduplicationWindow::new(scope.as_scope(), issued_through, expired_through)?;
        Ok(Self {
            scope,
            issued_through,
            expired_through,
        })
    }

    /// Borrow as a Layer 2a [`DeduplicationWindow`].
    pub fn as_window(&self) -> DeduplicationWindow<'_> {
        match DeduplicationWindow::new(
            self.scope.as_scope(),
            self.issued_through,
            self.expired_through,
        ) {
            Ok(window) => window,
            Err(_) => {
                unreachable!("OwnedReminderHorizon invariants are validated at construction")
            }
        }
    }

    /// Borrow the owning stream scope.
    #[must_use]
    pub const fn scope(&self) -> &OwnedStreamScope {
        &self.scope
    }

    /// Return the highest issued command generation for this stream.
    pub const fn issued_through(&self) -> CommandGeneration {
        self.issued_through
    }

    /// Return the highest expired command generation, if any retention pruning occurred.
    #[must_use]
    pub const fn expired_through(&self) -> Option<CommandGeneration> {
        self.expired_through
    }
}

impl From<DeduplicationWindow<'_>> for OwnedReminderHorizon {
    fn from(window: DeduplicationWindow<'_>) -> Self {
        Self {
            scope: OwnedStreamScope::from(*window.scope()),
            issued_through: window.issued_through(),
            expired_through: window.expired_through(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ReminderDraftKind {
    Upsert {
        id: Arc<[u8]>,
        schedule: ReminderSchedule,
        payload: Arc<[u8]>,
    },
    Cancel {
        id: Arc<[u8]>,
    },
}

/// Caller-supplied reminder mutation paired atomically with a durable command (`REM-02`).
///
/// Opaque struct so [`ReminderSchedule`] bounds are always validated at construction
/// (`Parse, Don't Validate`) and cannot be bypassed via direct field or enum construction.
///
/// ```compile_fail
/// fn forge_draft() -> bombay::ports::reminder::ReminderDraft {
///     bombay::ports::reminder::ReminderDraft {
///         kind: unreachable!(),
///     }
/// }
/// ```
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReminderDraft {
    kind: ReminderDraftKind,
}

impl ReminderDraft {
    /// Validate `schedule` via Layer 2a [`ReminderHead::scheduled`] and construct an upsert draft.
    ///
    /// # Errors
    ///
    /// Returns [`ReplayLimitOutOfRange`] when `schedule` has a replay limit exceeding `u32::MAX`.
    pub fn upsert(
        id: impl Into<Arc<[u8]>>,
        schedule: ReminderSchedule,
        payload: impl Into<Arc<[u8]>>,
    ) -> Result<Self, ReplayLimitOutOfRange> {
        let validation_key = ReminderKey::new(StreamScope::new("", "", &[]), &[]);
        let _validated =
            ReminderHead::scheduled(validation_key, ReminderGeneration::FIRST, schedule)?;
        Ok(Self {
            kind: ReminderDraftKind::Upsert {
                id: id.into(),
                schedule,
                payload: payload.into(),
            },
        })
    }

    /// Construct a cancellation draft for `id`.
    pub fn cancel(id: impl Into<Arc<[u8]>>) -> Self {
        Self {
            kind: ReminderDraftKind::Cancel { id: id.into() },
        }
    }

    /// Borrow the reminder identifier bytes targeted by this draft.
    #[must_use]
    pub fn id(&self) -> &[u8] {
        match &self.kind {
            ReminderDraftKind::Upsert { id, .. } | ReminderDraftKind::Cancel { id } => id,
        }
    }

    /// Borrow as a Layer 2a [`ReminderMutation`].
    pub fn as_mutation(&self) -> ReminderMutation<&[u8], &[u8]> {
        match &self.kind {
            ReminderDraftKind::Upsert {
                id,
                schedule,
                payload,
            } => ReminderMutation::Upsert {
                key: id.as_ref(),
                schedule: *schedule,
                payload: payload.as_ref(),
            },
            ReminderDraftKind::Cancel { id } => ReminderMutation::Cancel { key: id.as_ref() },
        }
    }
}

/// Validated durable reminder record: validated head plus immutable reminder payload bytes.
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReminderRecord {
    head: OwnedReminderHead,
    payload: Arc<[u8]>,
}

impl ReminderRecord {
    /// Construct a reminder record from a validated head and immutable payload bytes.
    pub fn new(head: OwnedReminderHead, payload: impl Into<Arc<[u8]>>) -> Self {
        Self {
            head,
            payload: payload.into(),
        }
    }

    /// Borrow the validated reminder head.
    #[must_use]
    pub const fn head(&self) -> &OwnedReminderHead {
        &self.head
    }

    /// Borrow the immutable reminder payload bytes.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    pub(super) fn payload_arc(&self) -> Arc<[u8]> {
        Arc::clone(&self.payload)
    }
}

/// Actionable reminders page for one stream scope with its authoritative epoch, retention horizon,
/// earliest future deadline across all non-complete `Waiting` rows in `scope`, and exclusive
/// pagination cursor.
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActionableReminders {
    authority_epoch: Option<HostingEpoch>,
    horizon: Option<OwnedReminderHorizon>,
    records: Vec<ReminderRecord>,
    next_due: Option<PersistentTimestamp>,
    next_cursor: Option<OwnedReminderKey>,
}

impl ActionableReminders {
    /// Construct an actionable reminders page.
    pub const fn new(
        authority_epoch: Option<HostingEpoch>,
        horizon: Option<OwnedReminderHorizon>,
        records: Vec<ReminderRecord>,
        next_due: Option<PersistentTimestamp>,
        next_cursor: Option<OwnedReminderKey>,
    ) -> Self {
        Self {
            authority_epoch,
            horizon,
            records,
            next_due,
            next_cursor,
        }
    }

    /// Return the stream's current authoritative hosting epoch.
    #[must_use]
    pub const fn authority_epoch(&self) -> Option<HostingEpoch> {
        self.authority_epoch
    }

    /// Borrow the stream's command retention horizon, if initialized.
    #[must_use]
    pub const fn horizon(&self) -> Option<&OwnedReminderHorizon> {
        self.horizon.as_ref()
    }

    /// Borrow the actionable reminder records in this page.
    #[must_use]
    pub fn records(&self) -> &[ReminderRecord] {
        &self.records
    }

    /// Return the minimum future deadline across all non-complete `Waiting` rows in `scope`.
    #[must_use]
    pub const fn next_due(&self) -> Option<PersistentTimestamp> {
        self.next_due
    }

    /// Borrow the exclusive pagination cursor for the next page, if more rows remain.
    #[must_use]
    pub const fn next_cursor(&self) -> Option<&OwnedReminderKey> {
        self.next_cursor.as_ref()
    }

    /// Consume this page and return its actionable records.
    #[must_use]
    pub fn into_records(self) -> Vec<ReminderRecord> {
        self.records
    }
}

/// Point snapshot of one reminder key alongside its stream's authoritative epoch and horizon.
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReminderSnapshot {
    authority_epoch: Option<HostingEpoch>,
    horizon: Option<OwnedReminderHorizon>,
    record: Option<ReminderRecord>,
}

impl ReminderSnapshot {
    /// Construct a point snapshot for one reminder key.
    pub const fn new(
        authority_epoch: Option<HostingEpoch>,
        horizon: Option<OwnedReminderHorizon>,
        record: Option<ReminderRecord>,
    ) -> Self {
        Self {
            authority_epoch,
            horizon,
            record,
        }
    }

    /// Return the stream's current authoritative hosting epoch.
    #[must_use]
    pub const fn authority_epoch(&self) -> Option<HostingEpoch> {
        self.authority_epoch
    }

    /// Borrow the stream's command retention horizon, if initialized.
    #[must_use]
    pub const fn horizon(&self) -> Option<&OwnedReminderHorizon> {
        self.horizon.as_ref()
    }

    /// Borrow the stored reminder record if present.
    #[must_use]
    pub const fn record(&self) -> Option<&ReminderRecord> {
        self.record.as_ref()
    }

    /// Consume this snapshot and return the stored reminder record if present.
    #[must_use]
    pub fn into_record(self) -> Option<ReminderRecord> {
        self.record
    }
}

/// Authoritative non-I/O result of an atomic compare-and-write reminder transition.
///
/// `Err(ReminderPort::Error)` is reserved strictly for uncertain I/O outcomes (Law 2):
/// an uncertain claim never authorizes delivery; the dispatcher reloads and recovers.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum ReminderCommit {
    /// The exact transition was durably committed under the expected epoch, horizon, and progress.
    Applied,
    /// The store authoritatively rejected the write without mutating state.
    Refused(ReminderRefusal),
    /// Concurrent stream writes prevented applying the transition within the store's bounded
    /// optimistic-concurrency retry budget; authoritatively not committed.
    Contended,
}

/// Narrow Layer 2b persistence contract for due-reminder discovery and epoch-fenced claim/consumption writes.
pub trait ReminderPort: Send + Sync + 'static {
    /// Store-originated I/O or corruption error type.
    type Error: Error + Send + Sync + 'static;

    /// Load up to `limit` actionable reminders for `scope` strictly after `after` whose progress
    /// is `Claimed`, `Replay`, or `Waiting` due at or before `now` (delegating `Waiting` due checks
    /// to [`OwnedReminderHead::next_due_after`] / Layer 2a `poll`).
    ///
    /// `next_due` is computed as the minimum future deadline across **all** non-complete `Waiting`
    /// rows in `scope` (not only keys `> after`) so paginated scans never oversleep an imminent
    /// earlier reminder.
    fn load_actionable(
        &self,
        scope: &OwnedStreamScope,
        now: PersistentTimestamp,
        after: Option<&OwnedReminderKey>,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<ActionableReminders, Self::Error>> + Send;

    /// Load one exact reminder record, its stream's authoritative epoch, and retention horizon.
    fn load_record(
        &self,
        key: &OwnedReminderKey,
    ) -> impl Future<Output = Result<ReminderSnapshot, Self::Error>> + Send;

    /// Atomically fence against the stream's current [`HostingEpoch`], retention horizon, and
    /// expected progress, committing a `First` or `Adopt` claim (`REM-03`).
    fn commit_claim(
        &self,
        proposal: &ReminderClaimProposal,
    ) -> impl Future<Output = Result<ReminderCommit, Self::Error>> + Send;

    /// Atomically fence against the stream's current [`HostingEpoch`] and expected claim,
    /// advancing the reminder cursor (`Waiting`, `Replay`, or `Complete`) after delivery (`REM-05`).
    fn commit_consumption(
        &self,
        proposal: &ReminderConsumptionProposal,
    ) -> impl Future<Output = Result<ReminderCommit, Self::Error>> + Send;
}

/// Narrow single-method static persistent wall-clock port (zero closures) for reminder scheduling.
pub trait PersistentClockPort: Send + Sync + 'static {
    /// Sample the current persistent Unix millisecond timestamp.
    fn now(&self) -> PersistentTimestamp;
}

/// Wall-clock [`PersistentClockPort`] backed by [`SystemTime`] (saturating at `0` before `UNIX_EPOCH`).
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemPersistentClock;

impl PersistentClockPort for SystemPersistentClock {
    fn now(&self) -> PersistentTimestamp {
        let millis = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(elapsed) => u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
            Err(_) => 0,
        };
        PersistentTimestamp::from_unix_millis(millis)
    }
}

/// Deterministic test/SIM [`PersistentClockPort`] backed by an `Arc<AtomicU64>` millisecond counter.
#[derive(Clone, Debug)]
pub struct FixedPersistentClock {
    millis: Arc<AtomicU64>,
}

impl FixedPersistentClock {
    /// Construct a deterministic clock initialized to `initial`.
    #[must_use]
    pub fn new(initial: PersistentTimestamp) -> Self {
        Self {
            millis: Arc::new(AtomicU64::new(initial.unix_millis())),
        }
    }

    /// Set the clock to an exact timestamp.
    pub fn set(&self, now: PersistentTimestamp) {
        self.millis
            .store(now.unix_millis(), AtomicOrdering::Release);
    }

    /// Advance the clock saturating by `delta`.
    pub fn advance(&self, delta: Duration) {
        let delta_ms = u64::try_from(delta.as_millis()).unwrap_or(u64::MAX);
        let _previous =
            self.millis
                .try_update(AtomicOrdering::AcqRel, AtomicOrdering::Acquire, |current| {
                    Some(current.saturating_add(delta_ms))
                });
    }
}

impl PersistentClockPort for FixedPersistentClock {
    fn now(&self) -> PersistentTimestamp {
        PersistentTimestamp::from_unix_millis(self.millis.load(AtomicOrdering::Acquire))
    }
}

/// Authoritative delivery outcome reported by [`ReminderDeliveryPort::deliver`].
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReminderDeliveryOutcome {
    /// Entity executed and committed the reminder command; advance the reminder cursor.
    Consumed,
    /// Entity returned a domain rejection settling this occurrence; advance the reminder cursor.
    Rejected,
    /// Entity already durably recorded this exact [`ReminderConsumptionToken`] (`REM-05`);
    /// reconcile/advance the reminder cursor without re-executing.
    AlreadyConsumed,
    /// Entity refused execution because the reminder was cancelled, rescheduled, or superseded (`REM-06`);
    /// leave cursor untouched.
    Stale,
    /// Entity was busy or temporarily unable to admit; keep claim intact and retry later.
    Deferred,
    /// Entity's hosting authority moved past the claimed epoch (`REM-03`).
    EpochFenced {
        /// Authoritative epoch observed by the target entity.
        observed: Option<HostingEpoch>,
    },
    /// Delivery outcome could not be determined (Law 2); keep claim intact for idempotent recovery.
    Uncertain,
}

/// Narrow Layer 2b delivery contract routing claimed reminders into `Entities<D>` / target actors.
pub trait ReminderDeliveryPort: Send + Sync + 'static {
    /// Underlying delivery error conserved in [`ReminderCycleReport::failures`].
    type Error: Error + Send + Sync + 'static;

    /// Deliver one claimed reminder occurrence. `Err(Self::Error)` is treated as
    /// [`ReminderDeliveryOutcome::Uncertain`] (Law 2) while conserving the cause in
    /// [`ReminderCycleReport::failures`].
    fn deliver(
        &self,
        dispatch: &ReminderDispatch,
    ) -> impl Future<Output = Result<ReminderDeliveryOutcome, Self::Error>> + Send;
}
