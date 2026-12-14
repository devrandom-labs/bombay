//! Unforgeable Layer 2b reminder write proposals and claimed dispatch carrier (`REM-03`, `REM-05`).

use std::sync::Arc;

use crate::domain::durable::GenerationRetention;

use super::{
    HostingEpoch, IneligibleCommandGeneration, OwnedReminderClaim, OwnedReminderDelivery,
    OwnedReminderHead, OwnedReminderHorizon, OwnedReminderKey, OwnedReminderProgress,
    OwnedReminderToken, OwnedStreamScope, PersistentTimestamp, ReminderClaimWrite,
    ReminderConsumption, ReminderCursor, ReminderGeneration, ReminderPending, ReminderProgress,
    ReminderRefusal, ReminderUpdate, canonical_reminder_command_bytes,
};

/// Owned claim write payload (`First` materializes canonical `original` bytes;
/// `Adopt` preserves the prior claim's `original` bytes).
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OwnedReminderClaimWrite {
    /// First claim of a due or replaying occurrence, binding canonical command bytes.
    First {
        /// Occurrence sequence, catch-up frontier, command generation, and authorizing epoch.
        pending: ReminderPending,
        /// Scheduled deadline timestamp of this occurrence.
        due: PersistentTimestamp,
        /// Canonical command bytes encoded for this occurrence.
        original: Arc<[u8]>,
    },
    /// Adoption of an existing claim from an older epoch, preserving its `original` bytes.
    Adopt(OwnedReminderClaim),
}

impl OwnedReminderClaimWrite {
    /// Return the pending metadata of this claim write.
    #[must_use]
    pub const fn pending(&self) -> ReminderPending {
        match self {
            Self::First { pending, .. } => *pending,
            Self::Adopt(claim) => claim.pending(),
        }
    }

    /// Borrow the canonical command bytes carried by this claim write.
    #[must_use]
    pub fn original(&self) -> &[u8] {
        match self {
            Self::First { original, .. } => original,
            Self::Adopt(claim) => claim.original(),
        }
    }
}

/// Unforgeable compare-and-write claim proposal constructed only from a Layer 2a [`ReminderUpdate`].
///
/// ```compile_fail
/// fn forge_claim_proposal(
///     key: bombay::ports::reminder::OwnedReminderKey,
///     generation: bombay::ports::reminder::ReminderGeneration,
///     expected: bombay::ports::reminder::OwnedReminderProgress,
///     next: bombay::ports::reminder::OwnedReminderClaimWrite,
/// ) -> bombay::ports::reminder::ReminderClaimProposal {
///     bombay::ports::reminder::ReminderClaimProposal {
///         key,
///         generation,
///         expected,
///         next,
///     }
/// }
/// ```
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReminderClaimProposal {
    key: OwnedReminderKey,
    generation: ReminderGeneration,
    expected: OwnedReminderProgress,
    next: OwnedReminderClaimWrite,
}

impl ReminderClaimProposal {
    /// Consume the affine Layer 2a [`ReminderUpdate`] and materialize canonical command bytes on `First`.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "consumes the affine Layer 2a update proposal so a single decision cannot be converted twice"
    )]
    pub fn from_update(update: ReminderUpdate<'_, '_>, payload: &[u8]) -> Self {
        let key = OwnedReminderKey::from(*update.key());
        let generation = update.generation();
        let expected = OwnedReminderProgress::from(update.expected());
        let next = match update.next() {
            ReminderClaimWrite::First { pending, due } => {
                let original = canonical_reminder_command_bytes(
                    &key,
                    generation,
                    pending.sequence(),
                    due,
                    payload,
                );
                OwnedReminderClaimWrite::First {
                    pending,
                    due,
                    original: Arc::from(original),
                }
            }
            ReminderClaimWrite::Adopt(claim) => {
                OwnedReminderClaimWrite::Adopt(OwnedReminderClaim::from(claim))
            }
        };
        Self {
            key,
            generation,
            expected,
            next,
        }
    }

    /// Borrow the reminder key targeted by this claim write.
    #[must_use]
    pub const fn key(&self) -> &OwnedReminderKey {
        &self.key
    }

    /// Return the expected stream-wide schedule generation.
    #[must_use]
    pub const fn generation(&self) -> ReminderGeneration {
        self.generation
    }

    /// Borrow the expected prior progress for compare-and-write fencing.
    #[must_use]
    pub const fn expected(&self) -> &OwnedReminderProgress {
        &self.expected
    }

    /// Borrow the proposed claim write payload (`First` or `Adopt`).
    #[must_use]
    pub const fn next(&self) -> &OwnedReminderClaimWrite {
        &self.next
    }

    /// Return the hosting epoch authorizing this claim write.
    pub const fn epoch(&self) -> HostingEpoch {
        self.next.pending().epoch()
    }

    /// Return the proposed claim metadata.
    #[must_use]
    pub const fn pending(&self) -> ReminderPending {
        self.next.pending()
    }

    /// Recheck scope, authority epoch, key, generation, expected progress, and command retention
    /// in the exact precedence order of Layer 2a [`ReminderUpdate::check`].
    ///
    /// # Errors
    ///
    /// Returns the exact Layer 2a [`ReminderRefusal`] when authority, identity, progress, or
    /// command retention preconditions do not hold.
    pub fn check(
        &self,
        authority_scope: &OwnedStreamScope,
        authority_epoch: Option<HostingEpoch>,
        current: Option<&OwnedReminderHead>,
        horizon: &OwnedReminderHorizon,
    ) -> Result<(), ReminderRefusal> {
        let pending = self.pending();
        if authority_scope != self.key.scope() {
            return Err(ReminderRefusal::WrongAuthorityScope);
        }
        pending
            .epoch()
            .check(authority_epoch)
            .map_err(ReminderRefusal::EpochFenced)?;
        if let Some(head) = current
            && head.key() != &self.key
        {
            return Err(ReminderRefusal::WrongReminder);
        }
        if horizon.scope() != self.key.scope() {
            return Err(ReminderRefusal::WrongCommandScope);
        }
        let Some(head) = current else {
            return Err(ReminderRefusal::Absent);
        };
        check_head_progress(
            head,
            self.generation,
            self.expected.as_progress(),
            pending.epoch(),
        )?;

        let window = horizon.as_window();
        let offered = pending.command_generation();
        let reason = match window.retention(offered) {
            GenerationRetention::Eligible => return Ok(()),
            GenerationRetention::Expired { through } => {
                IneligibleCommandGeneration::Expired { through }
            }
            GenerationRetention::Unissued { issued_through } => {
                IneligibleCommandGeneration::Unissued { issued_through }
            }
        };
        Err(match &self.expected {
            OwnedReminderProgress::Claimed(claim) => ReminderRefusal::ClaimRetentionInconsistent {
                pending: claim.pending(),
                reason,
            },
            OwnedReminderProgress::Cursor(_) => {
                ReminderRefusal::ProposedGenerationIneligible { offered, reason }
            }
        })
    }
}

/// Unforgeable cursor-advance proposal constructed only from a Layer 2a [`ReminderConsumption`].
///
/// ```compile_fail
/// fn forge_consumption_proposal(
///     key: bombay::ports::reminder::OwnedReminderKey,
///     generation: bombay::ports::reminder::ReminderGeneration,
///     expected: bombay::ports::reminder::OwnedReminderClaim,
///     next: bombay::ports::reminder::ReminderCursor,
/// ) -> bombay::ports::reminder::ReminderConsumptionProposal {
///     bombay::ports::reminder::ReminderConsumptionProposal {
///         key,
///         generation,
///         expected,
///         next,
///     }
/// }
/// ```
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReminderConsumptionProposal {
    key: OwnedReminderKey,
    generation: ReminderGeneration,
    expected: OwnedReminderClaim,
    next: ReminderCursor,
}

impl ReminderConsumptionProposal {
    /// Consume the affine Layer 2a [`ReminderConsumption`].
    #[expect(
        clippy::needless_pass_by_value,
        reason = "consumes the affine Layer 2a consumption proposal so a single decision cannot be converted twice"
    )]
    pub fn from_consumption(consumption: ReminderConsumption<'_, '_>) -> Self {
        Self {
            key: OwnedReminderKey::from(*consumption.key()),
            generation: consumption.generation(),
            expected: OwnedReminderClaim::from(consumption.expected()),
            next: consumption.next(),
        }
    }

    /// Borrow the reminder key targeted by this cursor advance.
    #[must_use]
    pub const fn key(&self) -> &OwnedReminderKey {
        &self.key
    }

    /// Return the expected stream-wide schedule generation.
    #[must_use]
    pub const fn generation(&self) -> ReminderGeneration {
        self.generation
    }

    /// Borrow the exact committed claim expected before cursor advancement.
    #[must_use]
    pub const fn expected(&self) -> &OwnedReminderClaim {
        &self.expected
    }

    /// Return the successor cursor (`Waiting`, `Replay`, or `Complete`).
    #[must_use]
    pub const fn next(&self) -> ReminderCursor {
        self.next
    }

    /// Return the hosting epoch authorizing this cursor advance.
    pub const fn epoch(&self) -> HostingEpoch {
        self.expected.pending().epoch()
    }

    /// Build the exact occurrence token consumed by this proposal.
    pub fn token(&self) -> OwnedReminderToken {
        OwnedReminderToken::new(
            self.key.clone(),
            self.generation,
            self.expected.pending().sequence(),
            self.expected.pending().command_generation(),
        )
    }

    /// Recheck authority epoch, key, generation, and exact claimed progress via Layer 2a rules.
    ///
    /// # Errors
    ///
    /// Returns the exact Layer 2a [`ReminderRefusal`] when authority, identity, generation, or
    /// committed claim preconditions do not hold.
    pub fn check(
        &self,
        authority_scope: &OwnedStreamScope,
        authority_epoch: Option<HostingEpoch>,
        current: Option<&OwnedReminderHead>,
    ) -> Result<(), ReminderRefusal> {
        let epoch = self.epoch();
        if authority_scope != self.key.scope() {
            return Err(ReminderRefusal::WrongAuthorityScope);
        }
        epoch
            .check(authority_epoch)
            .map_err(ReminderRefusal::EpochFenced)?;
        if let Some(head) = current
            && head.key() != &self.key
        {
            return Err(ReminderRefusal::WrongReminder);
        }
        let Some(head) = current else {
            return Err(ReminderRefusal::Absent);
        };
        check_head_progress(
            head,
            self.generation,
            ReminderProgress::Claimed(self.expected.as_claim()),
            epoch,
        )
    }
}

fn check_head_progress(
    head: &OwnedReminderHead,
    generation: ReminderGeneration,
    expected: ReminderProgress<'_>,
    active_epoch: HostingEpoch,
) -> Result<(), ReminderRefusal> {
    if let OwnedReminderProgress::Claimed(claim) = head.progress()
        && claim.pending().epoch() > active_epoch
    {
        return Err(ReminderRefusal::ClaimFromFutureOwner {
            claim_epoch: claim.pending().epoch(),
        });
    }
    if head.generation() != generation {
        return Err(ReminderRefusal::SupersededWrite);
    }
    match (expected, head.progress().as_progress()) {
        (ReminderProgress::Cursor(expected_cursor), ReminderProgress::Cursor(actual_cursor))
            if expected_cursor == actual_cursor =>
        {
            Ok(())
        }
        (ReminderProgress::Claimed(expected_claim), ReminderProgress::Claimed(actual_claim))
            if expected_claim.pending() == actual_claim.pending() =>
        {
            if expected_claim.original() == actual_claim.original() {
                Ok(())
            } else {
                Err(ReminderRefusal::ConflictingCommandBytes)
            }
        }
        _ => Err(ReminderRefusal::SupersededWrite),
    }
}

/// Claimed reminder delivery handed to [`super::ReminderDeliveryPort::deliver`].
///
/// Constructible only inside `ports::reminder` after a freshly reloaded committed claim (`REM-03`).
///
/// ```compile_fail
/// fn forge_dispatch(
///     delivery: bombay::ports::reminder::OwnedReminderDelivery,
/// ) -> bombay::ports::reminder::ReminderDispatch {
///     bombay::ports::reminder::ReminderDispatch {
///         delivery,
///         payload: std::sync::Arc::from(&b""[..]),
///         original: std::sync::Arc::from(&b""[..]),
///     }
/// }
/// ```
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReminderDispatch {
    delivery: OwnedReminderDelivery,
    payload: Arc<[u8]>,
    original: Arc<[u8]>,
}

impl ReminderDispatch {
    pub(super) const fn new(
        delivery: OwnedReminderDelivery,
        payload: Arc<[u8]>,
        original: Arc<[u8]>,
    ) -> Self {
        Self {
            delivery,
            payload,
            original,
        }
    }

    /// Borrow the owned Layer 2a delivery descriptor.
    #[must_use]
    pub const fn delivery(&self) -> &OwnedReminderDelivery {
        &self.delivery
    }

    /// Borrow the exact occurrence consumption token.
    #[must_use]
    pub const fn token(&self) -> &OwnedReminderToken {
        self.delivery.token()
    }

    /// Borrow the reminder key.
    #[must_use]
    pub const fn key(&self) -> &OwnedReminderKey {
        self.delivery.token().key()
    }

    /// Borrow the target entity stream scope.
    #[must_use]
    pub const fn scope(&self) -> &OwnedStreamScope {
        self.delivery.token().key().scope()
    }

    /// Return the hosting epoch authorizing this delivery.
    pub const fn epoch(&self) -> HostingEpoch {
        self.delivery.epoch()
    }

    /// Return the scheduled deadline timestamp of this occurrence.
    #[must_use]
    pub const fn due(&self) -> PersistentTimestamp {
        self.delivery.due()
    }

    /// Borrow the immutable reminder payload bytes.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    /// Borrow the immutable canonical command bytes bound to the committed claim.
    #[must_use]
    pub fn original(&self) -> &[u8] {
        &self.original
    }
}
