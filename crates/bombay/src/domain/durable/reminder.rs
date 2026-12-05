use std::borrow::Borrow;
use std::cmp::Ordering;
use std::num::{NonZeroU64, NonZeroUsize};

use super::dedup::{
    CommandGeneration, CommandId, DeduplicationFence, DeduplicationKey, DeduplicationRefusal,
    DeduplicationStop, DeduplicationWindow, GenerationRetention, REMINDER_DISCRIMINATOR_TAG,
    RecordedEvidence, ScopedDeduplicationStop, StreamScope,
};
use super::epoch::{EpochMismatch, HostingEpoch};
use super::receipt::CommandResult;

/// An absolute time supplied by the interpreter in Unix epoch milliseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PersistentTimestamp(u64);

impl PersistentTimestamp {
    #[must_use]
    pub const fn from_unix_millis(value: u64) -> Self {
        Self(value)
    }

    #[must_use]
    pub const fn unix_millis(self) -> u64 {
        self.0
    }
}

/// Which occurrences to deliver when a periodic schedule is behind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CatchUpPolicy {
    SkipMissed,
    CoalesceLatest,
    BoundedReplay { max_ticks: NonZeroUsize },
}

/// The immutable deadline grid for one schedule generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReminderSchedule {
    Once {
        due: PersistentTimestamp,
    },
    Periodic {
        first: PersistentTimestamp,
        interval_ms: NonZeroU64,
        catch_up: CatchUpPolicy,
    },
}

impl ReminderSchedule {
    fn check_replay_limit(self) -> Result<(), ReplayLimitOutOfRange> {
        if let Self::Periodic {
            catch_up: CatchUpPolicy::BoundedReplay { max_ticks },
            ..
        } = self
            && u32::try_from(max_ticks.get()).is_err()
        {
            return Err(ReplayLimitOutOfRange { max_ticks });
        }
        Ok(())
    }

    fn last_sequence(self) -> u64 {
        match self {
            Self::Once { .. } => 0,
            Self::Periodic {
                first, interval_ms, ..
            } => (u64::MAX - first.0) / interval_ms.get(),
        }
    }

    // All callers use a restored or selected sequence on this grid.
    fn deadline(self, sequence: u64) -> PersistentTimestamp {
        match self {
            Self::Once { due } => due,
            Self::Periodic {
                first, interval_ms, ..
            } => PersistentTimestamp(first.0 + sequence * interval_ms.get()),
        }
    }

    fn waiting_range(
        self,
        armed: u64,
        now: PersistentTimestamp,
    ) -> Result<TickRange, PersistentTimestamp> {
        let due = self.deadline(armed);
        let Some(elapsed) = now.0.checked_sub(due.0) else {
            return Err(due);
        };
        let Self::Periodic {
            interval_ms,
            catch_up,
            ..
        } = self
        else {
            return Ok(TickRange {
                sequence: 0,
                through: 0,
            });
        };
        // The frontier lies between the armed deadline and the observed time.
        let through = armed + elapsed / interval_ms.get();
        let sequence = match catch_up {
            CatchUpPolicy::SkipMissed => armed,
            CatchUpPolicy::CoalesceLatest => through,
            CatchUpPolicy::BoundedReplay { max_ticks } => {
                // Use endpoint distance so a full u64 grid needs no inclusive count.
                let distance = max_ticks.get() as u64 - 1;
                armed.max(through.saturating_sub(distance))
            }
        };
        Ok(TickRange { sequence, through })
    }

    fn after(self, claim: ReminderPending) -> ReminderCursor {
        if let Self::Periodic {
            catch_up: CatchUpPolicy::BoundedReplay { .. },
            ..
        } = self
            && claim.sequence < claim.through
        {
            ReminderCursor::Replay {
                next: claim.sequence + 1,
                through: claim.through,
            }
        } else if claim.through < self.last_sequence() {
            ReminderCursor::Waiting {
                next: claim.through + 1,
            }
        } else {
            ReminderCursor::Complete {
                last: claim.through,
            }
        }
    }
}

/// An authored change to install with the originating command's result and effects.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum ReminderMutation<Key, Payload> {
    Upsert {
        key: Key,
        schedule: ReminderSchedule,
        payload: Payload,
    },
    Cancel {
        key: Key,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReminderKey<'scope> {
    scope: StreamScope<'scope>,
    id: &'scope [u8],
}

impl<'scope> ReminderKey<'scope> {
    #[must_use]
    pub const fn new(scope: StreamScope<'scope>, id: &'scope [u8]) -> Self {
        Self { scope, id }
    }

    #[must_use]
    pub const fn scope(&self) -> &StreamScope<'scope> {
        &self.scope
    }

    #[must_use]
    pub const fn id(&self) -> &'scope [u8] {
        self.id
    }
}

/// A stream-wide schedule generation whose value fits the reminder command ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ReminderGeneration(NonZeroU64);

impl ReminderGeneration {
    pub const FIRST: Self = Self(NonZeroU64::MIN);
    pub const MAX_VALUE: u64 = u64::MAX >> 1;

    /// # Errors
    /// Returns the offered value when it exceeds the 63-bit schedule namespace.
    pub const fn new(value: NonZeroU64) -> Result<Self, InvalidReminderGeneration> {
        if value.get() <= Self::MAX_VALUE {
            Ok(Self(value))
        } else {
            Err(InvalidReminderGeneration { value })
        }
    }

    #[must_use]
    pub const fn get(self) -> NonZeroU64 {
        self.0
    }

    #[must_use]
    pub const fn checked_next(self) -> Option<Self> {
        if let Some(next) = self.0.checked_add(1)
            && let Ok(generation) = Self::new(next)
        {
            Some(generation)
        } else {
            None
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidReminderGeneration {
    value: NonZeroU64,
}

impl InvalidReminderGeneration {
    #[must_use]
    pub const fn value(self) -> NonZeroU64 {
        self.value
    }
}

/// The exact logical occurrence and its original retention generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReminderConsumptionToken<'scope> {
    key: ReminderKey<'scope>,
    generation: ReminderGeneration,
    sequence: u64,
    command_generation: CommandGeneration,
}

impl<'scope> ReminderConsumptionToken<'scope> {
    #[must_use]
    pub const fn new(
        key: ReminderKey<'scope>,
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

    #[must_use]
    pub const fn key(&self) -> &ReminderKey<'scope> {
        &self.key
    }

    #[must_use]
    pub const fn generation(&self) -> ReminderGeneration {
        self.generation
    }

    #[must_use]
    pub const fn sequence(&self) -> u64 {
        self.sequence
    }

    pub const fn command_generation(&self) -> CommandGeneration {
        self.command_generation
    }

    pub fn command_id(&self) -> CommandId {
        let generation = u128::from(self.generation.get().get()) << 65;
        let sequence = u128::from(self.sequence) << 1;
        // The shifted fields occupy disjoint bits above the nonzero namespace tag.
        CommandId::new(
            self.command_generation,
            REMINDER_DISCRIMINATOR_TAG | (generation + sequence),
        )
    }

    pub fn deduplication_key(&self) -> DeduplicationKey<'scope> {
        DeduplicationKey::new(self.key.scope, self.command_id())
    }

    fn check_command(&self, key: &DeduplicationKey<'_>) -> Result<(), ReminderRefusal> {
        self.key.check_command_scope(key.scope())?;
        if key.command_id() != self.command_id() {
            return Err(ReminderRefusal::WrongCommand);
        }
        Ok(())
    }
}

impl ReminderKey<'_> {
    fn check(self, observed: Self) -> Result<(), ReminderRefusal> {
        if self != observed {
            return Err(ReminderRefusal::WrongReminder);
        }
        Ok(())
    }

    fn check_command_scope(&self, observed: &StreamScope<'_>) -> Result<(), ReminderRefusal> {
        if &self.scope != observed {
            return Err(ReminderRefusal::WrongCommandScope);
        }
        Ok(())
    }
}

/// The hosting authority observed for a named stream in the current read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReminderAuthority<'scope> {
    scope: StreamScope<'scope>,
    epoch: Option<HostingEpoch>,
}

impl<'scope> ReminderAuthority<'scope> {
    #[must_use]
    pub const fn new(scope: StreamScope<'scope>, epoch: Option<HostingEpoch>) -> Self {
        Self { scope, epoch }
    }

    fn check(self, key: &ReminderKey<'_>, epoch: HostingEpoch) -> Result<(), ReminderRefusal> {
        if self.scope != key.scope {
            return Err(ReminderRefusal::WrongAuthorityScope);
        }
        epoch
            .check(self.epoch)
            .map_err(ReminderRefusal::EpochFenced)
    }
}

/// The occurrence and inclusive catch-up frontier captured by one claim.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReminderPending {
    sequence: u64,
    through: u64,
    command_generation: CommandGeneration,
    epoch: HostingEpoch,
}

impl ReminderPending {
    #[must_use]
    pub const fn new(
        sequence: u64,
        through: u64,
        command_generation: CommandGeneration,
        epoch: HostingEpoch,
    ) -> Self {
        Self {
            sequence,
            through,
            command_generation,
            epoch,
        }
    }

    #[must_use]
    pub const fn sequence(self) -> u64 {
        self.sequence
    }

    #[must_use]
    pub const fn through(self) -> u64 {
        self.through
    }

    pub const fn command_generation(self) -> CommandGeneration {
        self.command_generation
    }

    pub const fn epoch(self) -> HostingEpoch {
        self.epoch
    }

    fn token(
        self,
        key: ReminderKey<'_>,
        generation: ReminderGeneration,
    ) -> ReminderConsumptionToken<'_> {
        ReminderConsumptionToken::new(key, generation, self.sequence, self.command_generation)
    }

    fn check_retention(self, commands: &DeduplicationWindow<'_>) -> Result<(), ReminderRefusal> {
        match ineligible(&commands.retention(self.command_generation)) {
            Some(reason) => Err(ReminderRefusal::ClaimRetentionInconsistent {
                pending: self,
                reason,
            }),
            None => Ok(()),
        }
    }
}

/// A committed claim borrowing the exact command representation from storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReminderClaim<'view> {
    pending: ReminderPending,
    original: &'view [u8],
}

impl<'view> ReminderClaim<'view> {
    #[must_use]
    pub const fn new(pending: ReminderPending, original: &'view [u8]) -> Self {
        Self { pending, original }
    }

    #[must_use]
    pub const fn pending(&self) -> ReminderPending {
        self.pending
    }

    #[must_use]
    pub const fn original(&self) -> &'view [u8] {
        self.original
    }

    fn check_bytes(&self, offered: &[u8]) -> Result<(), ReminderRefusal> {
        if self.original != offered {
            return Err(ReminderRefusal::ConflictingCommandBytes);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReminderCursor {
    Waiting { next: u64 },
    Replay { next: u64, through: u64 },
    Complete { last: u64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReminderProgress<'view> {
    Cursor(ReminderCursor),
    Claimed(ReminderClaim<'view>),
}

impl ReminderProgress<'_> {
    fn fits(self, schedule: ReminderSchedule) -> bool {
        let last_sequence = schedule.last_sequence();
        match self {
            Self::Cursor(ReminderCursor::Waiting { next }) => next <= last_sequence,
            Self::Cursor(ReminderCursor::Complete { last }) => last == last_sequence,
            Self::Cursor(ReminderCursor::Replay { next, through }) => {
                let ReminderSchedule::Periodic {
                    catch_up: CatchUpPolicy::BoundedReplay { max_ticks },
                    ..
                } = schedule
                else {
                    return false;
                };
                let range = TickRange {
                    sequence: next,
                    through,
                };
                next != 0
                    && range.fits(last_sequence)
                    && through - next < max_ticks.get() as u64 - 1
            }
            Self::Claimed(claim) => {
                let ReminderPending {
                    sequence, through, ..
                } = claim.pending;
                let range = TickRange { sequence, through };
                range.fits(last_sequence)
                    && match schedule {
                        ReminderSchedule::Periodic {
                            catch_up: CatchUpPolicy::CoalesceLatest,
                            ..
                        } => sequence == through,
                        ReminderSchedule::Periodic {
                            catch_up: CatchUpPolicy::BoundedReplay { max_ticks },
                            ..
                        } => through - sequence < max_ticks.get() as u64,
                        ReminderSchedule::Once { .. }
                        | ReminderSchedule::Periodic {
                            catch_up: CatchUpPolicy::SkipMissed,
                            ..
                        } => true,
                    }
            }
        }
    }

    fn check(self, observed: Self) -> Result<(), ReminderRefusal> {
        match (self, observed) {
            (Self::Cursor(expected), Self::Cursor(actual)) if expected == actual => Ok(()),
            (Self::Claimed(expected), Self::Claimed(actual))
                if expected.pending == actual.pending =>
            {
                expected.check_bytes(actual.original)
            }
            _ => Err(ReminderRefusal::SupersededWrite),
        }
    }

    fn at_or_before(self, sequence: u64) -> bool {
        match self {
            Self::Cursor(
                ReminderCursor::Waiting { next } | ReminderCursor::Replay { next, .. },
            ) => next <= sequence,
            Self::Cursor(ReminderCursor::Complete { last }) => last < sequence,
            Self::Claimed(claim) => claim.pending.sequence <= sequence,
        }
    }
}

struct TickRange {
    sequence: u64,
    through: u64,
}

impl TickRange {
    fn fits(&self, last_sequence: u64) -> bool {
        self.sequence <= self.through && self.through <= last_sequence
    }
}

/// A validated reminder row. Recovery freshness is established by the store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReminderHead<'scope> {
    key: ReminderKey<'scope>,
    generation: ReminderGeneration,
    schedule: ReminderSchedule,
    progress: ReminderProgress<'scope>,
}

impl<'scope> ReminderHead<'scope> {
    /// # Errors
    /// Returns a replay limit that cannot be represented by the store.
    pub fn scheduled(
        key: ReminderKey<'scope>,
        generation: ReminderGeneration,
        schedule: ReminderSchedule,
    ) -> Result<Self, ReplayLimitOutOfRange> {
        schedule.check_replay_limit()?;
        Ok(Self {
            key,
            generation,
            schedule,
            progress: ReminderProgress::Cursor(ReminderCursor::Waiting { next: 0 }),
        })
    }

    /// Validate the shape of a row decoded from durable storage.
    ///
    /// # Errors
    /// Returns the replay limit or the original progress if it is invalid for the schedule.
    pub fn restore(
        key: ReminderKey<'scope>,
        generation: ReminderGeneration,
        schedule: ReminderSchedule,
        progress: ReminderProgress<'scope>,
    ) -> Result<Self, InvalidReminder<'scope>> {
        schedule
            .check_replay_limit()
            .map_err(InvalidReminder::ReplayLimit)?;
        if !progress.fits(schedule) {
            return Err(InvalidReminder::Progress { progress });
        }
        Ok(Self {
            key,
            generation,
            schedule,
            progress,
        })
    }

    #[must_use]
    pub const fn key(&self) -> &ReminderKey<'scope> {
        &self.key
    }

    #[must_use]
    pub const fn generation(&self) -> ReminderGeneration {
        self.generation
    }

    #[must_use]
    pub const fn schedule(&self) -> ReminderSchedule {
        self.schedule
    }

    #[must_use]
    pub const fn progress(&self) -> ReminderProgress<'scope> {
        self.progress
    }

    #[must_use]
    pub fn pending_token(&self) -> Option<ReminderConsumptionToken<'scope>> {
        match self.progress {
            ReminderProgress::Cursor(_) => None,
            ReminderProgress::Claimed(claim) => {
                Some(claim.pending.token(self.key, self.generation))
            }
        }
    }

    fn future_owner(&self, active: HostingEpoch) -> Option<HostingEpoch> {
        match self.progress {
            ReminderProgress::Claimed(claim) if claim.pending.epoch > active => {
                Some(claim.pending.epoch)
            }
            _ => None,
        }
    }

    fn check_owner(&self, active: HostingEpoch) -> Result<(), ReminderRefusal> {
        match self.future_owner(active) {
            Some(claim_epoch) => Err(ReminderRefusal::ClaimFromFutureOwner { claim_epoch }),
            None => Ok(()),
        }
    }

    fn check_progress(
        &self,
        generation: ReminderGeneration,
        expected: ReminderProgress<'_>,
        active: HostingEpoch,
    ) -> Result<(), ReminderRefusal> {
        self.check_owner(active)?;
        if self.generation != generation {
            return Err(ReminderRefusal::SupersededWrite);
        }
        expected.check(self.progress)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplayLimitOutOfRange {
    max_ticks: NonZeroUsize,
}

impl ReplayLimitOutOfRange {
    #[must_use]
    pub const fn max_ticks(self) -> NonZeroUsize {
        self.max_ticks
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InvalidReminder<'view> {
    ReplayLimit(ReplayLimitOutOfRange),
    Progress { progress: ReminderProgress<'view> },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReminderDelivery<'scope> {
    token: ReminderConsumptionToken<'scope>,
    epoch: HostingEpoch,
    due: PersistentTimestamp,
}

impl<'scope> ReminderDelivery<'scope> {
    #[must_use]
    pub const fn new(
        token: ReminderConsumptionToken<'scope>,
        epoch: HostingEpoch,
        due: PersistentTimestamp,
    ) -> Self {
        Self { token, epoch, due }
    }

    #[must_use]
    pub const fn token(&self) -> &ReminderConsumptionToken<'scope> {
        &self.token
    }

    pub const fn epoch(&self) -> HostingEpoch {
        self.epoch
    }

    #[must_use]
    pub const fn due(&self) -> PersistentTimestamp {
        self.due
    }
}

/// Pure claim and consumption decisions for one reminder under an offered epoch.
#[derive(Debug)]
pub struct ReminderScheduleMachine<'scope> {
    key: ReminderKey<'scope>,
    epoch: HostingEpoch,
}

impl<'scope> ReminderScheduleMachine<'scope> {
    #[must_use]
    pub const fn new(key: ReminderKey<'scope>, epoch: HostingEpoch) -> Self {
        Self { key, epoch }
    }

    /// Decide whether to wait, propose a claim, or dispatch a committed claim.
    ///
    /// # Errors
    /// Refuses uncorrelated reads, fenced authority or an inconsistent claim.
    pub fn poll<'view>(
        &self,
        authority: ReminderAuthority<'_>,
        head: &ReminderHead<'view>,
        now: PersistentTimestamp,
        commands: &DeduplicationWindow<'_>,
    ) -> Result<ReminderDecision<'scope, 'view>, ReminderRefusal> {
        authority.check(&self.key, self.epoch)?;
        self.key.check(head.key)?;
        self.key.check_command_scope(commands.scope())?;
        head.check_owner(self.epoch)?;

        match head.progress {
            ReminderProgress::Cursor(cursor) => Ok(self.poll_cursor(head, cursor, now, commands)),
            ReminderProgress::Claimed(claim) => {
                claim.pending.check_retention(commands)?;
                if claim.pending.epoch == self.epoch {
                    let token = claim.pending.token(self.key, head.generation);
                    let due = head.schedule.deadline(token.sequence);
                    Ok(ReminderDecision::Dispatch {
                        delivery: ReminderDelivery::new(token, self.epoch, due),
                        original: claim.original,
                    })
                } else {
                    let pending = ReminderPending {
                        epoch: self.epoch,
                        ..claim.pending
                    };
                    Ok(self.propose(
                        head,
                        ReminderClaimWrite::Adopt(ReminderClaim::new(pending, claim.original)),
                    ))
                }
            }
        }
    }

    fn poll_cursor<'view>(
        &self,
        head: &ReminderHead<'view>,
        cursor: ReminderCursor,
        now: PersistentTimestamp,
        commands: &DeduplicationWindow<'_>,
    ) -> ReminderDecision<'scope, 'view> {
        let range = match cursor {
            ReminderCursor::Waiting { next } => match head.schedule.waiting_range(next, now) {
                Ok(range) => range,
                Err(due) => return ReminderDecision::WaitUntil(due),
            },
            ReminderCursor::Replay { next, through } => TickRange {
                sequence: next,
                through,
            },
            ReminderCursor::Complete { .. } => return ReminderDecision::Complete,
        };

        let issued = commands.issued_through();
        if commands.expired_through() == Some(issued) {
            return match issued.checked_next() {
                Some(_) => ReminderDecision::AwaitIssuance {
                    expired_through: issued,
                },
                None => ReminderDecision::IssuanceExhausted,
            };
        }
        self.propose(
            head,
            ReminderClaimWrite::First {
                pending: ReminderPending::new(range.sequence, range.through, issued, self.epoch),
                due: head.schedule.deadline(range.sequence),
            },
        )
    }

    fn propose<'view>(
        &self,
        head: &ReminderHead<'view>,
        next: ReminderClaimWrite<'view>,
    ) -> ReminderDecision<'scope, 'view> {
        ReminderDecision::Write(ReminderUpdate {
            key: self.key,
            generation: head.generation,
            expected: head.progress,
            next,
        })
    }

    /// Correlate a freshly admitted command with the exact committed claim.
    ///
    /// # Errors
    /// Refuses mismatched authority, identity, claim or command bytes.
    pub fn consume<'view>(
        &self,
        authority: ReminderAuthority<'_>,
        lookup: ReminderLookup<'view>,
        delivery: &ReminderDelivery<'_>,
        fence: &DeduplicationFence<'_>,
    ) -> Result<ReminderConsumption<'scope, 'view>, ReminderRefusal> {
        authority.check(&self.key, self.epoch)?;
        self.key.check(delivery.token.key)?;
        self.key.check(*lookup.key())?;
        delivery.token.check_command(fence.key())?;
        let head = lookup.loaded()?;
        head.check_owner(self.epoch)?;
        let ReminderProgress::Claimed(claim) = head.progress else {
            return Err(ReminderRefusal::StaleDelivery);
        };
        if claim.pending.epoch != self.epoch {
            return Err(ReminderRefusal::StaleDelivery);
        }
        let expected = ReminderDelivery::new(
            claim.pending.token(self.key, head.generation),
            self.epoch,
            head.schedule.deadline(claim.pending.sequence),
        );
        if &expected != delivery {
            return Err(ReminderRefusal::StaleDelivery);
        }
        claim.check_bytes(fence.payload())?;
        Ok(ReminderConsumption {
            key: self.key,
            generation: head.generation,
            expected: claim,
            next: head.schedule.after(claim.pending),
        })
    }
}

#[must_use]
#[derive(Debug)]
pub enum ReminderDecision<'scope, 'view> {
    WaitUntil(PersistentTimestamp),
    AwaitIssuance {
        expired_through: CommandGeneration,
    },
    IssuanceExhausted,
    Write(ReminderUpdate<'scope, 'view>),
    Dispatch {
        delivery: ReminderDelivery<'scope>,
        original: &'view [u8],
    },
    Complete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReminderClaimWrite<'view> {
    First {
        pending: ReminderPending,
        due: PersistentTimestamp,
    },
    Adopt(ReminderClaim<'view>),
}

impl ReminderClaimWrite<'_> {
    const fn pending(self) -> ReminderPending {
        match self {
            Self::First { pending, .. } => pending,
            Self::Adopt(claim) => claim.pending,
        }
    }
}

/// A proposed claim write. Dispatch requires a fresh read of a committed claim.
///
/// ```compile_fail,E0451
/// fn forge(
///     key: bombay_domain_durable::ReminderKey<'static>,
///     generation: bombay_domain_durable::ReminderGeneration,
///     expected: bombay_domain_durable::ReminderProgress<'static>,
///     next: bombay_domain_durable::ReminderClaimWrite<'static>,
/// ) {
///     let _forged = bombay_domain_durable::ReminderUpdate { key, generation, expected, next };
/// }
/// ```
#[must_use]
#[derive(Debug)]
pub struct ReminderUpdate<'scope, 'view> {
    key: ReminderKey<'scope>,
    generation: ReminderGeneration,
    expected: ReminderProgress<'view>,
    next: ReminderClaimWrite<'view>,
}

impl<'scope, 'view> ReminderUpdate<'scope, 'view> {
    #[must_use]
    pub const fn key(&self) -> &ReminderKey<'scope> {
        &self.key
    }

    #[must_use]
    pub const fn generation(&self) -> ReminderGeneration {
        self.generation
    }

    #[must_use]
    pub const fn expected(&self) -> ReminderProgress<'view> {
        self.expected
    }

    #[must_use]
    pub const fn next(&self) -> ReminderClaimWrite<'view> {
        self.next
    }

    /// Recheck this proposal against the same authoritative read used for the claim write.
    ///
    /// # Errors
    /// Returns the precise fence, stale row, or retention refusal.
    pub fn check(
        &self,
        authority: ReminderAuthority<'_>,
        lookup: ReminderLookup<'_>,
        commands: &DeduplicationWindow<'_>,
    ) -> Result<(), ReminderRefusal> {
        let pending = self.next.pending();
        authority.check(&self.key, pending.epoch)?;
        self.key.check(*lookup.key())?;
        self.key.check_command_scope(commands.scope())?;
        let head = lookup.loaded()?;
        head.check_progress(self.generation, self.expected, pending.epoch)?;

        let offered = pending.command_generation;
        let Some(reason) = ineligible(&commands.retention(offered)) else {
            return Ok(());
        };
        Err(match self.expected {
            ReminderProgress::Claimed(claim) => ReminderRefusal::ClaimRetentionInconsistent {
                pending: claim.pending,
                reason,
            },
            ReminderProgress::Cursor(_) => {
                ReminderRefusal::ProposedGenerationIneligible { offered, reason }
            }
        })
    }
}

/// A cursor advance to commit with the exact command's result and effects.
///
/// ```compile_fail,E0451
/// fn forge(
///     key: bombay_domain_durable::ReminderKey<'static>,
///     generation: bombay_domain_durable::ReminderGeneration,
///     expected: bombay_domain_durable::ReminderClaim<'static>,
///     next: bombay_domain_durable::ReminderCursor,
/// ) {
///     let _forged = bombay_domain_durable::ReminderConsumption { key, generation, expected, next };
/// }
/// ```
#[must_use]
#[derive(Debug)]
pub struct ReminderConsumption<'scope, 'view> {
    key: ReminderKey<'scope>,
    generation: ReminderGeneration,
    expected: ReminderClaim<'view>,
    next: ReminderCursor,
}

impl<'scope, 'view> ReminderConsumption<'scope, 'view> {
    #[must_use]
    pub const fn key(&self) -> &ReminderKey<'scope> {
        &self.key
    }

    #[must_use]
    pub const fn generation(&self) -> ReminderGeneration {
        self.generation
    }

    #[must_use]
    pub const fn expected(&self) -> ReminderClaim<'view> {
        self.expected
    }

    #[must_use]
    pub const fn next(&self) -> ReminderCursor {
        self.next
    }

    #[must_use]
    pub fn token(&self) -> ReminderConsumptionToken<'scope> {
        self.expected.pending.token(self.key, self.generation)
    }

    /// Lend the fresh fence carried by this write after checking command identity and authority.
    ///
    /// # Errors
    /// Refuses a different scope, ID, original bytes or hosting epoch.
    pub fn bind<'fence, 'request>(
        &self,
        fence: &'fence DeduplicationFence<'request>,
        epoch: HostingEpoch,
    ) -> Result<&'fence DeduplicationFence<'request>, ReminderRefusal> {
        self.token().check_command(fence.key())?;
        self.expected.check_bytes(fence.payload())?;
        epoch
            .check(Some(self.expected.pending.epoch))
            .map_err(ReminderRefusal::EpochFenced)?;
        Ok(fence)
    }

    /// Recheck the claim as part of the fresh command's committing transaction.
    ///
    /// # Errors
    /// Refuses stale authority, a mismatched write or a changed claim.
    pub fn check(
        &self,
        authority: ReminderAuthority<'_>,
        lookup: ReminderLookup<'_>,
        fence: &DeduplicationFence<'_>,
        offered: HostingEpoch,
    ) -> Result<(), ReminderRefusal> {
        let epoch = self.expected.pending.epoch;
        authority.check(&self.key, epoch)?;
        self.bind(fence, offered)?;
        self.key.check(*lookup.key())?;
        let head = lookup.loaded()?;
        head.check_progress(
            self.generation,
            ReminderProgress::Claimed(self.expected),
            epoch,
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IneligibleCommandGeneration {
    Expired { through: CommandGeneration },
    Unissued { issued_through: CommandGeneration },
}

fn ineligible(retention: &GenerationRetention) -> Option<IneligibleCommandGeneration> {
    match *retention {
        GenerationRetention::Eligible => None,
        GenerationRetention::Expired { through } => {
            Some(IneligibleCommandGeneration::Expired { through })
        }
        GenerationRetention::Unissued { issued_through } => {
            Some(IneligibleCommandGeneration::Unissued { issued_through })
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReminderRefusal {
    WrongAuthorityScope,
    EpochFenced(EpochMismatch),
    WrongReminder,
    Absent,
    WrongCommandScope,
    ClaimFromFutureOwner {
        claim_epoch: HostingEpoch,
    },
    ProposedGenerationIneligible {
        offered: CommandGeneration,
        reason: IneligibleCommandGeneration,
    },
    ClaimRetentionInconsistent {
        pending: ReminderPending,
        reason: IneligibleCommandGeneration,
    },
    StaleDelivery,
    SupersededWrite,
    WrongCommand,
    ConflictingCommandBytes,
}

/// A coherent read stamped with the exact key, including on absence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReminderLookup<'view> {
    Missing(ReminderKey<'view>),
    Loaded(ReminderHead<'view>),
}

impl<'view> ReminderLookup<'view> {
    #[must_use]
    pub const fn key(&self) -> &ReminderKey<'view> {
        match self {
            Self::Missing(key) => key,
            Self::Loaded(head) => head.key(),
        }
    }

    fn loaded(self) -> Result<ReminderHead<'view>, ReminderRefusal> {
        match self {
            Self::Missing(_) => Err(ReminderRefusal::Absent),
            Self::Loaded(head) => Ok(head),
        }
    }

    /// Correlate the stopped offer and the reminder row from the same authoritative read.
    pub fn classify_stop<'command, RecordedResult>(
        self,
        token: &ReminderConsumptionToken<'_>,
        original: &[u8],
        authority: ReminderAuthority<'view>,
        stop: ScopedDeduplicationStop<'command, ReminderReceipt<'view, RecordedResult>>,
    ) -> ReminderStop<'view, 'command, RecordedResult> {
        if *stop.key() != token.deduplication_key() {
            return ReminderStop::WrongCommand(stop);
        }
        if stop.offered() != original {
            return ReminderStop::WrongOfferedBytes(stop);
        }
        if authority.scope != token.key.scope {
            return ReminderStop::WrongAuthority {
                observed: authority.scope,
                stop,
            };
        }

        let evidence = StopEvidence::from_stop(stop.stop());
        if let StopEvidence::Matching(key) = evidence
            && key != token.key
        {
            return ReminderStop::WrongRecordedReminder(stop);
        }
        if *self.key() != token.key {
            return ReminderStop::WrongLookup {
                observed: *self.key(),
                stop,
            };
        }
        if let Self::Loaded(head) = self {
            if let Some(active) = authority.epoch
                && head.future_owner(active).is_some()
            {
                return ReminderStop::FutureOwner { active, head, stop };
            }
            if evidence.contradicts(head, token) {
                return ReminderStop::Inconsistent { head, stop };
            }
        }
        ReminderStop::Command(stop)
    }
}

/// A result with the reminder key decoded from its own original command bytes.
#[derive(Debug)]
pub struct ReminderReceipt<'view, RecordedResult> {
    reminder: ReminderKey<'view>,
    result: RecordedResult,
}

impl<'view, RecordedResult> ReminderReceipt<'view, RecordedResult> {
    pub const fn restore(reminder: ReminderKey<'view>, result: RecordedResult) -> Self {
        Self { reminder, result }
    }

    pub const fn reminder(&self) -> &ReminderKey<'view> {
        &self.reminder
    }

    #[must_use]
    pub fn into_recorded_result(self) -> RecordedResult {
        self.result
    }
}

impl<RecordedResult, Reply, Rejection> Borrow<CommandResult<Reply, Rejection>>
    for ReminderReceipt<'_, RecordedResult>
where
    RecordedResult: Borrow<CommandResult<Reply, Rejection>>,
{
    fn borrow(&self) -> &CommandResult<Reply, Rejection> {
        self.result.borrow()
    }
}

/// Result of correlating a deduplication stop with the observed reminder.
///
/// ```compile_fail
/// #![deny(unused_must_use)]
/// fn discard<'view, 'command>(
///     row: bombay_domain_durable::ReminderLookup<'view>,
///     token: &bombay_domain_durable::ReminderConsumptionToken<'_>,
///     authority: bombay_domain_durable::ReminderAuthority<'view>,
///     stop: bombay_domain_durable::ScopedDeduplicationStop<
///         'command,
///         bombay_domain_durable::ReminderReceipt<
///             'view, &'view bombay_domain_durable::CommandResult<u8, u8>,
///         >,
///     >,
/// ) {
///     row.classify_stop(token, stop.offered(), authority, stop);
/// }
/// ```
#[must_use]
#[derive(Debug)]
pub enum ReminderStop<'view, 'command, RecordedResult> {
    Command(ScopedDeduplicationStop<'command, ReminderReceipt<'view, RecordedResult>>),
    WrongCommand(ScopedDeduplicationStop<'command, ReminderReceipt<'view, RecordedResult>>),
    WrongOfferedBytes(ScopedDeduplicationStop<'command, ReminderReceipt<'view, RecordedResult>>),
    WrongRecordedReminder(
        ScopedDeduplicationStop<'command, ReminderReceipt<'view, RecordedResult>>,
    ),
    WrongAuthority {
        observed: StreamScope<'view>,
        stop: ScopedDeduplicationStop<'command, ReminderReceipt<'view, RecordedResult>>,
    },
    WrongLookup {
        observed: ReminderKey<'view>,
        stop: ScopedDeduplicationStop<'command, ReminderReceipt<'view, RecordedResult>>,
    },
    FutureOwner {
        active: HostingEpoch,
        head: ReminderHead<'view>,
        stop: ScopedDeduplicationStop<'command, ReminderReceipt<'view, RecordedResult>>,
    },
    Inconsistent {
        head: ReminderHead<'view>,
        stop: ScopedDeduplicationStop<'command, ReminderReceipt<'view, RecordedResult>>,
    },
}

enum StopEvidence<'view> {
    RefusedLookup,
    Ineligible,
    ConflictingRecord,
    Matching(ReminderKey<'view>),
}

impl<'view> StopEvidence<'view> {
    fn from_stop<RecordedResult>(
        stop: &DeduplicationStop<ReminderReceipt<'view, RecordedResult>>,
    ) -> Self {
        match stop {
            DeduplicationStop::DuplicateRecorded(receipt)
            | DeduplicationStop::RetentionExpired {
                recorded: Some(RecordedEvidence::Matching(receipt)),
                ..
            }
            | DeduplicationStop::InconsistentHorizon {
                recorded: RecordedEvidence::Matching(receipt),
                ..
            } => Self::Matching(receipt.reminder),
            DeduplicationStop::ConflictingPayload
            | DeduplicationStop::RetentionExpired {
                recorded: Some(RecordedEvidence::ConflictingPayload),
                ..
            }
            | DeduplicationStop::InconsistentHorizon {
                recorded: RecordedEvidence::ConflictingPayload,
                ..
            } => Self::ConflictingRecord,
            DeduplicationStop::RetentionExpired { recorded: None, .. }
            | DeduplicationStop::Refused(DeduplicationRefusal::UnissuedGeneration { .. }) => {
                Self::Ineligible
            }
            DeduplicationStop::Refused(
                DeduplicationRefusal::ScopeMismatch | DeduplicationRefusal::LookupMismatch,
            )
            | DeduplicationStop::Unreadable(_)
            | DeduplicationStop::RetentionExpired {
                recorded: Some(RecordedEvidence::Unreadable(_)),
                ..
            }
            | DeduplicationStop::InconsistentHorizon {
                recorded: RecordedEvidence::Unreadable(_),
                ..
            } => Self::RefusedLookup,
        }
    }

    fn contradicts(self, head: ReminderHead<'_>, token: &ReminderConsumptionToken<'_>) -> bool {
        match self {
            Self::RefusedLookup => return false,
            Self::Ineligible => return head.pending_token().as_ref() == Some(token),
            Self::ConflictingRecord | Self::Matching(_) => {}
        }

        match head.generation.cmp(&token.generation) {
            Ordering::Less => matches!(self, Self::Matching(_)),
            Ordering::Equal => head.progress.at_or_before(token.sequence),
            Ordering::Greater => false,
        }
    }
}
