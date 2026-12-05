use std::borrow::Borrow;
use std::num::{NonZeroU64, NonZeroU128};

use super::receipt::{CommandResult, ResultRetention};

/// The exact stream identity selected by the durable interpreter.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamScope<'scope> {
    deployment: &'scope str,
    family: &'scope str,
    entity_id: &'scope [u8],
}

impl<'scope> StreamScope<'scope> {
    pub const fn new(
        deployment: &'scope str,
        family: &'scope str,
        entity_id: &'scope [u8],
    ) -> Self {
        Self {
            deployment,
            family,
            entity_id,
        }
    }

    #[must_use]
    pub const fn deployment(&self) -> &'scope str {
        self.deployment
    }

    #[must_use]
    pub const fn family(&self) -> &'scope str {
        self.family
    }

    #[must_use]
    pub const fn entity_id(&self) -> &'scope [u8] {
        self.entity_id
    }
}

/// A positive retention generation, independent of hosting epoch and stream version.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CommandGeneration(NonZeroU64);

impl CommandGeneration {
    pub const fn new(value: NonZeroU64) -> Self {
        Self(value)
    }

    #[must_use]
    pub const fn get(self) -> NonZeroU64 {
        self.0
    }

    /// The next generation, or `None` at exhaustion.
    #[must_use]
    pub const fn checked_next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(next) => Some(Self(next)),
            None => None,
        }
    }
}

/// A command's stable identity within one stream, carried unchanged through retries.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommandId {
    generation: CommandGeneration,
    discriminator: NonZeroU128,
}

impl CommandId {
    pub const fn new(generation: CommandGeneration, discriminator: NonZeroU128) -> Self {
        Self {
            generation,
            discriminator,
        }
    }

    pub const fn generation(self) -> CommandGeneration {
        self.generation
    }

    #[must_use]
    pub const fn discriminator(self) -> NonZeroU128 {
        self.discriminator
    }
}

pub(super) const REMINDER_DISCRIMINATOR_TAG: NonZeroU128 = NonZeroU128::MIN;

/// A command ID admitted to the ordinary and outbox-recipient namespace.
///
/// ```compile_fail,E0423
/// fn forge(id: bombay_domain_durable::CommandId) {
///     let _forged = bombay_domain_durable::OrdinaryCommandId(id);
/// }
/// ```
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OrdinaryCommandId(CommandId);

impl TryFrom<CommandId> for OrdinaryCommandId {
    type Error = ReservedReminderCommand;

    fn try_from(id: CommandId) -> Result<Self, Self::Error> {
        if id.discriminator().get() & REMINDER_DISCRIMINATOR_TAG.get() == 0 {
            Ok(Self(id))
        } else {
            Err(ReservedReminderCommand { id })
        }
    }
}

impl OrdinaryCommandId {
    /// Clear the bit reserved for deterministic reminder identities.
    #[must_use]
    pub const fn clear_reserved_bit(discriminator: u128) -> u128 {
        discriminator & !REMINDER_DISCRIMINATOR_TAG.get()
    }

    pub const fn get(self) -> CommandId {
        self.0
    }
}

/// An ID with the discriminator bit reserved for reminders.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReservedReminderCommand {
    id: CommandId,
}

impl ReservedReminderCommand {
    pub const fn id(self) -> CommandId {
        self.id
    }
}

/// The stream and command identity of an authoritative deduplication lookup.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeduplicationKey<'scope> {
    scope: StreamScope<'scope>,
    command_id: CommandId,
}

impl<'scope> DeduplicationKey<'scope> {
    pub const fn new(scope: StreamScope<'scope>, command_id: CommandId) -> Self {
        Self { scope, command_id }
    }

    #[must_use]
    pub const fn scope(&self) -> &StreamScope<'scope> {
        &self.scope
    }

    pub const fn command_id(&self) -> CommandId {
        self.command_id
    }
}

/// The inclusive issuance and expiration watermarks for one stream.
#[must_use]
#[derive(Debug)]
pub struct Horizon<Scope> {
    scope: Scope,
    issued_through: CommandGeneration,
    expired_through: Option<CommandGeneration>,
}

pub type DeduplicationWindow<'scope> = Horizon<StreamScope<'scope>>;

impl<Scope: Copy> Horizon<Scope> {
    /// Validate the watermarks read together from the durable store.
    ///
    /// # Errors
    /// Returns `ExpirationBeyondIssuance` if expiry is ahead of issuance.
    pub fn new(
        scope: Scope,
        issued_through: CommandGeneration,
        expired_through: Option<CommandGeneration>,
    ) -> Result<Self, HorizonError> {
        if expired_through.is_some_and(|through| through > issued_through) {
            return Err(HorizonError::ExpirationBeyondIssuance);
        }
        Ok(Self {
            scope,
            issued_through,
            expired_through,
        })
    }

    #[must_use]
    pub const fn scope(&self) -> &Scope {
        &self.scope
    }

    pub const fn issued_through(&self) -> CommandGeneration {
        self.issued_through
    }

    #[must_use]
    pub const fn expired_through(&self) -> Option<CommandGeneration> {
        self.expired_through
    }

    /// Classify a generation for admission or pruning within this stream.
    pub fn retention(&self, generation: CommandGeneration) -> GenerationRetention {
        if let Some(through) = self.expired_through
            && generation <= through
        {
            GenerationRetention::Expired { through }
        } else if generation > self.issued_through {
            GenerationRetention::Unissued {
                issued_through: self.issued_through,
            }
        } else {
            GenerationRetention::Eligible
        }
    }

    /// Propose new watermarks. The store publishes them after durably advancing
    /// from the current watermarks. An uncertain advance requires a fresh read.
    ///
    /// # Errors
    /// Checks range, then issuance regression, then expiration regression.
    pub fn advance(
        &self,
        issued_through: CommandGeneration,
        expired_through: Option<CommandGeneration>,
    ) -> Result<Self, HorizonError> {
        let proposed = Self::new(self.scope, issued_through, expired_through)?;
        if issued_through < self.issued_through {
            return Err(HorizonError::IssuanceRegressed);
        }
        if expired_through < self.expired_through {
            return Err(HorizonError::ExpirationRegressed);
        }
        Ok(proposed)
    }

    /// Apply the horizon to evidence already classified against the exact scoped key.
    pub fn classify_recorded<RecordedResult>(
        &self,
        generation: CommandGeneration,
        recorded: Option<RecordedEvidence<RecordedResult>>,
    ) -> Option<DeduplicationStop<RecordedResult>> {
        Some(match (self.retention(generation), recorded) {
            (GenerationRetention::Eligible, None) => return None,
            (GenerationRetention::Eligible, Some(RecordedEvidence::Matching(result))) => {
                DeduplicationStop::DuplicateRecorded(result)
            }
            (GenerationRetention::Eligible, Some(RecordedEvidence::ConflictingPayload)) => {
                DeduplicationStop::ConflictingPayload
            }
            (GenerationRetention::Eligible, Some(RecordedEvidence::Unreadable(result))) => {
                DeduplicationStop::Unreadable(result)
            }
            (GenerationRetention::Expired { through }, recorded) => {
                DeduplicationStop::RetentionExpired { through, recorded }
            }
            (GenerationRetention::Unissued { issued_through }, Some(recorded)) => {
                DeduplicationStop::InconsistentHorizon {
                    issued_through,
                    observed: generation,
                    recorded,
                }
            }
            (GenerationRetention::Unissued { issued_through }, None) => {
                DeduplicationStop::Refused(DeduplicationRefusal::UnissuedGeneration {
                    issued_through,
                    requested: generation,
                })
            }
        })
    }
}

impl Horizon<StreamScope<'_>> {
    /// Classify the original command bytes using a lookup from the same store read.
    /// A fresh verdict establishes eligibility and absence at that read.
    pub fn classify<'request, RecordedResult>(
        &self,
        key: &'request DeduplicationKey<'request>,
        payload: &'request [u8],
        lookup: DeduplicationLookup<'_, RecordedResult>,
    ) -> DeduplicationVerdict<'request, RecordedResult> {
        if key.scope != self.scope {
            return DeduplicationVerdict::Stopped(DeduplicationStop::Refused(
                DeduplicationRefusal::ScopeMismatch,
            ));
        }
        let (lookup_key, record) = match lookup {
            DeduplicationLookup::Missing(key) => (key, None),
            DeduplicationLookup::Recorded(record) => (record.key, Some(record)),
        };
        if lookup_key != *key {
            return DeduplicationVerdict::Stopped(DeduplicationStop::Refused(
                DeduplicationRefusal::LookupMismatch,
            ));
        }

        let generation = key.command_id.generation;
        let recorded = record.map(|record| {
            if record.payload == payload {
                RecordedEvidence::Matching(record.result)
            } else {
                RecordedEvidence::ConflictingPayload
            }
        });
        match self.classify_recorded(generation, recorded) {
            None => DeduplicationVerdict::Fresh(DeduplicationFence { key, payload }),
            Some(stop) => DeduplicationVerdict::Stopped(stop),
        }
    }

    /// Classify a command and retain the exact offer even when admission stops.
    ///
    /// # Errors
    /// Returns the observed stop with the key and bytes that were classified.
    pub fn classify_scoped<'request, RecordedResult>(
        &self,
        key: &'request DeduplicationKey<'request>,
        payload: &'request [u8],
        lookup: DeduplicationLookup<'_, RecordedResult>,
    ) -> Result<DeduplicationFence<'request>, ScopedDeduplicationStop<'request, RecordedResult>>
    {
        match self.classify(key, payload, lookup) {
            DeduplicationVerdict::Fresh(fence) => Ok(fence),
            DeduplicationVerdict::Stopped(stop) => Err(ScopedDeduplicationStop {
                key: *key,
                offered: payload,
                stop,
            }),
        }
    }
}

/// How a generation relates to the stream's watermarks.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum GenerationRetention {
    Expired { through: CommandGeneration },
    Eligible,
    Unissued { issued_through: CommandGeneration },
}

/// A refused retention horizon or advance.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum HorizonError {
    ExpirationBeyondIssuance,
    IssuanceRegressed,
    ExpirationRegressed,
}

/// A stored result and the exact command representation that produced it.
#[must_use]
#[derive(Debug)]
pub struct DeduplicationRecord<'record, RecordedResult> {
    key: DeduplicationKey<'record>,
    payload: &'record [u8],
    result: RecordedResult,
}

impl<'record, RecordedResult> DeduplicationRecord<'record, RecordedResult> {
    /// Validate a result read from durable storage while retaining its ownership.
    ///
    /// # Errors
    /// Returns the original result if it has no durable receipt.
    pub fn new<Reply, Rejection>(
        key: DeduplicationKey<'record>,
        payload: &'record [u8],
        result: RecordedResult,
    ) -> Result<Self, TransientResult<RecordedResult>>
    where
        RecordedResult: Borrow<CommandResult<Reply, Rejection>>,
    {
        match result.borrow() {
            CommandResult::NoOpAccepted {
                retention: ResultRetention::Transient,
                ..
            }
            | CommandResult::DomainRejected {
                retention: ResultRetention::Transient,
                ..
            } => Err(TransientResult(result)),
            CommandResult::Committed { .. }
            | CommandResult::NoOpAccepted {
                retention: ResultRetention::Recorded(_),
                ..
            }
            | CommandResult::DomainRejected {
                retention: ResultRetention::Recorded(_),
                ..
            } => Ok(Self {
                key,
                payload,
                result,
            }),
        }
    }
}

/// A result refused as a deduplication record because it was transient.
#[must_use]
#[derive(Debug)]
pub struct TransientResult<RecordedResult>(RecordedResult);

impl<RecordedResult> TransientResult<RecordedResult> {
    #[must_use]
    pub fn into_command_result(self) -> RecordedResult {
        self.0
    }
}

/// A successful, consistent store lookup. Absence is stamped with the looked-up key.
#[must_use]
#[derive(Debug)]
pub enum DeduplicationLookup<'record, RecordedResult> {
    Missing(DeduplicationKey<'record>),
    Recorded(DeduplicationRecord<'record, RecordedResult>),
}

/// Whether a command can be decided or must stop on the observed evidence.
#[must_use]
#[derive(Debug)]
pub enum DeduplicationVerdict<'request, RecordedResult> {
    Fresh(DeduplicationFence<'request>),
    Stopped(DeduplicationStop<RecordedResult>),
}

/// The eligible command and exact payload to recheck in the write transaction.
///
/// ```compile_fail,E0451
/// fn forge(key: &bombay_domain_durable::DeduplicationKey<'_>) {
///     let _fence = bombay_domain_durable::DeduplicationFence { key, payload: b"payload" };
/// }
/// ```
#[must_use]
#[derive(Debug)]
pub struct DeduplicationFence<'request> {
    key: &'request DeduplicationKey<'request>,
    payload: &'request [u8],
}

impl<'request> DeduplicationFence<'request> {
    #[must_use]
    pub const fn key(&self) -> &'request DeduplicationKey<'request> {
        self.key
    }

    #[must_use]
    pub const fn payload(&self) -> &'request [u8] {
        self.payload
    }

    /// Recheck the bound command against the transaction's current horizon and lookup.
    ///
    /// # Errors
    /// Returns the exact stop when the transaction can no longer admit the command.
    pub fn check<RecordedResult>(
        &self,
        window: &DeduplicationWindow<'_>,
        lookup: DeduplicationLookup<'_, RecordedResult>,
    ) -> Result<(), DeduplicationStop<RecordedResult>> {
        match window.classify(self.key, self.payload, lookup) {
            DeduplicationVerdict::Fresh(_) => Ok(()),
            DeduplicationVerdict::Stopped(stop) => Err(stop),
        }
    }

    /// Recheck this exact offer and preserve its correlation on refusal.
    ///
    /// # Errors
    /// Returns the observed stop with this fence's key and bytes.
    pub fn check_scoped<RecordedResult>(
        &self,
        window: &DeduplicationWindow<'_>,
        lookup: DeduplicationLookup<'_, RecordedResult>,
    ) -> Result<(), ScopedDeduplicationStop<'request, RecordedResult>> {
        window
            .classify_scoped(self.key, self.payload, lookup)
            .map(drop)
    }
}

/// A classified stop and the exact offer the window classified.
///
/// ```compile_fail,E0451
/// fn forge(key: bombay_domain_durable::DeduplicationKey<'_>,
///          stop: bombay_domain_durable::DeduplicationStop<()>) {
///     let _forged = bombay_domain_durable::ScopedDeduplicationStop { key, offered: b"offer", stop };
/// }
/// ```
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub struct ScopedDeduplicationStop<'scope, RecordedResult> {
    key: DeduplicationKey<'scope>,
    offered: &'scope [u8],
    stop: DeduplicationStop<RecordedResult>,
}

impl<'scope, RecordedResult> ScopedDeduplicationStop<'scope, RecordedResult> {
    #[must_use]
    pub const fn key(&self) -> &DeduplicationKey<'scope> {
        &self.key
    }

    #[must_use]
    pub const fn offered(&self) -> &'scope [u8] {
        self.offered
    }

    #[must_use]
    pub const fn stop(&self) -> &DeduplicationStop<RecordedResult> {
        &self.stop
    }

    pub fn into_stop(self) -> DeduplicationStop<RecordedResult> {
        self.stop
    }
}

/// A duplicate, payload conflict, ineligible generation, or inconsistent observation.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum DeduplicationStop<RecordedResult> {
    DuplicateRecorded(RecordedResult),
    ConflictingPayload,
    Unreadable(RecordedResult),
    RetentionExpired {
        through: CommandGeneration,
        recorded: Option<RecordedEvidence<RecordedResult>>,
    },
    InconsistentHorizon {
        issued_through: CommandGeneration,
        observed: CommandGeneration,
        recorded: RecordedEvidence<RecordedResult>,
    },
    Refused(DeduplicationRefusal),
}

/// What a record for the exact key proves about the offered command bytes.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum RecordedEvidence<RecordedResult> {
    Matching(RecordedResult),
    ConflictingPayload,
    Unreadable(RecordedResult),
}

/// A request or lookup that cannot be accepted by this window.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum DeduplicationRefusal {
    ScopeMismatch,
    LookupMismatch,
    UnissuedGeneration {
        issued_through: CommandGeneration,
        requested: CommandGeneration,
    },
}
