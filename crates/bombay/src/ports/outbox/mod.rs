//! Narrow Layer 2b outbox persistence, transport, clock, and bounded relay ports (`ADR 0001`).
//!
//! `OutboxPort` and `OutboxTransportPort` own owned, `Send + Sync + Unpin + 'static`
//! boundary carriers around the pure Layer 2a `domain::durable::outbox` state machine
//! without leaking `mnesis*`, `zenoh*`, `axum*`, or `serde*` types.

mod config;
mod relay;

use std::cmp::Ordering;
use std::error::Error;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub use crate::domain::durable::{
    CommandGeneration, CommandId, DeduplicationKey, EpochMismatch, ExternalEffectContract,
    HostingEpoch, OutboxAuthority, OutboxClaim, OutboxDecision, OutboxDeliveryToken, OutboxEvent,
    OutboxHead, OutboxIntent, OutboxProgress, OutboxQuarantine, OutboxRefusal, OutboxRelayMachine,
    OutboxRoute, OutboxStamp, OutboxTime, OutboxUpdate, PoisonDisposition, PriorPublication,
    PublicationAck, PublicationConfirmation, PublicationObservation, PublicationRefusal,
    ReconciliationObservation, StreamScope, UncertainPublication,
};
pub use config::{
    OutboxConfigError, OutboxCycleReport, OutboxItemFailure, OutboxRelayConfig, OutboxRelayError,
    OutboxRelayHandle, OutboxRetryPolicy, OutboxShutdownReason, OutboxShutdownReport,
    TerminalPoisonDisposition,
};
pub use relay::OutboxRelay;

/// Owned stream identity mirroring [`StreamScope`].
///
/// Uses `Arc<str>` and `Arc<[u8]>` so clones across tasks and stamps are `O(1)` refcount bumps.
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OwnedStreamScope {
    deployment: Arc<str>,
    family: Arc<str>,
    entity_id: Arc<[u8]>,
}

impl OwnedStreamScope {
    /// Construct an owned stream identity.
    pub fn new(
        deployment: impl Into<Arc<str>>,
        family: impl Into<Arc<str>>,
        entity_id: impl Into<Arc<[u8]>>,
    ) -> Self {
        Self {
            deployment: deployment.into(),
            family: family.into(),
            entity_id: entity_id.into(),
        }
    }

    /// Borrow as a Layer 2a [`StreamScope`].
    pub fn as_scope(&self) -> StreamScope<'_> {
        StreamScope::new(&self.deployment, &self.family, &self.entity_id)
    }

    /// Borrow the deployment identifier.
    #[must_use]
    pub fn deployment(&self) -> &str {
        &self.deployment
    }

    /// Borrow the aggregate or actor family name.
    #[must_use]
    pub fn family(&self) -> &str {
        &self.family
    }

    /// Borrow the exact entity identifier bytes.
    #[must_use]
    pub fn entity_id(&self) -> &[u8] {
        &self.entity_id
    }
}

impl From<StreamScope<'_>> for OwnedStreamScope {
    fn from(scope: StreamScope<'_>) -> Self {
        Self::new(scope.deployment(), scope.family(), scope.entity_id())
    }
}

/// Owned unique identity of one emitted outbox effect (`(origin_scope, origin_command, ordinal)`).
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedDeliveryToken {
    origin_scope: OwnedStreamScope,
    origin_command: CommandId,
    ordinal: u32,
}

impl Ord for OwnedDeliveryToken {
    fn cmp(&self, other: &Self) -> Ordering {
        self.origin_scope
            .cmp(&other.origin_scope)
            .then_with(|| {
                self.origin_command
                    .generation()
                    .get()
                    .cmp(&other.origin_command.generation().get())
            })
            .then_with(|| {
                self.origin_command
                    .discriminator()
                    .cmp(&other.origin_command.discriminator())
            })
            .then_with(|| self.ordinal.cmp(&other.ordinal))
    }
}

impl PartialOrd for OwnedDeliveryToken {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Hash for OwnedDeliveryToken {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.origin_scope.hash(state);
        self.origin_command.generation().get().hash(state);
        self.origin_command.discriminator().hash(state);
        self.ordinal.hash(state);
    }
}

impl OwnedDeliveryToken {
    /// Construct an owned delivery token for one emitted outbox effect.
    pub const fn new(
        origin_scope: OwnedStreamScope,
        origin_command: CommandId,
        ordinal: u32,
    ) -> Self {
        Self {
            origin_scope,
            origin_command,
            ordinal,
        }
    }

    /// Borrow as a Layer 2a [`OutboxDeliveryToken`].
    pub fn as_token(&self) -> OutboxDeliveryToken<'_> {
        OutboxDeliveryToken::new(
            DeduplicationKey::new(self.origin_scope.as_scope(), self.origin_command),
            self.ordinal,
        )
    }

    /// Borrow the origin stream identity.
    #[must_use]
    pub const fn origin_scope(&self) -> &OwnedStreamScope {
        &self.origin_scope
    }

    /// Return the originating command identity.
    pub const fn origin_command(&self) -> CommandId {
        self.origin_command
    }

    /// Return the zero-based ordinal within the originating command's emitted intents.
    #[must_use]
    pub const fn ordinal(&self) -> u32 {
        self.ordinal
    }
}

impl From<OutboxDeliveryToken<'_>> for OwnedDeliveryToken {
    fn from(token: OutboxDeliveryToken<'_>) -> Self {
        Self::new(
            OwnedStreamScope::from(*token.origin().scope()),
            token.origin().command_id(),
            token.ordinal(),
        )
    }
}

/// Owned destination route and confirmation contract.
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OwnedOutboxRoute {
    /// Route to another durable Bombay entity stream.
    Durable {
        /// Recipient stream scope.
        recipient: OwnedStreamScope,
        /// Minimum confirmation required to advance the outbox checkpoint to `Published`.
        acknowledgement: PublicationAck,
    },
    /// Route to an external provider with an explicit recovery contract.
    External {
        /// Opaque destination address bytes.
        destination: Arc<[u8]>,
        /// Recovery contract enforced by the external provider.
        contract: ExternalEffectContract,
    },
}

impl OwnedOutboxRoute {
    /// Borrow as a Layer 2a [`OutboxRoute`].
    pub fn as_route(&self) -> OutboxRoute<'_> {
        match self {
            Self::Durable {
                recipient,
                acknowledgement,
            } => OutboxRoute::Durable {
                recipient: recipient.as_scope(),
                acknowledgement: *acknowledgement,
            },
            Self::External {
                destination,
                contract,
            } => OutboxRoute::External {
                destination,
                contract: *contract,
            },
        }
    }

    pub(crate) const fn reconciles(&self) -> bool {
        matches!(
            self,
            Self::External {
                contract: ExternalEffectContract::Reconciled,
                ..
            }
        )
    }

    const fn accepts(&self, confirmation: PublicationConfirmation) -> bool {
        matches!(
            (self, confirmation),
            (
                Self::Durable { .. },
                PublicationConfirmation::RecipientCommitted
            ) | (
                Self::External { .. },
                PublicationConfirmation::ExternalEffectConfirmed
            ) | (
                Self::Durable {
                    acknowledgement: PublicationAck::TransportAccepted,
                    ..
                },
                PublicationConfirmation::TransportAccepted
            )
        )
    }

    const fn supports(&self, progress: OutboxProgress) -> bool {
        match progress {
            OutboxProgress::Published(confirmation) => self.accepts(confirmation),
            OutboxProgress::Reconciling => self.reconciles(),
            OutboxProgress::Publishing(PriorPublication::Unresolved)
            | OutboxProgress::RetryAt {
                prior: PriorPublication::Unresolved,
                ..
            } => !self.reconciles(),
            _ => true,
        }
    }
}

impl From<OutboxRoute<'_>> for OwnedOutboxRoute {
    fn from(route: OutboxRoute<'_>) -> Self {
        match route {
            OutboxRoute::Durable {
                recipient,
                acknowledgement,
            } => Self::Durable {
                recipient: OwnedStreamScope::from(recipient),
                acknowledgement,
            },
            OutboxRoute::External {
                destination,
                contract,
            } => Self::External {
                destination: Arc::from(destination),
                contract,
            },
        }
    }
}

/// Caller-supplied outbox effect draft paired with a durable command before stamping (`OUT-01`).
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutboxDraft {
    route: OwnedOutboxRoute,
    payload: Arc<[u8]>,
}

impl OutboxDraft {
    /// Construct an outbox draft for the given destination route and payload bytes.
    pub fn new(route: OwnedOutboxRoute, payload: impl Into<Arc<[u8]>>) -> Self {
        Self {
            route,
            payload: payload.into(),
        }
    }

    /// Borrow the destination route.
    #[must_use]
    pub const fn route(&self) -> &OwnedOutboxRoute {
        &self.route
    }

    /// Borrow the exact payload bytes.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }
}

/// Owned immutable outbox intent (`token`, `route`, `payload`).
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedOutboxIntent {
    token: OwnedDeliveryToken,
    route: OwnedOutboxRoute,
    payload: Arc<[u8]>,
}

impl OwnedOutboxIntent {
    /// Construct an owned immutable outbox intent.
    pub fn new(
        token: OwnedDeliveryToken,
        route: OwnedOutboxRoute,
        payload: impl Into<Arc<[u8]>>,
    ) -> Self {
        Self {
            token,
            route,
            payload: payload.into(),
        }
    }

    /// Borrow as a Layer 2a [`OutboxIntent`].
    pub fn as_intent(&self) -> OutboxIntent<'_> {
        OutboxIntent::new(
            self.token.as_token(),
            self.route.as_route(),
            self.payload.as_ref(),
        )
    }

    /// Borrow the unique delivery token.
    #[must_use]
    pub const fn token(&self) -> &OwnedDeliveryToken {
        &self.token
    }

    /// Borrow the destination route.
    #[must_use]
    pub const fn route(&self) -> &OwnedOutboxRoute {
        &self.route
    }

    /// Borrow the immutable payload bytes.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }
}

impl From<OutboxIntent<'_>> for OwnedOutboxIntent {
    fn from(intent: OutboxIntent<'_>) -> Self {
        Self::new(
            OwnedDeliveryToken::from(*intent.token()),
            OwnedOutboxRoute::from(*intent.route()),
            intent.payload(),
        )
    }
}

/// Owned correlation stamp `(token, epoch, revision)`.
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedOutboxStamp {
    token: OwnedDeliveryToken,
    epoch: HostingEpoch,
    revision: u64,
}

impl OwnedOutboxStamp {
    /// Construct an owned correlation stamp.
    pub const fn new(token: OwnedDeliveryToken, epoch: HostingEpoch, revision: u64) -> Self {
        Self {
            token,
            epoch,
            revision,
        }
    }

    /// Borrow as a Layer 2a [`OutboxStamp`].
    pub fn as_stamp(&self) -> OutboxStamp<'_> {
        OutboxStamp::new(self.token.as_token(), self.epoch, self.revision)
    }

    /// Borrow the delivery token.
    #[must_use]
    pub const fn token(&self) -> &OwnedDeliveryToken {
        &self.token
    }

    /// Return the hosting epoch of this stamp.
    pub const fn epoch(&self) -> HostingEpoch {
        self.epoch
    }

    /// Return the monotonic checkpoint revision of this stamp.
    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.revision
    }
}

impl From<OutboxStamp<'_>> for OwnedOutboxStamp {
    fn from(stamp: OutboxStamp<'_>) -> Self {
        Self::new(
            OwnedDeliveryToken::from(*stamp.token()),
            stamp.epoch(),
            stamp.revision(),
        )
    }
}

/// Owned persisted outbox checkpoint `(stamp, progress)`.
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedOutboxHead {
    stamp: OwnedOutboxStamp,
    progress: OutboxProgress,
}

impl OwnedOutboxHead {
    /// Construct the initial `Ready` head at revision `0`.
    pub const fn ready(token: OwnedDeliveryToken, epoch: HostingEpoch) -> Self {
        Self::new(
            OwnedOutboxStamp::new(token, epoch, 0),
            OutboxProgress::Ready,
        )
    }

    /// Construct a checkpoint head at the given stamp and progress.
    pub const fn new(stamp: OwnedOutboxStamp, progress: OutboxProgress) -> Self {
        Self { stamp, progress }
    }

    /// Borrow as a Layer 2a [`OutboxHead`].
    pub fn as_head(&self) -> OutboxHead<'_> {
        OutboxHead::new(self.stamp.as_stamp(), self.progress)
    }

    /// Borrow the checkpoint correlation stamp.
    #[must_use]
    pub const fn stamp(&self) -> &OwnedOutboxStamp {
        &self.stamp
    }

    /// Return the checkpoint progress.
    pub const fn progress(&self) -> OutboxProgress {
        self.progress
    }
}

impl From<OutboxHead<'_>> for OwnedOutboxHead {
    fn from(head: OutboxHead<'_>) -> Self {
        Self::new(OwnedOutboxStamp::from(*head.stamp()), head.progress())
    }
}

/// Validated durable outbox record: immutable intent, consistent checkpoint head,
/// and persisted publication attempt count (independent of checkpoint `revision`).
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutboxRecord {
    intent: OwnedOutboxIntent,
    head: OwnedOutboxHead,
    attempts: u32,
}

impl OutboxRecord {
    /// Validate and construct an [`OutboxRecord`].
    ///
    /// # Errors
    ///
    /// Returns [`OutboxRefusal::WrongIntent`] when `head.stamp().token() != intent.token()`,
    /// or [`OutboxRefusal::InvalidProgress`] when `revision`, `attempts`, or the route's
    /// confirmation/reconciliation contract disagree with `head.progress()`.
    pub fn new(
        intent: OwnedOutboxIntent,
        head: OwnedOutboxHead,
        attempts: u32,
    ) -> Result<Self, OutboxRefusal> {
        if head.stamp().token() != intent.token() {
            return Err(OutboxRefusal::WrongIntent);
        }
        let progress = head.progress();
        let revision = head.stamp().revision();
        let revision_valid = match progress {
            OutboxProgress::Ready => revision == 0,
            OutboxProgress::Quarantined(OutboxQuarantine::RevisionExhausted(_)) => {
                revision == u64::MAX
            }
            _ => revision != 0,
        };
        let attempts_valid = match progress {
            OutboxProgress::Ready => attempts == 0,
            _ => attempts >= 1,
        };
        if !revision_valid || !attempts_valid || !intent.route().supports(progress) {
            return Err(OutboxRefusal::InvalidProgress { progress });
        }
        Ok(Self {
            intent,
            head,
            attempts,
        })
    }

    /// Borrow the immutable outbox intent.
    #[must_use]
    pub const fn intent(&self) -> &OwnedOutboxIntent {
        &self.intent
    }

    /// Borrow the validated checkpoint head.
    #[must_use]
    pub const fn head(&self) -> &OwnedOutboxHead {
        &self.head
    }

    /// Return the persisted publication attempt count.
    #[must_use]
    pub const fn attempts(&self) -> u32 {
        self.attempts
    }
}

/// Owned compare-and-write proposal proving [`OutboxRelayMachine`] approved a `Publishing` claim.
///
/// ```compile_fail,E0451
/// fn forge_claim(
///     token: bombay::ports::outbox::OwnedDeliveryToken,
///     epoch: bombay::ports::outbox::HostingEpoch,
/// ) -> bombay::ports::outbox::OutboxClaimWrite {
///     bombay::ports::outbox::OutboxClaimWrite {
///         token,
///         expected_epoch: epoch,
///         expected_revision: 0,
///         next_epoch: epoch,
///         next_revision: 1,
///         next_progress: bombay::ports::outbox::OutboxProgress::Ready,
///         next_attempts: 1,
///     }
/// }
/// ```
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutboxClaimWrite {
    token: OwnedDeliveryToken,
    expected_epoch: HostingEpoch,
    expected_revision: u64,
    next_epoch: HostingEpoch,
    next_revision: u64,
    next_progress: OutboxProgress,
    next_attempts: u32,
}

impl OutboxClaimWrite {
    /// Construct from a Layer 2a [`OutboxClaim`], incrementing `prior_attempts` saturating by 1.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "consumes the affine Layer 2a claim proposal so a single decision cannot be converted twice"
    )]
    pub fn from_claim(claim: OutboxClaim<'_>, prior_attempts: u32) -> Self {
        let update = claim.update();
        Self {
            token: OwnedDeliveryToken::from(*update.expected().token()),
            expected_epoch: update.expected().epoch(),
            expected_revision: update.expected().revision(),
            next_epoch: update.next().stamp().epoch(),
            next_revision: update.next().stamp().revision(),
            next_progress: update.next().progress(),
            next_attempts: prior_attempts.saturating_add(1),
        }
    }

    /// Borrow the delivery token being claimed.
    #[must_use]
    pub const fn token(&self) -> &OwnedDeliveryToken {
        &self.token
    }

    /// Return the expected prior checkpoint epoch.
    pub const fn expected_epoch(&self) -> HostingEpoch {
        self.expected_epoch
    }

    /// Return the expected prior checkpoint revision.
    #[must_use]
    pub const fn expected_revision(&self) -> u64 {
        self.expected_revision
    }

    /// Return the hosting epoch authorizing this claim.
    pub const fn next_epoch(&self) -> HostingEpoch {
        self.next_epoch
    }

    /// Return the successor checkpoint revision.
    #[must_use]
    pub const fn next_revision(&self) -> u64 {
        self.next_revision
    }

    /// Return the successor `Publishing` progress.
    pub const fn next_progress(&self) -> OutboxProgress {
        self.next_progress
    }

    /// Return the persisted attempt count after this claim commits.
    #[must_use]
    pub const fn next_attempts(&self) -> u32 {
        self.next_attempts
    }

    /// Build the expected prior correlation stamp.
    pub fn expected_stamp(&self) -> OwnedOutboxStamp {
        OwnedOutboxStamp::new(
            self.token.clone(),
            self.expected_epoch,
            self.expected_revision,
        )
    }

    /// Build the successor checkpoint head.
    pub fn next_head(&self) -> OwnedOutboxHead {
        OwnedOutboxHead::new(
            OwnedOutboxStamp::new(self.token.clone(), self.next_epoch, self.next_revision),
            self.next_progress,
        )
    }

    /// Validate scope, authoritative origin epoch, token, and exact expected stamp.
    ///
    /// # Errors
    ///
    /// Refuses a mismatched scope, fenced epoch, wrong intent token, or superseded stamp
    /// in the same precedence order as [`OutboxUpdate::check`].
    pub fn check(
        &self,
        origin: &OwnedStreamScope,
        authority_epoch: Option<HostingEpoch>,
        head: &OwnedOutboxHead,
    ) -> Result<(), OutboxRefusal> {
        check_write_preconditions(
            origin,
            authority_epoch,
            &self.token,
            WritePrecondition {
                expected_epoch: self.expected_epoch,
                expected_revision: self.expected_revision,
                next_epoch: self.next_epoch,
            },
            head,
        )
    }
}

/// Owned compare-and-write proposal proving [`OutboxRelayMachine`] approved a non-claim
/// progress transition.
///
/// ```compile_fail,E0451
/// fn forge_progress(
///     token: bombay::ports::outbox::OwnedDeliveryToken,
///     epoch: bombay::ports::outbox::HostingEpoch,
/// ) -> bombay::ports::outbox::OutboxProgressWrite {
///     bombay::ports::outbox::OutboxProgressWrite {
///         token,
///         expected_epoch: epoch,
///         expected_revision: 1,
///         next_epoch: epoch,
///         next_revision: 2,
///         next_progress: bombay::ports::outbox::OutboxProgress::DeadLettered,
///         attempts: 1,
///     }
/// }
/// ```
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutboxProgressWrite {
    token: OwnedDeliveryToken,
    expected_epoch: HostingEpoch,
    expected_revision: u64,
    next_epoch: HostingEpoch,
    next_revision: u64,
    next_progress: OutboxProgress,
    attempts: u32,
}

impl OutboxProgressWrite {
    /// Construct from a Layer 2a [`OutboxUpdate`], preserving `attempts` unchanged.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "consumes the affine Layer 2a update proposal so a single decision cannot be converted twice"
    )]
    pub fn from_update(update: OutboxUpdate<'_>, attempts: u32) -> Self {
        Self {
            token: OwnedDeliveryToken::from(*update.expected().token()),
            expected_epoch: update.expected().epoch(),
            expected_revision: update.expected().revision(),
            next_epoch: update.next().stamp().epoch(),
            next_revision: update.next().stamp().revision(),
            next_progress: update.next().progress(),
            attempts,
        }
    }

    /// Borrow the delivery token being updated.
    #[must_use]
    pub const fn token(&self) -> &OwnedDeliveryToken {
        &self.token
    }

    /// Return the expected prior checkpoint epoch.
    pub const fn expected_epoch(&self) -> HostingEpoch {
        self.expected_epoch
    }

    /// Return the expected prior checkpoint revision.
    #[must_use]
    pub const fn expected_revision(&self) -> u64 {
        self.expected_revision
    }

    /// Return the hosting epoch authorizing this transition.
    pub const fn next_epoch(&self) -> HostingEpoch {
        self.next_epoch
    }

    /// Return the successor checkpoint revision.
    #[must_use]
    pub const fn next_revision(&self) -> u64 {
        self.next_revision
    }

    /// Return the successor checkpoint progress.
    pub const fn next_progress(&self) -> OutboxProgress {
        self.next_progress
    }

    /// Return the preserved publication attempt count.
    #[must_use]
    pub const fn attempts(&self) -> u32 {
        self.attempts
    }

    /// Build the expected prior correlation stamp.
    pub fn expected_stamp(&self) -> OwnedOutboxStamp {
        OwnedOutboxStamp::new(
            self.token.clone(),
            self.expected_epoch,
            self.expected_revision,
        )
    }

    /// Build the successor checkpoint head.
    pub fn next_head(&self) -> OwnedOutboxHead {
        OwnedOutboxHead::new(
            OwnedOutboxStamp::new(self.token.clone(), self.next_epoch, self.next_revision),
            self.next_progress,
        )
    }

    /// Validate scope, authoritative origin epoch, token, and exact expected stamp.
    ///
    /// # Errors
    ///
    /// Refuses a mismatched scope, fenced epoch, wrong intent token, or superseded stamp
    /// in the same precedence order as [`OutboxUpdate::check`].
    pub fn check(
        &self,
        origin: &OwnedStreamScope,
        authority_epoch: Option<HostingEpoch>,
        head: &OwnedOutboxHead,
    ) -> Result<(), OutboxRefusal> {
        check_write_preconditions(
            origin,
            authority_epoch,
            &self.token,
            WritePrecondition {
                expected_epoch: self.expected_epoch,
                expected_revision: self.expected_revision,
                next_epoch: self.next_epoch,
            },
            head,
        )
    }
}

#[derive(Clone, Copy)]
struct WritePrecondition {
    expected_epoch: HostingEpoch,
    expected_revision: u64,
    next_epoch: HostingEpoch,
}

fn check_write_preconditions(
    origin: &OwnedStreamScope,
    authority_epoch: Option<HostingEpoch>,
    token: &OwnedDeliveryToken,
    precondition: WritePrecondition,
    head: &OwnedOutboxHead,
) -> Result<(), OutboxRefusal> {
    if origin != token.origin_scope() {
        return Err(OutboxRefusal::WrongAuthorityScope);
    }
    precondition
        .next_epoch
        .check(authority_epoch)
        .map_err(OutboxRefusal::EpochFenced)?;
    if head.stamp().token() != token {
        return Err(OutboxRefusal::WrongIntent);
    }
    if head.stamp().epoch() != precondition.expected_epoch
        || head.stamp().revision() != precondition.expected_revision
    {
        return Err(OutboxRefusal::SupersededWrite);
    }
    Ok(())
}

/// Actionable outbox rows for one origin stream together with its authoritative hosting epoch.
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActionableOutbox {
    authority_epoch: Option<HostingEpoch>,
    records: Vec<OutboxRecord>,
    next_cursor: Option<OwnedDeliveryToken>,
}

impl ActionableOutbox {
    /// Construct an actionable outbox page with its authoritative origin epoch and next cursor.
    pub const fn new(
        authority_epoch: Option<HostingEpoch>,
        records: Vec<OutboxRecord>,
        next_cursor: Option<OwnedDeliveryToken>,
    ) -> Self {
        Self {
            authority_epoch,
            records,
            next_cursor,
        }
    }

    /// Return the origin stream's current authoritative hosting epoch.
    #[must_use]
    pub const fn authority_epoch(&self) -> Option<HostingEpoch> {
        self.authority_epoch
    }

    /// Borrow the actionable outbox records in this page.
    #[must_use]
    pub fn records(&self) -> &[OutboxRecord] {
        &self.records
    }

    /// Borrow the exclusive pagination cursor for the next page, if more rows remain.
    #[must_use]
    pub const fn next_cursor(&self) -> Option<&OwnedDeliveryToken> {
        self.next_cursor.as_ref()
    }

    /// Consume this page and return its actionable records.
    #[must_use]
    pub fn into_records(self) -> Vec<OutboxRecord> {
        self.records
    }
}

/// One point lookup of an outbox record and its origin's authoritative hosting epoch.
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutboxSnapshot {
    authority_epoch: Option<HostingEpoch>,
    record: Option<OutboxRecord>,
}

impl OutboxSnapshot {
    /// Construct a point snapshot for one delivery token.
    pub const fn new(authority_epoch: Option<HostingEpoch>, record: Option<OutboxRecord>) -> Self {
        Self {
            authority_epoch,
            record,
        }
    }

    /// Return the origin stream's current authoritative hosting epoch.
    #[must_use]
    pub const fn authority_epoch(&self) -> Option<HostingEpoch> {
        self.authority_epoch
    }

    /// Borrow the stored record if present.
    #[must_use]
    pub const fn record(&self) -> Option<&OutboxRecord> {
        self.record.as_ref()
    }

    /// Consume this snapshot and return the stored record if present.
    #[must_use]
    pub fn into_record(self) -> Option<OutboxRecord> {
        self.record
    }
}

/// Authoritative non-I/O result of an atomic compare-and-write checkpoint attempt.
///
/// `Err(OutboxPort::Error)` is reserved strictly for uncertain I/O outcomes (Law 2):
/// an uncertain claim never authorizes sending; the caller must reload and recover.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum OutboxCommit {
    /// The exact update was durably committed under the expected epoch and stamp.
    Applied,
    /// The store authoritatively rejected the write without mutating state.
    Refused(OutboxRefusal),
    /// Concurrent stream writes prevented applying the checkpoint within the store's
    /// bounded optimistic-concurrency retry budget; authoritatively not committed.
    Contended,
}

/// Narrow Layer 2b persistence contract for durable outbox discovery and epoch-fenced checkpoints.
pub trait OutboxPort: Send + Sync + 'static {
    /// Store-originated I/O or corruption error type.
    type Error: Error + Send + Sync + 'static;

    /// Load up to `limit` actionable records for `origin` strictly after `after` (for fair
    /// pagination when earlier rows sit in `Reconciling` or `AwaitingAck`), whose progress is
    /// `Ready`, `RetryAt { due <= now }`, `Publishing(_)`, or `Reconciling`, alongside the
    /// origin stream's current authoritative [`HostingEpoch`].
    fn load_actionable(
        &self,
        origin: &OwnedStreamScope,
        now: OutboxTime,
        after: Option<&OwnedDeliveryToken>,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<ActionableOutbox, Self::Error>> + Send;

    /// Load one exact record and its origin stream's current authoritative [`HostingEpoch`].
    fn load_record(
        &self,
        token: &OwnedDeliveryToken,
    ) -> impl Future<Output = Result<OutboxSnapshot, Self::Error>> + Send;

    /// Atomically fence against the origin stream's current [`HostingEpoch`] and `write.expected_*`,
    /// committing the `Publishing` claim write (`OUT-04`).
    fn commit_claim(
        &self,
        write: &OutboxClaimWrite,
    ) -> impl Future<Output = Result<OutboxCommit, Self::Error>> + Send;

    /// Atomically fence against the origin stream's current [`HostingEpoch`] and `write.expected_*`,
    /// committing a progress update (`Published`, `RetryAt`, `Reconciling`, `Quarantined`, `DeadLettered`).
    fn commit_progress(
        &self,
        write: &OutboxProgressWrite,
    ) -> impl Future<Output = Result<OutboxCommit, Self::Error>> + Send;
}

/// Claimed intent and exact attempt stamp passed to an [`OutboxTransportPort`].
///
/// Constructible only inside `ports::outbox` after a confirmed [`OutboxClaim`]
/// (or an epoch-verified `Reconciling` stamp).
///
/// ```compile_fail,E0451
/// fn forge_dispatch(
///     intent: bombay::ports::outbox::OwnedOutboxIntent,
///     epoch: bombay::ports::outbox::HostingEpoch,
/// ) -> bombay::ports::outbox::OutboxDispatch {
///     bombay::ports::outbox::OutboxDispatch {
///         intent,
///         epoch,
///         revision: 1,
///     }
/// }
/// ```
#[must_use]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutboxDispatch {
    intent: OwnedOutboxIntent,
    epoch: HostingEpoch,
    revision: u64,
}

impl OutboxDispatch {
    pub(super) const fn new(intent: OwnedOutboxIntent, epoch: HostingEpoch, revision: u64) -> Self {
        Self {
            intent,
            epoch,
            revision,
        }
    }

    /// Borrow the claimed outbox intent.
    #[must_use]
    pub const fn intent(&self) -> &OwnedOutboxIntent {
        &self.intent
    }

    /// Return the hosting epoch of this attempt.
    pub const fn epoch(&self) -> HostingEpoch {
        self.epoch
    }

    /// Return the checkpoint revision of this attempt.
    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.revision
    }

    /// Build the owned attempt stamp correlating transport replies with this dispatch.
    pub fn attempt_stamp(&self) -> OwnedOutboxStamp {
        OwnedOutboxStamp::new(self.intent.token().clone(), self.epoch, self.revision)
    }
}

/// Authoritative transport or recipient observation reported by [`OutboxTransportPort::publish`].
///
/// Transport adapters report facts only; retry backoff and poison policy belong to [`OutboxRelay`].
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublicationOutcome {
    /// Transport or recipient confirmed publication at the stated confirmation level.
    Confirmed(PublicationConfirmation),
    /// Transport or recipient authoritatively refused the attempt or token.
    Refused(PublicationRefusal),
    /// Publication outcome could not be determined (timeout, disconnect, ambiguous reply).
    Uncertain,
}

/// Authoritative external reconciliation status reported by [`OutboxTransportPort::reconcile`].
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReconciliationOutcome {
    /// External provider confirmed the effect was applied.
    ConfirmedApplied,
    /// External provider proved neither this nor any prior admitted attempt applied or will apply.
    ProvenNeverApplied,
    /// External provider status is still unknown; remain in `Reconciling`.
    Unknown,
    /// External provider requires operator intervention; quarantine the intent.
    Quarantine,
}

/// Narrow Layer 2b transport contract for publishing claimed outbox intents and reconciling external routes.
pub trait OutboxTransportPort: Send + Sync + 'static {
    /// Underlying transport error conserved in [`OutboxCycleReport::failures`].
    type Error: Error + Send + Sync + 'static;

    /// Publish one claimed attempt. `Err(Self::Error)` is treated as [`PublicationOutcome::Uncertain`]
    /// (Law 2) while conserving the underlying cause in [`OutboxCycleReport::failures`].
    fn publish(
        &self,
        dispatch: &OutboxDispatch,
    ) -> impl Future<Output = Result<PublicationOutcome, Self::Error>> + Send;

    /// Query external-provider reconciliation status for a `Reconciled` route.
    ///
    /// Defaults to `Ok(ReconciliationOutcome::Unknown)` for durable-only transports.
    fn reconcile(
        &self,
        _dispatch: &OutboxDispatch,
    ) -> impl Future<Output = Result<ReconciliationOutcome, Self::Error>> + Send {
        core::future::ready(Ok(ReconciliationOutcome::Unknown))
    }
}

/// Narrow single-method static clock trait (zero closures) for background outbox workers.
pub trait OutboxClock: Send + Sync + 'static {
    /// Sample the current Unix millisecond timestamp for relay scheduling.
    fn now(&self) -> OutboxTime;
}

/// Wall-clock [`OutboxClock`] backed by [`SystemTime`] (saturating at `0` before `UNIX_EPOCH`).
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemOutboxClock;

impl OutboxClock for SystemOutboxClock {
    fn now(&self) -> OutboxTime {
        let millis = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(elapsed) => u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
            Err(_) => 0,
        };
        OutboxTime::from_unix_millis(millis)
    }
}

/// Deterministic test [`OutboxClock`] backed by an `Arc<AtomicU64>` millisecond counter.
#[derive(Clone, Debug)]
pub struct FixedOutboxClock {
    millis: Arc<AtomicU64>,
}

impl FixedOutboxClock {
    /// Construct a deterministic clock initialized to `initial`.
    #[must_use]
    pub fn new(initial: OutboxTime) -> Self {
        Self {
            millis: Arc::new(AtomicU64::new(initial.unix_millis())),
        }
    }

    /// Set the clock to an exact timestamp.
    pub fn set(&self, now: OutboxTime) {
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

impl OutboxClock for FixedOutboxClock {
    fn now(&self) -> OutboxTime {
        OutboxTime::from_unix_millis(self.millis.load(AtomicOrdering::Acquire))
    }
}
