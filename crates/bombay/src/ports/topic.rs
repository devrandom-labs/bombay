//! Narrow Layer 2b distributed topic checkpoint port, validated configuration
//! presets, and pure `Behavior` `OwnedItem` capability effects (`TOPIC-01`,
//! `TOPIC-03`, `TOPIC-04`, `TOPIC-05`).
//!
//! Compiles with zero `serde`, `zenoh`, `axum`, or `mnesis` dependencies in
//! `bombay-runtime` and `bombay-rs --no-default-features`.

use core::convert::Infallible;
use core::error::Error;
use core::fmt;
use core::future::{Future, ready};
use core::num::{NonZeroU64, NonZeroUsize};
use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::Arc;

use behavior::{Never, OwnedItem};
use parking_lot::Mutex;

pub use crate::domain::auth::{
    ActorName, AuthorityTime, AuthorizationDenial, AuthorizationRefusal, BoundedTopicIngress,
    ConcreteSegmentError, DeploymentId, DiscoveryEpoch, MAX_TOPIC_NAME_BYTES, NodeAid,
    OperationPermission, PrincipalAid, PublisherKey, RecycledIngressItem, RuntimeSessionId,
    ScopedActorId, SequenceExhausted, SubscriberOverflowNotice, SubscriberOverflowPolicy, TenantId,
    TopicAuthorityRequest, TopicCheckpointRevisionState, TopicContract, TopicIngressPush,
    TopicIngressState, TopicName, TopicOperation, TopicProvenanceConfig, TopicProvenanceTracker,
    TopicPublicationBinding, TopicPublisherId, TopicSequenceProvenance,
};

/// Composite primary key for one subscriber's durable progress checkpoint for
/// one logical publisher on a distributed topic (`TOPIC-05`).
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct TopicCheckpointKey {
    pub deployment: DeploymentId,
    pub tenant: TenantId,
    pub subscriber: ScopedActorId,
    pub topic: TopicName,
    pub publisher: PublisherKey,
}

/// Borrowed lookup scope for [`TopicCheckpointPort::load_topic`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TopicCheckpointScope<'a> {
    pub deployment: &'a DeploymentId,
    pub tenant: &'a TenantId,
    pub subscriber: &'a ScopedActorId,
    pub topic: &'a TopicName,
}

impl TopicCheckpointScope<'_> {
    /// Return whether `key` belongs to this subscriber topic scope.
    #[must_use]
    pub fn matches(&self, key: &TopicCheckpointKey) -> bool {
        key.deployment == *self.deployment
            && key.tenant == *self.tenant
            && key.subscriber == *self.subscriber
            && key.topic == *self.topic
    }
}

/// Validated caller-supplied checkpoint advance input (`TOPIC-05`).
///
/// Prevents callers from forging CAS revisions and rejects
/// `last_sequence == u64::MAX` at construction.
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TopicCheckpointAdvance {
    key: TopicCheckpointKey,
    epoch: DiscoveryEpoch,
    publisher_runtime: RuntimeSessionId,
    last_sequence: u64,
}

impl TopicCheckpointAdvance {
    /// Validate and construct a checkpoint advance input.
    ///
    /// # Errors
    /// Returns [`SequenceExhausted`] when `last_sequence == u64::MAX`.
    pub fn new(
        key: TopicCheckpointKey,
        epoch: DiscoveryEpoch,
        publisher_runtime: RuntimeSessionId,
        last_sequence: u64,
    ) -> Result<Self, SequenceExhausted> {
        if last_sequence == u64::MAX {
            return Err(SequenceExhausted);
        }
        Ok(Self {
            key,
            epoch,
            publisher_runtime,
            last_sequence,
        })
    }

    /// Borrow the composite checkpoint key.
    #[must_use]
    pub const fn key(&self) -> &TopicCheckpointKey {
        &self.key
    }

    /// Read the publisher's epoch for this advance.
    #[must_use]
    pub const fn epoch(&self) -> DiscoveryEpoch {
        self.epoch
    }

    /// Borrow the publisher's runtime session identifier for this advance.
    #[must_use]
    pub const fn publisher_runtime(&self) -> &RuntimeSessionId {
        &self.publisher_runtime
    }

    /// Read the validated sequence number (`< u64::MAX`).
    #[must_use]
    pub const fn last_sequence(&self) -> u64 {
        self.last_sequence
    }
}

/// Persisted durable progress coordinate with port-assigned monotonic CAS
/// revision (`TOPIC-05`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TopicCheckpoint {
    pub key: TopicCheckpointKey,
    pub epoch: DiscoveryEpoch,
    pub publisher_runtime: RuntimeSessionId,
    pub last_sequence: u64,
    /// Port-assigned monotonic CAS revision (`Initial => 1`,
    /// `Revision(r) => r + 1`).
    pub revision: NonZeroU64,
}

/// Expected persisted revision precondition for [`TopicCheckpointPort::commit`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TopicCheckpointExpectation {
    /// Key must not exist in durable storage yet.
    Initial,
    /// Key must exist at exactly this CAS revision.
    Revision(NonZeroU64),
}

/// Typed failure of a [`TopicCheckpointPort`] operation, keeping `Uncertain`
/// commit outcomes explicit (ADR 0001 Law 2).
#[must_use]
#[derive(Debug, thiserror::Error)]
pub enum TopicCheckpointError<Cause: Error + Send + Sync + 'static = Infallible> {
    /// Stored CAS revision did not match `expected`.
    #[error("topic checkpoint conflict: expected {expected:?}, stored revision {stored:?}")]
    Conflict {
        expected: TopicCheckpointExpectation,
        stored: Option<NonZeroU64>,
    },
    /// Advance attempted to regress epoch, repeat/regress sequence, or
    /// overwrite a fenced epoch from a conflicting runtime.
    #[error("topic checkpoint regression rejected")]
    Regression,
    /// Stored CAS revision reached `u64::MAX` and cannot advance further.
    #[error("topic checkpoint CAS revision exhausted")]
    RevisionExhausted,
    /// Bounded checkpoint store capacity reached for a new key.
    #[error("topic checkpoint capacity exhausted")]
    CapacityExhausted,
    /// Checkpoint store was unreachable or refused the operation before commit.
    #[error("topic checkpoint store unavailable")]
    Unavailable(#[source] Cause),
    /// Checkpoint commit may or may not have persisted; caller MUST reload
    /// before retrying.
    #[error("topic checkpoint commit outcome uncertain")]
    Uncertain(#[source] Cause),
}

/// Narrow driver-free persistence port for durable subscriber topic
/// checkpoints (`TOPIC-05`).
pub trait TopicCheckpointPort: Send + Sync + 'static {
    /// Store-specific unavailable or uncertain error cause.
    type Error: Error + Send + Sync + 'static;

    /// Load up to `limit` persisted publisher checkpoints for one subscriber
    /// topic scope before live delivery starts.
    fn load_topic<'a>(
        &'a self,
        scope: TopicCheckpointScope<'a>,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<Vec<TopicCheckpoint>, TopicCheckpointError<Self::Error>>> + Send + 'a;

    /// Load one publisher checkpoint by exact composite key (used on lazy
    /// cache-miss reload and post-`Uncertain` reconciliation).
    fn load<'a>(
        &'a self,
        key: &'a TopicCheckpointKey,
    ) -> impl Future<Output = Result<Option<TopicCheckpoint>, TopicCheckpointError<Self::Error>>>
    + Send
    + 'a;

    /// Atomically advance a checkpoint if `expected` matches (checked FIRST)
    /// and `(epoch, publisher_runtime, last_sequence)` strictly advances
    /// (checked SECOND), assigning `revision = Initial => 1 | Revision(r) =>
    /// r.checked_add(1)`.
    fn commit(
        &self,
        expected: TopicCheckpointExpectation,
        advance: TopicCheckpointAdvance,
    ) -> impl Future<Output = Result<TopicCheckpoint, TopicCheckpointError<Self::Error>>> + Send + '_;
}

/// Pure monotonic regression guard shared by [`TopicCheckpointPort`]
/// implementations (`TOPIC-05`).
///
/// Rejects:
/// - `next.epoch() < stored.epoch`,
/// - `next.epoch() == stored.epoch && next.publisher_runtime() == &stored.publisher_runtime && next.last_sequence() <= stored.last_sequence`,
/// - `next.epoch() == stored.epoch && matches!(next.epoch(), DiscoveryEpoch::Fenced(_)) && next.publisher_runtime() != &stored.publisher_runtime`.
///
/// Note: [`TopicCheckpoint`] persists a single `publisher_runtime` rather than
/// `retired_runtimes`; in-memory [`TopicProvenanceTracker`] rejects retired
/// `Volatile` sessions via [`TopicSequenceProvenance::StaleSession`] before
/// commit, while `ReplayableHistory` publishers SHOULD use
/// [`DiscoveryEpoch::Fenced`] for durable cross-restart monotonicity.
///
/// # Errors
/// Returns [`TopicCheckpointError::Regression`] when `next` does not strictly
/// advance `stored`.
pub fn check_checkpoint_advance<Cause: Error + Send + Sync + 'static>(
    stored: &TopicCheckpoint,
    next: &TopicCheckpointAdvance,
) -> Result<(), TopicCheckpointError<Cause>> {
    if next.epoch() < stored.epoch {
        return Err(TopicCheckpointError::Regression);
    }
    if next.epoch() == stored.epoch {
        if next.publisher_runtime() == &stored.publisher_runtime {
            if next.last_sequence() <= stored.last_sequence {
                return Err(TopicCheckpointError::Regression);
            }
        } else if matches!(next.epoch(), DiscoveryEpoch::Fenced(_)) {
            return Err(TopicCheckpointError::Regression);
        }
    }
    Ok(())
}

/// Bounded configuration for [`InMemoryTopicCheckpoints`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InMemoryTopicCheckpointsConfig {
    max_entries: NonZeroUsize,
}

impl InMemoryTopicCheckpointsConfig {
    /// Default bounded entry limit (1,024 checkpoints).
    pub const DEFAULT_MAX_ENTRIES: NonZeroUsize =
        const { NonZeroUsize::new(1_024).expect("default checkpoint entry cap is non-zero") };

    /// Standard bounded configuration (1,024 checkpoint entries).
    pub const fn standard() -> Self {
        Self {
            max_entries: Self::DEFAULT_MAX_ENTRIES,
        }
    }

    /// Override the maximum number of distinct checkpoint keys retained.
    pub const fn with_max_entries(mut self, max_entries: NonZeroUsize) -> Self {
        self.max_entries = max_entries;
        self
    }

    /// Read the maximum number of distinct checkpoint keys retained.
    #[must_use]
    pub const fn max_entries(self) -> NonZeroUsize {
        self.max_entries
    }
}

impl Default for InMemoryTopicCheckpointsConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// Bounded in-memory [`TopicCheckpointPort`] for deterministic tests, SIM
/// scenarios, and ephemeral local runs (`TOPIC-05`).
#[derive(Debug)]
pub struct InMemoryTopicCheckpoints {
    config: InMemoryTopicCheckpointsConfig,
    entries: Mutex<BTreeMap<TopicCheckpointKey, TopicCheckpoint>>,
}

impl InMemoryTopicCheckpoints {
    /// Construct an empty bounded in-memory checkpoint store.
    #[must_use]
    pub fn new(config: InMemoryTopicCheckpointsConfig) -> Self {
        Self {
            config,
            entries: Mutex::new(BTreeMap::new()),
        }
    }

    /// Construct an empty in-memory checkpoint store with
    /// [`InMemoryTopicCheckpointsConfig::standard`].
    #[must_use]
    pub fn standard() -> Self {
        Self::new(InMemoryTopicCheckpointsConfig::standard())
    }

    /// Number of stored checkpoint entries.
    #[must_use]
    pub fn len(&self) -> usize {
        let entries = self.entries.lock();
        entries.len()
    }

    /// Return whether no checkpoints are stored.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        let entries = self.entries.lock();
        entries.is_empty()
    }
}

impl Default for InMemoryTopicCheckpoints {
    fn default() -> Self {
        Self::standard()
    }
}

impl TopicCheckpointPort for InMemoryTopicCheckpoints {
    type Error = Infallible;

    fn load_topic<'a>(
        &'a self,
        scope: TopicCheckpointScope<'a>,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<Vec<TopicCheckpoint>, TopicCheckpointError<Self::Error>>> + Send + 'a
    {
        let loaded = {
            let entries = self.entries.lock();
            entries
                .iter()
                .filter(|(key, _)| scope.matches(key))
                .take(limit.get())
                .map(|(_, checkpoint)| checkpoint.clone())
                .collect()
        };
        ready(Ok(loaded))
    }

    fn load<'a>(
        &'a self,
        key: &'a TopicCheckpointKey,
    ) -> impl Future<Output = Result<Option<TopicCheckpoint>, TopicCheckpointError<Self::Error>>>
    + Send
    + 'a {
        let loaded = {
            let entries = self.entries.lock();
            entries.get(key).cloned()
        };
        ready(Ok(loaded))
    }

    fn commit(
        &self,
        expected: TopicCheckpointExpectation,
        advance: TopicCheckpointAdvance,
    ) -> impl Future<Output = Result<TopicCheckpoint, TopicCheckpointError<Self::Error>>> + Send + '_
    {
        let result = {
            let mut entries = self.entries.lock();
            commit_in_memory(&mut entries, self.config.max_entries, expected, advance)
        };
        ready(result)
    }
}

fn commit_in_memory(
    entries: &mut BTreeMap<TopicCheckpointKey, TopicCheckpoint>,
    max_entries: NonZeroUsize,
    expected: TopicCheckpointExpectation,
    advance: TopicCheckpointAdvance,
) -> Result<TopicCheckpoint, TopicCheckpointError<Infallible>> {
    let next_revision = match (expected, entries.get(advance.key())) {
        (TopicCheckpointExpectation::Initial, None) => {
            if entries.len() >= max_entries.get() {
                return Err(TopicCheckpointError::CapacityExhausted);
            }
            NonZeroU64::MIN
        }
        (TopicCheckpointExpectation::Initial, Some(stored)) => {
            return Err(TopicCheckpointError::Conflict {
                expected,
                stored: Some(stored.revision),
            });
        }
        (TopicCheckpointExpectation::Revision(_), None) => {
            return Err(TopicCheckpointError::Conflict {
                expected,
                stored: None,
            });
        }
        (TopicCheckpointExpectation::Revision(expected_revision), Some(stored)) => {
            if stored.revision != expected_revision {
                return Err(TopicCheckpointError::Conflict {
                    expected,
                    stored: Some(stored.revision),
                });
            }
            check_checkpoint_advance::<Infallible>(stored, &advance)?;
            expected_revision
                .checked_add(1)
                .ok_or(TopicCheckpointError::RevisionExhausted)?
        }
    };
    let checkpoint = TopicCheckpoint {
        key: advance.key,
        epoch: advance.epoch,
        publisher_runtime: advance.publisher_runtime,
        last_sequence: advance.last_sequence,
        revision: next_revision,
    };
    entries.insert(checkpoint.key.clone(), checkpoint.clone());
    Ok(checkpoint)
}

/// Why a topic publisher or subscriber configuration value was rejected.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum TopicConfigError {
    /// Periodic authority recheck interval cannot be `Duration::ZERO`.
    #[error("topic authority recheck interval must be non-zero when enabled")]
    ZeroRecheckInterval,
}

/// Validated configuration for opening a distributed topic publisher.
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct TopicPublisherConfig {
    contract: TopicContract,
    schema_version: NonZeroU64,
    actor_name: Option<ActorName>,
    authority_recheck_interval: Option<Duration>,
}

impl TopicPublisherConfig {
    /// Default background authority recheck cadence (1 second).
    pub const DEFAULT_AUTHORITY_RECHECK_INTERVAL: Duration = Duration::from_secs(1);

    /// Standard publisher preset: `Ephemeral`, schema version `1`, 1-second
    /// authority recheck.
    pub const fn standard() -> Self {
        Self {
            contract: TopicContract::Ephemeral,
            schema_version: NonZeroU64::MIN,
            actor_name: None,
            authority_recheck_interval: Some(Self::DEFAULT_AUTHORITY_RECHECK_INTERVAL),
        }
    }

    /// Preset for an [`TopicContract::Ephemeral`] publisher.
    pub const fn ephemeral() -> Self {
        Self::standard()
    }

    /// Preset for a [`TopicContract::ReplayableHistory`] publisher.
    pub const fn replayable() -> Self {
        Self {
            contract: TopicContract::ReplayableHistory,
            schema_version: NonZeroU64::MIN,
            actor_name: None,
            authority_recheck_interval: Some(Self::DEFAULT_AUTHORITY_RECHECK_INTERVAL),
        }
    }

    /// Select the explicit [`TopicContract`] (`Ephemeral` or
    /// `ReplayableHistory`).
    pub const fn with_contract(mut self, contract: TopicContract) -> Self {
        self.contract = contract;
        self
    }

    /// Set the non-zero payload schema version declared in published envelopes.
    pub const fn with_schema_version(mut self, schema_version: NonZeroU64) -> Self {
        self.schema_version = schema_version;
        self
    }

    /// Set an explicit stable actor name (recommended across refactors).
    pub fn with_actor_name(mut self, actor_name: ActorName) -> Self {
        self.actor_name = Some(actor_name);
        self
    }

    /// Configure or disable background authority recheck polling.
    ///
    /// # Errors
    /// Returns [`TopicConfigError::ZeroRecheckInterval`] for
    /// `Some(Duration::ZERO)`.
    pub fn with_authority_recheck_interval(
        mut self,
        interval: Option<Duration>,
    ) -> Result<Self, TopicConfigError> {
        if interval.is_some_and(|duration| duration.is_zero()) {
            return Err(TopicConfigError::ZeroRecheckInterval);
        }
        self.authority_recheck_interval = interval;
        Ok(self)
    }

    /// Read the topic contract.
    #[must_use]
    pub const fn contract(&self) -> TopicContract {
        self.contract
    }

    /// Read the declared schema version.
    #[must_use]
    pub const fn schema_version(&self) -> NonZeroU64 {
        self.schema_version
    }

    /// Borrow the explicit actor name override, if set.
    #[must_use]
    pub const fn actor_name(&self) -> Option<&ActorName> {
        self.actor_name.as_ref()
    }

    /// Read the background authority recheck interval, if enabled.
    #[must_use]
    pub const fn authority_recheck_interval(&self) -> Option<Duration> {
        self.authority_recheck_interval
    }
}

impl Default for TopicPublisherConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// Validated configuration for opening a distributed topic subscriber.
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TopicSubscriberConfig {
    capacity: NonZeroUsize,
    overflow: SubscriberOverflowPolicy,
    provenance: TopicProvenanceConfig,
    schema_version: NonZeroU64,
    actor_name: Option<ActorName>,
    authority_recheck_interval: Option<Duration>,
}

impl TopicSubscriberConfig {
    /// Default bounded subscriber buffer capacity (64 samples).
    pub const DEFAULT_CAPACITY: NonZeroUsize =
        const { NonZeroUsize::new(64).expect("default subscriber capacity is non-zero") };

    /// Standard subscriber preset: capacity 64, `DropNewest`, standard
    /// provenance bounds, schema version `1`, 1-second authority recheck.
    pub const fn standard() -> Self {
        Self {
            capacity: Self::DEFAULT_CAPACITY,
            overflow: SubscriberOverflowPolicy::DropNewest,
            provenance: TopicProvenanceConfig::standard(),
            schema_version: NonZeroU64::MIN,
            actor_name: None,
            authority_recheck_interval: Some(
                TopicPublisherConfig::DEFAULT_AUTHORITY_RECHECK_INTERVAL,
            ),
        }
    }

    /// Set the bounded subscriber ingress buffer capacity.
    pub const fn with_capacity(mut self, capacity: NonZeroUsize) -> Self {
        self.capacity = capacity;
        self
    }

    /// Set the explicit bounded-buffer [`SubscriberOverflowPolicy`].
    pub const fn with_overflow_policy(mut self, overflow: SubscriberOverflowPolicy) -> Self {
        self.overflow = overflow;
        self
    }

    /// Set the bounded [`TopicProvenanceConfig`] for publisher tracking.
    pub const fn with_provenance(mut self, provenance: TopicProvenanceConfig) -> Self {
        self.provenance = provenance;
        self
    }

    /// Set the expected payload schema version.
    pub const fn with_schema_version(mut self, schema_version: NonZeroU64) -> Self {
        self.schema_version = schema_version;
        self
    }

    /// Set an explicit stable actor name (recommended for durable checkpoints).
    pub fn with_actor_name(mut self, actor_name: ActorName) -> Self {
        self.actor_name = Some(actor_name);
        self
    }

    /// Configure or disable background authority recheck polling.
    ///
    /// # Errors
    /// Returns [`TopicConfigError::ZeroRecheckInterval`] for
    /// `Some(Duration::ZERO)`.
    pub fn with_authority_recheck_interval(
        mut self,
        interval: Option<Duration>,
    ) -> Result<Self, TopicConfigError> {
        if interval.is_some_and(|duration| duration.is_zero()) {
            return Err(TopicConfigError::ZeroRecheckInterval);
        }
        self.authority_recheck_interval = interval;
        Ok(self)
    }

    /// Read the bounded ingress buffer capacity.
    #[must_use]
    pub const fn capacity(&self) -> NonZeroUsize {
        self.capacity
    }

    /// Read the explicit overflow policy.
    #[must_use]
    pub const fn overflow_policy(&self) -> SubscriberOverflowPolicy {
        self.overflow
    }

    /// Read the provenance tracker configuration.
    pub const fn provenance(&self) -> TopicProvenanceConfig {
        self.provenance
    }

    /// Read the expected payload schema version.
    #[must_use]
    pub const fn schema_version(&self) -> NonZeroU64 {
        self.schema_version
    }

    /// Borrow the explicit actor name override, if set.
    #[must_use]
    pub const fn actor_name(&self) -> Option<&ActorName> {
        self.actor_name.as_ref()
    }

    /// Read the background authority recheck interval, if enabled.
    #[must_use]
    pub const fn authority_recheck_interval(&self) -> Option<Duration> {
        self.authority_recheck_interval
    }
}

impl Default for TopicSubscriberConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// Stable identifier of one active topic subscription opened via
/// [`SubscribeTopicEffect`] (`TOPIC-05`).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct TopicSubscriptionId(NonZeroU64);

impl TopicSubscriptionId {
    /// Construct a subscription identifier from a non-zero integer.
    #[must_use]
    pub const fn new(value: NonZeroU64) -> Self {
        Self(value)
    }

    /// Return the underlying non-zero integer.
    #[must_use]
    pub const fn get(self) -> NonZeroU64 {
        self.0
    }
}

impl fmt::Display for TopicSubscriptionId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// Terminal reason a distributed topic subscription ended (`TOPIC-02`,
/// `TOPIC-03`).
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TopicSubscriptionEnd {
    /// Subscription was explicitly closed or the mesh shut down.
    Closed,
    /// Owning actor retired, automatically undeclaring the subscription.
    OwnerRetired,
    /// Local subscribe authority was revoked.
    Revoked(AuthorizationRefusal),
    /// Bounded subscriber ingress overflowed under
    /// [`SubscriberOverflowPolicy::FailSubscription`].
    Overflowed { dropped: u64 },
}

/// One verified topic delivery forwarded to a pure `Behavior` subscriber
/// (`TOPIC-04`, `TOPIC-05`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TopicEffectDelivery {
    pub subscription_id: TopicSubscriptionId,
    pub binding: TopicPublicationBinding,
    pub provenance: TopicSequenceProvenance,
    pub overflow: Option<SubscriberOverflowNotice>,
    pub payload_json: Arc<[u8]>,
}

/// Typed event delivered by a wired topic capability service to a pure
/// `Behavior` (`TOPIC-05`).
#[must_use]
#[derive(Debug)]
pub enum TopicEffectEvent<CheckpointError: Error + Send + Sync + 'static = Infallible> {
    /// Verified topic publication with provenance and optional overflow notice.
    Delivery(TopicEffectDelivery),
    /// Verified publication rejected by provenance fencing (`StaleEpoch`,
    /// `EpochConflict`, or `StaleSession`).
    RejectedProvenance {
        subscription_id: TopicSubscriptionId,
        binding: TopicPublicationBinding,
        provenance: TopicSequenceProvenance,
    },
    /// Durable checkpoint lazy load failed closed (preserves exact
    /// [`TopicCheckpointError`], Law 2).
    CheckpointLoadFailed {
        subscription_id: TopicSubscriptionId,
        publisher: PublisherKey,
        error: TopicCheckpointError<CheckpointError>,
    },
    /// Subscription terminated with its exact terminal reason.
    Ended {
        subscription_id: TopicSubscriptionId,
        reason: TopicSubscriptionEnd,
    },
}

/// Receipt proving a [`PublishTopicEffect`] was handed to the transport under
/// the reported `(topic, epoch, sequence)`.
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TopicPublishReceipt {
    pub topic: TopicName,
    pub epoch: DiscoveryEpoch,
    pub sequence: u64,
}

/// Definitive pre-submission refusal of a [`PublishTopicEffect`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TopicPublishRefusal {
    /// Local publish authority refused or revoked.
    Revoked(AuthorizationRefusal),
    /// Owning actor already retired.
    OwnerRetired,
    /// Mesh is closing or closed.
    MeshClosed,
    /// Identity provider assurance changed since startup.
    Assurance,
    /// `payload_json` was not valid bounded JSON.
    InvalidPayload,
    /// Encoded envelope or proof exceeded configured wire limits.
    WireLimits,
    /// Topic key failed single-segment concrete key construction.
    InvalidKey,
    /// Publisher exhausted its `u64` sequence space.
    SequenceExhausted,
    /// Identity provider refused to sign the publication envelope.
    ProtectionFailed,
}

/// Uncertain transport outcome for a [`PublishTopicEffect`] (ADR 0001 Law 2).
#[must_use]
#[derive(Debug, thiserror::Error)]
pub enum TopicPublishUncertainty {
    /// Transport `put` returned an error after sequence allocation; remote
    /// peers may or may not have received the publication.
    #[error("topic publication transport submission outcome is uncertain")]
    Transport(#[source] Box<dyn Error + Send + Sync>),
}

/// Pure `Behavior` `OwnedItem` requesting one verified topic publication
/// (`TOPIC-05`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublishTopicEffect {
    pub topic: TopicName,
    pub config: TopicPublisherConfig,
    pub payload_json: Arc<[u8]>,
}

impl OwnedItem for PublishTopicEffect {
    type Accepted = TopicPublishReceipt;
    type Rejection = TopicPublishRefusal;
    type Prerequisite = Never;
}

/// Receipt returned when a [`SubscribeTopicEffect`] establishes an active
/// subscription.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TopicSubscriptionReceipt {
    pub subscription_id: TopicSubscriptionId,
    pub contract: TopicContract,
}

/// Definitive pre-subscription refusal of a [`SubscribeTopicEffect`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TopicSubscribeRefusal {
    /// [`TopicContract::ReplayableHistory`] requested without a
    /// [`TopicCheckpointPort`].
    CheckpointsRequired,
    /// Local subscribe authority refused or revoked.
    Revoked(AuthorizationRefusal),
    /// Owning actor already retired.
    OwnerRetired,
    /// Mesh is closing or closed.
    MeshClosed,
    /// Identity provider assurance changed since startup.
    Assurance,
    /// Topic key failed single-segment concrete key construction.
    InvalidKey,
    /// Initial checkpoint load failed definitively before subscription opened.
    CheckpointLoadFailed,
    /// Transport refused to declare the subscriber.
    TransportUnavailable,
}

/// Uncertain outcome while opening a [`SubscribeTopicEffect`].
#[must_use]
#[derive(Debug, thiserror::Error)]
pub enum TopicSubscribeUncertainty {
    /// Initial checkpoint loading returned `Uncertain`.
    #[error("topic subscription checkpoint seeding outcome is uncertain")]
    Checkpoint(#[source] Box<dyn Error + Send + Sync>),
    /// Transport declaration or teardown rollback failed ambiguously.
    #[error("topic subscription transport declaration outcome is uncertain")]
    Transport(#[source] Box<dyn Error + Send + Sync>),
}

/// Pure `Behavior` `OwnedItem` requesting a new distributed topic subscription
/// (`TOPIC-05`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SubscribeTopicEffect {
    pub topic: TopicName,
    pub contract: TopicContract,
    pub config: TopicSubscriberConfig,
}

impl OwnedItem for SubscribeTopicEffect {
    type Accepted = TopicSubscriptionReceipt;
    type Rejection = TopicSubscribeRefusal;
    type Prerequisite = Never;
}

/// Receipt proving an [`UnsubscribeTopicEffect`] completed cleanly.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TopicUnsubscribeReceipt {
    pub subscription_id: TopicSubscriptionId,
}

/// Definitive refusal of an [`UnsubscribeTopicEffect`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TopicUnsubscribeRefusal {
    /// No active subscription matched `subscription_id`.
    UnknownSubscription,
    /// Owning actor already retired.
    OwnerRetired,
    /// Mesh already closed.
    MeshClosed,
}

/// Uncertain teardown outcome for an [`UnsubscribeTopicEffect`].
#[must_use]
#[derive(Debug, thiserror::Error)]
pub enum TopicUnsubscribeUncertainty {
    /// Transport undeclare or forwarder task join reported an error.
    #[error("topic subscription teardown outcome is uncertain")]
    Teardown(#[source] Box<dyn Error + Send + Sync>),
}

/// Pure `Behavior` `OwnedItem` requesting clean teardown of an active topic
/// subscription (`TOPIC-05`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UnsubscribeTopicEffect {
    pub subscription_id: TopicSubscriptionId,
}

impl OwnedItem for UnsubscribeTopicEffect {
    type Accepted = TopicUnsubscribeReceipt;
    type Rejection = TopicUnsubscribeRefusal;
    type Prerequisite = Never;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::actors::external::{AsyncRequest, Outcome};

    const NODE_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const CONTROLLER_AID: &str = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const OTHER_NODE_AID: &str = "EGdhdGV3YXktMQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    fn assert_boundary_traits<T: Send + Sync + Unpin + 'static>() {}

    fn sample_key(actor: &str, topic: &str, node: &str) -> TopicCheckpointKey {
        TopicCheckpointKey {
            deployment: DeploymentId::try_from(Box::from("prod")).expect("valid deployment"),
            tenant: TenantId::try_from(Box::from("tenant-a")).expect("valid tenant"),
            subscriber: ScopedActorId {
                controller: CONTROLLER_AID.parse().expect("valid controller AID"),
                name: ActorName::try_from(Box::from("consumer")).expect("valid subscriber"),
            },
            topic: TopicName::try_from(topic).expect("valid topic"),
            publisher: PublisherKey {
                node: node.parse().expect("valid node AID"),
                actor: ScopedActorId {
                    controller: CONTROLLER_AID.parse().expect("valid controller AID"),
                    name: ActorName::try_from(Box::from(actor)).expect("valid actor"),
                },
            },
        }
    }

    #[test]
    fn public_topic_port_types_are_send_sync_unpin() {
        assert_boundary_traits::<TopicName>();
        assert_boundary_traits::<TopicContract>();
        assert_boundary_traits::<SubscriberOverflowPolicy>();
        assert_boundary_traits::<SubscriberOverflowNotice>();
        assert_boundary_traits::<TopicOperation>();
        assert_boundary_traits::<PublisherKey>();
        assert_boundary_traits::<TopicPublisherId>();
        assert_boundary_traits::<TopicPublicationBinding>();
        assert_boundary_traits::<TopicAuthorityRequest>();
        assert_boundary_traits::<TopicSequenceProvenance>();
        assert_boundary_traits::<TopicCheckpointRevisionState>();
        assert_boundary_traits::<TopicProvenanceConfig>();
        assert_boundary_traits::<TopicProvenanceTracker>();
        assert_boundary_traits::<TopicIngressState>();
        assert_boundary_traits::<BoundedTopicIngress<u64>>();
        assert_boundary_traits::<TopicCheckpointKey>();
        assert_boundary_traits::<TopicCheckpointAdvance>();
        assert_boundary_traits::<TopicCheckpoint>();
        assert_boundary_traits::<TopicCheckpointExpectation>();
        assert_boundary_traits::<TopicCheckpointError<Infallible>>();
        assert_boundary_traits::<InMemoryTopicCheckpointsConfig>();
        assert_boundary_traits::<InMemoryTopicCheckpoints>();
        assert_boundary_traits::<TopicConfigError>();
        assert_boundary_traits::<TopicPublisherConfig>();
        assert_boundary_traits::<TopicSubscriberConfig>();
        assert_boundary_traits::<TopicSubscriptionId>();
        assert_boundary_traits::<TopicSubscriptionEnd>();
        assert_boundary_traits::<TopicEffectDelivery>();
        assert_boundary_traits::<TopicEffectEvent<Infallible>>();
        assert_boundary_traits::<PublishTopicEffect>();
        assert_boundary_traits::<TopicPublishReceipt>();
        assert_boundary_traits::<TopicPublishRefusal>();
        assert_boundary_traits::<TopicPublishUncertainty>();
        assert_boundary_traits::<SubscribeTopicEffect>();
        assert_boundary_traits::<TopicSubscriptionReceipt>();
        assert_boundary_traits::<TopicSubscribeRefusal>();
        assert_boundary_traits::<TopicSubscribeUncertainty>();
        assert_boundary_traits::<UnsubscribeTopicEffect>();
        assert_boundary_traits::<TopicUnsubscribeReceipt>();
        assert_boundary_traits::<TopicUnsubscribeRefusal>();
        assert_boundary_traits::<TopicUnsubscribeUncertainty>();
        assert_boundary_traits::<AsyncRequest<PublishTopicEffect, TopicPublishUncertainty>>();
        assert_boundary_traits::<AsyncRequest<SubscribeTopicEffect, TopicSubscribeUncertainty>>();
        assert_boundary_traits::<AsyncRequest<UnsubscribeTopicEffect, TopicUnsubscribeUncertainty>>(
        );
        assert_boundary_traits::<Outcome<PublishTopicEffect, TopicPublishUncertainty>>();
    }

    #[test]
    fn config_presets_and_zero_recheck_validation() {
        let publisher = TopicPublisherConfig::default();
        assert_eq!(publisher, TopicPublisherConfig::standard());
        assert_eq!(publisher.contract(), TopicContract::Ephemeral);
        assert_eq!(publisher.schema_version(), NonZeroU64::MIN);
        assert_eq!(
            publisher.authority_recheck_interval(),
            Some(Duration::from_secs(1))
        );
        assert_eq!(
            TopicPublisherConfig::replayable().contract(),
            TopicContract::ReplayableHistory
        );
        assert_eq!(
            publisher
                .clone()
                .with_authority_recheck_interval(Some(Duration::ZERO)),
            Err(TopicConfigError::ZeroRecheckInterval)
        );
        let disabled = publisher
            .with_authority_recheck_interval(None)
            .expect("None disables recheck");
        assert_eq!(disabled.authority_recheck_interval(), None);

        let subscriber = TopicSubscriberConfig::default();
        assert_eq!(subscriber, TopicSubscriberConfig::standard());
        assert_eq!(subscriber.capacity().get(), 64);
        assert_eq!(
            subscriber.overflow_policy(),
            SubscriberOverflowPolicy::DropNewest
        );
        assert_eq!(
            subscriber.with_authority_recheck_interval(Some(Duration::ZERO)),
            Err(TopicConfigError::ZeroRecheckInterval)
        );
    }

    #[test]
    fn checkpoint_advance_rejects_u64_max_and_regression() {
        let key = sample_key("pub-a", "orders/created", NODE_AID);
        let rt1 = RuntimeSessionId::try_from(Box::from("rt-1")).expect("valid runtime");
        let rt2 = RuntimeSessionId::try_from(Box::from("rt-2")).expect("valid runtime");
        assert_eq!(
            TopicCheckpointAdvance::new(
                key.clone(),
                DiscoveryEpoch::Volatile,
                rt1.clone(),
                u64::MAX,
            ),
            Err(SequenceExhausted)
        );

        let stored = TopicCheckpoint {
            key: key.clone(),
            epoch: DiscoveryEpoch::Fenced(NonZeroU64::new(2).expect("non-zero")),
            publisher_runtime: rt1.clone(),
            last_sequence: 10,
            revision: NonZeroU64::MIN,
        };
        let lower_epoch = TopicCheckpointAdvance::new(
            key.clone(),
            DiscoveryEpoch::Fenced(NonZeroU64::MIN),
            rt1.clone(),
            99,
        )
        .expect("valid advance");
        assert!(matches!(
            check_checkpoint_advance::<Infallible>(&stored, &lower_epoch),
            Err(TopicCheckpointError::Regression)
        ));

        let same_sequence = TopicCheckpointAdvance::new(
            key.clone(),
            stored.epoch,
            rt1.clone(),
            stored.last_sequence,
        )
        .expect("valid advance");
        assert!(matches!(
            check_checkpoint_advance::<Infallible>(&stored, &same_sequence),
            Err(TopicCheckpointError::Regression)
        ));

        let lower_sequence = TopicCheckpointAdvance::new(
            key.clone(),
            stored.epoch,
            rt1.clone(),
            stored.last_sequence - 1,
        )
        .expect("valid advance");
        assert!(matches!(
            check_checkpoint_advance::<Infallible>(&stored, &lower_sequence),
            Err(TopicCheckpointError::Regression)
        ));

        let fenced_conflict =
            TopicCheckpointAdvance::new(key.clone(), stored.epoch, rt2.clone(), 11)
                .expect("valid advance");
        assert!(matches!(
            check_checkpoint_advance::<Infallible>(&stored, &fenced_conflict),
            Err(TopicCheckpointError::Regression)
        ));

        let valid_next = TopicCheckpointAdvance::new(key.clone(), stored.epoch, rt1.clone(), 11)
            .expect("valid advance");
        assert!(check_checkpoint_advance::<Infallible>(&stored, &valid_next).is_ok());

        let higher_epoch = TopicCheckpointAdvance::new(
            key.clone(),
            DiscoveryEpoch::Fenced(NonZeroU64::new(3).expect("non-zero")),
            rt2.clone(),
            0,
        )
        .expect("valid advance");
        assert!(check_checkpoint_advance::<Infallible>(&stored, &higher_epoch).is_ok());

        let volatile_stored = TopicCheckpoint {
            epoch: DiscoveryEpoch::Volatile,
            ..stored
        };
        let volatile_restart =
            TopicCheckpointAdvance::new(key, DiscoveryEpoch::Volatile, rt2, 0).expect("valid");
        assert!(
            check_checkpoint_advance::<Infallible>(&volatile_stored, &volatile_restart).is_ok()
        );
    }

    #[tokio::test]
    async fn in_memory_checkpoints_enforce_cas_and_regression() {
        let store = InMemoryTopicCheckpoints::default();
        let key_a = sample_key("pub-a", "orders/created", NODE_AID);
        let rt1 = RuntimeSessionId::try_from(Box::from("rt-1")).expect("valid runtime");

        let missing = store
            .commit(
                TopicCheckpointExpectation::Revision(NonZeroU64::MIN),
                TopicCheckpointAdvance::new(
                    key_a.clone(),
                    DiscoveryEpoch::Volatile,
                    rt1.clone(),
                    1,
                )
                .expect("valid"),
            )
            .await;
        assert!(matches!(
            missing,
            Err(TopicCheckpointError::Conflict {
                expected: TopicCheckpointExpectation::Revision(rev),
                stored: None,
            }) if rev == NonZeroU64::MIN
        ));

        let cp1 = store
            .commit(
                TopicCheckpointExpectation::Initial,
                TopicCheckpointAdvance::new(
                    key_a.clone(),
                    DiscoveryEpoch::Volatile,
                    rt1.clone(),
                    5,
                )
                .expect("valid"),
            )
            .await
            .expect("initial commit succeeds");
        assert_eq!(cp1.revision.get(), 1);
        assert_eq!(store.load(&key_a).await.expect("load"), Some(cp1.clone()));

        let dup_init = store
            .commit(
                TopicCheckpointExpectation::Initial,
                TopicCheckpointAdvance::new(
                    key_a.clone(),
                    DiscoveryEpoch::Volatile,
                    rt1.clone(),
                    6,
                )
                .expect("valid"),
            )
            .await;
        assert!(matches!(
            dup_init,
            Err(TopicCheckpointError::Conflict {
                expected: TopicCheckpointExpectation::Initial,
                stored: Some(rev),
            }) if rev.get() == 1
        ));

        let eq_seq = store
            .commit(
                TopicCheckpointExpectation::Revision(cp1.revision),
                TopicCheckpointAdvance::new(
                    key_a.clone(),
                    DiscoveryEpoch::Volatile,
                    rt1.clone(),
                    5,
                )
                .expect("valid"),
            )
            .await;
        assert!(matches!(eq_seq, Err(TopicCheckpointError::Regression)));

        // Non-Initial revision mismatch returns Conflict even when sequence also regresses
        // (CAS checked FIRST, regression checked SECOND).
        let wrong_rev = NonZeroU64::new(2).expect("non-zero");
        let stale_rev_and_regressed = store
            .commit(
                TopicCheckpointExpectation::Revision(wrong_rev),
                TopicCheckpointAdvance::new(key_a, DiscoveryEpoch::Volatile, rt1, 4)
                    .expect("valid"),
            )
            .await;
        assert!(matches!(
            stale_rev_and_regressed,
            Err(TopicCheckpointError::Conflict {
                expected: TopicCheckpointExpectation::Revision(rev),
                stored: Some(stored_rev),
            }) if rev == wrong_rev && stored_rev == cp1.revision
        ));
    }

    #[tokio::test]
    async fn in_memory_checkpoints_load_topic_isolates_every_scope_field() {
        let store = InMemoryTopicCheckpoints::default();
        let rt1 = RuntimeSessionId::try_from(Box::from("rt-1")).expect("valid runtime");
        let base = sample_key("pub-a", "orders/created", NODE_AID);

        let mut diff_deployment = base.clone();
        diff_deployment.deployment = DeploymentId::try_from(Box::from("staging")).expect("valid");
        let mut diff_tenant = base.clone();
        diff_tenant.tenant = TenantId::try_from(Box::from("tenant-b")).expect("valid");
        let mut diff_subscriber = base.clone();
        diff_subscriber.subscriber.name = ActorName::try_from(Box::from("other-sub")).expect("ok");
        let mut diff_topic = base.clone();
        diff_topic.topic = TopicName::try_from("orders/cancelled").expect("valid");

        for key in [
            base.clone(),
            diff_deployment,
            diff_tenant,
            diff_subscriber,
            diff_topic,
        ] {
            store
                .commit(
                    TopicCheckpointExpectation::Initial,
                    TopicCheckpointAdvance::new(key, DiscoveryEpoch::Volatile, rt1.clone(), 1)
                        .expect("valid"),
                )
                .await
                .expect("seed distinct scope entry");
        }

        let scope = TopicCheckpointScope {
            deployment: &base.deployment,
            tenant: &base.tenant,
            subscriber: &base.subscriber,
            topic: &base.topic,
        };
        let loaded = store
            .load_topic(scope, NonZeroUsize::new(10).expect("non-zero"))
            .await
            .expect("load_topic");
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].key, base);
    }

    #[tokio::test]
    async fn in_memory_checkpoints_enforce_capacity_and_scope_limits() {
        let cap = NonZeroUsize::new(2).expect("non-zero");
        let store = InMemoryTopicCheckpoints::new(
            InMemoryTopicCheckpointsConfig::standard().with_max_entries(cap),
        );
        let key_a = sample_key("pub-a", "orders/created", NODE_AID);
        let key_b = sample_key("pub-b", "orders/created", OTHER_NODE_AID);
        let key_c = sample_key("pub-c", "orders/other", NODE_AID);
        let rt1 = RuntimeSessionId::try_from(Box::from("rt-1")).expect("valid runtime");

        let cp1 = store
            .commit(
                TopicCheckpointExpectation::Initial,
                TopicCheckpointAdvance::new(
                    key_a.clone(),
                    DiscoveryEpoch::Volatile,
                    rt1.clone(),
                    5,
                )
                .expect("valid"),
            )
            .await
            .expect("first key fits");
        let cp_b = store
            .commit(
                TopicCheckpointExpectation::Initial,
                TopicCheckpointAdvance::new(
                    key_b.clone(),
                    DiscoveryEpoch::Volatile,
                    rt1.clone(),
                    1,
                )
                .expect("valid"),
            )
            .await
            .expect("second key fits");
        assert_eq!(cp_b.revision.get(), 1);
        assert_eq!(store.len(), 2);
        assert!(!store.is_empty());

        // Existing key update at len == max_entries MUST succeed.
        let cp2 = store
            .commit(
                TopicCheckpointExpectation::Revision(cp1.revision),
                TopicCheckpointAdvance::new(
                    key_a.clone(),
                    DiscoveryEpoch::Volatile,
                    rt1.clone(),
                    6,
                )
                .expect("valid"),
            )
            .await
            .expect("existing key update succeeds at capacity");
        assert_eq!(cp2.revision.get(), 2);

        // New third key at len == max_entries MUST fail with CapacityExhausted.
        let overflow = store
            .commit(
                TopicCheckpointExpectation::Initial,
                TopicCheckpointAdvance::new(key_c, DiscoveryEpoch::Volatile, rt1, 1)
                    .expect("valid"),
            )
            .await;
        assert!(matches!(
            overflow,
            Err(TopicCheckpointError::CapacityExhausted)
        ));

        let scope = TopicCheckpointScope {
            deployment: &key_a.deployment,
            tenant: &key_a.tenant,
            subscriber: &key_a.subscriber,
            topic: &key_a.topic,
        };
        assert_eq!(
            store
                .load_topic(scope, NonZeroUsize::MIN)
                .await
                .expect("load_topic")
                .len(),
            1
        );
        assert_eq!(
            store
                .load_topic(scope, NonZeroUsize::new(10).expect("non-zero"))
                .await
                .expect("load_topic")
                .len(),
            2
        );
    }

    #[tokio::test]
    async fn in_memory_checkpoints_report_revision_exhausted() {
        let store = InMemoryTopicCheckpoints::default();
        let key = sample_key("pub-a", "orders/created", NODE_AID);
        let rt1 = RuntimeSessionId::try_from(Box::from("rt-1")).expect("valid runtime");
        let max_rev = NonZeroU64::new(u64::MAX).expect("u64::MAX is non-zero");
        {
            let mut entries = store.entries.lock();
            entries.insert(
                key.clone(),
                TopicCheckpoint {
                    key: key.clone(),
                    epoch: DiscoveryEpoch::Volatile,
                    publisher_runtime: rt1.clone(),
                    last_sequence: 1,
                    revision: max_rev,
                },
            );
        }
        let exhausted = store
            .commit(
                TopicCheckpointExpectation::Revision(max_rev),
                TopicCheckpointAdvance::new(key, DiscoveryEpoch::Volatile, rt1, 2).expect("valid"),
            )
            .await;
        assert!(matches!(
            exhausted,
            Err(TopicCheckpointError::RevisionExhausted)
        ));
    }

    #[test]
    fn topic_effects_construct_async_requests_without_io() {
        let topic = TopicName::try_from("events/orders").expect("valid topic");
        let publish =
            AsyncRequest::<PublishTopicEffect, TopicPublishUncertainty>::new(PublishTopicEffect {
                topic: topic.clone(),
                config: TopicPublisherConfig::standard(),
                payload_json: Arc::from(&br#"{"order":1}"#[..]),
            });
        assert_eq!(publish.into_operation().topic, topic);

        let subscribe = AsyncRequest::<SubscribeTopicEffect, TopicSubscribeUncertainty>::new(
            SubscribeTopicEffect {
                topic: topic.clone(),
                contract: TopicContract::ReplayableHistory,
                config: TopicSubscriberConfig::standard(),
            },
        );
        assert_eq!(
            subscribe.into_operation().contract,
            TopicContract::ReplayableHistory
        );

        let id = TopicSubscriptionId::new(NonZeroU64::MIN);
        let unsubscribe = AsyncRequest::<UnsubscribeTopicEffect, TopicUnsubscribeUncertainty>::new(
            UnsubscribeTopicEffect {
                subscription_id: id,
            },
        );
        assert_eq!(unsubscribe.into_operation().subscription_id, id);
    }
}
