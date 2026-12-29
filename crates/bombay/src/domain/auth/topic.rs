//! Pure `sans-IO` distributed topic contracts, bounded subscriber overflow
//! ingress, and per-publisher sequence/epoch provenance tracking (`TOPIC-01`,
//! `TOPIC-02`, `TOPIC-03`, `TOPIC-04`, `TOPIC-05`).
//!
//! Lives under `domain::auth` alongside `RouteCache` so it compiles
//! with zero `serde`, `tokio`, or `zenoh` dependencies in `bombay-domain-auth`
//! and `bombay-runtime` under `sans-IO` Clippy rules and `domain-mutants`.

mod ingress;

use core::cmp::Ordering;
use core::fmt;
use core::num::{NonZeroU64, NonZeroUsize};
use core::ops::Range;
use core::str::FromStr;
use std::collections::{BTreeMap, VecDeque};

pub use ingress::{BoundedTopicIngress, RecycledIngressItem, TopicIngressPush, TopicIngressState};

use super::{
    AuthorityTime, ConcreteSegmentError, DeploymentId, DiscoveryEpoch,
    MAX_RETIRED_RUNTIMES_PER_NODE, NodeAid, OperationPermission, PrincipalAid, RequestSequence,
    RuntimeSessionId, ScopedActorId, SequenceExhausted, TenantId, validate_concrete_segments,
};

/// Maximum UTF-8 byte length of a concrete topic name (`<= 256` bytes).
pub const MAX_TOPIC_NAME_BYTES: usize = 256;

/// Validated concrete slash-separated topic path (reuses
/// `validate_concrete_segments`).
///
/// Rejects empty segments, `.` / `..`, `*`, `@`-leading segments, `$`, `?`,
/// `#`, control characters, and lengths `> MAX_TOPIC_NAME_BYTES`.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct TopicName(Box<str>);

impl TopicName {
    /// Borrow the validated topic name text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<&str> for TopicName {
    type Error = ConcreteSegmentError;

    fn try_from(text: &str) -> Result<Self, Self::Error> {
        validate_concrete_segments(text, MAX_TOPIC_NAME_BYTES)?;
        Ok(Self(text.into()))
    }
}

impl TryFrom<String> for TopicName {
    type Error = ConcreteSegmentError;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        validate_concrete_segments(&text, MAX_TOPIC_NAME_BYTES)?;
        Ok(Self(text.into_boxed_str()))
    }
}

impl TryFrom<Box<str>> for TopicName {
    type Error = ConcreteSegmentError;

    fn try_from(text: Box<str>) -> Result<Self, Self::Error> {
        validate_concrete_segments(&text, MAX_TOPIC_NAME_BYTES)?;
        Ok(Self(text))
    }
}

impl FromStr for TopicName {
    type Err = ConcreteSegmentError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Self::try_from(text)
    }
}

impl fmt::Display for TopicName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl AsRef<str> for TopicName {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

/// Explicit durability and replay contract of a distributed topic (`TOPIC-01`).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Ord, PartialOrd)]
pub enum TopicContract {
    /// Live best-effort transport fan-out only. Missed messages during
    /// disconnect, restart, or overflow are NOT replayed; subscribers observe
    /// explicit gaps/overflows.
    #[default]
    Ephemeral,
    /// Durable-checkpointed topic contract. Subscriptions require a
    /// `TopicCheckpointPort` and seed provenance from saved checkpoints before
    /// live delivery starts.
    ///
    /// **Honesty contract (Law 2):** The Zenoh adapter delivers live verified
    /// publications (with `CongestionControl::Drop`); Bombay does not embed a
    /// broker log. Missed live frames surface as explicit
    /// [`TopicSequenceProvenance::Gap`] without silent checkpoint advance, so
    /// historical backfill/replay comes from an external history publisher or
    /// store reader feeding the same verified envelopes and
    /// `TopicCheckpointPort`. Publishers on `ReplayableHistory` topics SHOULD
    /// use [`DiscoveryEpoch::Fenced`] for durable cross-restart monotonicity.
    ReplayableHistory,
}

/// Explicit bounded-buffer overflow policy for topic subscribers (`TOPIC-03`).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum SubscriberOverflowPolicy {
    /// Drop the newly arriving sample when the bounded buffer is full; keep
    /// older buffered samples and surface an explicit
    /// [`SubscriberOverflowNotice`].
    #[default]
    DropNewest,
    /// Evict the oldest unread buffered sample to admit the newest sample;
    /// surface an explicit [`SubscriberOverflowNotice`] counting every
    /// eviction.
    DropOldest,
    /// Immediately fail the subscription on overflow, undeclaring the
    /// transport subscriber and terminating with
    /// [`TopicIngressState::Overflowed`].
    FailSubscription,
}

/// Observable summary of subscriber-side buffer overflow (`TOPIC-03`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SubscriberOverflowNotice {
    pub policy: SubscriberOverflowPolicy,
    pub dropped_count: u64,
}

/// Topic operation checked at local publish/subscribe authority boundaries
/// (`TOPIC-02`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TopicOperation {
    Publish,
    Subscribe,
}

impl TopicOperation {
    /// Map this topic operation to its least-privilege `OperationPermission`.
    #[must_use]
    pub const fn permission(self) -> OperationPermission {
        match self {
            Self::Publish => OperationPermission::Publish,
            Self::Subscribe => OperationPermission::Subscribe,
        }
    }
}

/// Stable logical identity of one actor-scoped publisher on a topic.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct PublisherKey {
    pub node: NodeAid,
    pub actor: ScopedActorId,
}

/// Complete authenticated publisher identity carried on every publication
/// envelope.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TopicPublisherId {
    pub node: NodeAid,
    pub principal: PrincipalAid,
    pub runtime: RuntimeSessionId,
    pub actor: ScopedActorId,
}

impl TopicPublisherId {
    /// Extract the stable logical `(node, actor)` publisher key.
    #[must_use]
    pub fn key(&self) -> PublisherKey {
        PublisherKey {
            node: self.node.clone(),
            actor: self.actor.clone(),
        }
    }
}

/// Complete signed metadata binding one topic publication (`TOPIC-01`,
/// `TOPIC-02`, `TOPIC-04`).
///
/// The identity provider authenticates the exact wire bytes as signed by
/// `publisher.node` and validates that `publisher.principal`,
/// `publisher.actor.controller`, `grant_issuer`, `authority_revision`, and
/// `expires_at` are backed by authentic non-expired authority.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TopicPublicationBinding {
    pub deployment: DeploymentId,
    pub tenant: TenantId,
    pub topic: TopicName,
    pub contract: TopicContract,
    pub schema_version: NonZeroU64,
    pub publisher: TopicPublisherId,
    pub epoch: DiscoveryEpoch,
    pub sequence: u64,
    pub grant_issuer: PrincipalAid,
    pub authority_revision: u64,
    pub expires_at: AuthorityTime,
}

impl TopicPublicationBinding {
    /// Whether `other` is a publication of the session this one belongs to:
    /// equal in deployment, tenant, topic, contract, schema version, publisher
    /// and epoch.
    ///
    /// The sequence, and the authority each was published under (grant
    /// issuer, revision and expiry), are each publication's own: a session
    /// outlives a renewed grant.
    #[must_use]
    pub fn same_session(&self, other: &Self) -> bool {
        self.deployment == other.deployment
            && self.tenant == other.tenant
            && self.topic == other.topic
            && self.contract == other.contract
            && self.schema_version == other.schema_version
            && self.publisher == other.publisher
            && self.epoch == other.epoch
    }
}

/// Local authorization request evaluated before declaring or using a topic
/// publisher/subscriber.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TopicAuthorityRequest {
    pub deployment: DeploymentId,
    pub tenant: TenantId,
    pub topic: TopicName,
    pub contract: TopicContract,
    pub operation: TopicOperation,
    pub actor: ScopedActorId,
    pub principal: PrincipalAid,
    pub grant_issuer: PrincipalAid,
    pub authority_revision: u64,
}

/// Explicit provenance classification of one verified topic publication
/// (`TOPIC-04`).
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TopicSequenceProvenance {
    /// First observed message for this publisher with no prior checkpoint or
    /// live state.
    Initial { sequence: u64 },
    /// Exact next sequence (`previous_highest + 1`) in the same `(epoch,
    /// runtime)`.
    InOrder,
    /// Forward jump (`observed > expected`) in the same `(epoch, runtime)`.
    Gap {
        expected: u64,
        observed: u64,
        missed: u64,
    },
    /// Previously observed sequence within the 64-sequence deduplication
    /// window.
    Duplicate { sequence: u64 },
    /// Previously unseen sequence earlier than `highest` within the
    /// 64-sequence window.
    OutOfOrder { sequence: u64, highest: u64 },
    /// Sequence older than the 64-sequence window
    /// (`highest - sequence >= 64`).
    StaleOrDuplicate { sequence: u64, highest: u64 },
    /// Publisher advanced to a strictly higher epoch (`previous < current`).
    EpochReset {
        previous: DiscoveryEpoch,
        current: DiscoveryEpoch,
        sequence: u64,
    },
    /// Volatile publisher restarted under a fresh runtime session.
    ///
    /// Above the highest sequence of the previous session it may instead be a late
    /// publication of an older one. The previous session then resumes with its next
    /// publication.
    SessionReset {
        previous_runtime: RuntimeSessionId,
        current_runtime: RuntimeSessionId,
        sequence: u64,
    },
    /// Delayed packet from a previously retired volatile runtime session;
    /// tracker state unchanged.
    StaleSession {
        observed_runtime: RuntimeSessionId,
        current_runtime: RuntimeSessionId,
    },
    /// Observed epoch regressed below the tracked epoch
    /// (`observed < current`); tracker state unchanged.
    StaleEpoch {
        observed: DiscoveryEpoch,
        current: DiscoveryEpoch,
    },
    /// Two distinct runtimes claimed the same [`DiscoveryEpoch::Fenced`] epoch;
    /// tracker state unchanged.
    EpochConflict {
        epoch: DiscoveryEpoch,
        tracked_runtime: RuntimeSessionId,
        observed_runtime: RuntimeSessionId,
    },
}

impl TopicSequenceProvenance {
    /// Whether this provenance indicates a stale/conflicting epoch or retired
    /// session.
    #[must_use]
    pub const fn is_rejected(&self) -> bool {
        matches!(
            self,
            Self::StaleEpoch { .. } | Self::EpochConflict { .. } | Self::StaleSession { .. }
        )
    }

    /// Whether this delivery strictly advances the publisher's highest tracked
    /// position.
    #[must_use]
    pub const fn advances_high_water(&self) -> bool {
        matches!(
            self,
            Self::Initial { .. }
                | Self::InOrder
                | Self::Gap { .. }
                | Self::EpochReset { .. }
                | Self::SessionReset { .. }
        )
    }
}

/// Cached durable checkpoint CAS revision state stored inside each bounded
/// tracker slot.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum TopicCheckpointRevisionState {
    /// No durable checkpoint known yet.
    #[default]
    Initial,
    /// Exact persisted CAS revision.
    Known(NonZeroU64),
    /// A prior commit returned `Uncertain`; next commit MUST reload via
    /// `TopicCheckpointPort::load`.
    UncertainReloadRequired,
}

/// Bounded configuration for [`TopicProvenanceTracker`] with per-node Sybil
/// isolation.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TopicProvenanceConfig {
    /// Global upper bound on tracked `(NodeAid, ScopedActorId)` publisher
    /// slots.
    pub max_tracked_publishers: NonZeroUsize,
    /// Per-`NodeAid` cap (clamped internally to
    /// `min(max_actors_per_node, max_tracked_publishers)`) so one compromised
    /// node emitting many actor names cannot evict honest peer nodes.
    pub max_actors_per_node: NonZeroUsize,
}

impl TopicProvenanceConfig {
    pub const DEFAULT_MAX_TRACKED_PUBLISHERS: NonZeroUsize =
        const { NonZeroUsize::new(256).expect("default publisher cap is non-zero") };
    pub const DEFAULT_MAX_ACTORS_PER_NODE: NonZeroUsize =
        const { NonZeroUsize::new(16).expect("default per-node actor cap is non-zero") };

    /// Standard provenance bounds: 256 global publishers and 16 actors per
    /// node.
    pub const fn standard() -> Self {
        Self {
            max_tracked_publishers: Self::DEFAULT_MAX_TRACKED_PUBLISHERS,
            max_actors_per_node: Self::DEFAULT_MAX_ACTORS_PER_NODE,
        }
    }
}

impl Default for TopicProvenanceConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// Where a volatile session stood when another one took its place.
#[derive(Debug)]
struct DisplacedSession {
    runtime: RuntimeSessionId,
    highest_sequence: u64,
    seen_bitmap: u64,
}

#[derive(Debug)]
struct PublisherTrack {
    epoch: DiscoveryEpoch,
    runtime: RuntimeSessionId,
    highest_sequence: u64,
    /// Bit `k` (`0 <= k < 64`) tracks whether `highest_sequence - k` was seen.
    seen_bitmap: u64,
    /// The session before the tracked one, while either may be the live one.
    ///
    /// Volatile runtimes carry no order. One first seen above the highest sequence of the
    /// tracked session is a restarted publisher, or an older one whose publication arrives
    /// late. Only the live one publishes again, so the former session may resume.
    displaced: Option<DisplacedSession>,
    retired_runtimes: VecDeque<RuntimeSessionId>,
    checkpoint_revision: TopicCheckpointRevisionState,
}

impl PublisherTrack {
    fn retire_runtime(&mut self, runtime: RuntimeSessionId) {
        if self.retired_runtimes.contains(&runtime) {
            return;
        }
        if self.retired_runtimes.len() == MAX_RETIRED_RUNTIMES_PER_NODE {
            drop(self.retired_runtimes.pop_front());
        }
        self.retired_runtimes.push_back(runtime);
    }

    fn is_displaced(&self, runtime: &RuntimeSessionId) -> bool {
        self.displaced
            .as_ref()
            .is_some_and(|displaced| displaced.runtime == *runtime)
    }

    /// Track the displaced session again, and displace the tracked one instead.
    fn resume_displaced(&mut self) {
        if let Some(displaced) = &mut self.displaced {
            core::mem::swap(&mut self.runtime, &mut displaced.runtime);
            core::mem::swap(&mut self.highest_sequence, &mut displaced.highest_sequence);
            core::mem::swap(&mut self.seen_bitmap, &mut displaced.seen_bitmap);
        }
    }

    fn retire_displaced(&mut self) {
        if let Some(displaced) = self.displaced.take() {
            self.retire_runtime(displaced.runtime);
        }
    }

    /// Track the volatile session `runtime`, first seen at `sequence`, and return the one
    /// tracked before.
    fn start_session(&mut self, runtime: RuntimeSessionId, sequence: u64) -> RuntimeSessionId {
        let previous = DisplacedSession {
            runtime: core::mem::replace(&mut self.runtime, runtime),
            highest_sequence: self.highest_sequence,
            seen_bitmap: self.seen_bitmap,
        };
        let previous_runtime = previous.runtime.clone();
        self.retire_displaced();
        if sequence > previous.highest_sequence {
            self.displaced = Some(previous);
        } else {
            self.retire_runtime(previous.runtime);
        }
        self.highest_sequence = sequence;
        previous_runtime
    }

    /// The first sequence of the `(epoch, runtime)` session this track has
    /// not observed, when [`Self::observe_existing`] accepts a publication of
    /// that session: the next of the tracked session, and the session's first
    /// for one it resets to. `None` for a session it rejects.
    fn first_unobserved(&self, runtime: &RuntimeSessionId, epoch: DiscoveryEpoch) -> Option<u64> {
        match epoch.cmp(&self.epoch) {
            Ordering::Less => None,
            Ordering::Equal if self.runtime == *runtime => self.highest_sequence.checked_add(1),
            Ordering::Equal if self.is_displaced(runtime) => self
                .displaced
                .as_ref()
                .and_then(|displaced| displaced.highest_sequence.checked_add(1)),
            Ordering::Equal
                if matches!(epoch, DiscoveryEpoch::Fenced(_))
                    || self.retired_runtimes.contains(runtime) =>
            {
                None
            }
            Ordering::Greater | Ordering::Equal => Some(RequestSequence::FIRST),
        }
    }

    fn observe_same_session(&mut self, sequence: u64) -> TopicSequenceProvenance {
        if sequence > self.highest_sequence {
            let delta = sequence - self.highest_sequence;
            let expected = self.highest_sequence + 1;
            if delta >= 64 {
                self.seen_bitmap = 1;
            } else {
                self.seen_bitmap <<= delta;
                self.seen_bitmap |= 1;
            }
            self.highest_sequence = sequence;
            if delta == 1 {
                TopicSequenceProvenance::InOrder
            } else {
                TopicSequenceProvenance::Gap {
                    expected,
                    observed: sequence,
                    missed: delta - 1,
                }
            }
        } else {
            let offset = self.highest_sequence - sequence;
            if offset >= 64 {
                TopicSequenceProvenance::StaleOrDuplicate {
                    sequence,
                    highest: self.highest_sequence,
                }
            } else {
                let mask = 1_u64 << offset;
                if (self.seen_bitmap & mask) != 0 {
                    TopicSequenceProvenance::Duplicate { sequence }
                } else {
                    self.seen_bitmap |= mask;
                    TopicSequenceProvenance::OutOfOrder {
                        sequence,
                        highest: self.highest_sequence,
                    }
                }
            }
        }
    }

    fn observe_existing(
        &mut self,
        runtime: &RuntimeSessionId,
        epoch: DiscoveryEpoch,
        sequence: u64,
    ) -> TopicSequenceProvenance {
        match epoch.cmp(&self.epoch) {
            Ordering::Less => TopicSequenceProvenance::StaleEpoch {
                observed: epoch,
                current: self.epoch,
            },
            Ordering::Greater => {
                let previous = self.epoch;
                self.epoch = epoch;
                self.runtime = runtime.clone();
                self.highest_sequence = sequence;
                self.seen_bitmap = 1;
                self.displaced = None;
                self.retired_runtimes.clear();
                TopicSequenceProvenance::EpochReset {
                    previous,
                    current: epoch,
                    sequence,
                }
            }
            Ordering::Equal => {
                if self.is_displaced(runtime) {
                    self.resume_displaced();
                }
                if self.runtime == *runtime {
                    return self.observe_same_session(sequence);
                }
                if matches!(epoch, DiscoveryEpoch::Fenced(_)) {
                    return TopicSequenceProvenance::EpochConflict {
                        epoch,
                        tracked_runtime: self.runtime.clone(),
                        observed_runtime: runtime.clone(),
                    };
                }
                if self.retired_runtimes.contains(runtime) {
                    return TopicSequenceProvenance::StaleSession {
                        observed_runtime: runtime.clone(),
                        current_runtime: self.runtime.clone(),
                    };
                }
                let previous_runtime = self.start_session(runtime.clone(), sequence);
                self.seen_bitmap = 1;
                TopicSequenceProvenance::SessionReset {
                    previous_runtime,
                    current_runtime: runtime.clone(),
                    sequence,
                }
            }
        }
    }
}

/// Bounded per-publisher `(epoch, runtime, 64-bit seen bitmap,
/// retired_runtimes FIFO, cached checkpoint CAS revision)` state machine
/// (`TOPIC-04`).
///
/// Uses `BTreeMap<PublisherKey, PublisherTrack>` + `VecDeque<PublisherKey>`
/// strict 1:1 LRU (reusing `RouteCache`'s pattern) plus per-`NodeAid`
/// LRU eviction at `max_actors_per_node.min(max_tracked_publishers)` and
/// bounded `retired_runtimes` FIFO (`MAX_RETIRED_RUNTIMES_PER_NODE = 16`) to
/// stop `Volatile` runtime ping-pong. Touches LRU recency ONLY on
/// [`TopicSequenceProvenance::advances_high_water`] or fresh
/// [`TopicSequenceProvenance::OutOfOrder`] (preventing replay pinning).
/// Rejects `sequence == u64::MAX` ([`SequenceExhausted`]).
#[derive(Debug)]
pub struct TopicProvenanceTracker {
    config: TopicProvenanceConfig,
    tracks: BTreeMap<PublisherKey, PublisherTrack>,
    /// Strict 1:1 LRU queue of keys present in `tracks` (zero duplicates).
    order: VecDeque<PublisherKey>,
    evicted_publishers: u64,
}

impl TopicProvenanceTracker {
    /// Construct an empty bounded provenance tracker.
    #[must_use]
    pub fn new(config: TopicProvenanceConfig) -> Self {
        Self {
            config,
            tracks: BTreeMap::new(),
            order: VecDeque::new(),
            evicted_publishers: 0,
        }
    }

    /// Seed durable checkpoint state before live delivery or on lazy cache-miss
    /// reload (`TOPIC-05`).
    ///
    /// - Rejects `last_sequence == u64::MAX` (`Err(SequenceExhausted)`).
    /// - Initializes the 64-bit seen bitmap to `u64::MAX` so all sequences
    ///   `<= last_sequence` in the window are classified as `Duplicate` (never
    ///   falsely `OutOfOrder`), while forward `Gap` shifts still open unseen
    ///   holes accurately.
    /// - Never regresses an already-tracked higher `(epoch, sequence)` or
    ///   overwrites a tracked `Fenced` runtime; updates cached CAS revision and
    ///   enforces per-node + global LRU bounds.
    ///
    /// # Errors
    /// Returns [`SequenceExhausted`] when `last_sequence == u64::MAX`.
    pub fn seed_checkpoint(
        &mut self,
        publisher: PublisherKey,
        epoch: DiscoveryEpoch,
        runtime: RuntimeSessionId,
        last_sequence: u64,
        revision: TopicCheckpointRevisionState,
    ) -> Result<(), SequenceExhausted> {
        if last_sequence == u64::MAX {
            return Err(SequenceExhausted);
        }
        if let Some(track) = self.tracks.get_mut(&publisher) {
            let advanced = apply_checkpoint_seed(track, epoch, runtime, last_sequence, revision);
            if advanced {
                self.touch_publisher(&publisher);
            }
            return Ok(());
        }
        self.evict_for_insert(&publisher.node);
        self.tracks.insert(
            publisher.clone(),
            PublisherTrack {
                epoch,
                runtime,
                highest_sequence: last_sequence,
                seen_bitmap: u64::MAX,
                displaced: None,
                retired_runtimes: VecDeque::new(),
                checkpoint_revision: revision,
            },
        );
        self.order.push_back(publisher);
        Ok(())
    }

    /// Return whether `publisher` is currently tracked in this bounded cache.
    #[must_use]
    pub fn contains_publisher(&self, publisher: &PublisherKey) -> bool {
        self.tracks.contains_key(publisher)
    }

    /// Classify one verified publication and update tracked state unless
    /// [`TopicSequenceProvenance::is_rejected`].
    ///
    /// # Errors
    /// Returns [`SequenceExhausted`] when `sequence == u64::MAX`.
    pub fn observe(
        &mut self,
        publisher: &TopicPublisherId,
        epoch: DiscoveryEpoch,
        sequence: u64,
    ) -> Result<TopicSequenceProvenance, SequenceExhausted> {
        if sequence == u64::MAX {
            return Err(SequenceExhausted);
        }
        let key = publisher.key();
        if let Some(track) = self.tracks.get_mut(&key) {
            let provenance = track.observe_existing(&publisher.runtime, epoch, sequence);
            if provenance.advances_high_water()
                || matches!(provenance, TopicSequenceProvenance::OutOfOrder { .. })
            {
                self.touch_publisher(&key);
            }
            return Ok(provenance);
        }
        self.evict_for_insert(&key.node);
        self.tracks.insert(
            key.clone(),
            PublisherTrack {
                epoch,
                runtime: publisher.runtime.clone(),
                highest_sequence: sequence,
                seen_bitmap: 1,
                displaced: None,
                retired_runtimes: VecDeque::new(),
                checkpoint_revision: TopicCheckpointRevisionState::Initial,
            },
        );
        self.order.push_back(key);
        Ok(TopicSequenceProvenance::Initial { sequence })
    }

    /// The sequences of `publisher`'s `(epoch, runtime)` session this tracker
    /// has not observed before `sequence`, when [`Self::observe`] would
    /// accept that publication with some still unobserved before it.
    ///
    /// For the tracked session that is the forward jump `observe` classifies
    /// as [`TopicSequenceProvenance::Gap`]. For an untracked publisher, and
    /// for a session `observe` resets to ([`TopicSequenceProvenance::EpochReset`]
    /// or [`TopicSequenceProvenance::SessionReset`]), it is every sequence
    /// from the session's first, `RequestSequence::FIRST`. A session
    /// `observe` rejects has none.
    ///
    /// Reads only: the tracked state and its LRU order stay as they were, so
    /// a caller can fetch the missing frames before it observes anything.
    #[must_use]
    pub fn missing_before(
        &self,
        publisher: &TopicPublisherId,
        epoch: DiscoveryEpoch,
        sequence: u64,
    ) -> Option<Range<u64>> {
        self.tracks
            .get(&publisher.key())
            .map_or(Some(RequestSequence::FIRST), |track| {
                track.first_unobserved(&publisher.runtime, epoch)
            })
            .filter(|expected| *expected < sequence)
            .map(|expected| expected..sequence)
    }

    /// Inspect the cached CAS revision state for a tracked publisher.
    #[must_use]
    pub fn checkpoint_revision(
        &self,
        publisher: &PublisherKey,
    ) -> Option<TopicCheckpointRevisionState> {
        self.tracks
            .get(publisher)
            .map(|track| track.checkpoint_revision)
    }

    /// Update the cached CAS revision state for a tracked publisher if present.
    pub fn set_checkpoint_revision(
        &mut self,
        publisher: &PublisherKey,
        revision: TopicCheckpointRevisionState,
    ) {
        if let Some(track) = self.tracks.get_mut(publisher) {
            track.checkpoint_revision = revision;
        }
    }

    /// Total number of tracked publisher slots evicted by per-node or global
    /// bounds.
    #[must_use]
    pub const fn evicted_publishers(&self) -> u64 {
        self.evicted_publishers
    }

    /// Number of currently tracked publisher slots.
    #[must_use]
    pub fn len(&self) -> usize {
        self.tracks.len()
    }

    /// Return whether no publishers are currently tracked.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.tracks.is_empty()
    }

    fn touch_publisher(&mut self, key: &PublisherKey) {
        if let Some(position) = self.order.iter().position(|entry| entry == key)
            && let Some(moved) = self.order.remove(position)
        {
            self.order.push_back(moved);
        }
    }

    fn evict_for_insert(&mut self, node: &NodeAid) {
        let per_node_cap = self
            .config
            .max_actors_per_node
            .get()
            .min(self.config.max_tracked_publishers.get());
        let node_count = self
            .order
            .iter()
            .filter(|entry| entry.node == *node)
            .count();
        if node_count >= per_node_cap
            && let Some(position) = self.order.iter().position(|entry| entry.node == *node)
            && let Some(evicted) = self.order.remove(position)
        {
            drop(self.tracks.remove(&evicted));
            self.evicted_publishers = self.evicted_publishers.saturating_add(1);
        }
        if self.tracks.len() >= self.config.max_tracked_publishers.get()
            && let Some(evicted) = self.order.pop_front()
        {
            drop(self.tracks.remove(&evicted));
            self.evicted_publishers = self.evicted_publishers.saturating_add(1);
        }
    }
}

fn apply_checkpoint_seed(
    track: &mut PublisherTrack,
    epoch: DiscoveryEpoch,
    runtime: RuntimeSessionId,
    last_sequence: u64,
    revision: TopicCheckpointRevisionState,
) -> bool {
    track.checkpoint_revision = revision;
    match epoch.cmp(&track.epoch) {
        Ordering::Less => false,
        Ordering::Greater => {
            track.epoch = epoch;
            track.runtime = runtime;
            track.highest_sequence = last_sequence;
            track.seen_bitmap = u64::MAX;
            track.displaced = None;
            track.retired_runtimes.clear();
            true
        }
        Ordering::Equal => {
            if track.is_displaced(&runtime) {
                track.resume_displaced();
            }
            if track.runtime == runtime {
                if last_sequence > track.highest_sequence {
                    track.highest_sequence = last_sequence;
                    track.seen_bitmap = u64::MAX;
                    true
                } else {
                    false
                }
            } else if matches!(epoch, DiscoveryEpoch::Fenced(_))
                || track.retired_runtimes.contains(&runtime)
            {
                false
            } else {
                // The checkpoint names the live session, so no former one may resume.
                let previous = core::mem::replace(&mut track.runtime, runtime);
                track.retire_displaced();
                track.retire_runtime(previous);
                track.highest_sequence = last_sequence;
                track.seen_bitmap = u64::MAX;
                true
            }
        }
    }
}
