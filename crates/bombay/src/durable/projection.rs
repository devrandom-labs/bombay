//! Checkpointed read models folded from an application's event store
//! ([`OpenApp::projection`](crate::OpenApp::projection)).
//!
//! A [`Projector`] is a pure fold. Bombay follows the store's `$all` log for it,
//! keeps its state and position in one durable checkpoint, and shares the
//! latest state through a [`ProjectionRef`].

use core::any::type_name;
use core::fmt;
use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};

use mnesis_store::checkpoint::CheckpointStore;
use mnesis_store::inbox::PolicyInbox;
use mnesis_store::projection::Projector;
use mnesis_store::{Encode, OwningCodec, RawEventStore, StreamKey, WakeSource};
use sha2::{Digest, Sha256};

use super::DurabilityMode;
use super::error_cause::SharedError;
use super::mnesis_port::{Assigned, AssignedKeys, Streams, resolve_aggregate_partition};
use super::namespace::{Namespace, StreamAddressing};
use crate::local::snapshot::SnapshotReader;
use crate::ports::identity::ProtocolName;

pub(crate) mod worker;

const CHECKPOINT_KEY_PREFIX: &[u8] = b"bombay/durable/projection/v1\0";
const FILTER_FINGERPRINT_BYTES: usize = 16;

/// Who owns a projection's durable checkpoint.
///
/// Every replica that follows the store on its own needs its own checkpoint, so
/// the owner is a required argument of [`ProjectionHosting::new`].
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ProjectionOwner {
    /// Exactly one process hosts this projection.
    SingleProcess,
    /// One of several replicas, named by an identity that is unique among them
    /// and stable across its restarts.
    Replica(ProtocolName),
}

/// What startup does with a checkpoint written under another schema version.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ProjectionSchemaPolicy {
    /// Refuse to start and leave the stored checkpoint untouched.
    #[default]
    FailClosed,
    /// Fold the whole log again and replace the stored checkpoint.
    RebuildOnMismatch,
}

/// Where a hosted projection stands relative to the store's log.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProjectionStatus {
    /// The backlog is being folded for the first time.
    CatchingUp,
    /// The backlog is folded and new events are followed as they commit.
    Live,
    /// Another writer replaced the checkpoint; the projection is folding again
    /// from the stored one.
    Reloading,
    /// Another replica applies the projection, and this one is ready to take over. Only
    /// [`TableProjectionOwner::ClusterLease`](super::TableProjectionOwner::ClusterLease)
    /// elects a replica.
    Standby,
    /// The projection stopped; [`ProjectionRef::failure`] holds the cause.
    Failed,
}

/// One published version of a projection's read model.
#[derive(Clone, Debug)]
pub struct ProjectionView<S> {
    /// The state folded from every accepted event so far.
    pub state: Arc<S>,
    /// Where the projection stood when this view was published.
    pub status: ProjectionStatus,
    /// How many events this process has folded, counting an event again when a
    /// reload folds it again. Events restored from the checkpoint do not count.
    pub folded_count: u64,
}

/// Which streams of the store a projection reads.
///
/// [`Projector::accepts`] filters further inside this selection. Changing the
/// filter selects a different checkpoint, so events an earlier filter skipped
/// are folded from the beginning.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum ProjectionStreamFilter {
    /// Every family of the store's own deployment, tenant and controller.
    ///
    /// Without namespaced keys (a dedicated store, or
    /// [`AssignedKeys::Existing`](crate::durable::AssignedKeys::Existing)) this is every stream.
    #[default]
    StoreScope,
    /// Only these aggregate families, resolved as
    /// [`Hosted::family`](crate::durable::Hosted::family) resolves them.
    ///
    /// Refused at startup when empty or when the store's keys carry no family.
    Families(Vec<ProtocolName>),
    /// Only these exact namespaces, which may belong to other tenants.
    ///
    /// Refused at startup when empty or when the store's keys carry no namespace.
    Namespaces(Vec<Namespace>),
}

/// A store backend that can host projections: it wakes subscribers and keeps
/// revision-checked checkpoints beside its events.
///
/// Implemented for every such backend; it is a bound, not something to implement.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot host projections",
    label = "expected a `PolicyInbox` backend with `WakeSource` and `CheckpointStore<Vec<u8>, AllPosition>`"
)]
pub trait ProjectionBackend:
    PolicyInbox
    + RawEventStore<AllStream: Unpin>
    + WakeSource
    + CheckpointStore<Vec<u8>, <Self as RawEventStore>::AllPosition>
    + 'static
{
}

impl<Backend> ProjectionBackend for Backend where
    Backend: PolicyInbox
        + RawEventStore<AllStream: Unpin>
        + WakeSource
        + CheckpointStore<Vec<u8>, <Backend as RawEventStore>::AllPosition>
        + 'static
{
}

/// A codec that reads the events of projector `P` and stores its state.
///
/// Implemented for every such codec; it is a bound, not something to implement.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot decode the events or store the state of projector `{P}`",
    note = "with the default `JsonCodec`, the projector's `State` needs `Serialize` and `DeserializeOwned`"
)]
pub trait ProjectionCodec<P: Projector>:
    OwningCodec<P::Event> + Encode<P::State> + OwningCodec<P::State>
{
}

impl<P, Codec> ProjectionCodec<P> for Codec
where
    P: Projector,
    Codec: OwningCodec<P::Event> + Encode<P::State> + OwningCodec<P::State>,
{
}

/// Configuration of one projection for [`OpenApp::projection`](crate::OpenApp::projection).
///
/// Each published [`ProjectionView`] clones the state once, so keep a large read
/// model cheap to clone.
pub struct ProjectionHosting<P: Projector<State: Clone>> {
    name: ProtocolName,
    owner: ProjectionOwner,
    projector: P,
    schema_version: NonZeroU32,
    schema_policy: ProjectionSchemaPolicy,
    checkpoint_every: NonZeroU64,
    stream_filter: ProjectionStreamFilter,
    max_state_bytes: Option<NonZeroUsize>,
}

impl<P: Projector<State: Clone>> ProjectionHosting<P> {
    /// How many events pass between two checkpoints by default.
    pub const DEFAULT_CHECKPOINT_CADENCE: NonZeroU64 = NonZeroU64::MIN.saturating_add(63);

    /// Host `projector` under the durable checkpoint `name` owned by `owner`.
    ///
    /// Neither is derived from a Rust type name, so renaming the projector type
    /// keeps its checkpoint.
    #[must_use]
    pub const fn new(name: ProtocolName, owner: ProjectionOwner, projector: P) -> Self {
        Self {
            name,
            owner,
            projector,
            schema_version: NonZeroU32::MIN,
            schema_policy: ProjectionSchemaPolicy::FailClosed,
            checkpoint_every: Self::DEFAULT_CHECKPOINT_CADENCE,
            stream_filter: ProjectionStreamFilter::StoreScope,
            max_state_bytes: None,
        }
    }

    /// Name the shape of the stored state. Raise it whenever that shape or the
    /// meaning of the fold changes.
    #[must_use]
    pub const fn schema_version(mut self, version: NonZeroU32) -> Self {
        self.schema_version = version;
        self
    }

    /// Choose what startup does with a checkpoint of another schema version.
    #[must_use]
    pub const fn schema_policy(mut self, policy: ProjectionSchemaPolicy) -> Self {
        self.schema_policy = policy;
        self
    }

    /// Write a checkpoint after every `cadence` events, skipped ones included.
    ///
    /// A clean shutdown writes one as well. After a crash, at most the events
    /// since the last checkpoint are read again.
    #[must_use]
    pub const fn checkpoint_every(mut self, cadence: NonZeroU64) -> Self {
        self.checkpoint_every = cadence;
        self
    }

    /// Bound the serialized byte size of the checkpointed in-memory read model.
    ///
    /// When a checkpoint's encoded state exceeds `max_bytes`, the projection
    /// stops with [`ProjectionStatus::Failed`] without tripping store-fault
    /// escalation. Use [`OpenApp::table_projection`](crate::OpenApp::table_projection)
    /// for unbounded disk-backed secondary indexes.
    #[must_use]
    pub const fn max_state_bytes(mut self, max_bytes: NonZeroUsize) -> Self {
        self.max_state_bytes = Some(max_bytes);
        self
    }

    /// The configured maximum serialized state size, if any.
    #[must_use]
    pub const fn max_state_bytes_limit(&self) -> Option<NonZeroUsize> {
        self.max_state_bytes
    }

    /// Choose which streams this projection reads.
    #[must_use]
    pub fn stream_filter(mut self, filter: ProjectionStreamFilter) -> Self {
        self.stream_filter = filter;
        self
    }

    /// Read only `families`; see [`ProjectionStreamFilter::Families`].
    #[must_use]
    pub fn from_families(self, families: impl IntoIterator<Item = ProtocolName>) -> Self {
        self.stream_filter(ProjectionStreamFilter::Families(
            families.into_iter().collect(),
        ))
    }

    /// Read only `namespaces`; see [`ProjectionStreamFilter::Namespaces`].
    #[must_use]
    pub fn from_namespaces(self, namespaces: impl IntoIterator<Item = Namespace>) -> Self {
        self.stream_filter(ProjectionStreamFilter::Namespaces(
            namespaces.into_iter().collect(),
        ))
    }

    /// The durable checkpoint name.
    #[must_use]
    pub const fn name(&self) -> &ProtocolName {
        &self.name
    }

    /// The checkpoint owner.
    #[must_use]
    pub const fn owner(&self) -> &ProjectionOwner {
        &self.owner
    }

    /// The durable key of this projection's checkpoint in a store using `streams`.
    pub(crate) fn checkpoint_id<Authority>(&self, streams: &Streams<Authority>) -> CheckpointId {
        let mut key = store_scoped_key(CHECKPOINT_KEY_PREFIX, streams);
        match &self.owner {
            ProjectionOwner::SingleProcess => key.push(0),
            ProjectionOwner::Replica(replica) => {
                key.push(1);
                push_framed(&mut key, replica.as_str().as_bytes());
            }
        }
        push_framed(&mut key, self.name.as_str().as_bytes());
        key.extend_from_slice(&self.stream_filter.fingerprint());
        CheckpointId::new(&self.name, key)
    }

    /// Resolve the configured filter against a store using `streams`.
    pub(crate) fn selection<Authority>(
        &self,
        streams: &Streams<Authority>,
    ) -> Result<StreamSelection, UnsupportedFilter> {
        self.stream_filter.resolve(streams)
    }
}

impl<P: Projector<State: Clone>> fmt::Debug for ProjectionHosting<P> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProjectionHosting")
            .field("projector", &type_name::<P>())
            .field("name", &self.name)
            .field("owner", &self.owner)
            .field("schema_version", &self.schema_version)
            .field("schema_policy", &self.schema_policy)
            .field("checkpoint_every", &self.checkpoint_every)
            .field("stream_filter", &self.stream_filter)
            .field("max_state_bytes", &self.max_state_bytes)
            .finish()
    }
}

/// A cloneable, lock-free reader of a hosted projection.
///
/// Reading never waits for the projection. A reader outlives the application
/// and keeps the last published view.
pub struct ProjectionRef<P: Projector> {
    reader: SnapshotReader<ProjectionView<P::State>>,
    failure: Arc<OnceLock<SharedError>>,
}

impl<P: Projector> ProjectionRef<P> {
    /// The latest published view: state, status and count from one publication.
    #[must_use]
    pub fn load(&self) -> Arc<ProjectionView<P::State>> {
        self.reader.load()
    }

    /// The latest published state.
    #[must_use]
    pub fn state(&self) -> Arc<P::State> {
        self.reader.with(|view| Arc::clone(&view.state))
    }

    /// Read the latest published state in place. Keep `read` short.
    pub fn with<Output>(&self, read: impl FnOnce(&P::State) -> Output) -> Output {
        self.reader.with(|view| read(&view.state))
    }

    /// The latest published status.
    #[must_use]
    pub fn status(&self) -> ProjectionStatus {
        self.reader.with(|view| view.status)
    }

    /// The latest published [`ProjectionView::folded_count`].
    #[must_use]
    pub fn folded_count(&self) -> u64 {
        self.reader.with(|view| view.folded_count)
    }

    /// Why the projection is [`ProjectionStatus::Failed`]: the original
    /// projector, codec, store or checkpoint error.
    #[must_use]
    pub fn failure(&self) -> Option<SharedError> {
        self.failure.get().cloned()
    }

    /// The underlying snapshot reader.
    #[must_use]
    pub const fn reader(&self) -> &SnapshotReader<ProjectionView<P::State>> {
        &self.reader
    }
}

impl<P: Projector> Clone for ProjectionRef<P> {
    fn clone(&self) -> Self {
        Self {
            reader: self.reader.clone(),
            failure: Arc::clone(&self.failure),
        }
    }
}

impl<P: Projector> fmt::Debug for ProjectionRef<P> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let view = self.load();
        formatter
            .debug_struct("ProjectionRef")
            .field("projector", &type_name::<P>())
            .field("status", &view.status)
            .field("folded_count", &view.folded_count)
            .finish_non_exhaustive()
    }
}

/// The durable identity of one projection checkpoint.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct CheckpointId {
    /// Shown in diagnostics; `key` alone identifies the checkpoint.
    name: Arc<str>,
    key: Arc<[u8]>,
}

impl CheckpointId {
    /// The checkpoint stored under `key`, shown as `name` in diagnostics.
    pub(crate) fn new(name: &ProtocolName, key: Vec<u8>) -> Self {
        Self {
            name: Arc::from(name.as_str()),
            key: Arc::from(key),
        }
    }
}

impl AsRef<[u8]> for CheckpointId {
    fn as_ref(&self) -> &[u8] {
        &self.key
    }
}

impl fmt::Display for CheckpointId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.name)
    }
}

/// Why a store cannot answer a configured stream filter.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum UnsupportedFilter {
    Empty,
    UnframedKeys,
}

impl UnsupportedFilter {
    pub(crate) const fn reason(self) -> &'static str {
        match self {
            Self::Empty => "the filter selects no stream",
            Self::UnframedKeys => {
                "the store's existing entity-ID stream keys name no family or namespace"
            }
        }
    }
}

/// The streams a projection reads, resolved against its store.
pub(crate) enum StreamSelection {
    Every,
    StoreScope(Namespace),
    Partitions(Vec<StreamAddressing>),
}

impl StreamSelection {
    pub(crate) fn includes(&self, stream: &StreamKey) -> bool {
        match self {
            Self::Every => true,
            Self::StoreScope(namespace) => namespace.matches_store_scope(stream.as_bytes()),
            Self::Partitions(partitions) => partitions
                .iter()
                .any(|partition| partition.entity_id_of(stream).is_some()),
        }
    }
}

impl ProjectionStreamFilter {
    pub(crate) fn resolve<Authority>(
        &self,
        streams: &Streams<Authority>,
    ) -> Result<StreamSelection, UnsupportedFilter> {
        let unframed = matches!(streams, Streams::Shared { mode, .. } if keeps_existing_keys(mode));
        let partitions: Vec<_> = match (self, streams) {
            (Self::StoreScope, Streams::Shared { namespace, .. }) if !unframed => {
                return Ok(StreamSelection::StoreScope(namespace.clone()));
            }
            (Self::StoreScope, _) => return Ok(StreamSelection::Every),
            (Self::Families(families), _) => families
                .iter()
                .map(|family| family_partition(streams, family))
                .collect(),
            (Self::Namespaces(namespaces), _) => namespaces
                .iter()
                .cloned()
                .map(StreamAddressing::Namespaced)
                .collect(),
        };
        if partitions.is_empty() {
            Err(UnsupportedFilter::Empty)
        } else if unframed {
            Err(UnsupportedFilter::UnframedKeys)
        } else {
            Ok(StreamSelection::Partitions(partitions))
        }
    }

    /// Identify the filter by what it selects, not by the order it lists it in.
    pub(crate) fn fingerprint(&self) -> [u8; FILTER_FINGERPRINT_BYTES] {
        let mut framed = Vec::new();
        match self {
            Self::StoreScope => framed.push(0),
            Self::Families(families) => {
                framed.push(1);
                let families: BTreeSet<_> = families.iter().map(ProtocolName::as_str).collect();
                for family in families {
                    push_framed(&mut framed, family.as_bytes());
                }
            }
            Self::Namespaces(namespaces) => {
                framed.push(2);
                let prefixes: BTreeSet<_> = namespaces
                    .iter()
                    .map(|namespace| namespace.stream_bytes(&[]).as_bytes().to_vec())
                    .collect();
                for prefix in prefixes {
                    push_framed(&mut framed, &prefix);
                }
            }
        }
        let digest = Sha256::digest(&framed);
        let mut fingerprint = [0; FILTER_FINGERPRINT_BYTES];
        fingerprint.copy_from_slice(&digest[..FILTER_FINGERPRINT_BYTES]);
        fingerprint
    }
}

pub(crate) const fn keeps_existing_keys<Authority>(
    mode: &DurabilityMode<Assigned<Authority>>,
) -> bool {
    matches!(
        mode,
        DurabilityMode::Assigned(Assigned {
            keys: AssignedKeys::Existing,
            ..
        })
    )
}

/// Begin a durable key with `prefix` and the framed stream scope of a store using
/// `streams`, so stores sharing one backend under different scopes never share the key.
pub(crate) fn store_scoped_key<Authority>(prefix: &[u8], streams: &Streams<Authority>) -> Vec<u8> {
    store_scoped_key_with_namespace(prefix, streams, None)
}

/// Like [`store_scoped_key`], substituting `override_namespace` when provided so
/// per-registration `.in_namespace(ns)` addresses the exact same durable scope
/// as `StoreConfig::namespace(ns)`.
pub(crate) fn store_scoped_key_with_namespace<Authority>(
    prefix: &[u8],
    streams: &Streams<Authority>,
    override_namespace: Option<&Namespace>,
) -> Vec<u8> {
    let mut key = prefix.to_vec();
    match (override_namespace, streams) {
        (Some(namespace), Streams::Dedicated) => {
            key.push(1);
            push_framed(&mut key, namespace.stream_bytes(&[]).as_bytes());
        }
        (None, Streams::Dedicated) => key.push(0),
        (Some(namespace), Streams::Shared { mode, .. })
        | (None, Streams::Shared { namespace, mode }) => {
            key.push(if keeps_existing_keys(mode) { 2 } else { 1 });
            push_framed(&mut key, namespace.stream_bytes(&[]).as_bytes());
        }
    }
    key
}

/// Address `family` exactly as an aggregate hosted under it is addressed.
pub(crate) fn family_partition<Authority>(
    streams: &Streams<Authority>,
    family: &ProtocolName,
) -> StreamAddressing {
    match resolve_aggregate_partition(streams, Some(family.clone()), None) {
        (Some(namespace), _) => StreamAddressing::Namespaced(namespace),
        (None, _) => StreamAddressing::DedicatedFamily(family.clone()),
    }
}

pub(crate) fn push_framed(key: &mut Vec<u8>, component: &[u8]) {
    key.extend_from_slice(&(component.len() as u64).to_be_bytes());
    key.extend_from_slice(component);
}
