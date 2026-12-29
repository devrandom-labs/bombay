//! Verified full-stream hydration using the original Mnesis envelopes.
//! Writer startup calls this after the guarded inbox grants authority.

use core::borrow::Borrow;
use core::future::Future;
use core::num::{NonZeroU32, NonZeroU64};
use core::pin::pin;
use std::sync::Arc;

use futures_util::TryStreamExt;
use mnesis::{Aggregate, AggregateRoot, EventOf, KernelError, Version};
#[cfg(test)]
use mnesis_store::inbox::{CommandInbox, CommandKey, CommandLookup, InboxError};
use mnesis_store::state::{
    CodecSnapshotStore, EveryNEvents, Hydrated, PersistTrigger, SnapshotStore,
};
use mnesis_store::{
    Decode, Encode, PersistedEnvelope, RawEventStore, SchemaVersion, Store, StoreError, StreamKey,
};

use crate::entity::Scans;

use super::Hosted;
use super::error_cause::SharedError;
use super::fault_escalation::{StoreAnswer, classify};

const SNAPSHOT_SCHEMA_V1: NonZeroU32 = NonZeroU32::MIN;

/// Default zero-size marker when an aggregate has no automatic snapshot persistence (`B14`).
#[derive(Clone, Copy, Debug, Default)]
pub struct NoSnapshots;

/// Snapshot persistence using the store backend's native `SnapshotStore<Vec<u8>, Version>` (`B14`).
#[derive(Clone, Copy, Debug)]
pub struct BackendSnapshots {
    pub(crate) cadence: NonZeroU64,
}

/// Snapshot persistence using an explicit `SnapshotStore<A::State, Version>` (`B14`).
#[derive(Debug)]
pub struct CustomSnapshots<SS> {
    pub(crate) cadence: NonZeroU64,
    pub(crate) store: Arc<SS>,
}

impl<SS> Clone for CustomSnapshots<SS> {
    fn clone(&self) -> Self {
        Self {
            cadence: self.cadence,
            store: Arc::clone(&self.store),
        }
    }
}

/// Static monomorphized snapshot persistence strategy (`B14`, zero `dyn`, zero custodian actor).
pub(crate) trait SnapshotPolicy<Backend, A: Hosted, Codec>:
    Clone + Send + Sync + 'static
{
    fn should_persist(&self, old_version: Option<Version>, new_version: Version) -> bool;

    fn hydrate<'a>(
        &'a self,
        store: &'a Store<Backend>,
        codec: &'a Arc<Codec>,
        stream: &'a StreamKey,
    ) -> impl Future<Output = Option<(Version, A::State)>> + Send + 'a;

    fn commit<'a>(
        &'a self,
        store: &'a Store<Backend>,
        codec: &'a Arc<Codec>,
        stream: &'a StreamKey,
        version: Version,
        state: &'a A::State,
    ) -> impl Future<Output = ()> + Send + 'a;
}

impl<Backend, A: Hosted, Codec> SnapshotPolicy<Backend, A, Codec> for NoSnapshots {
    fn should_persist(&self, _old_version: Option<Version>, _new_version: Version) -> bool {
        false
    }

    fn hydrate<'a>(
        &'a self,
        _store: &'a Store<Backend>,
        _codec: &'a Arc<Codec>,
        _stream: &'a StreamKey,
    ) -> impl Future<Output = Option<(Version, A::State)>> + Send + 'a {
        core::future::ready(None)
    }

    fn commit<'a>(
        &'a self,
        _store: &'a Store<Backend>,
        _codec: &'a Arc<Codec>,
        _stream: &'a StreamKey,
        _version: Version,
        _state: &'a A::State,
    ) -> impl Future<Output = ()> + Send + 'a {
        core::future::ready(())
    }
}

impl<Backend, A, Codec> SnapshotPolicy<Backend, A, Codec> for BackendSnapshots
where
    Backend: SnapshotStore<Vec<u8>, Version> + Send + Sync + 'static,
    A: Hosted,
    Codec:
        Encode<A::State> + for<'s> Decode<A::State, Output<'s> = A::State> + Send + Sync + 'static,
{
    fn should_persist(&self, old_version: Option<Version>, new_version: Version) -> bool {
        EveryNEvents(self.cadence).should_persist(
            old_version,
            new_version,
            core::iter::empty::<&str>(),
        )
    }

    async fn hydrate<'a>(
        &'a self,
        store: &'a Store<Backend>,
        codec: &'a Arc<Codec>,
        stream: &'a StreamKey,
    ) -> Option<(Version, A::State)> {
        let bridged = CodecSnapshotStore::new(store, Arc::clone(codec));
        match bridged.hydrate(stream, SNAPSHOT_SCHEMA_V1).await {
            Ok(Hydrated::Found { position, state }) => Some((position, state)),
            Ok(Hydrated::Absent | Hydrated::Stale { .. }) | Err(_) => None,
        }
    }

    async fn commit<'a>(
        &'a self,
        store: &'a Store<Backend>,
        codec: &'a Arc<Codec>,
        stream: &'a StreamKey,
        version: Version,
        state: &'a A::State,
    ) {
        let bridged = CodecSnapshotStore::new(store, Arc::clone(codec));
        let _best_effort = bridged
            .commit(stream, SNAPSHOT_SCHEMA_V1, version, state)
            .await;
    }
}

impl<Backend, A, Codec, SS> SnapshotPolicy<Backend, A, Codec> for CustomSnapshots<SS>
where
    Backend: Send + Sync + 'static,
    A: Hosted,
    Codec: Send + Sync + 'static,
    SS: SnapshotStore<A::State, Version> + Send + Sync + 'static,
{
    fn should_persist(&self, old_version: Option<Version>, new_version: Version) -> bool {
        EveryNEvents(self.cadence).should_persist(
            old_version,
            new_version,
            core::iter::empty::<&str>(),
        )
    }

    async fn hydrate<'a>(
        &'a self,
        _store: &'a Store<Backend>,
        _codec: &'a Arc<Codec>,
        stream: &'a StreamKey,
    ) -> Option<(Version, A::State)> {
        match self.store.hydrate(stream, SNAPSHOT_SCHEMA_V1).await {
            Ok(Hydrated::Found { position, state }) => Some((position, state)),
            Ok(Hydrated::Absent | Hydrated::Stale { .. }) | Err(_) => None,
        }
    }

    async fn commit<'a>(
        &'a self,
        _store: &'a Store<Backend>,
        _codec: &'a Arc<Codec>,
        stream: &'a StreamKey,
        version: Version,
        state: &'a A::State,
    ) {
        let _best_effort = self
            .store
            .commit(stream, SNAPSHOT_SCHEMA_V1, version, state)
            .await;
    }
}

type ReplayResult<A> = Result<AggregateRoot<A>, ReplayError>;

/// A failed event and its original persisted envelope.
pub struct Quarantine<Cause> {
    original: PersistedEnvelope,
    cause: Cause,
}

impl<Cause> Quarantine<Cause> {
    #[must_use]
    pub const fn original(&self) -> &PersistedEnvelope {
        &self.original
    }

    #[must_use]
    pub const fn cause(&self) -> &Cause {
        &self.cause
    }
}

/// Exact stage and evidence of a replay rejection.
#[derive(Debug)]
pub enum IncompatibleEvent<DecodeError> {
    /// The event was written with a schema newer than this codec reads.
    FutureSchema,
    /// The codec could not decode the event.
    Decode(DecodeError),
    /// The aggregate refused the decoded event at its version.
    Replay(KernelError),
}

pub(super) enum ReplayError {
    /// The history was not read, for a passing cause. The same replay may be repeated.
    NotApplied(SharedError),
    Read {
        stream: StreamKey,
        cause: SharedError,
    },
    Quarantined(Quarantine<IncompatibleEvent<SharedError>>),
}

impl ReplayError {
    fn read(stream: &StreamKey, cause: impl StoreError) -> Self {
        match classify(&cause) {
            StoreAnswer::Repeat => Self::NotApplied(SharedError::new(cause)),
            StoreAnswer::Fault => Self::Read {
                stream: stream.clone(),
                cause: SharedError::new(cause),
            },
        }
    }
}

/// A raw index observation. Its eligibility still needs the coherent window read.
#[cfg(test)]
pub(super) async fn lookup<Backend: CommandInbox>(
    store: &Store<Backend>,
    stream: &StreamKey,
    key: CommandKey,
) -> Result<CommandLookup<Backend::AllPosition>, InboxError<Backend::Error>> {
    store.raw().lookup_command(stream, key).await
}

/// Replay into a private root, consulting `snapshots` first when configured (`B14`).
pub(super) async fn replay_with_snapshot<Backend, A, Codec, Snap>(
    store: &Store<Backend>,
    codec: &Arc<Codec>,
    id: A::Id,
    stream: &StreamKey,
    expected_head: Option<Version>,
    snapshots: &Snap,
    scans: &Scans,
) -> ReplayResult<A>
where
    Backend: RawEventStore,
    A: Hosted,
    Codec: for<'event> Decode<EventOf<A>, Output<'event>: Borrow<EventOf<A>>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    let _permit = scans.acquire().await;
    let result = read_with_snapshot(store, codec, id, stream, expected_head, snapshots).await;
    if result.is_err() {
        scans.failed();
    }
    result
}

/// Replay into a private root. The caller can install a writer only after this returns.
#[cfg(test)]
pub(super) async fn replay<Backend, A, Codec>(
    store: &Store<Backend>,
    codec: &Codec,
    id: A::Id,
    stream: &StreamKey,
    scans: &Scans,
) -> ReplayResult<A>
where
    Backend: RawEventStore,
    A: Aggregate,
    Codec: for<'event> Decode<EventOf<A>, Output<'event>: Borrow<EventOf<A>>>,
{
    let _permit = scans.acquire().await;
    let result = read(store, codec, id, stream).await;
    if result.is_err() {
        scans.failed();
    }
    result
}

async fn read_with_snapshot<Backend, A, Codec, Snap>(
    store: &Store<Backend>,
    codec: &Arc<Codec>,
    id: A::Id,
    stream: &StreamKey,
    expected_head: Option<Version>,
    snapshots: &Snap,
) -> ReplayResult<A>
where
    Backend: RawEventStore,
    A: Hosted,
    Codec: for<'event> Decode<EventOf<A>, Output<'event>: Borrow<EventOf<A>>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    if let Some((snap_version, snap_state)) = snapshots.hydrate(store, codec, stream).await
        && expected_head.is_some_and(|head| snap_version <= head)
    {
        let mut root = AggregateRoot::<A>::restore(id, snap_state, snap_version);
        if expected_head == Some(snap_version) {
            return Ok(root);
        }
        let Some(from_version) = snap_version.next() else {
            return Ok(root);
        };
        let read_error = |cause| ReplayError::read(stream, cause);
        let history = store
            .raw()
            .read_stream(stream, from_version)
            .await
            .map_err(read_error)?;
        let mut history = pin!(history);
        while let Some(original) = history.try_next().await.map_err(read_error)? {
            if let Err(cause) = apply(codec.as_ref(), &mut root, &original) {
                return Err(ReplayError::Quarantined(Quarantine { original, cause }));
            }
        }
        return Ok(root);
    }
    read(store, codec.as_ref(), id, stream).await
}

pub(super) async fn read<Backend, A, Codec>(
    store: &Store<Backend>,
    codec: &Codec,
    id: A::Id,
    stream: &StreamKey,
) -> ReplayResult<A>
where
    Backend: RawEventStore,
    A: Aggregate,
    Codec: for<'event> Decode<EventOf<A>, Output<'event>: Borrow<EventOf<A>>>,
{
    let read_error = |cause| ReplayError::read(stream, cause);
    let history = store
        .raw()
        .read_stream(stream, Version::INITIAL)
        .await
        .map_err(read_error)?;
    let mut history = pin!(history);
    let mut root = AggregateRoot::new(id);
    while let Some(original) = history.try_next().await.map_err(read_error)? {
        if let Err(cause) = apply(codec, &mut root, &original) {
            return Err(ReplayError::Quarantined(Quarantine { original, cause }));
        }
    }
    Ok(root)
}

fn apply<A, Codec>(
    codec: &Codec,
    root: &mut AggregateRoot<A>,
    original: &PersistedEnvelope,
) -> Result<(), IncompatibleEvent<SharedError>>
where
    A: Aggregate,
    Codec: for<'event> Decode<EventOf<A>, Output<'event>: Borrow<EventOf<A>>>,
{
    if original.schema_version() > SchemaVersion::INITIAL.get() {
        return Err(IncompatibleEvent::FutureSchema);
    }
    let decoded = codec
        .decode(original)
        .map_err(|cause| IncompatibleEvent::Decode(SharedError::new(cause)))?;
    root.replay(original.version(), decoded.borrow())
        .map_err(IncompatibleEvent::Replay)
}
