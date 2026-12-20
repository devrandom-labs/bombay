//! Verified full-stream hydration using the original Mnesis envelopes.
//! Writer startup calls this after the guarded inbox grants authority.

use core::borrow::Borrow;
use core::pin::pin;

use futures_util::TryStreamExt;
use mnesis::{Aggregate, AggregateRoot, EventOf, KernelError, Version};
#[cfg(test)]
use mnesis_store::inbox::{CommandInbox, CommandKey, CommandLookup};
use mnesis_store::{Decode, PersistedEnvelope, RawEventStore, SchemaVersion, Store, StreamKey};

use crate::entity::Scans;

use super::Hosted;
use super::snapshots::SnapshotClient;

pub(super) type EventError<A, Codec> = IncompatibleEvent<<Codec as Decode<EventOf<A>>>::Error>;
type ReplayResult<Backend, A, Codec> =
    Result<AggregateRoot<A>, ReplayError<<Backend as RawEventStore>::Error, EventError<A, Codec>>>;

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

pub(super) enum ReplayError<StoreError, Cause> {
    Read {
        stream: StreamKey,
        cause: StoreError,
    },
    Quarantined(Quarantine<Cause>),
}

/// A raw index observation. Its eligibility still needs the coherent window read.
#[cfg(test)]
pub(super) async fn lookup<Backend: CommandInbox>(
    store: &Store<Backend>,
    stream: &StreamKey,
    key: CommandKey,
) -> Result<CommandLookup<Backend::AllPosition>, Backend::Error> {
    store.raw().lookup_command(stream, key).await
}

/// Replay into a private root, consulting `snapshots` first when configured (`B14`).
pub(super) async fn replay_with_snapshot<Backend, A, Codec>(
    store: &Store<Backend>,
    codec: &Codec,
    id: A::Id,
    stream: &StreamKey,
    expected_head: Option<Version>,
    snapshots: Option<&SnapshotClient<A>>,
    scans: &Scans,
) -> ReplayResult<Backend, A, Codec>
where
    Backend: RawEventStore,
    A: Hosted,
    Codec: for<'event> Decode<EventOf<A>, Output<'event>: Borrow<EventOf<A>>>,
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
) -> ReplayResult<Backend, A, Codec>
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

async fn read_with_snapshot<Backend, A, Codec>(
    store: &Store<Backend>,
    codec: &Codec,
    id: A::Id,
    stream: &StreamKey,
    expected_head: Option<Version>,
    snapshots: Option<&SnapshotClient<A>>,
) -> ReplayResult<Backend, A, Codec>
where
    Backend: RawEventStore,
    A: Hosted,
    Codec: for<'event> Decode<EventOf<A>, Output<'event>: Borrow<EventOf<A>>>,
{
    if let Some(client) = snapshots
        && let Some(found) = client.hydrate(stream).await
        && expected_head.is_none_or(|head| found.version <= head)
    {
        let mut root = AggregateRoot::<A>::restore(id, found.state, found.version);
        if expected_head == Some(found.version) {
            return Ok(root);
        }
        let Some(from_version) = found.version.next() else {
            return Ok(root);
        };
        let read_error = |cause| ReplayError::Read {
            stream: stream.clone(),
            cause,
        };
        let history = store
            .raw()
            .read_stream(stream, from_version)
            .await
            .map_err(read_error)?;
        let mut history = pin!(history);
        while let Some(original) = history.try_next().await.map_err(read_error)? {
            if let Err(cause) = apply(codec, &mut root, &original) {
                return Err(ReplayError::Quarantined(Quarantine { original, cause }));
            }
        }
        return Ok(root);
    }
    read(store, codec, id, stream).await
}

pub(super) async fn read<Backend, A, Codec>(
    store: &Store<Backend>,
    codec: &Codec,
    id: A::Id,
    stream: &StreamKey,
) -> ReplayResult<Backend, A, Codec>
where
    Backend: RawEventStore,
    A: Aggregate,
    Codec: for<'event> Decode<EventOf<A>, Output<'event>: Borrow<EventOf<A>>>,
{
    let read_error = |cause| ReplayError::Read {
        stream: stream.clone(),
        cause,
    };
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
) -> Result<(), EventError<A, Codec>>
where
    A: Aggregate,
    Codec: for<'event> Decode<EventOf<A>, Output<'event>: Borrow<EventOf<A>>>,
{
    if original.schema_version() > SchemaVersion::INITIAL.get() {
        return Err(IncompatibleEvent::FutureSchema);
    }
    let decoded = codec.decode(original).map_err(IncompatibleEvent::Decode)?;
    root.replay(original.version(), decoded.borrow())
        .map_err(IncompatibleEvent::Replay)
}
